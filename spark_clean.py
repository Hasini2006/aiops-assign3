import argparse
import glob
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
from functools import reduce

import pandas as pd
import pyarrow.parquet as pq
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F          # F.col, F.hour, ...: Spark's built-in column functions
from pyspark.sql.types import DoubleType


REPO_DIR = os.path.dirname(os.path.abspath(__file__))        # folder containing this script
DATA_DIR = os.path.join(REPO_DIR, "data")
OUTPUT_DIR = os.path.join(REPO_DIR, "output", "spark")       # cleaned Parquet goes here
METRICS_FILE = os.path.join(REPO_DIR, "output", "spark_metrics.json")
TOP_LOG = os.path.join(os.path.dirname(METRICS_FILE), "spark_top.log")   # what top printed during the run
MASTER_URL = "spark://127.0.0.1:7077"                        # address of the Spark master

# ---- SAME IN BOTH FILES ------------------------------------------------------
# The 10 raw columns we keep and the type each must have. The monthly files do
# not agree on types (passenger_count is a decimal in some years and a whole
# number in others), so every file is cast to these types right after reading.
#   bigint = 64-bit whole number, double = 64-bit decimal number,
#   timestamp_ntz = date + time with No Time Zone (the time the meter showed).
TRIP_SCHEMA = [
    ("VendorID",              "bigint"),
    ("tpep_pickup_datetime",  "timestamp_ntz"),
    ("tpep_dropoff_datetime", "timestamp_ntz"),
    ("passenger_count",       "bigint"),
    ("trip_distance",         "double"),          # miles
    ("PULocationID",          "bigint"),          # pick-up zone id
    ("DOLocationID",          "bigint"),          # drop-off zone id
    ("payment_type",          "bigint"),
    ("fare_amount",           "double"),
    ("total_amount",          "double"),
]
# The exported table: the 10 columns above + 9 derived columns.
OUTPUT_SCHEMA = TRIP_SCHEMA + [
    ("trip_duration_sec", "double"),
    ("pickup_date",       "date"),
    ("pickup_hour",       "int"),                 # 0..23
    ("pickup_weekday",    "int"),                 # 0=Monday .. 6=Sunday
    ("pickup_borough",    "string"),
    ("pickup_zone",       "string"),
    ("dropoff_borough",   "string"),
    ("dropoff_zone",      "string"),
    ("avg_speed_mph",     "double"),
]
TRIP_COLUMNS = [name for name, _ in TRIP_SCHEMA]
PICKUP, DROPOFF = "tpep_pickup_datetime", "tpep_dropoff_datetime"

# Cleaning thresholds: what counts as an invalid trip.
MIN_PASSENGERS = 1
MAX_TRIP_MILES = 100.0
MIN_TRIP_SECONDS = 60.0
MAX_TRIP_SECONDS = 4 * 3600.0


def avg_speed_mph(distance_miles, duration_sec):
    """The custom Python function (UDF): average speed of ONE trip in miles per hour."""
    if distance_miles is None or duration_sec is None or duration_sec <= 0:
        return None
    hours = duration_sec / 3600.0
    return distance_miles / hours
# ---- END OF "SAME IN BOTH FILES" ---------------------------------------------


class TopMonitor:
    """Measures CPU and memory with the `top` command, as the assignment asks.

    start() launches   top -b -d 1 -E m -w 160   in the background:
        -b      batch mode: print plain text instead of the interactive screen
        -d 1    print a new sample every 1 second
        -E m    show the memory summary in MiB (mebibytes)
        -w 160  line width, so the COMMAND column is not cut off
    Every sample that top prints starts with summary lines like

        top - 15:48:32 up 2:10, 1 user, load average: 3.1, 2.2, 1.0
        %Cpu(s): 91.2 us, 5.1 sy, 0.0 ni, 3.2 id, ...
        MiB Mem :  11977.0 total,  512.3 free,  6100.2 used,  5364.5 buff/cache
        MiB Swap:      0.0 total,    0.0 free,     0.0 used.  5550.1 avail Mem

    From each sample we take
        CPU used    = 100 - "id"            (id = idle, the % of all cores doing nothing)
        memory used = "total" - "avail Mem"  (avail Mem = what programs could still get)
    The summary lines and the 5 busiest processes of every sample are saved to
    a log file; the sample with the highest memory use is kept so it can be
    printed in the final report.
    """

    SUMMARY_PREFIXES = ("top -", "Tasks:", "%Cpu", "MiB Mem", "MiB Swap")
    PROCESS_LINES = 5                             # busiest processes kept per sample

    def __init__(self, log_path):
        self.log_path = log_path
        self.cpu, self.mem = [], []               # one value per sample: CPU %, memory GiB
        self.total_gib = 0.0                      # RAM of the machine, read from top
        self.peak_snapshot = []                   # top's lines at the moment of peak memory

    def start(self):
        os.makedirs(os.path.dirname(self.log_path), exist_ok=True)
        try:
            self.process = subprocess.Popen(      # run top as a child process and read its output
                ["top", "-b", "-d", "1", "-E", "m", "-w", "160"],
                stdout=subprocess.PIPE, text=True,
                env=dict(os.environ, LC_ALL="C"),  # LC_ALL=C: numbers with "." as decimal point
            )
        except FileNotFoundError:
            raise SystemExit("The `top` command was not found (install the procps package).")
        self.thread = threading.Thread(target=self._read, daemon=True)   # reads top's output
        self.thread.start()                       # in the background while the pipeline runs
        deadline = time.time() + 10
        while len(self.mem) < 1 and time.time() < deadline:   # wait for the first sample
            time.sleep(0.1)
        self.before_gib = self.mem[0] if self.mem else 0.0    # memory in use before the pipeline

    def _store(self, block, idle, total, avail):
        """Called when one complete sample of top has been read."""
        if idle is None or total is None or avail is None:
            return
        self.total_gib = total / 1024
        used_gib = (total - avail) / 1024
        if self.mem and used_gib > max(self.mem) or not self.peak_snapshot:
            self.peak_snapshot = list(block)
        self.mem.append(used_gib)
        # top's very first sample reports the CPU average since boot, not the
        # current load, so the CPU value of that sample is not used.
        if len(self.mem) > 1:
            self.cpu.append(100.0 - idle)

    def _read(self):
        block, idle, total, avail, keep = [], None, None, None, 0
        with open(self.log_path, "w") as log:
            for line in self.process.stdout:
                line = line.rstrip()
                if line.startswith("top -"):                  # a new sample begins
                    self._store(block, idle, total, avail)    # so the previous one is complete
                    block, idle, total, avail, keep = [], None, None, None, 0
                    log.write("\n")
                if line.startswith("%Cpu"):
                    idle = float(re.search(r"([\d.]+)\s+id", line).group(1))
                elif line.startswith("MiB Mem"):
                    total = float(re.search(r"([\d.]+)\s+total", line).group(1))
                elif line.startswith("MiB Swap"):
                    avail = float(re.search(r"([\d.]+)\s+avail Mem", line).group(1))
                is_header = line.lstrip().startswith("PID ")  # the column titles of the process table
                if line.startswith(self.SUMMARY_PREFIXES) or is_header or (keep > 0 and line.strip()):
                    block.append(line)
                    log.write(line + "\n")
                    if is_header:
                        keep = self.PROCESS_LINES
                    elif keep > 0 and not line.startswith(self.SUMMARY_PREFIXES):
                        keep -= 1

    def latest(self):
        """The most recent sample as text, for the progress lines."""
        if not self.cpu:
            return "waiting for top"
        return f"CPU {self.cpu[-1]:5.1f} %, memory {self.mem[-1]:5.2f} GiB"

    def finish(self):
        self.process.terminate()                  # stop top
        self.thread.join(timeout=5)
        cpu = self.cpu or [0.0]
        return {
            "machine_cores": os.cpu_count(),
            "machine_ram_gib": round(self.total_gib, 2),
            "top_samples": len(self.mem),
            "peak_cpu_percent": round(max(cpu), 1),
            "mean_cpu_percent": round(sum(cpu) / len(cpu), 1),
            "ram_before_gib": round(self.before_gib, 2),
            "peak_ram_gib": round(max(self.mem), 2),
            "peak_ram_increase_gib": round(max(self.mem) - self.before_gib, 2),
            "top_log": os.path.relpath(self.log_path),
        }


def print_report(m, peak_snapshot):
    """Print the three required metrics in the terminal (m = the metrics dictionary)."""
    bar = "=" * 80
    total = m["total_seconds"]
    print("\n" + bar)
    print(f" {m['framework'].upper()} BENCHMARK RESULT    {m['engine']}, {m['cluster']}")
    print(bar)
    print(f" Input  : {m['files']} files, {m['rows_in']:,} rows")
    print(f" Output : {m['rows_out']:,} rows -> {os.path.relpath(OUTPUT_DIR)}/")
    print()
    print(" 1) EXECUTION TIME (wall-clock, ingestion -> export)")
    print(f"      total              : {total:9.2f} s   = {int(total // 60)} min {total % 60:.0f} s")
    print()
    print(f" 2) RESOURCE UTILISATION (from `top -b -d 1`, {m['top_samples']} samples, log: {m['top_log']})")
    print(f"      peak CPU           : {m['peak_cpu_percent']:9.1f} %   of {m['machine_cores']} cores")
    print(f"      mean CPU           : {m['mean_cpu_percent']:9.1f} %")
    print(f"      memory before run  : {m['ram_before_gib']:9.2f} GiB")
    print(f"      peak memory used   : {m['peak_ram_gib']:9.2f} GiB of {m['machine_ram_gib']:.2f} GiB "
          f"(+{m['peak_ram_increase_gib']:.2f} GiB over before-run)")
    print("      top output at the moment of peak memory:")
    for text in peak_snapshot:
        print("        " + text)
    bench = m.get("udf_benchmark")
    if bench:
        seconds = bench["seconds_median_of_3"]
        baseline = seconds["baseline_no_udf"]
        per_million = 1e6 / max(bench["rows"], 1)
        print()
        print(f" 3) PYTHON UDF OVERHEAD ({bench['rows']:,} rows held in memory, median of 3 runs)")
        print(f"      {'variant':<26s}{'time (s)':>10s}{'UDF cost (s)':>14s}{'cost per 1M rows (s)':>22s}")
        for name, sec in seconds.items():
            if name == "baseline_no_udf":
                print(f"      {name:<26s}{sec:>10.2f}{'-':>14s}{'-':>22s}")
            else:
                cost = sec - baseline             # time above the no-UDF baseline
                print(f"      {name:<26s}{sec:>10.2f}{cost:>14.2f}{cost * per_million:>22.3f}")
    print(bar)


# ----------------------------------------------------------------------------
# 0. CONNECT TO THE CLUSTER
# ----------------------------------------------------------------------------
def create_spark(executor_cores, executor_memory, partitions):
    # Executors start Python processes to run our UDF; they must use the same
    # Python as this script. sys.executable = path of the Python running this file.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (
        SparkSession.builder
        .appName("A3-spark-clean")
        .master(MASTER_URL)                                   # use the cluster, not local mode
        .config("spark.executor.cores", executor_cores)      # one executor per worker
        .config("spark.executor.memory", executor_memory)
        .config("spark.cores.max", 2 * executor_cores)       # 2 workers
        .config("spark.driver.memory", "1g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", partitions)  # partitions after every shuffle
        .config("spark.sql.session.timeZone", "UTC")         # results independent of the laptop's time zone
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ----------------------------------------------------------------------------
# 1. INGESTION
# ----------------------------------------------------------------------------
def ingest(spark, trip_files, lookup_csv):
    """Returns (trips, zones): two lazy DataFrames."""
    # Each monthly file is read on its own, reduced to our 10 columns and cast
    # to the agreed types; then the months are stacked with unionByName.
    months = [
        spark.read.parquet(path)
             .select(*[F.col(name).cast(typ).alias(name) for name, typ in TRIP_SCHEMA])
             .withColumn("source_file", F.lit(os.path.basename(path)))   # which file the row came from
        for path in trip_files
    ]
    trips = reduce(DataFrame.unionByName, months)            # reduce(f,[a,b,c]) = f(f(a,b),c)

    zones = spark.read.csv(lookup_csv, header=True,
                           schema="LocationID BIGINT, Borough STRING, Zone STRING, service_zone STRING")
    for name in ("Borough", "Zone"):                         # missing or empty name -> "Unknown"
        zones = zones.withColumn(
            name, F.when(F.col(name).isNull() | (F.trim(F.col(name)) == ""), F.lit("Unknown")).otherwise(F.col(name)))
    return trips, zones.select("LocationID", "Borough", "Zone")


# ----------------------------------------------------------------------------
# 2. CLEANSING
# ----------------------------------------------------------------------------
def duration_sec():
    """Column expression: drop-off minus pick-up in seconds.
    unix_micros = microseconds since 1970-01-01."""
    micros = F.unix_micros(F.col(DROPOFF).cast("timestamp")) - F.unix_micros(F.col(PICKUP).cast("timestamp"))
    return micros / F.lit(1e6)


def cleanse(trips):
    # (a) nulls: drop a row if any of the 10 columns is missing (NaN counts as missing).
    trips = trips.dropna(how="any", subset=TRIP_COLUMNS)
    # (b) invalid trips.
    trips = trips.filter(
        (F.col("passenger_count") >= MIN_PASSENGERS)
        & (F.col("trip_distance") > 0) & (F.col("trip_distance") <= MAX_TRIP_MILES)
        & (F.col("fare_amount") > 0) & (F.col("total_amount") > 0)
        & (duration_sec() >= MIN_TRIP_SECONDS) & (duration_sec() <= MAX_TRIP_SECONDS)
    )
    # (c) duplicates: keep one copy of rows identical in all 10 columns (a shuffle).
    # Duplicates = rows of the SAME monthly file that are identical in all 10 columns.
    # source_file is part of the key, then it is dropped again.
    trips = trips.dropDuplicates(TRIP_COLUMNS + ["source_file"]).drop("source_file")
    # (d) format timestamps: duration, date, hour, weekday.
    return (trips
            .withColumn("trip_duration_sec", duration_sec())
            .withColumn("pickup_date", F.to_date(F.col(PICKUP)))
            .withColumn("pickup_hour", F.hour(F.col(PICKUP)))
            .withColumn("pickup_weekday", F.weekday(F.col(PICKUP))))      # 0=Monday


# ----------------------------------------------------------------------------
# 3. TRANSFORMATION
# ----------------------------------------------------------------------------
def heavy_join(trips, zones):
    """Two inner joins of the big trip table with the zone table: zone names for
    the pick-up id and for the drop-off id. "Inner" keeps only trips whose
    location id exists in the zone table.

    F.broadcast(...) tells Spark to copy the small zone table to every executor
    (a broadcast hash join), so the trip rows are joined where they already are.
    """
    pickup_zones = zones.select(F.col("LocationID").alias("PULocationID"),
                                F.col("Borough").alias("pickup_borough"), F.col("Zone").alias("pickup_zone"))
    dropoff_zones = zones.select(F.col("LocationID").alias("DOLocationID"),
                                 F.col("Borough").alias("dropoff_borough"), F.col("Zone").alias("dropoff_zone"))
    trips = trips.join(F.broadcast(pickup_zones), on="PULocationID", how="inner")
    return trips.join(F.broadcast(dropoff_zones), on="DOLocationID", how="inner")


# Classic Python UDF: for every row the executor (Java) pickles the two input
# values, sends them through a socket to a separate Python process, Python calls
# avg_speed_mph, and the result travels back the same way.
speed_udf = F.udf(avg_speed_mph, DoubleType(), useArrow=False)


# pandas UDF (only used in the UDF benchmark): Spark sends Arrow batches of
# rows; Python gets whole columns as pandas Series and computes them at once.
@F.pandas_udf(DoubleType())
def speed_pandas_udf(distance: pd.Series, duration: pd.Series) -> pd.Series:
    return distance / (duration / 3600.0)


def add_speed(trips):
    return trips.withColumn("avg_speed_mph", speed_udf(F.col("trip_distance"), F.col("trip_duration_sec")))


# ----------------------------------------------------------------------------
# 4. EXPORT
# ----------------------------------------------------------------------------
def export(trips):
    """Write Parquet. This is the action that makes Spark execute everything."""
    final = trips.select(*[F.col(name).cast(typ).alias(name) for name, typ in OUTPUT_SCHEMA])
    final.write.mode("overwrite").parquet(OUTPUT_DIR)


# ----------------------------------------------------------------------------
# UDF BENCHMARK (after the timed pipeline)
# ----------------------------------------------------------------------------
def files_holding(rows):
    """The first output files that together hold at least `rows` rows. The row
    counts come from the Parquet footers, so no data is loaded. The UDF benchmark
    reads only these files instead of the whole output."""
    chosen, total = [], 0
    for path in sorted(glob.glob(os.path.join(OUTPUT_DIR, "*.parquet"))):
        chosen.append(path)
        total += pq.ParquetFile(path).metadata.num_rows
        if total >= rows:
            break
    return chosen


def udf_benchmark(spark, max_rows, partitions):
    """Time only the speed computation, on clean rows already cached in memory.

    The result is thrown away by the "noop" writer (compute everything, write
    nothing), so each time is (scan the cache) + (the computation). Subtract
    baseline_no_udf to get the cost of the computation itself.
    """
    base = spark.read.parquet(*files_holding(max_rows)).drop("avg_speed_mph").limit(max_rows)
    base = base.repartition(partitions).persist(StorageLevel.MEMORY_AND_DISK)
    rows = base.count()                                       # fills the cache
    args = (F.col("trip_distance"), F.col("trip_duration_sec"))
    variants = {
        "baseline_no_udf": base,
        "native_spark_expression": base.withColumn(           # same formula inside the JVM, no Python
            "avg_speed_mph", F.col("trip_distance") / (F.col("trip_duration_sec") / F.lit(3600.0))),
        "python_udf": base.withColumn("avg_speed_mph", speed_udf(*args)),
        "pandas_udf": base.withColumn("avg_speed_mph", speed_pandas_udf(*args)),
    }
    seconds = {}
    for name, df in variants.items():
        times = []
        for _ in range(3):
            start = time.perf_counter()
            df.write.format("noop").mode("overwrite").save()
            times.append(time.perf_counter() - start)
        seconds[name] = round(statistics.median(times), 3)
    base.unpersist()
    return {"rows": rows, "seconds_median_of_3": seconds}


def count_rows(parquet_files):
    """Row count from the Parquet footers (no data is loaded)."""
    return sum(pq.ParquetFile(f).metadata.num_rows for f in parquet_files)


def print_progress(monitor, start, stop):
    """Runs in a background thread: every 30 seconds print the elapsed time and
    the latest reading of the top command, so the terminal shows the run is alive."""
    while not stop.wait(30):                      # wait(30) returns True once stop is set
        print(f"  ... {time.perf_counter() - start:7.0f} s elapsed | top: {monitor.latest()}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", type=int, default=0, help="use only the first N monthly files (0 = all)")
    parser.add_argument("--partitions", type=int, default=64, help="partitions after the duplicate-removal shuffle")
    parser.add_argument("--executor-cores", type=int, default=2, help="must match --cores of the workers")
    parser.add_argument("--executor-memory", default="2g", help="must not exceed --memory of the workers")
    parser.add_argument("--udf-rows", type=int, default=2_000_000, help="rows used in the UDF benchmark")
    parser.add_argument("--skip-udf-bench", action="store_true")
    args = parser.parse_args()

    trip_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.parquet")))
    if args.files > 0:
        trip_files = trip_files[:args.files]
    lookup_csv = glob.glob(os.path.join(DATA_DIR, "*.csv"))[0]
    rows_in = count_rows(trip_files)
    print(f"{len(trip_files)} trip files, {rows_in:,} rows, lookup: {os.path.basename(lookup_csv)}")

    spark = create_spark(args.executor_cores, args.executor_memory, args.partitions)
    shutil.rmtree(OUTPUT_DIR, ignore_errors=True)

    # ---------------- the timed pipeline ----------------
    monitor = TopMonitor(TOP_LOG)
    monitor.start()                                               # top starts sampling
    start = time.perf_counter()                                   # stopwatch starts
    stop = threading.Event()
    threading.Thread(target=print_progress, args=(monitor, start, stop), daemon=True).start()

    trips, zones = ingest(spark, trip_files, lookup_csv)          # 1. ingestion      (lazy)
    trips = cleanse(trips)                                        # 2. cleansing      (lazy)
    trips = heavy_join(trips, zones)                              # 3a. join          (lazy)
    trips = add_speed(trips)                                      # 3b. Python UDF    (lazy)
    export(trips)                                                 # 4. export: everything runs here

    total_sec = time.perf_counter() - start                       # stopwatch stops
    stop.set()
    resources = monitor.finish()                                  # top stops

    metrics = {
        "framework": "spark", "engine": f"PySpark {spark.version}",
        "cluster": f"2 workers x {args.executor_cores} cores, {args.executor_memory} each",
        "files": len(trip_files), "rows_in": rows_in,
        "rows_out": count_rows(glob.glob(os.path.join(OUTPUT_DIR, "*.parquet"))),
        "total_seconds": round(total_sec, 2),
        **resources,
    }
    if not args.skip_udf_bench:
        print("Pipeline finished. Running the UDF benchmark (not part of the timed pipeline) ...", flush=True)
        with open(METRICS_FILE, "w") as fh:                       # save the pipeline numbers first
            json.dump(metrics, fh, indent=2)
        try:
            metrics["udf_benchmark"] = udf_benchmark(spark, args.udf_rows, args.partitions)
        except (Exception, KeyboardInterrupt) as error:           # report is still printed below
            print(f"UDF benchmark did not finish: {error!r}", flush=True)
    spark.stop()

    with open(METRICS_FILE, "w") as fh:
        json.dump(metrics, fh, indent=2)
    print_report(metrics, monitor.peak_snapshot)
    print(f" (the same numbers are saved in {os.path.relpath(METRICS_FILE)})")


if __name__ == "__main__":
    main()
