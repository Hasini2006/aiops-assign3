import argparse
import glob
import json
import os
import re
import shutil
import statistics
import subprocess
import threading
import time

os.environ.setdefault("RAY_AUTH_MODE", "token")

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import ray

REPO_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(REPO_DIR, "data")
OUTPUT_DIR = os.path.join(REPO_DIR, "output", "ray")
METRICS_FILE = os.path.join(REPO_DIR, "output", "ray_metrics.json")
TOP_LOG = os.path.join(os.path.dirname(METRICS_FILE), "ray_top.log")   # what top printed during the run
RAY_ADDRESS = "127.0.0.1:6379"                               # address of the Ray head node

TRIP_SCHEMA = [
    ("VendorID",              pa.int64()),
    ("tpep_pickup_datetime",  pa.timestamp("us")),
    ("tpep_dropoff_datetime", pa.timestamp("us")),
    ("passenger_count",       pa.int64()),
    ("trip_distance",         pa.float64()),
    ("PULocationID",          pa.int64()),
    ("DOLocationID",          pa.int64()),
    ("payment_type",          pa.int64()),
    ("fare_amount",           pa.float64()),
    ("total_amount",          pa.float64()),
]
OUTPUT_SCHEMA = TRIP_SCHEMA + [
    ("trip_duration_sec", pa.float64()),
    ("pickup_date",       pa.date32()),
    ("pickup_hour",       pa.int32()),
    ("pickup_weekday",    pa.int32()),
    ("pickup_borough",    pa.string()),
    ("pickup_zone",       pa.string()),
    ("dropoff_borough",   pa.string()),
    ("dropoff_zone",      pa.string()),
    ("avg_speed_mph",     pa.float64()),
]
TRIP_COLUMNS = [name for name, _ in TRIP_SCHEMA]
PICKUP, DROPOFF = "tpep_pickup_datetime", "tpep_dropoff_datetime"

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

TRIP_ARROW_SCHEMA = pa.schema(TRIP_SCHEMA)          # pa.schema = ordered list of (name, type)
OUTPUT_ARROW_SCHEMA = pa.schema(OUTPUT_SCHEMA)
OUTPUT_COLUMNS = [name for name, _ in OUTPUT_SCHEMA]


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
def connect():
    ray.init(address=RAY_ADDRESS, log_to_driver=False)       # join the running cluster
    ctx = ray.data.DataContext.get_current()                 # Ray Data's settings object
    ctx.enable_progress_bars = False                         # keep the terminal output clean


# ----------------------------------------------------------------------------
# 1. INGESTION  and  2. CLEANSING   (one task per monthly file)
# ----------------------------------------------------------------------------
def normalize_trip_schema(table: pa.Table) -> pa.Table:
    """Keep our 10 columns and cast them to the agreed types (the monthly files
    do not agree with each other on the types)."""
    return table.select(TRIP_COLUMNS).cast(TRIP_ARROW_SCHEMA)


def duration_sec(table: pa.Table):
    """Drop-off minus pick-up in seconds. A timestamp[us] cast to int64 is
    microseconds since 1970-01-01."""
    pickup = table.column(PICKUP).cast(pa.timestamp("us")).cast(pa.int64())
    dropoff = table.column(DROPOFF).cast(pa.timestamp("us")).cast(pa.int64())
    return pc.divide(pc.cast(pc.subtract(dropoff, pickup), pa.float64()), 1e6)


def drop_nulls_and_invalid(table: pa.Table) -> pa.Table:
    # (a) NULLS: keep a row only if all 10 columns are present. nan_is_null=True
    #     also counts the floating-point NaN as missing, like Spark's dropna().
    keep = None
    for name in TRIP_COLUMNS:
        present = pc.invert(pc.is_null(table.column(name), nan_is_null=True))
        keep = present if keep is None else pc.and_(keep, present)
    table = table.filter(keep)
    # (b) INVALID TRIPS: the same thresholds as in spark_clean.py.
    duration = duration_sec(table)
    conditions = [
        pc.greater_equal(table.column("passenger_count"), MIN_PASSENGERS),
        pc.greater(table.column("trip_distance"), 0),
        pc.less_equal(table.column("trip_distance"), MAX_TRIP_MILES),
        pc.greater(table.column("fare_amount"), 0),
        pc.greater(table.column("total_amount"), 0),
        pc.greater_equal(duration, MIN_TRIP_SECONDS),
        pc.less_equal(duration, MAX_TRIP_SECONDS),
    ]
    valid = conditions[0]
    for condition in conditions[1:]:
        valid = pc.and_(valid, condition)
    return table.filter(valid)


def format_timestamps(table: pa.Table) -> pa.Table:
    """(d) Derive duration, date, hour and weekday from the timestamps."""
    pickup = table.column(PICKUP)
    table = table.append_column("trip_duration_sec", duration_sec(table))
    table = table.append_column("pickup_date", pc.floor_temporal(pickup, unit="day").cast(pa.date32()))
    table = table.append_column("pickup_hour", pc.hour(pickup).cast(pa.int32()))
    table = table.append_column("pickup_weekday", pc.day_of_week(pickup).cast(pa.int32()))   # 0=Monday
    return table


def load_and_cleanse_file(batch: pa.Table) -> pa.Table:
    """Runs on a worker, once per monthly file.

    `batch` is a one-row table; its column "path" holds the file this task must
    process. Returns the cleansed rows of that file.
    """
    path = batch.column("path")[0].as_py()                  # the file name as a Python string
    # 1. INGESTION: read our 10 columns of this monthly file.
    table = normalize_trip_schema(pq.read_table(path, columns=TRIP_COLUMNS))
    # 2. CLEANSING
    table = drop_nulls_and_invalid(table)                   # (a) nulls, (b) invalid trips
    # (c) DUPLICATES: group by all 10 columns with no aggregation = every
    #     distinct row exactly once. The task holds the whole file, so this
    #     removes all duplicates of the file.
    table = table.group_by(TRIP_COLUMNS).aggregate([]).select(TRIP_COLUMNS)
    return format_timestamps(table)                         # (d) timestamps


def normalize_zone_names(batch: pa.Table) -> pa.Table:
    """Zone table: a missing or empty Borough/Zone name becomes 'Unknown'."""
    columns = {"LocationID": batch.column("LocationID").cast(pa.int64())}
    for name in ("Borough", "Zone"):
        text = pc.fill_null(batch.column(name).cast(pa.string()), "Unknown")
        columns[name] = pc.if_else(pc.equal(pc.utf8_trim_whitespace(text), ""), "Unknown", text)
    return pa.table(columns)


def ingest_and_cleanse(trip_files, lookup_csv):
    """Returns (trips, zones): the lazy trip Dataset and the zone table."""
    # A dataset with one row per file (its path). override_num_blocks puts every
    # row in its own block, so every file becomes its own task and the files
    # are processed in parallel on the two workers.
    paths = ray.data.from_items([{"path": path} for path in trip_files],
                                override_num_blocks=len(trip_files))
    # batch_size=1: call the function with one path at a time.
    trips = paths.map_batches(load_and_cleanse_file, batch_size=1, batch_format="pyarrow")

    # The zone lookup CSV is tiny (265 rows): read it with Ray Data, clean the
    # names, and bring it to the driver as one Arrow table.
    zones = ray.data.read_csv(lookup_csv).map_batches(normalize_zone_names, batch_format="pyarrow")
    zones = pa.Table.from_pylist(zones.take_all()).select(["LocationID", "Borough", "Zone"])
    return trips, zones


# ----------------------------------------------------------------------------
# 3. TRANSFORMATION
# ----------------------------------------------------------------------------
def join_zones(batch: pa.Table, zones: pa.Table) -> pa.Table:
    """Two inner joins of a batch of trips with the zone table: zone names for
    the pick-up id and for the drop-off id. Table.join is Arrow's hash join; an
    inner join keeps only trips whose location id exists in the zone table."""
    pickup_zones = zones.rename_columns(["PULocationID", "pickup_borough", "pickup_zone"])
    dropoff_zones = zones.rename_columns(["DOLocationID", "dropoff_borough", "dropoff_zone"])
    batch = batch.join(pickup_zones, keys="PULocationID", join_type="inner")
    return batch.join(dropoff_zones, keys="DOLocationID", join_type="inner")


def heavy_join(trips, zones):
    """Join every batch of the big trip table with the zone table. The small
    zone table travels to the workers with the function (fn_kwargs), the same
    idea as Spark's broadcast join. batch_size=None = one whole block per call."""
    return trips.map_batches(join_zones, batch_size=None, batch_format="pyarrow",
                             fn_kwargs={"zones": zones})


def add_speed(batch: pa.Table) -> pa.Table:
    """Calls the same scalar function as Spark's UDF, once per row.
    to_pylist() turns a column into a Python list; zip() walks two lists together."""
    distances = batch.column("trip_distance").to_pylist()
    durations = batch.column("trip_duration_sec").to_pylist()
    speeds = [avg_speed_mph(d, s) for d, s in zip(distances, durations)]
    return batch.append_column("avg_speed_mph", pa.array(speeds, type=pa.float64()))


def add_speed_numpy(batch: pa.Table) -> pa.Table:
    """Vectorised version (only used in the UDF benchmark): one NumPy operation per batch."""
    speeds = batch.column("trip_distance").to_numpy() / (batch.column("trip_duration_sec").to_numpy() / 3600.0)
    return batch.append_column("avg_speed_mph", pa.array(speeds, type=pa.float64()))


# ----------------------------------------------------------------------------
# 4. EXPORT
# ----------------------------------------------------------------------------
def enforce_output_schema(batch: pa.Table) -> pa.Table:
    """Put the columns in the agreed order and cast them to the agreed types."""
    return batch.select(OUTPUT_COLUMNS).cast(OUTPUT_ARROW_SCHEMA)


def export(trips):
    """Write Parquet. This is the call that makes Ray execute everything."""
    (trips.map_batches(enforce_output_schema, batch_size=None, batch_format="pyarrow")
          .write_parquet(OUTPUT_DIR))


# ----------------------------------------------------------------------------
# UDF BENCHMARK (after the timed pipeline)
# ----------------------------------------------------------------------------
def identity(batch: pa.Table) -> pa.Table:
    return batch                                              # does nothing: the baseline


def sample_slices(max_rows, pieces):
    """Plan the benchmark sample: a list of {"path", "offset", "rows"} entries
    that together describe the first max_rows rows of the output, cut into about
    `pieces` equal slices. The row counts come from the Parquet footers, so no
    data is loaded here."""
    chunk = -(-max_rows // pieces)                # max_rows / pieces, rounded up
    slices, remaining = [], max_rows
    for path in sorted(glob.glob(os.path.join(OUTPUT_DIR, "*.parquet"))):
        file_rows = pq.ParquetFile(path).metadata.num_rows
        for offset in range(0, file_rows, chunk):
            if remaining <= 0:
                return slices
            rows = min(chunk, file_rows - offset, remaining)
            slices.append({"path": path, "offset": offset, "rows": rows})
            remaining -= rows
    return slices


def load_slice(batch: pa.Table) -> pa.Table:
    """Runs on a worker: read one planned slice of an output file, without the
    avg_speed_mph column (the benchmark computes that column again)."""
    path = batch.column("path")[0].as_py()
    offset = batch.column("offset")[0].as_py()
    rows = batch.column("rows")[0].as_py()
    columns = [name for name in OUTPUT_COLUMNS if name != "avg_speed_mph"]
    return pq.read_table(path, columns=columns).slice(offset, rows).combine_chunks()


def udf_benchmark(max_rows, partitions):
    """Time only the speed computation, on clean rows already held in memory.
    materialize() executes a dataset and keeps the result in the object store."""
    slices = sample_slices(max_rows, partitions)
    # One task per slice loads its rows on a worker; the result is `base`,
    # the sample held in memory as one block per slice.
    base = (ray.data.from_items(slices, override_num_blocks=len(slices))
                    .map_batches(load_slice, batch_size=1, batch_format="pyarrow")
                    .materialize())
    rows = base.count()
    variants = {"baseline_no_udf": identity, "python_rowwise": add_speed, "numpy_vectorized": add_speed_numpy}
    seconds = {}
    for name, fn in variants.items():
        times = []
        for _ in range(3):
            start = time.perf_counter()
            base.map_batches(fn, batch_size=None, batch_format="pyarrow").materialize()
            times.append(time.perf_counter() - start)
        seconds[name] = round(statistics.median(times), 3)
        print(f"  UDF benchmark: {name:<18s} {seconds[name]:7.2f} s", flush=True)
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
    parser.add_argument("--partitions", type=int, default=8, help="blocks used in the UDF benchmark")
    parser.add_argument("--udf-rows", type=int, default=2_000_000, help="rows used in the UDF benchmark")
    parser.add_argument("--skip-udf-bench", action="store_true")
    args = parser.parse_args()

    trip_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.parquet")))
    if args.files > 0:
        trip_files = trip_files[:args.files]
    lookup_csv = glob.glob(os.path.join(DATA_DIR, "*.csv"))[0]
    rows_in = count_rows(trip_files)
    print(f"{len(trip_files)} trip files, {rows_in:,} rows, lookup: {os.path.basename(lookup_csv)}")

    connect()
    shutil.rmtree(OUTPUT_DIR, ignore_errors=True)

    # ---------------- the timed pipeline ----------------
    worker_cpus = int(ray.cluster_resources().get("CPU", 0))
    monitor = TopMonitor(TOP_LOG)
    monitor.start()                                               # top starts sampling
    start = time.perf_counter()                                   # stopwatch starts
    stop = threading.Event()
    threading.Thread(target=print_progress, args=(monitor, start, stop), daemon=True).start()

    trips, zones = ingest_and_cleanse(trip_files, lookup_csv)     # 1. ingestion + 2. cleansing (lazy)
    trips = heavy_join(trips, zones)                              # 3a. join          (lazy)
    trips = trips.map_batches(add_speed, batch_size=None, batch_format="pyarrow")   # 3b. Python UDF (lazy)
    export(trips)                                                 # 4. export: everything runs here

    total_sec = time.perf_counter() - start                       # stopwatch stops
    stop.set()
    resources = monitor.finish()                                  # top stops

    metrics = {
        "framework": "ray", "engine": f"Ray {ray.__version__}",
        "cluster": f"2 worker nodes, {worker_cpus} CPUs in total",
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
            metrics["udf_benchmark"] = udf_benchmark(args.udf_rows, args.partitions)
        except (Exception, KeyboardInterrupt) as error:           # report is still printed below
            print(f"UDF benchmark did not finish: {error!r}", flush=True)
    ray.shutdown()

    with open(METRICS_FILE, "w") as fh:
        json.dump(metrics, fh, indent=2)
    print_report(metrics, monitor.peak_snapshot)
    print(f" (the same numbers are saved in {os.path.relpath(METRICS_FILE)})")


if __name__ == "__main__":
    main()
