# DA3408 A3: Spark vs. Ray, the Data Engineering Duel

The same NYC yellow-taxi preprocessing pipeline implemented twice, in Apache
Spark (`spark_clean.py`) and in Ray Data (`ray_clean.py`), each run on a
cluster with two workers and benchmarked.


## Repository layout

```
aiops-assign3/
├── data/                  36 monthly yellow_tripdata_*.parquet files + taxi_zone_lookup.csv (not in git)
├── spark_clean.py         the pipeline on Spark
├── ray_clean.py           the same pipeline on Ray Data
├── compare_outputs.py     checks that both outputs contain exactly the same rows
├── make_graphs.py         draws the benchmark graphs
├── run.sh                 all commands: start/stop clusters, run, compare, graphs
├── README.md
├── Report-DA24B041        Write up
├── AI_DISCLOSURE.md       
├── screenshots/           images referenced by evidence.md
└── output/                created by the runs
    ├── spark/  ray/                           the exported Parquet (not in git)
    ├── spark_metrics.json  ray_metrics.json   the measured numbers
    ├── spark_top.log  ray_top.log             what `top` printed during each run
    └── graphs/                                the benchmark graphs
```

## The pipeline (identical in both scripts)

| Step | What happens |
|---|---|
| 1. Ingestion | Read the 36 monthly Parquet files and the zone lookup CSV from `data/`. Ten columns are kept and cast to one fixed type each, because the monthly files do not agree on column types. |
| 2. Cleansing | Drop rows with a missing value; drop invalid trips (0 passengers, distance not in 0-100 miles, non-positive fare or total, duration not in 1 minute - 4 hours); drop exact duplicates (a shuffle); format the timestamps into duration, date, hour and weekday. |
| 3. Transformation | Heavy join: a shuffle join of the trip table with the zone table, twice (pick-up and drop-off location). Then a custom Python function (UDF) computes `avg_speed_mph = distance / (duration / 3600)`. |
| 4. Export | Write the 19-column result as Parquet to `output/spark/` or `output/ray/`. |


## Setup (once)

Needs Linux, Python 3.12, Java 17 or 21, and the `top` command (installed by default on Ubuntu).

```bash
cd aiops-assign3
java -version
python3 -m venv .venv && source .venv/bin/activate
pip install pyspark==4.2.0 "ray[data,default]==2.59.0" pyarrow==25.0.1 "pandas<3" matplotlib
printf "data/\noutput/spark/\noutput/ray/\nlogs/\n.venv/\n__pycache__/\n" > .gitignore
mkdir -p logs screenshots
chmod +x run.sh
```

`pandas<3` matters: PySpark 4.2 does not fully support pandas 3.

## Run everything

Activate the environment first (`source .venv/bin/activate`). Only one cluster
may run at a time; `run.sh` refuses to start one while the other is up, because
`top` measures the whole machine.

```bash
# 1. Spark
./run.sh start-spark        
./run.sh spark              # runs the pipeline; while it runs: http://127.0.0.1:4040 (Executors tab)
./run.sh stop-spark

# 2. Ray
./run.sh start-ray          
./run.sh ray                # runs the pipeline, prints the benchmark report
./run.sh stop-ray

# 3. Results
./run.sh compare            # parity check + Spark-vs-Ray table
./run.sh graphs             # graphs into output/graphs/
```

To run on fewer files, add `--files N` to BOTH runs, for example
`./run.sh spark --files 6` and `./run.sh ray --files 6`.

The Ray Dashboard asks for a token once; `ray get-auth-token` prints it.
For a live view during a run, use `./run.sh top` or plain `top` in a second terminal.

### Web UIs

| Page | Address | Available |
|---|---|---|
| Spark Master UI (lists the 2 workers) | <http://127.0.0.1:8080> | while the Spark cluster is up |
| Spark application UI (jobs, stages, executors) | <http://127.0.0.1:4040> | only while `./run.sh spark` is running |
| Ray Dashboard (Cluster and Jobs tabs) | <http://127.0.0.1:8265> | while the Ray cluster is up |

### Runtime on this machine

Ray Data's shuffles are slow on a small cluster: in an earlier run of this
shuffle-based design on this VM, Ray needed about 8 minutes per monthly file,
which is close to 5 hours for all 36 files. Spark handles the same shuffles
far faster. Choose `--files N` according to the time available and use the
same N for both frameworks; the progress lines show the time per file.

## What the cluster commands do

`./run.sh start-spark` runs:

```bash
export SPARK_HOME=$(python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
export SPARK_LOCAL_IP=127.0.0.1
nohup $SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master \
  --host 127.0.0.1 --port 7077 --webui-port 8080 > logs/spark-master.log 2>&1 &
# then, twice (web UI ports 8081 and 8082):
nohup $SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
  --host 127.0.0.1 --cores 2 --memory 2g --webui-port 8081 \
  --work-dir logs/spark-work-1 spark://127.0.0.1:7077 > logs/spark-worker-1.log 2>&1 &
```

`./run.sh stop-spark` runs `pkill -f org.apache.spark.deploy`.

`./run.sh start-ray` runs:

```bash
export RAY_AUTH_MODE=token
ray get-auth-token --generate
ray start --head --node-ip-address=127.0.0.1 --port=6379 --num-cpus=0 \
  --object-store-memory=268435456 --dashboard-host=127.0.0.1 --dashboard-port=8265 \
  --disable-usage-stats
# then, twice:
ray start --address=127.0.0.1:6379 --num-cpus=2 --labels="a3-role=worker" \
  --object-store-memory=2147483648 --disable-usage-stats
ray status
```

`./run.sh stop-ray` runs `ray stop`. The Ray head node has 0 CPUs, so all data
work is done by the two worker nodes; the label lets `ray_clean.py` keep its
shuffle helpers on those two nodes.

Cluster size is set at the top of `run.sh`: 2 cores per worker, 2 GB per Spark
worker, 2 GiB object store per Ray worker node.

## What each run prints

`./run.sh spark` and `./run.sh ray` first print proof of the cluster (the two
Spark workers with state ALIVE, or `ray status`), then a progress line every
30 seconds with the current `top` reading and a line when a pass is finished,
and at the end a report with the
three required metrics:

1. **Execution time**: wall-clock seconds from the start of ingestion to the
   end of export (`time.perf_counter()` around the pipeline).
2. **Resource utilisation**: peak and mean CPU and peak memory, taken from the
   `top` command. The script runs `top -b -d 1` in the background during the
   pipeline, reads its summary lines, saves them to `output/<framework>_top.log`,
   and prints top's own output at the moment of peak memory.
   CPU used = 100 - idle; memory used = total - avail Mem.
3. **Python UDF overhead**: after the pipeline, the speed computation is timed
   alone on 2,000,000 cleaned rows held in memory, three times per variant
   (median reported). UDF cost = variant time - `baseline_no_udf` time.

| Spark variant | Meaning |
|---|---|
| `baseline_no_udf` | pass over the rows, nothing computed |
| `native_spark_expression` | the formula inside the JVM, no Python |
| `python_udf` | the Python function row by row (JVM to Python and back) |
| `pandas_udf` | the Python function on whole batches |

| Ray variant | Meaning |
|---|---|
| `baseline_no_udf` | a function that returns the batch unchanged |
| `python_rowwise` | the same Python function row by row |
| `numpy_vectorized` | the formula on whole columns with NumPy |

Everything shown is also saved to `logs/spark_run.txt` and `logs/ray_run.txt`.

`./run.sh compare` checks schema, row count and an order-independent
fingerprint of all rows (it must end with `RESULT: PARITY CONFIRMED`), then
prints a table of all measured numbers side by side.

## Graphs

`./run.sh graphs` writes five PNG files to `output/graphs/`: execution time,
CPU, memory, UDF cost per million rows, and CPU/memory over time. The numbers
are read from `output/*_metrics.json`; to type a number by hand, replace the
matching `None` in the block at the top of `make_graphs.py`.

## Options of the pipeline scripts

| Option | Default | Meaning |
|---|---|---|
| `--files N` | all | use only the first N monthly files; use the same N for both scripts |
| `--batch-files K` | 0 | 0 = all files in one lazy pipeline; K = K monthly files per pass (same K for both scripts) |
| `--partitions P` | 8 | shuffle partitions; use the same P for both scripts |
| `--udf-rows R` | 2000000 | rows used in the UDF benchmark |
| `--skip-udf-bench` | off | run only the pipeline |

## How each framework executes the same steps

| Step | Spark | Ray Data |
|---|---|---|
| Ingestion | `spark.read.parquet` per file, cast to the fixed types, unioned | `ray.data.read_parquet`, cast to the fixed types |
| Duplicates | `dropDuplicates` on the ten columns (a shuffle) | `groupby(...).map_groups(...)`: rows are shuffled into buckets, each bucket is de-duplicated |
| Heavy join | sort-merge join; broadcasting is switched off (`spark.sql.autoBroadcastJoinThreshold=-1`), so both tables are shuffled by the key | `Dataset.join`: hash-shuffle join, both tables are split by the hash of the key |
| UDF | Python UDF: the JVM sends each row's values to a Python process | the Python function runs directly in the worker process |
| Export | `write.parquet`, the action that runs the plan | `write_parquet`, the call that runs the plan |

Ray settings for the small cluster (in `ray_clean.py`): one shuffle aggregator
per worker node, aggregators reserve 0 CPUs and 256 MiB, and Ray Data is
restricted to the two labelled worker nodes. Without them Ray Data's defaults
starve or stall the pipeline on 4 CPUs.

Both clusters run on one machine: the workers are separate processes, not
separate hosts.