#!/usr/bin/env bash
cd "$(dirname "$0")"                 
mkdir -p logs output

# ---- cluster size (sized for a 14 GB virtual machine) ----------------------------
WORKER_CORES=${WORKER_CORES:-2}                    # CPU cores per worker; 2 workers = 4 cores
SPARK_WORKER_MEMORY=${SPARK_WORKER_MEMORY:-2g}     # Spark: memory per worker / executor
RAY_STORE_BYTES=${RAY_STORE_BYTES:-2147483648}     # Ray: object store per worker node (2 GiB)

PYTHON=${PYTHON:-python}             # "python" of the active virtual environment
command -v "$PYTHON" >/dev/null || PYTHON=python3

spark_running() { pgrep -f org.apache.spark.deploy.master.Master >/dev/null; }
ray_running()   { pgrep -x raylet >/dev/null; }

# Number of workers registered with the Spark master (its web UI also answers in JSON).
spark_alive_workers() {
  "$PYTHON" -c "import json, urllib.request; print(json.load(urllib.request.urlopen('http://127.0.0.1:8080/json/', timeout=2))['aliveworkers'])" 2>/dev/null
}

action=${1:-help}
shift || true                        # the remaining words go to the Python script

case "$action" in

  # ---------------------------------------------------------------- Spark cluster
  start-spark)
    if ray_running; then echo "The Ray cluster is running. Stop it first: ./run.sh stop-ray"; exit 1; fi
    if spark_running; then echo "The Spark cluster is already running."; exit 0; fi
    # The folder where pip installed Spark; it contains bin/spark-class.
    export SPARK_HOME=$("$PYTHON" -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
    export SPARK_LOCAL_IP=127.0.0.1

    # Master = the coordinator. Its web UI is on port 8080.
    nohup "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
      --host 127.0.0.1 --port 7077 --webui-port 8080 > logs/spark-master.log 2>&1 &
    for _ in $(seq 1 60); do [ -n "$(spark_alive_workers)" ] && break; sleep 1; done

    # Two workers. Each offers WORKER_CORES cores and SPARK_WORKER_MEMORY of RAM.
    for i in 1 2; do
      nohup "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker \
        --host 127.0.0.1 --cores "$WORKER_CORES" --memory "$SPARK_WORKER_MEMORY" --webui-port 808$i \
        --work-dir logs/spark-work-$i spark://127.0.0.1:7077 > logs/spark-worker-$i.log 2>&1 &
    done
    for _ in $(seq 1 60); do [ "$(spark_alive_workers)" = "2" ] && break; sleep 1; done

    echo "Spark master: spark://127.0.0.1:7077   alive workers: $(spark_alive_workers)"
    echo "Spark Master UI (screenshot): http://127.0.0.1:8080"
    ;;

  stop-spark)
    pkill -f org.apache.spark.deploy && echo "Spark cluster stopped." || echo "Spark cluster was not running."
    ;;

  spark)
    if ray_running; then echo "The Ray cluster is running. Stop it first: ./run.sh stop-ray"; exit 1; fi
    echo "=== Spark cluster (from the master at http://127.0.0.1:8080) ==="
    "$PYTHON" - <<'PY' || { echo "Spark cluster is not running with 2 workers. Start it: ./run.sh start-spark"; exit 1; }
import json, sys, urllib.request
state = json.load(urllib.request.urlopen("http://127.0.0.1:8080/json/", timeout=5))
print(f"master: {state['url']}   status: {state['status']}   alive workers: {state['aliveworkers']}")
for w in state["workers"]:
    print(f"  worker {w['id']}  state={w['state']}  cores={w['cores']}  memory={w['memory']} MB")
sys.exit(0 if state["aliveworkers"] == 2 else 1)
PY
    echo
    # -u = print immediately; tee = show in the terminal AND save a copy.
    "$PYTHON" -u spark_clean.py --executor-cores "$WORKER_CORES" --executor-memory "$SPARK_WORKER_MEMORY" "$@" 2>&1 \
      | tee logs/spark_run.txt
    ;;

  # ------------------------------------------------------------------ Ray cluster
  start-ray)
    if spark_running; then echo "The Spark cluster is running. Stop it first: ./run.sh stop-spark"; exit 1; fi
    if ray_running; then echo "The Ray cluster is already running."; exit 0; fi
    # Ray protects the cluster with a secret token stored in ~/.ray/auth_token.
    export RAY_AUTH_MODE=token
    ray get-auth-token --generate >/dev/null 2>&1

    # Head node = the coordinator (0 CPUs: it does no data work). Dashboard on port 8265.
    ray start --head --node-ip-address=127.0.0.1 --port=6379 --num-cpus=0 \
      --object-store-memory=268435456 --dashboard-host=127.0.0.1 --dashboard-port=8265 \
      --disable-usage-stats > logs/ray-head.log 2>&1

    # Two worker nodes that join the head.
    for i in 1 2; do
      ray start --address=127.0.0.1:6379 --num-cpus="$WORKER_CORES" \
        --object-store-memory="$RAY_STORE_BYTES" --disable-usage-stats > logs/ray-worker-$i.log 2>&1
    done
    sleep 3
    ray status
    echo "Ray Dashboard (screenshot the Cluster tab): http://127.0.0.1:8265"
    echo "The dashboard asks for a token once; print it with:  ray get-auth-token"
    ;;

  stop-ray)
    ray stop
    ;;

  ray)
    if spark_running; then echo "The Spark cluster is running. Stop it first: ./run.sh stop-spark"; exit 1; fi
    export RAY_AUTH_MODE=token
    echo "=== Ray cluster (ray status) ==="
    ray status || { echo "Ray cluster is not running. Start it: ./run.sh start-ray"; exit 1; }
    echo
    "$PYTHON" -u ray_clean.py "$@" 2>&1 | tee logs/ray_run.txt
    ;;

  # --------------------------------------------------------------------- results
  compare)
    echo "=== Pipeline parity ==="
    "$PYTHON" compare_outputs.py
    echo
    echo "=== Spark vs Ray ==="
    "$PYTHON" - <<'PY'
import json
s = json.load(open("output/spark_metrics.json"))
r = json.load(open("output/ray_metrics.json"))
print(f"{'metric':<44s}{'Spark':>16s}{'Ray':>16s}")
print("-" * 76)
for label, key in [
    ("files processed", "files"),
    ("input rows", "rows_in"), ("output rows", "rows_out"),
    ("TOTAL TIME ingestion -> export (s)", "total_seconds"),
    ("peak CPU (%)  [top]", "peak_cpu_percent"), ("mean CPU (%)  [top]", "mean_cpu_percent"),
    ("memory before run (GiB)  [top]", "ram_before_gib"),
    ("PEAK MEMORY used (GiB)  [top]", "peak_ram_gib"),
    ("peak memory increase (GiB)  [top]", "peak_ram_increase_gib"),
]:
    a, b = s[key], r[key]
    fmt = "{:>16,}" if isinstance(a, int) else "{:>16.2f}"
    print(f"{label:<44s}" + fmt.format(a) + fmt.format(b))
sb, rb = s.get("udf_benchmark"), r.get("udf_benchmark")
if sb and rb:
    def cost(bench, name):          # seconds per 1,000,000 rows above the no-UDF baseline
        sec = bench["seconds_median_of_3"]
        return (sec[name] - sec["baseline_no_udf"]) * 1e6 / bench["rows"]
    print("-" * 76)
    print("UDF cost per 1M rows (s) = variant time - baseline time")
    print(f"{'  row-by-row Python function':<44s}{cost(sb, 'python_udf'):>16.3f}{cost(rb, 'python_rowwise'):>16.3f}")
    print(f"{'  vectorised (pandas UDF | NumPy)':<44s}{cost(sb, 'pandas_udf'):>16.3f}{cost(rb, 'numpy_vectorized'):>16.3f}")
    print(f"{'  native Spark expression (no Python)':<44s}{cost(sb, 'native_spark_expression'):>16.3f}{'-':>16s}")
else:
    print("(UDF benchmark numbers missing for at least one framework)")
print("-" * 76)
fast, slow = ("Spark", "Ray") if s["total_seconds"] < r["total_seconds"] else ("Ray", "Spark")
ratio = max(s["total_seconds"], r["total_seconds"]) / min(s["total_seconds"], r["total_seconds"])
print(f"Faster end to end: {fast} ({ratio:.2f}x faster than {slow})")
PY
    ;;

  graphs)
    "$PYTHON" make_graphs.py
    ;;

  top)
    # The same top command the Python scripts use; only its summary lines are shown.
    top -b -d 1 -E m -w 160 | grep --line-buffered -E "^(top -|%Cpu|MiB Mem|MiB Swap)"
    ;;

  *)
    sed -n '2,18p' "$0"              # print the usage text at the top of this file
    ;;
esac
