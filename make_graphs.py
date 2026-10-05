import json
import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

SPARK = {
    "total_seconds": None,
    "peak_cpu_percent": None,
    "mean_cpu_percent": None,
    "ram_before_gib": None,
    "peak_ram_gib": None,
    "udf_rows": None,
    "udf_seconds": {
        "baseline_no_udf": None,
        "native_spark_expression": None,
        "python_udf": None,
        "pandas_udf": None,
    },
}
RAY = {
    "total_seconds": None,
    "peak_cpu_percent": None,
    "mean_cpu_percent": None,
    "ram_before_gib": None,
    "peak_ram_gib": None,
    "udf_rows": None,
    "udf_seconds": {
        "baseline_no_udf": None,
        "python_rowwise": None,
        "numpy_vectorized": None,
    },
}

REPO_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT = os.path.join(REPO_DIR, "output")
GRAPH_DIR = os.path.join(OUTPUT, "graphs")
COLORS = {"Spark": "#E25A1C", "Ray": "#028CF0"}


def fill_blanks(manual, framework):
    path = os.path.join(OUTPUT, f"{framework}_metrics.json")
    measured = {}
    if os.path.exists(path):
        with open(path) as fh:
            measured = json.load(fh)
    bench = measured.get("udf_benchmark", {})
    bench_seconds = bench.get("seconds_median_of_3", {})

    filled = {}
    for key, value in manual.items():
        if key == "udf_seconds":
            filled[key] = {name: (typed if typed is not None else bench_seconds.get(name))
                           for name, typed in value.items()}
        elif key == "udf_rows":
            filled[key] = value if value is not None else bench.get("rows")
        else:
            filled[key] = value if value is not None else measured.get(key)
    return filled


def require(data, keys, graph):
    missing = [f"{fw}.{key}" for fw, values in data.items() for key in keys if values.get(key) is None]
    if missing:
        print(f"  skipped {graph}: no value for {', '.join(missing)}")
    return not missing


def finish(fig, ax_list, name):
    for ax in ax_list:
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    path = os.path.join(GRAPH_DIR, name)
    fig.savefig(path, dpi=200)
    plt.close(fig)
    print(f"  wrote {os.path.relpath(path, REPO_DIR)}")


def labelled_bars(ax, positions, values, colors, fmt="{:.1f}"):
    bars = ax.bar(positions, values, color=colors, width=0.6)
    for bar, value in zip(bars, values):
        ax.text(bar.get_x() + bar.get_width() / 2, value, fmt.format(value),
                ha="center", va="bottom", fontweight="bold")


def graph_execution_time(data):
    if not require(data, ["total_seconds"], "1_execution_time.png"):
        return
    fig, ax = plt.subplots(figsize=(5, 4))
    names = list(data)
    labelled_bars(ax, range(len(names)), [data[n]["total_seconds"] for n in names],
                  [COLORS[n] for n in names])
    ax.set_xticks(range(len(names)), names)
    ax.set_ylabel("seconds")
    ax.set_title("Total execution time\n(wall-clock, ingestion to export)")
    finish(fig, [ax], "1_execution_time.png")


def graph_cpu(data):
    if not require(data, ["peak_cpu_percent", "mean_cpu_percent"], "2_cpu_usage.png"):
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    names = list(data)
    for i, name in enumerate(names):
        positions = [group + (i - 0.5) * 0.35 for group in range(2)]
        values = [data[name]["peak_cpu_percent"], data[name]["mean_cpu_percent"]]
        bars = ax.bar(positions, values, width=0.33, color=COLORS[name], label=name)
        for bar, value in zip(bars, values):
            ax.text(bar.get_x() + bar.get_width() / 2, value, f"{value:.1f}",
                    ha="center", va="bottom", fontweight="bold")
    ax.set_xticks(range(2), ["peak CPU", "mean CPU"])
    ax.set_ylabel("% of all CPU cores")
    ax.set_ylim(0, 115)
    ax.set_title("CPU utilisation (from the top command)")
    ax.legend()
    finish(fig, [ax], "2_cpu_usage.png")


def graph_memory(data):
    if not require(data, ["peak_ram_gib", "ram_before_gib"], "3_memory_usage.png"):
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    names = list(data)
    for i, name in enumerate(names):
        peak = data[name]["peak_ram_gib"]
        increase = peak - data[name]["ram_before_gib"]
        positions = [group + (i - 0.5) * 0.35 for group in range(2)]
        bars = ax.bar(positions, [peak, increase], width=0.33, color=COLORS[name], label=name)
        for bar, value in zip(bars, [peak, increase]):
            ax.text(bar.get_x() + bar.get_width() / 2, value, f"{value:.2f}",
                    ha="center", va="bottom", fontweight="bold")
    ax.set_xticks(range(2), ["peak memory used", "increase over\nbefore the run"])
    ax.set_ylabel("GiB")
    ax.set_title("Memory utilisation (from the top command)")
    ax.legend()
    finish(fig, [ax], "3_memory_usage.png")


def graph_udf(data):
    rows = []
    for name, values in data.items():
        seconds = values["udf_seconds"]
        baseline, n_rows = seconds.get("baseline_no_udf"), values.get("udf_rows")
        if baseline is None or not n_rows:
            print(f"  4_udf_overhead.png: no UDF benchmark numbers for {name}")
            continue
        for variant, sec in seconds.items():
            if variant != "baseline_no_udf" and sec is not None:
                cost = max(sec - baseline, 0.0) * 1e6 / n_rows
                rows.append((f"{name}: {variant}", cost, COLORS[name]))
    if not rows:
        print("  skipped 4_udf_overhead.png")
        return
    fig, ax = plt.subplots(figsize=(8, 0.6 * len(rows) + 1.6))
    positions = list(range(len(rows)))[::-1]
    ax.barh(positions, [r[1] for r in rows], color=[r[2] for r in rows])
    for position, row in zip(positions, rows):
        ax.text(row[1], position, f" {row[1]:.3f}", va="center")
    ax.set_yticks(positions, [r[0] for r in rows])
    ax.set_xlabel("seconds per million rows, above the no-UDF baseline")
    ax.set_title("Cost of the custom Python transformation (avg_speed_mph)")
    finish(fig, [ax], "4_udf_overhead.png")


def read_top_log(path):
    cpu, memory, total = [], [], None
    with open(path) as fh:
        for line in fh:
            if line.startswith("%Cpu"):
                cpu.append(100.0 - float(re.search(r"([\d.]+)\s+id", line).group(1)))
            elif line.startswith("MiB Mem"):
                total = float(re.search(r"([\d.]+)\s+total", line).group(1))
            elif line.startswith("MiB Swap") and total is not None:
                available = float(re.search(r"([\d.]+)\s+avail Mem", line).group(1))
                memory.append((total - available) / 1024)
    return cpu[1:], memory[1:]


def graph_timeline():
    logs = {"Spark": os.path.join(OUTPUT, "spark_top.log"), "Ray": os.path.join(OUTPUT, "ray_top.log")}
    logs = {name: path for name, path in logs.items() if os.path.exists(path)}
    if not logs:
        print("  skipped 5_resource_timeline.png: no output/*_top.log files")
        return
    fig, (ax_cpu, ax_mem) = plt.subplots(2, 1, figsize=(8, 6), sharex=True)
    for name, path in logs.items():
        cpu, memory = read_top_log(path)
        ax_cpu.plot(range(len(cpu)), cpu, color=COLORS[name], label=name)
        ax_mem.plot(range(len(memory)), memory, color=COLORS[name], label=name)
    ax_cpu.set_ylabel("CPU (% of all cores)")
    ax_cpu.set_title("Resource usage during the pipeline runs (top, one sample per second)")
    ax_mem.set_ylabel("memory used (GiB)")
    ax_mem.set_xlabel("seconds since ingestion started")
    for ax in (ax_cpu, ax_mem):
        ax.legend()
        ax.grid(alpha=0.3)
    finish(fig, [ax_cpu, ax_mem], "5_resource_timeline.png")


def main():
    os.makedirs(GRAPH_DIR, exist_ok=True)
    data = {"Spark": fill_blanks(SPARK, "spark"), "Ray": fill_blanks(RAY, "ray")}

    print("Numbers used:")
    for name, values in data.items():
        print(f"  {name}: " + ", ".join(f"{k}={v}" for k, v in values.items() if k != "udf_seconds"))
        print(f"  {name} UDF seconds: {values['udf_seconds']}")
    print("Graphs:")
    graph_execution_time(data)
    graph_cpu(data)
    graph_memory(data)
    graph_udf(data)
    graph_timeline()


if __name__ == "__main__":
    main()