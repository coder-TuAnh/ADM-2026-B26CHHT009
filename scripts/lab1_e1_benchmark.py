"""LAB 1 (E1): So sánh hiệu năng song song local[1] và local[2] trên cùng workload."""
import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from common import ROOT

N_ROWS = 2_000_000
N_PARTITIONS = 4
N_RUNS = 5


def get_system_specs() -> dict:
    ram_bytes = None
    try:
        out = subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip()
        ram_bytes = int(out)
    except Exception:
        pass
    return {
        "cpu_logical_cores": os.cpu_count(),
        "ram_gb": round(ram_bytes / (1024 ** 3), 2) if ram_bytes else None,
    }


def run_worker(master: str) -> dict:
    from pyspark.sql import SparkSession, functions as F

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.appName(f"ADM-Lab1-E1-{master}")
        .master(master)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        def workload():
            df = spark.range(0, N_ROWS, numPartitions=N_PARTITIONS)
            n_parts = df.rdd.getNumPartitions()
            agg_df = (
                df.withColumn("g", F.col("id") % 100)
                .withColumn(
                    "val",
                    (F.col("id") % 97) * 0.125 + F.sin(F.col("id").cast("double")),
                )
                .groupBy("g")
                .agg(
                    F.count("*").alias("n"),
                    F.avg("val").alias("mean_v"),
                    F.stddev("val").alias("std_v"),
                )
                .orderBy("g")
            )
            rows = agg_df.collect()
            return n_parts, len(rows)

        # Warm-up (loại bỏ chi phí khởi tạo JIT/Spark plan lần đầu)
        n_parts, n_groups = workload()
        assert n_groups == 100

        times = []
        for _ in range(N_RUNS):
            t0 = time.perf_counter()
            _, n_groups = workload()
            elapsed = time.perf_counter() - t0
            assert n_groups == 100
            times.append(round(elapsed, 4))

        return {
            "master": master,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "num_partitions": n_parts,
            "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
            "runs_sec": times,
            "median_sec": round(statistics.median(times), 4),
            "mean_sec": round(statistics.mean(times), 4),
            "min_sec": min(times),
            "max_sec": max(times),
        }
    finally:
        spark.stop()


def plot_comparison(res_1: dict, res_2: dict, out_png: Path) -> None:
    out_png.parent.mkdir(parents=True, exist_ok=True)
    labels = ["local[1]\n(1 luồng)", "local[2]\n(2 luồng)"]
    medians = [res_1["median_sec"], res_2["median_sec"]]
    mins = [res_1["median_sec"] - res_1["min_sec"], res_2["median_sec"] - res_2["min_sec"]]
    maxs = [res_1["max_sec"] - res_1["median_sec"], res_2["max_sec"] - res_2["median_sec"]]

    fig, ax = plt.subplots(figsize=(7.2, 4.5), dpi=160)
    bars = ax.bar(
        labels,
        medians,
        yerr=[mins, maxs],
        capsize=6,
        width=0.45,
        color=["#4C78A8", "#54A24B"],
        edgecolor="#222222",
        linewidth=0.8,
    )
    top_vals = [res_1["max_sec"], res_2["max_sec"]]
    for bar, med, top_v in zip(bars, medians, top_vals):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            top_v + max(top_vals) * 0.03,
            f"{med:.3f} s",
            ha="center",
            va="bottom",
            fontsize=10,
            fontweight="bold",
        )

    speedup = res_1["median_sec"] / res_2["median_sec"]
    ax.set_ylabel("Thời gian thực thi median (giây)")
    ax.set_title(
        f"E1: So sánh local[1] vs local[2] ({N_ROWS:,} dòng, {N_PARTITIONS} partitions, {N_RUNS} lần)\n"
        f"Tỉ lệ tăng tốc (Speedup) = {speedup:.2f}x",
        fontsize=11,
        pad=10,
    )
    ax.set_ylim(0, max(top_vals) * 1.25)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(out_png)
    plt.close(fig)


def main():
    specs = get_system_specs()
    results = []
    for master in ("local[1]", "local[2]"):
        raw = subprocess.check_output(
            [sys.executable, __file__, "--worker", master],
            text=True,
        )
        # Worker in ra JSON ở dòng cuối
        last_json = raw.strip().splitlines()[-1]
        results.append(json.loads(last_json))

    res_1, res_2 = results[0], results[1]
    speedup = round(res_1["median_sec"] / res_2["median_sec"], 3)

    summary = {
        "workload": {
            "rows": N_ROWS,
            "num_partitions": N_PARTITIONS,
            "shuffle_partitions": 4,
            "runs_per_config": N_RUNS,
            "warmup_runs": 1,
        },
        "system": specs,
        "configs": results,
        "speedup_local2_over_local1": speedup,
    }

    out_json = ROOT / "reports" / "lab1" / "lab1_e1_benchmark.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    out_png = ROOT / "reports" / "lab1" / "figures" / "e1_local1_vs_local2.png"
    plot_comparison(res_1, res_2, out_png)

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f"Saved chart: {out_png}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", type=str, default=None)
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(run_worker(args.worker)))
    else:
        main()
