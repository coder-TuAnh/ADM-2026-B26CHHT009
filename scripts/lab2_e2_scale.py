"""LAB 2 (E2): Thí nghiệm quy mô 1x, 5x, 10x — đo dung lượng Parquet, số dòng và median thời gian (3 lần)."""
import argparse
import json
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common import ROOT, spark_session

SCALES = [1, 5, 10]
N_REPEATS = 3

AGG_SQL = """
SELECT yr, mnth, weathersit,
       COUNT(*) AS n,
       ROUND(AVG(cnt), 2) AS avg_cnt,
       MAX(cnt) AS max_cnt
FROM scale_tbl
GROUP BY yr, mnth, weathersit
ORDER BY yr, mnth, weathersit
"""


def dir_parquet_stats(path: Path) -> dict:
    parquet_bytes = 0
    parquet_files = 0
    for f in path.rglob('*.parquet'):
        parquet_bytes += f.stat().st_size
        parquet_files += 1
    return {
        'parquet_files': parquet_files,
        'parquet_bytes': parquet_bytes,
        'parquet_mb': round(parquet_bytes / (1024 * 1024), 4),
    }


def prepare_scaled_parquets() -> dict:
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    if not source.exists():
        raise SystemExit('Chưa có data/raw/hour.csv. Chạy scripts/generate_data.py trước.')

    spark = spark_session('ADM-Lab2-E2-Prepare')
    storage_info = {}
    try:
        df = spark.read.option('header', True).option('inferSchema', True).csv(str(source))
        df = df.withColumn(
            'event_ts',
            F.to_timestamp(
                F.concat(F.col('dteday').cast('string'), F.lit(' '),
                         F.lpad(F.col('hr').cast('string'), 2, '0'), F.lit(':00:00')),
                'yyyy-MM-dd HH:mm:ss',
            ),
        )
        base_rows = df.count()
        for k in SCALES:
            target = ROOT / 'lake' / f'e2_scale_{k}x'
            if target.exists():
                shutil.rmtree(target)
            scaled = (
                df.crossJoin(spark.range(0, k).toDF('replica'))
                .withColumn('synthetic_id', F.concat_ws('-', F.col('instant'), F.col('replica')))
            )
            (scaled.repartition(4).write.mode('overwrite').parquet(str(target)))
            stats = dir_parquet_stats(target)
            written_rows = spark.read.parquet(str(target)).count()
            assert written_rows == base_rows * k
            storage_info[k] = {
                'scale': k,
                'expected_rows': base_rows * k,
                'actual_rows': written_rows,
                'parquet_files': stats['parquet_files'],
                'parquet_bytes': stats['parquet_bytes'],
                'parquet_mb': stats['parquet_mb'],
                'bytes_per_row': round(stats['parquet_bytes'] / written_rows, 3),
            }
    finally:
        spark.stop()
    return storage_info


def run_benchmark_worker(scale: int) -> dict:
    target = ROOT / 'lake' / f'e2_scale_{scale}x'
    spark = spark_session(f'ADM-Lab2-E2-Bench-{scale}x')
    try:
        def run_agg() -> tuple[int, int]:
            sdf = spark.read.parquet(str(target))
            sdf.createOrReplaceTempView('scale_tbl')
            res_rows = spark.sql(AGG_SQL).collect()
            total_n = sum(int(r['n']) for r in res_rows)
            return len(res_rows), total_n

        # Warm-up 1 lần để loại trừ chi phí khởi tạo JIT/SparkSession
        n_groups, total_n = run_agg()

        times = []
        for _ in range(N_REPEATS):
            t0 = time.perf_counter()
            g, n = run_agg()
            elapsed = time.perf_counter() - t0
            assert g == n_groups and n == total_n
            times.append(round(elapsed, 4))

        return {
            'scale': scale,
            'rows_scanned': total_n,
            'output_groups': n_groups,
            'runs_sec': times,
            'median_sec': round(statistics.median(times), 4),
            'mean_sec': round(statistics.mean(times), 4),
            'min_sec': min(times),
            'max_sec': max(times),
        }
    finally:
        spark.stop()


def plot_e2(records: list[dict], out_png: Path) -> None:
    out_png.parent.mkdir(parents=True, exist_ok=True)
    labels = [f"{r['scale']}×\n({r['actual_rows']:,} dòng)" for r in records]
    mbs = [r['parquet_mb'] for r in records]
    meds = [r['median_sec'] for r in records]
    err_low = [r['median_sec'] - r['min_sec'] for r in records]
    err_high = [r['max_sec'] - r['median_sec'] for r in records]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), dpi=160)

    # Panel (a): Dung lượng Parquet (MB)
    bars1 = ax1.bar(labels, mbs, width=0.48, color=['#72B7B2', '#4C78A8', '#2F4B7C'],
                    edgecolor='#222222', linewidth=0.7)
    for b, r in zip(bars1, records):
        ax1.text(b.get_x() + b.get_width() / 2, r['parquet_mb'] + max(mbs) * 0.03,
                 f"{r['parquet_mb']:.3f} MB\n({r['bytes_per_row']:.1f} B/row)",
                 ha='center', va='bottom', fontsize=8.5, fontweight='bold')
    ax1.set_ylabel('Dung lượng Parquet (MB)')
    ax1.set_title('(a) Dung lượng lưu trữ Parquet (4 partitions, Snappy)', fontsize=10.5, fontweight='bold')
    ax1.set_ylim(0, max(mbs) * 1.28)
    ax1.grid(axis='y', linestyle='--', alpha=0.4)

    # Panel (b): Thời gian truy vấn median (3 lần lặp)
    bars2 = ax2.bar(labels, meds, yerr=[err_low, err_high], capsize=5, width=0.48,
                    color=['#54A24B', '#EECA3B', '#E45756'], edgecolor='#222222', linewidth=0.7)
    for b, r in zip(bars2, records):
        ax2.text(b.get_x() + b.get_width() / 2, r['max_sec'] + max(r['max_sec'] for r in records) * 0.04,
                 f"{r['median_sec']:.4f} s",
                 ha='center', va='bottom', fontsize=9, fontweight='bold')
    ax2.set_ylabel('Thời gian thực thi median (giây)')
    ax2.set_title(f'(b) Thời gian truy vấn tổng hợp (median {N_REPEATS} lần, warm-up 1 lần)',
                  fontsize=10.5, fontweight='bold')
    ax2.set_ylim(0, max(r['max_sec'] for r in records) * 1.28)
    ax2.grid(axis='y', linestyle='--', alpha=0.4)

    fig.suptitle('E2: Thí nghiệm quy mô 1×, 5×, 10× (dữ liệu nhân bản để kiểm thử kỹ thuật local[2])',
                 fontsize=11.5, fontweight='bold', y=1.01)
    fig.tight_layout()
    fig.savefig(out_png, bbox_inches='tight')
    plt.close(fig)


def main():
    storage_map = prepare_scaled_parquets()
    records = []
    for k in SCALES:
        raw = subprocess.check_output(
            [sys.executable, __file__, '--worker', str(k)],
            text=True,
        )
        last_json = raw.strip().splitlines()[-1]
        bench = json.loads(last_json)
        merged = {**storage_map[k], **bench}
        records.append(merged)

    base_mb = records[0]['parquet_mb']
    base_sec = records[0]['median_sec']
    for r in records:
        r['size_ratio_vs_1x'] = round(r['parquet_mb'] / base_mb, 2)
        r['time_ratio_vs_1x'] = round(r['median_sec'] / base_sec, 2)

    summary = {
        'experiment': 'E2 — Scale 1x, 5x, 10x Storage & Query Latency',
        'query_sql': AGG_SQL.strip(),
        'repeats_per_scale': N_REPEATS,
        'warmup_runs': 1,
        'warning': 'Dữ liệu 5x và 10x được nhân bản bằng crossJoin(range), không phải mẫu quan sát độc lập hoặc benchmark cluster phân tán.',
        'results': records,
    }

    for out_dir in (ROOT / 'reports', ROOT / 'reports' / 'lab2'):
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / 'lab2_e2_scale.json').write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding='utf-8')

    chart_path = ROOT / 'reports' / 'lab2' / 'figures' / 'lab2_e2_scale_storage_time.png'
    plot_e2(records, chart_path)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f'Saved chart: {chart_path}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--worker', type=int, default=None)
    args = parser.parse_args()
    if args.worker is not None:
        print(json.dumps(run_benchmark_worker(args.worker)))
    else:
        main()
