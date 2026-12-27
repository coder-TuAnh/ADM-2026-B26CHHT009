"""LAB 2 (E1): Thí nghiệm micro-batch so sánh 4x30 vs 6x20 (cùng 120 sự kiện và tốc độ phát)."""
import argparse
import csv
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
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, StringType

from common import ROOT, spark_session

N_EVENTS = 120
EVENT_RATE_PER_SEC = 20.0  # 120 sự kiện phát trong 6.0 giây ở cả hai kịch bản
N_REPEATS = 3

SCENARIOS = {
    '4x30': {'n_files': 4, 'events_per_file': 30, 'emit_interval_sec': 30 / EVENT_RATE_PER_SEC},
    '6x20': {'n_files': 6, 'events_per_file': 20, 'emit_interval_sec': 20 / EVENT_RATE_PER_SEC},
}


def load_events(limit: int = N_EVENTS) -> list[dict]:
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    if not source.exists():
        raise SystemExit('Chưa có data/raw/hour.csv. Chạy scripts/generate_data.py trước.')
    events = []
    with source.open(newline='', encoding='utf-8') as fp:
        for row in csv.DictReader(fp):
            events.append({
                'event_id': int(row['instant']),
                'event_time': f"{row['dteday']} {int(row['hr']):02d}:00:00",
                'hr': int(row['hr']),
                'temp': float(row['temp']),
                'hum': float(row['hum']),
                'cnt': int(row['cnt']),
                'source': 'local_file_replay_e1',
            })
            if len(events) == limit:
                break
    return events


def dir_parquet_stats(path: Path) -> dict:
    parquet_bytes = 0
    parquet_files = 0
    for f in path.rglob('*.parquet'):
        parquet_bytes += f.stat().st_size
        parquet_files += 1
    return {'parquet_files': parquet_files, 'parquet_bytes': parquet_bytes}


def run_once(scenario_name: str, run_idx: int) -> dict:
    cfg = SCENARIOS[scenario_name]
    n_files = cfg['n_files']
    epf = cfg['events_per_file']
    interval = cfg['emit_interval_sec']

    base_stream = ROOT / 'stream' / f'e1_{scenario_name}'
    inbox = base_stream / 'inbox'
    checkpoint = base_stream / 'checkpoint'
    outbox = ROOT / 'lake' / f'e1_{scenario_name}_bronze'

    for p in (inbox, checkpoint, outbox):
        if p.exists():
            shutil.rmtree(p)
        p.mkdir(parents=True, exist_ok=True)

    schema = StructType([
        StructField('event_id', LongType()), StructField('event_time', StringType()),
        StructField('hr', IntegerType()), StructField('temp', DoubleType()),
        StructField('hum', DoubleType()), StructField('cnt', IntegerType()),
        StructField('source', StringType()),
    ])
    events = load_events(N_EVENTS)

    spark = spark_session(f'ADM-Lab2-E1-{scenario_name}-r{run_idx}')
    query = None
    try:
        # Warm-up Spark JVM/Catalyst trước khi bắt đầu đo streaming
        spark.range(0, 100).count()

        stream_df = (
            spark.readStream.schema(schema)
            .option('maxFilesPerTrigger', 1)
            .json(str(inbox))
            .withColumn('event_ts', F.to_timestamp('event_time', 'yyyy-MM-dd HH:mm:ss'))
        )
        query = (
            stream_df.writeStream.format('parquet')
            .option('path', str(outbox))
            .option('checkpointLocation', str(checkpoint))
            .trigger(processingTime='1 second')
            .start()
        )
        # Đợi trigger rỗng đầu tiên hoàn tất để stream ở trạng thái sẵn sàng đồng đều
        time.sleep(0.6)

        t_start = time.perf_counter()
        for batch_id in range(n_files):
            time.sleep(interval)  # tích lũy đủ epf sự kiện theo tốc độ 20 ev/s
            target = inbox / f'e1_{scenario_name}_{batch_id:02d}.json'
            pending = base_stream / f'pending_{batch_id:02d}.tmp'
            with pending.open('w', encoding='utf-8') as fp:
                for e in events[batch_id * epf:(batch_id + 1) * epf]:
                    fp.write(json.dumps(e, ensure_ascii=False) + '\n')
            pending.replace(target)
        t_emit_done = time.perf_counter()

        query.processAllAvailable()
        t_all_done = time.perf_counter()

        rows = spark.read.parquet(str(outbox)).count()
        assert rows == N_EVENTS, f'{scenario_name}: expected {N_EVENTS}, got {rows}'

        batches = []
        for prog in query.recentProgress:
            n_in = int(prog.get('numInputRows', 0))
            if n_in > 0:
                dur = prog.get('durationMs', {})
                batches.append({
                    'batchId': int(prog['batchId']),
                    'numInputRows': n_in,
                    'triggerExecutionMs': int(dur.get('triggerExecution', 0)),
                    'addBatchMs': int(dur.get('addBatch', 0)),
                    'walCommitMs': int(dur.get('walCommit', 0)),
                    'getBatchMs': int(dur.get('getBatch', 0)),
                })

        storage = dir_parquet_stats(outbox)
        emit_sec = round(t_emit_done - t_start, 4)
        total_sec = round(t_all_done - t_start, 4)
        drain_sec = round(t_all_done - t_emit_done, 4)
        sum_batch_ms = sum(b['triggerExecutionMs'] for b in batches)

        return {
            'scenario': scenario_name,
            'run_idx': run_idx,
            'n_files': n_files,
            'events_per_file': epf,
            'emit_interval_sec': interval,
            'received_events': rows,
            'emit_duration_sec': emit_sec,
            'post_emit_drain_sec': drain_sec,
            'end_to_end_sec': total_sec,
            'non_empty_batches': len(batches),
            'sum_trigger_exec_ms': sum_batch_ms,
            'mean_trigger_exec_ms': round(sum_batch_ms / len(batches), 2) if batches else 0.0,
            'output_parquet_files': storage['parquet_files'],
            'output_parquet_bytes': storage['parquet_bytes'],
            'batches': batches,
        }
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def plot_e1(summary: dict, out_png: Path) -> None:
    out_png.parent.mkdir(parents=True, exist_ok=True)
    s_4 = summary['scenarios']['4x30']
    s_6 = summary['scenarios']['6x20']

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), dpi=160)

    # Panel (a): Số event theo từng micro-batch của lượt chạy đại diện (median run)
    b4 = s_4['representative_run']['batches']
    b6 = s_6['representative_run']['batches']
    idx4 = [f"B{i+1}" for i in range(len(b4))]
    idx6 = [f"B{i+1}" for i in range(len(b6))]

    x_labels = [f"4×30\n({len(b4)} batch)", f"6×20\n({len(b6)} batch)"]
    # Plot stacked/grouped bars per batch index (up to max len)
    max_b = max(len(b4), len(b6))
    x = list(range(max_b))
    w = 0.36
    vals4 = [b4[i]['numInputRows'] if i < len(b4) else 0 for i in x]
    vals6 = [b6[i]['numInputRows'] if i < len(b6) else 0 for i in x]
    bars1 = ax1.bar([i - w / 2 for i in x], vals4, width=w, label='Kịch bản 4×30 (30 ev/file)',
                    color='#4C78A8', edgecolor='#222222', linewidth=0.7)
    bars2 = ax1.bar([i + w / 2 for i in x], vals6, width=w, label='Kịch bản 6×20 (20 ev/file)',
                    color='#F58518', edgecolor='#222222', linewidth=0.7)
    for b, v in zip(bars1, vals4):
        if v > 0:
            ax1.text(b.get_x() + b.get_width() / 2, v + 0.8, str(v), ha='center', va='bottom', fontsize=8.5)
    for b, v in zip(bars2, vals6):
        if v > 0:
            ax1.text(b.get_x() + b.get_width() / 2, v + 0.8, str(v), ha='center', va='bottom', fontsize=8.5)

    ax1.set_xticks(x)
    ax1.set_xticklabels([f'Batch {i+1}' for i in x])
    ax1.set_ylabel('Số sự kiện mỗi micro-batch (events)')
    ax1.set_title('(a) Số event theo từng micro-batch (lượt đại diện)', fontsize=10.5, fontweight='bold')
    ax1.set_ylim(0, max(max(vals4), max(vals6)) * 1.25)
    ax1.grid(axis='y', linestyle='--', alpha=0.4)
    ax1.legend(loc='upper right', fontsize=8.5)

    # Panel (b): Thời gian tổng end-to-end & tổng thời gian triggerExecution của Spark
    metrics = ['Thời gian phát\n(Emit, s)', 'End-to-End\n(Median, s)', 'Tổng Spark\nBatch Exec (s)']
    v_4 = [
        s_4['median_emit_sec'],
        s_4['median_end_to_end_sec'],
        round(s_4['median_sum_trigger_exec_ms'] / 1000.0, 3),
    ]
    v_6 = [
        s_6['median_emit_sec'],
        s_6['median_end_to_end_sec'],
        round(s_6['median_sum_trigger_exec_ms'] / 1000.0, 3),
    ]
    xm = [0, 1, 2]
    b_m4 = ax2.bar([i - w / 2 for i in xm], v_4, width=w, label='4×30', color='#4C78A8', edgecolor='#222222', linewidth=0.7)
    b_m6 = ax2.bar([i + w / 2 for i in xm], v_6, width=w, label='6×20', color='#F58518', edgecolor='#222222', linewidth=0.7)
    for b, v in zip(b_m4, v_4):
        ax2.text(b.get_x() + b.get_width() / 2, v + 0.15, f"{v:.3f}s", ha='center', va='bottom', fontsize=8.5, fontweight='bold')
    for b, v in zip(b_m6, v_6):
        ax2.text(b.get_x() + b.get_width() / 2, v + 0.15, f"{v:.3f}s", ha='center', va='bottom', fontsize=8.5, fontweight='bold')

    ax2.set_xticks(xm)
    ax2.set_xticklabels(metrics)
    ax2.set_ylabel('Thời gian (giây)')
    ax2.set_title('(b) So sánh độ trễ và chi phí micro-batch (median 3 lần)', fontsize=10.5, fontweight='bold')
    ax2.set_ylim(0, max(max(v_4), max(v_6)) * 1.22)
    ax2.grid(axis='y', linestyle='--', alpha=0.4)
    ax2.legend(loc='upper right', fontsize=8.5)

    fig.suptitle('E1: So sánh Micro-batch 4×30 vs 6×20 (120 sự kiện, tốc độ nguồn 20 events/s, trigger=1s)',
                 fontsize=11.5, fontweight='bold', y=1.01)
    fig.tight_layout()
    fig.savefig(out_png, bbox_inches='tight')
    plt.close(fig)


def main():
    scenarios_summary = {}
    for name in ('4x30', '6x20'):
        runs = []
        for r in range(1, N_REPEATS + 1):
            raw = subprocess.check_output(
                [sys.executable, __file__, '--worker', name, '--run-idx', str(r)],
                text=True,
            )
            last_json = raw.strip().splitlines()[-1]
            runs.append(json.loads(last_json))

        # Chọn lượt chạy median theo end_to_end_sec làm lượt đại diện
        sorted_by_e2e = sorted(runs, key=lambda x: x['end_to_end_sec'])
        rep_run = sorted_by_e2e[len(sorted_by_e2e) // 2]

        scenarios_summary[name] = {
            'n_files': SCENARIOS[name]['n_files'],
            'events_per_file': SCENARIOS[name]['events_per_file'],
            'emit_interval_sec': SCENARIOS[name]['emit_interval_sec'],
            'repeats': N_REPEATS,
            'median_emit_sec': round(statistics.median(r['emit_duration_sec'] for r in runs), 4),
            'median_drain_sec': round(statistics.median(r['post_emit_drain_sec'] for r in runs), 4),
            'median_end_to_end_sec': round(statistics.median(r['end_to_end_sec'] for r in runs), 4),
            'median_sum_trigger_exec_ms': round(statistics.median(r['sum_trigger_exec_ms'] for r in runs), 2),
            'median_mean_trigger_exec_ms': round(statistics.median(r['mean_trigger_exec_ms'] for r in runs), 2),
            'output_parquet_files': rep_run['output_parquet_files'],
            'output_parquet_bytes': rep_run['output_parquet_bytes'],
            'representative_run': rep_run,
            'all_runs': [
                {
                    'run_idx': r['run_idx'],
                    'emit_duration_sec': r['emit_duration_sec'],
                    'post_emit_drain_sec': r['post_emit_drain_sec'],
                    'end_to_end_sec': r['end_to_end_sec'],
                    'non_empty_batches': r['non_empty_batches'],
                    'sum_trigger_exec_ms': r['sum_trigger_exec_ms'],
                }
                for r in runs
            ],
        }

    summary = {
        'experiment': 'E1 — Micro-batch 4x30 vs 6x20',
        'equivalence_conditions': {
            'total_events': N_EVENTS,
            'event_rate_per_sec': EVENT_RATE_PER_SEC,
            'expected_emit_window_sec': N_EVENTS / EVENT_RATE_PER_SEC,
            'trigger': 'processingTime=1 second',
            'maxFilesPerTrigger': 1,
            'repeats': N_REPEATS,
        },
        'scenarios': scenarios_summary,
    }

    for out_dir in (ROOT / 'reports', ROOT / 'reports' / 'lab2'):
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / 'lab2_e1_microbatch.json').write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding='utf-8')

    chart_path = ROOT / 'reports' / 'lab2' / 'figures' / 'lab2_e1_microbatch.png'
    plot_e1(summary, chart_path)

    print(json.dumps({
        k: {
            'median_emit_sec': v['median_emit_sec'],
            'median_end_to_end_sec': v['median_end_to_end_sec'],
            'median_drain_sec': v['median_drain_sec'],
            'median_sum_trigger_exec_ms': v['median_sum_trigger_exec_ms'],
            'non_empty_batches': v['representative_run']['non_empty_batches'],
            'events_per_batch': [b['numInputRows'] for b in v['representative_run']['batches']],
        }
        for k, v in scenarios_summary.items()
    }, indent=2, ensure_ascii=False))
    print(f'Saved chart: {chart_path}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--worker', type=str, default=None)
    parser.add_argument('--run-idx', type=int, default=1)
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(run_once(args.worker, args.run_idx)))
    else:
        main()
