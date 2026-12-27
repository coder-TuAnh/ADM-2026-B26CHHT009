"""LAB 2: mô phỏng luồng file JSON vào Spark Structured Streaming local."""
import argparse
import csv
import json
import shutil
import time
from pathlib import Path
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, StringType
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs


def main():
    parser = argparse.ArgumentParser(description='ADM Lab 2 Spark Structured Streaming Demo')
    parser.add_argument('--max-files-per-trigger', type=int, default=1,
                        help='Tham số maxFilesPerTrigger (mặc định: 1)')
    parser.add_argument('--sleep-sec', type=float, default=2.5,
                        help='Thời gian chờ giữa các lần phát file JSON (mặc định: 2.5s)')
    parser.add_argument('--processing-time', type=str, default='2 seconds',
                        help='Chu kỳ trigger processingTime (mặc định: 2 seconds)')
    parser.add_argument('--out-json', type=str, default=str(ROOT / 'reports' / 'lab2_stream.json'),
                        help='Đường dẫn lưu tệp JSON kết quả')
    args = parser.parse_args()

    ensure_dirs()
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    if not source.exists():
        raise SystemExit('Chạy scripts/generate_data.py trước')

    inbox = ROOT / 'stream' / 'inbox'
    outbox = ROOT / 'lake' / 'stream_bronze'
    checkpoint = ROOT / 'stream' / 'checkpoint'
    for path in [inbox, outbox, checkpoint]:
        if path.exists():
            shutil.rmtree(path)  # demo tái lập: XÓA trạng thái streaming CŨ
        path.mkdir(parents=True, exist_ok=True)

    schema = StructType([
        StructField('event_id', LongType()), StructField('event_time', StringType()),
        StructField('hr', IntegerType()), StructField('temp', DoubleType()),
        StructField('hum', DoubleType()), StructField('cnt', IntegerType()),
        StructField('source', StringType())
    ])

    with source.open(newline='', encoding='utf-8') as fp:
        events = []
        for row in csv.DictReader(fp):
            events.append({
                'event_id': int(row['instant']),
                'event_time': f"{row['dteday']} {int(row['hr']):02d}:00:00",
                'hr': int(row['hr']),
                'temp': float(row['temp']),
                'hum': float(row['hum']),
                'cnt': int(row['cnt']),
                'source': 'local_file_replay'
            })
            if len(events) == 120:
                break

    spark = spark_session('ADM-Lab2-Stream')
    query = None
    try:
        stream = (spark.readStream.schema(schema)
                  .option('maxFilesPerTrigger', args.max_files_per_trigger)
                  .json(str(inbox))
                  .withColumn('event_ts', F.to_timestamp('event_time', 'yyyy-MM-dd HH:mm:ss')))
        query = (stream.writeStream.format('parquet')
                 .option('path', str(outbox))
                 .option('checkpointLocation', str(checkpoint))
                 .trigger(processingTime=args.processing_time).start())

        t_start = time.perf_counter()
        for batch_id in range(4):
            target = inbox / f'batch_{batch_id:02d}.json'
            pending = ROOT / 'stream' / f'pending_{batch_id:02d}.tmp'
            with pending.open('w', encoding='utf-8') as fp:
                for e in events[batch_id * 30:(batch_id + 1) * 30]:
                    fp.write(json.dumps(e, ensure_ascii=False) + '\n')
            pending.replace(target)  # hoàn thành file trước khi luồng nhìn thấy
            print(f'Đã phát batch {batch_id + 1}/4: {target.name}')
            if args.sleep_sec > 0:
                time.sleep(args.sleep_sec)

        query.processAllAvailable()
        elapsed_sec = round(time.perf_counter() - t_start, 4)

        micro_batches = []
        for prog in query.recentProgress:
            num_rows = int(prog.get('numInputRows', 0))
            if num_rows > 0:
                micro_batches.append({
                    'batchId': int(prog['batchId']),
                    'numInputRows': num_rows,
                    'triggerExecutionMs': prog.get('durationMs', {}).get('triggerExecution'),
                    'processedRowsPerSecond': round(float(prog.get('processedRowsPerSecond', 0.0)), 2),
                })

        print('=== Tiến trình micro-batch (Spark recentProgress) ===')
        for mb in micro_batches:
            print(f"  micro-batch #{mb['batchId']}: numInputRows={mb['numInputRows']}, "
                  f"triggerExecutionMs={mb['triggerExecutionMs']}, "
                  f"rows/s={mb['processedRowsPerSecond']}")

        rows = spark.read.parquet(str(outbox)).count()
        res = {
            'emitted_files': 4,
            'expected_events': len(events),
            'received_events': rows,
            'max_files_per_trigger': args.max_files_per_trigger,
            'producer_sleep_sec': args.sleep_sec,
            'processing_time_trigger': args.processing_time,
            'non_empty_triggers': len(micro_batches),
            'micro_batches': micro_batches,
            'elapsed_sec': elapsed_sec,
            'engine': 'Spark Structured Streaming file source',
        }
        out_path = Path(args.out_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding='utf-8')
        print(json.dumps(res, indent=2, ensure_ascii=False))
        if rows != len(events):
            raise AssertionError(f'Dự kiến {len(events)} bản ghi, nhận {rows}')
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == '__main__':
    main()
