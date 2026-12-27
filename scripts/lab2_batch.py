"""LAB 2: đọc CSV, kiểm tra chất lượng, ghi Bronze Parquet phân vùng; mở rộng giả lập."""
import argparse
import json
from pathlib import Path
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs


def dir_storage_stats(path: Path) -> dict:
    """Tính tổng dung lượng các tệp dữ liệu Parquet (.parquet) và tổng thư mục."""
    parquet_bytes = 0
    parquet_files = 0
    total_bytes = 0
    for f in path.rglob('*'):
        if f.is_file():
            sz = f.stat().st_size
            total_bytes += sz
            if f.suffix == '.parquet':
                parquet_bytes += sz
                parquet_files += 1
    return {
        'parquet_files': parquet_files,
        'parquet_bytes': parquet_bytes,
        'parquet_mb': round(parquet_bytes / (1024 * 1024), 4),
        'total_bytes': total_bytes,
    }


def main():
    parser = argparse.ArgumentParser(description='ADM Lab 2 Batch Ingestion & Scale Demo')
    parser.add_argument('--scale', type=int, default=10,
                        help='Hệ số nhân bản dữ liệu cho lake/scale_demo (mặc định: 10)')
    parser.add_argument('--out-json', type=str, default=str(ROOT / 'reports' / 'lab2_batch.json'),
                        help='Đường dẫn lưu tệp JSON kết quả')
    args = parser.parse_args()
    if args.scale < 1:
        raise ValueError('--scale phải >= 1')

    ensure_dirs()
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    if not source.exists():
        raise SystemExit('Chưa có data/raw/hour.csv. Chạy: python scripts/generate_data.py')

    spark = spark_session('ADM-Lab2-Batch')
    try:
        df = (spark.read.option('header', True).option('inferSchema', True)
              .csv(str(source)))
        expected = {'instant', 'dteday', 'yr', 'mnth', 'hr', 'temp', 'hum', 'cnt'}
        if not expected.issubset(df.columns):
            raise ValueError('Thiếu cột bắt buộc: ' + str(expected - set(df.columns)))

        print('=== Schema CSV (inferSchema=True) ===')
        df.printSchema()

        df = df.withColumn('event_ts', F.to_timestamp(
            F.concat(F.col('dteday').cast('string'), F.lit(' '),
                     F.lpad(F.col('hr').cast('string'), 2, '0'), F.lit(':00:00')),
            'yyyy-MM-dd HH:mm:ss'))
        rows = df.count()
        null_ts = df.filter(F.col('event_ts').isNull()).count()
        if null_ts:
            raise ValueError(f'{null_ts} thời điểm event_ts không hợp lệ')

        bronze = ROOT / 'lake' / 'bronze'
        (df.repartition(2).write.mode('overwrite').partitionBy('yr', 'mnth').parquet(str(bronze)))
        confirm = spark.read.parquet(str(bronze)).count()
        bronze_stats = dir_storage_stats(bronze)

        # Dữ liệu dưới đây chỉ NHÂN BẢN nhằm thử tốc độ xử lý; KHÔNG phải dữ liệu thực mới.
        scaled = (df.crossJoin(spark.range(0, args.scale).toDF('replica'))
                  .withColumn('synthetic_id', F.concat_ws('-', F.col('instant'), F.col('replica'))))
        scaled_rows = scaled.count()
        scale_dir = ROOT / 'lake' / 'scale_demo'
        (scaled.repartition(4).write.mode('overwrite').parquet(str(scale_dir)))
        scale_stats = dir_storage_stats(scale_dir)

        output = {
            'source_rows': rows,
            'bronze_rows': confirm,
            'scale_factor': args.scale,
            'scale_demo_rows': scaled_rows,
            'row_count_match': (rows == confirm),
            'scale_match': (scaled_rows == args.scale * rows),
            'source_columns': df.columns,
            'bronze_partitions': ['yr', 'mnth'],
            'bronze_storage': bronze_stats,
            'scale_demo_storage': scale_stats,
            'notice': f'scale_demo chỉ là bản nhân bản {args.scale}x để luyện Spark, không phải dữ liệu thực độc lập',
        }
        out_path = Path(args.out_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(output, indent=2, ensure_ascii=False), encoding='utf-8')
        print('=== Kết quả Batch Ingestion ===')
        print(json.dumps(output, indent=2, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
