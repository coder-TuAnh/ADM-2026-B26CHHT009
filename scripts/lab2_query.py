"""LAB 2: câu truy vấn kiểm tra dữ liệu Bronze, DataFrame API, Spark SQL và biểu đồ tự chỉnh sửa."""
import contextlib
import io
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common import ROOT, spark_session


def plot_modified_queries(hr_rows: list[dict], ws_rows: list[dict], out_png: Path) -> None:
    """Vẽ biểu đồ cột AVG(cnt) theo giờ (hr) và điều kiện thời tiết (weathersit)."""
    out_png.parent.mkdir(parents=True, exist_ok=True)
    hr_sorted = sorted(hr_rows, key=lambda r: r['hr'])
    hrs = [r['hr'] for r in hr_sorted]
    hr_vals = [r['avg_cnt'] for r in hr_sorted]
    max_hr = max(hr_sorted, key=lambda r: r['avg_cnt'])

    ws_sorted = sorted(ws_rows, key=lambda r: r['weathersit'])
    ws_labels_map = {
        1: '1: Trời quang /\nMây nhẹ',
        2: '2: Sương mù /\nNhiều mây',
        3: '3: Mưa nhẹ /\nTuyết nhẹ',
        4: '4: Thời tiết xấu',
    }
    ws_labels = [ws_labels_map.get(r['weathersit'], str(r['weathersit'])) for r in ws_sorted]
    ws_vals = [r['avg_cnt'] for r in ws_sorted]
    max_ws = max(ws_sorted, key=lambda r: r['avg_cnt'])

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(11.5, 4.5), dpi=160,
        gridspec_kw={'width_ratios': [2.8, 1.3]}
    )

    # Panel (a): theo hr
    colors_hr = ['#E45756' if r['hr'] == max_hr['hr'] else '#4C78A8' for r in hr_sorted]
    bars1 = ax1.bar(hrs, hr_vals, color=colors_hr, edgecolor='#222222', linewidth=0.6)
    ax1.set_xticks(hrs)
    ax1.set_xlabel('Giờ trong ngày (hr: 0–23)')
    ax1.set_ylabel('Số lượt thuê trung bình AVG(cnt) [lượt/giờ]')
    ax1.set_title(
        f"(a) Theo giờ hr — Cao nhất: hr={max_hr['hr']} ({max_hr['avg_cnt']:.2f} lượt/giờ)",
        fontsize=10.5, fontweight='bold'
    )
    ax1.set_ylim(0, max(hr_vals) * 1.18)
    ax1.grid(axis='y', linestyle='--', alpha=0.4)
    peak_idx = hrs.index(max_hr['hr'])
    ax1.text(
        bars1[peak_idx].get_x() + bars1[peak_idx].get_width() / 2,
        max_hr['avg_cnt'] + max(hr_vals) * 0.025,
        f"Max\n{max_hr['avg_cnt']:.1f}",
        ha='center', va='bottom', fontsize=8.5, fontweight='bold', color='#B22222'
    )

    # Panel (b): theo weathersit
    colors_ws = ['#54A24B' if r['weathersit'] == max_ws['weathersit'] else '#72B7B2' for r in ws_sorted]
    bars2 = ax2.bar(ws_labels, ws_vals, width=0.52, color=colors_ws, edgecolor='#222222', linewidth=0.7)
    ax2.set_xlabel('Điều kiện thời tiết (weathersit)')
    ax2.set_ylabel('AVG(cnt) [lượt/giờ]')
    ax2.set_title(
        f"(b) Theo weathersit — Cao nhất: mức {max_ws['weathersit']} ({max_ws['avg_cnt']:.2f})",
        fontsize=10.5, fontweight='bold'
    )
    ax2.set_ylim(0, max(ws_vals) * 1.22)
    ax2.grid(axis='y', linestyle='--', alpha=0.4)
    for bar, val in zip(bars2, ws_vals):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val + max(ws_vals) * 0.025,
            f"{val:.2f}",
            ha='center', va='bottom', fontsize=9, fontweight='bold'
        )

    fig.suptitle('Truy vấn Spark SQL tự chỉnh sửa trên Bronze Parquet (n = 17.544 giờ)',
                 fontsize=12, fontweight='bold', y=1.01)
    fig.tight_layout()
    fig.savefig(out_png, bbox_inches='tight')
    plt.close(fig)


def main():
    bronze_path = ROOT / 'lake' / 'bronze'
    if not bronze_path.exists():
        raise SystemExit('Chưa có lake/bronze. Chạy scripts/lab2_batch.py trước.')

    spark = spark_session('ADM-Lab2-SQL')
    try:
        df = spark.read.parquet(str(bronze_path))
        df.createOrReplaceTempView('bike_bronze')

        # 1. Truy vấn chuẩn theo yr, mnth
        sql_ym = (
            'SELECT yr, mnth, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt '
            'FROM bike_bronze GROUP BY yr, mnth ORDER BY yr, mnth'
        )
        print('=== Spark SQL (cơ sở): số lượt thuê trung bình theo năm và tháng ===')
        q_ym = spark.sql(sql_ym)
        q_ym.show(24, truncate=False)
        ym_rows = [
            {'yr': int(r['yr']), 'mnth': int(r['mnth']), 'n': int(r['n']), 'avg_cnt': float(r['avg_cnt'])}
            for r in q_ym.collect()
        ]

        # 2. Kiểm tra Partition Pruning plan
        print('=== Ví dụ lọc tận dụng partition pruning: (yr == 0) & (mnth == 1) ===')
        filtered = df.filter((F.col('yr') == 0) & (F.col('mnth') == 1))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            filtered.explain()
        explain_str = buf.getvalue()
        print(explain_str)
        filtered_count = filtered.count()
        print(f'Số bản ghi sau lọc (yr=0, mnth=1): {filtered_count}')

        # 3. Truy vấn tự chỉnh sửa A: nhóm theo hr (tìm giờ có AVG(cnt) lớn nhất)
        sql_hr = (
            'SELECT hr, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt, '
            'ROUND(AVG(casual), 2) AS avg_casual, ROUND(AVG(registered), 2) AS avg_registered, '
            'MIN(cnt) AS min_cnt, MAX(cnt) AS max_cnt '
            'FROM bike_bronze GROUP BY hr ORDER BY avg_cnt DESC'
        )
        print('=== Spark SQL (tự chỉnh sửa A): AVG(cnt) theo giờ (hr) ===')
        q_hr = spark.sql(sql_hr)
        q_hr.show(24, truncate=False)
        hr_rows = [
            {
                'hr': int(r['hr']), 'n': int(r['n']), 'avg_cnt': float(r['avg_cnt']),
                'avg_casual': float(r['avg_casual']), 'avg_registered': float(r['avg_registered']),
                'min_cnt': int(r['min_cnt']), 'max_cnt': int(r['max_cnt']),
            }
            for r in q_hr.collect()
        ]
        max_hr = hr_rows[0]

        # 4. Truy vấn tự chỉnh sửa B: nhóm theo weathersit (tìm mức thời tiết có AVG(cnt) lớn nhất)
        sql_ws = (
            'SELECT weathersit, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt, '
            'ROUND(AVG(casual), 2) AS avg_casual, ROUND(AVG(registered), 2) AS avg_registered, '
            'MIN(cnt) AS min_cnt, MAX(cnt) AS max_cnt '
            'FROM bike_bronze GROUP BY weathersit ORDER BY avg_cnt DESC'
        )
        print('=== Spark SQL (tự chỉnh sửa B): AVG(cnt) theo thời tiết (weathersit) ===')
        q_ws = spark.sql(sql_ws)
        q_ws.show(10, truncate=False)
        ws_rows = [
            {
                'weathersit': int(r['weathersit']), 'n': int(r['n']), 'avg_cnt': float(r['avg_cnt']),
                'avg_casual': float(r['avg_casual']), 'avg_registered': float(r['avg_registered']),
                'min_cnt': int(r['min_cnt']), 'max_cnt': int(r['max_cnt']),
            }
            for r in q_ws.collect()
        ]
        max_ws = ws_rows[0]

        print(f"Nhóm hr có AVG(cnt) lớn nhất: hr={max_hr['hr']} (avg_cnt={max_hr['avg_cnt']})")
        print(f"Nhóm weathersit có AVG(cnt) lớn nhất: weathersit={max_ws['weathersit']} (avg_cnt={max_ws['avg_cnt']})")

        # Lưu các tệp JSON kết quả truy vấn
        ym_payload = {
            'sql': sql_ym,
            'row_count_groups': len(ym_rows),
            'partition_filter_example': {
                'condition': 'yr == 0 AND mnth == 1',
                'filtered_rows': filtered_count,
                'explain_plan': explain_str.strip(),
            },
            'results': ym_rows,
        }
        hr_payload = {
            'sql': sql_hr,
            'max_group': max_hr,
            'results_desc': hr_rows,
        }
        ws_payload = {
            'sql': sql_ws,
            'max_group': max_ws,
            'results_desc': ws_rows,
        }

        for base_dir in (ROOT / 'reports', ROOT / 'reports' / 'lab2'):
            base_dir.mkdir(parents=True, exist_ok=True)
            (base_dir / 'lab2_query_yr_mnth.json').write_text(
                json.dumps(ym_payload, indent=2, ensure_ascii=False), encoding='utf-8')
            (base_dir / 'lab2_query_hr.json').write_text(
                json.dumps(hr_payload, indent=2, ensure_ascii=False), encoding='utf-8')
            (base_dir / 'lab2_query_weathersit.json').write_text(
                json.dumps(ws_payload, indent=2, ensure_ascii=False), encoding='utf-8')

        chart_path = ROOT / 'reports' / 'lab2' / 'figures' / 'lab2_avg_cnt_by_hr_weathersit.png'
        plot_modified_queries(hr_rows, ws_rows, chart_path)
        print(f'Saved chart: {chart_path}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
