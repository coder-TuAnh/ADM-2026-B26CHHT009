"""LAB 1 (E2): Truy vấn tự thiết kế với filter, groupBy/agg, orderBy và kiểm chứng Python độc lập."""
import csv
import json
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common import ROOT, spark_session


def independent_python_verify(csv_path: Path) -> dict:
    """Tính lại trực tiếp bằng Python thuần (csv.DictReader) để kiểm chứng Spark."""
    buckets = defaultdict(lambda: {"n": 0, "cnt": 0, "casual": 0, "registered": 0, "min": None, "max": None})
    with csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if int(row["workingday"]) != 1:
                continue
            hr = int(row["hr"])
            cnt = int(row["cnt"])
            casual = int(row["casual"])
            registered = int(row["registered"])
            b = buckets[hr]
            b["n"] += 1
            b["cnt"] += cnt
            b["casual"] += casual
            b["registered"] += registered
            b["min"] = cnt if b["min"] is None else min(b["min"], cnt)
            b["max"] = cnt if b["max"] is None else max(b["max"], cnt)

    verified = {}
    for hr, b in buckets.items():
        verified[hr] = {
            "hr": hr,
            "n_hours": b["n"],
            "sum_cnt": b["cnt"],
            "avg_cnt": round(b["cnt"] / b["n"], 4),
            "avg_casual": round(b["casual"] / b["n"], 4),
            "avg_registered": round(b["registered"] / b["n"], 4),
            "min_cnt": b["min"],
            "max_cnt": b["max"],
        }
    return verified


def plot_hourly_demand(hourly_rows: list[dict], out_png: Path) -> None:
    out_png.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(hourly_rows, key=lambda r: r["hr"])
    hrs = [r["hr"] for r in ordered]
    casual = [r["avg_casual"] for r in ordered]
    registered = [r["avg_registered"] for r in ordered]
    total = [r["avg_cnt"] for r in ordered]

    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=160)
    ax.bar(hrs, registered, label="Registered (đăng ký)", color="#4C78A8")
    ax.bar(hrs, casual, bottom=registered, label="Casual (vãng lai)", color="#F58518")
    ax.plot(hrs, total, color="#222222", marker="o", markersize=3.5, linewidth=1.3, label="Tổng trung bình (cnt)")

    ax.set_xticks(hrs)
    ax.set_xlabel("Giờ trong ngày (hr: 0–23)")
    ax.set_ylabel("Lượt thuê trung bình (lượt/giờ)")
    ax.set_title("E2: Nhu cầu thuê xe đạp trung bình theo giờ vào ngày làm việc (workingday = 1)")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    fig.tight_layout()
    fig.savefig(out_png)
    plt.close(fig)


def main():
    csv_path = ROOT / "data" / "raw" / "hour.csv"
    spark = spark_session("ADM-Lab1-E2-Query")
    try:
        df = spark.read.csv(str(csv_path), header=True, inferSchema=True)
        q = (
            df.filter(F.col("workingday") == 1)
            .groupBy("hr")
            .agg(
                F.count("*").alias("n_hours"),
                F.round(F.avg("cnt"), 4).alias("avg_cnt"),
                F.round(F.avg("casual"), 4).alias("avg_casual"),
                F.round(F.avg("registered"), 4).alias("avg_registered"),
                F.min("cnt").alias("min_cnt"),
                F.max("cnt").alias("max_cnt"),
            )
            .orderBy(F.desc("avg_cnt"))
        )
        print("=== Top 24 gio ngay lam viec sap xep giam dan theo avg_cnt ===")
        q.show(24, truncate=False)

        spark_rows = [
            {
                "hr": int(r["hr"]),
                "n_hours": int(r["n_hours"]),
                "avg_cnt": float(r["avg_cnt"]),
                "avg_casual": float(r["avg_casual"]),
                "avg_registered": float(r["avg_registered"]),
                "min_cnt": int(r["min_cnt"]),
                "max_cnt": int(r["max_cnt"]),
            }
            for r in q.collect()
        ]
    finally:
        spark.stop()

    py_ref = independent_python_verify(csv_path)
    for row in spark_rows:
        ref = py_ref[row["hr"]]
        assert row["n_hours"] == ref["n_hours"]
        assert abs(row["avg_cnt"] - ref["avg_cnt"]) < 1e-4
        assert abs(row["avg_casual"] - ref["avg_casual"]) < 1e-4
        assert abs(row["avg_registered"] - ref["avg_registered"]) < 1e-4
        assert row["min_cnt"] == ref["min_cnt"]
        assert row["max_cnt"] == ref["max_cnt"]

    # Chọn 3 mốc tiêu biểu để trình bày đối chiếu (cao điểm sáng, cao điểm chiều, thấp điểm đêm)
    spot_checks = []
    for hr in (8, 18, 4):
        s_row = next(r for r in spark_rows if r["hr"] == hr)
        p_row = py_ref[hr]
        spot_checks.append({
            "hr": hr,
            "spark_avg_cnt": s_row["avg_cnt"],
            "python_sum_cnt": p_row["sum_cnt"],
            "n_hours": p_row["n_hours"],
            "python_avg_cnt": p_row["avg_cnt"],
            "diff": round(abs(s_row["avg_cnt"] - p_row["avg_cnt"]), 6),
        })

    out_dir = ROOT / "reports" / "lab1"
    out_dir.mkdir(parents=True, exist_ok=True)

    out_json = out_dir / "lab1_e2_query.json"
    out_json.write_text(
        json.dumps(
            {
                "query_description": "Nhu cau thue trung binh theo gio vao ngay lam viec (workingday == 1), sap xep giam dan theo avg_cnt",
                "results_desc": spark_rows,
                "independent_spot_checks": spot_checks,
                "all_24_hours_verified": True,
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    out_csv = out_dir / "lab1_e2_hourly_workingday.csv"
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(
            f,
            fieldnames=["hr", "n_hours", "avg_cnt", "avg_casual", "avg_registered", "min_cnt", "max_cnt"],
        )
        wr.writeheader()
        for r in sorted(spark_rows, key=lambda x: x["hr"]):
            wr.writerow(r)

    out_png = out_dir / "figures" / "e2_workingday_hourly_demand.png"
    plot_hourly_demand(spark_rows, out_png)

    print("=== Kiem chung doc lap bang Python thuan (spot checks) ===")
    for sc in spot_checks:
        print(
            f"hr={sc['hr']:02d}: Spark={sc['spark_avg_cnt']} | "
            f"Python={sc['python_sum_cnt']}/{sc['n_hours']}={sc['python_avg_cnt']} | diff={sc['diff']}"
        )
    print(f"Saved JSON: {out_json}")
    print(f"Saved CSV:  {out_csv}")
    print(f"Saved PNG:  {out_png}")


if __name__ == "__main__":
    main()
