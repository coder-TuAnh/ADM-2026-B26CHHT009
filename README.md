# ADM 2026 | Four progressive local Spark labs

4 bài thực hành để học viên cao học PTIT chạy offline (sau khi cài phần mềm).

## Môi trường chuẩn & Môi trường thực tế đã kiểm chứng
- **Yêu cầu gốc**: Windows 10/11 x64 (PowerShell) hoặc Ubuntu 22.04/24.04; Python 3.11; OpenJDK/Temurin 17; RAM >= 8 GB; PySpark 3.5.10 (`local[2]`).
- **Môi trường đã cài đặt & chạy thực tế**:
  - OS / Hardware: macOS 26.6.2 (`arm64`, Apple M2, 8 logical cores, 16 GB RAM, 32 GiB khả dụng).
  - Python: `3.11.18` (cài qua Homebrew `python@3.11`, tạo môi trường ảo `.venv`).
  - Java: `Amazon Corretto 17.0.20.1` (`JAVA_HOME=/Users/letuanh/Library/Java/JavaVirtualMachines/corretto-17.0.20.1/Contents/Home`).
  - Thư viện chính (`requirements.txt`): `pyspark==3.5.10`, `numpy==1.26.4`, `pandas==2.2.3`, `scikit-learn==1.5.2` (cài thêm `matplotlib` trong `.venv` cho biểu đồ E1/E2).
  - Đường dẫn dự án: `~/ADM_Labs` (không dấu, không khoảng trắng).

## Windows PowerShell (chạy tại thư mục có README)
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
java -version
.\.venv\Scripts\python.exe scripts\lab1_smoke.py
.\.venv\Scripts\python.exe scripts\generate_data.py
.\.venv\Scripts\python.exe scripts\lab2_batch.py
.\.venv\Scripts\python.exe scripts\lab2_query.py
.\.venv\Scripts\python.exe scripts\lab2_stream.py
.\.venv\Scripts\python.exe scripts\lab3_clean.py
.\.venv\Scripts\python.exe scripts\lab3_validate.py
.\.venv\Scripts\python.exe scripts\lab4_models.py
.\.venv\Scripts\python.exe scripts\lab4_nn.py
.\.venv\Scripts\python.exe scripts\lab4_temporal.py
```

## Ubuntu / macOS
```bash
cd ~/ADM_Labs
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/lab1_smoke.py
.venv/bin/python scripts/lab1_explore.py
.venv/bin/python scripts/lab1_e1_benchmark.py
.venv/bin/python scripts/lab1_e2_query.py
.venv/bin/python scripts/generate_data.py
.venv/bin/python scripts/lab2_batch.py
.venv/bin/python scripts/lab2_query.py
.venv/bin/python scripts/lab2_stream.py
.venv/bin/python scripts/lab2_e1_microbatch.py
.venv/bin/python scripts/lab2_e2_scale.py
.venv/bin/python scripts/lab3_clean.py
.venv/bin/python scripts/lab3_validate.py
.venv/bin/python scripts/lab4_models.py
.venv/bin/python scripts/lab4_nn.py
.venv/bin/python scripts/lab4_temporal.py
```

Đối với Windows, cần cấu hình `JAVA_HOME` là thư mục JDK 17 (không phải `bin`). Khuyến nghị `java -version` và biến `JAVA_HOME` đều trỏ JDK 17; khởi động lại PowerShell sau khi thay đổi biến hệ thống. Nếu Windows phát sinh lỗi Hadoop native/winutils, thử chạy trong WSL2 Ubuntu, KHÔNG lấy winutils.exe từ nguồn không rõ xuất xứ.

## Dữ liệu và tính minh bạch
- `scripts/generate_data.py` tạo **dữ liệu nhân tạo** theo schema của UCI Bike Sharing với 17.544 quan sát, không truy cập mạng.
- Học viên có thể **thay** `data/raw/hour.csv` bằng dữ liệu thật `hour.csv` của UCI, URL: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset (CC BY 4.0). Phải nêu dữ liệu thật / mô phỏng trong báo cáo, ghi nguồn.
- `lake/scale_demo` chỉ nhân bản dữ liệu 10 lần để thử nghiệm kỹ thuật; KHÔNG coi là 175 nghìn quan sát độc lập.
- `lab2_stream.py` dùng **file source**; đây là mô phỏng luồng phát sự kiện trên máy local, không phải Kafka production và không chứng minh độ trễ đầu-cuối production.
- **Cảnh báo:** `lab2_stream.py` xóa thư mục `stream/inbox`, `stream/checkpoint`, `lake/stream_bronze` khi chạy lại để có thí nghiệm tái lập. Sao lưu nếu cần.
- `lab3_clean.py` chủ động đưa lỗi vào dữ liệu ở bộ nhớ phục vụ bài tập; dữ liệu đầu vào Bronze không bị sửa.
- `lab4_nn.py` dùng MLP 2 tầng ẩn chạy CPU với scikit-learn, không phải huấn luyện deep learning phân tán.

## Kết quả kiểm tra cơ bản
- `reports/lab1_environment.json` (và bản lưu `reports/lab1/`): Spark `3.5.10`, Python `3.11.18`, `master=local[2]`, 10.000 bản ghi, 2 partitions, 5 nhóm × 2.000; đã kiểm chứng thay đổi 10 nhóm × 1.000 rồi khôi phục mặc định.
- `scripts/lab1_explore.py`: Khảo sát `data/raw/hour.csv` (17.544 dòng, 17 cột; thống kê mô tả `temp`, `hum`, `windspeed`, `cnt`).
- `scripts/lab1_e1_benchmark.py`: So sánh `local[1]` (median `0.2215s`, mean `0.2432s`) vs `local[2]` (median `0.2241s`, mean `0.2277s`), speedup `0.988x` (theo median) trên workload 2.000.000 dòng, 4 partitions.
- `scripts/lab1_e2_query.py`: Truy vấn nhu cầu thuê theo giờ ngày làm việc (`workingday=1`), cao điểm `18h` (`258.9846`) và `17h` (`258.3931`), kiểm chứng khớp hoàn toàn với Python thuần.
- `reports/lab2_batch.json` (và bản lưu `reports/lab2/`): `source_rows = bronze_rows = 17.544` (`48` tệp Parquet phân vùng `yr/mnth`, `1,0201 MB`), `scale_demo_rows = 175.440` (`10×`, `5,0954 MB`); đã kiểm chứng `--scale 15` (`263.160` dòng, `7,3238 MB`) tại `reports/lab2/lab2_batch_15x.json`.
- `scripts/lab2_query.py`: Chứng minh `PartitionFilters` trên `(yr=0, mnth=1)` (`744` dòng) và thực thi 2 truy vấn tự chỉnh sửa (`reports/lab2/lab2_query_hr.json`: cao điểm `hr=17` với `avg_cnt=250.81`; `reports/lab2/lab2_query_weathersit.json`: `weathersit=1` với `avg_cnt=152.37`).
- `reports/lab2_stream.json`: `4` tệp JSON × `30` sự kiện, `expected_events = received_events = 120`, `4` micro-batch trong `stream/checkpoint/`; đã kiểm chứng `maxFilesPerTrigger=2` với `sleep=2.5s` (4 trigger) và `sleep=0.2s` (3 trigger: `30, 60, 30`).
- `scripts/lab2_e1_microbatch.py` (E1): So sánh `4×30` vs `6×20` (cùng 120 sự kiện, tốc độ 20 ev/s, trigger `1s`, 3 lần lặp): end-to-end median `7.8380s` vs `7.7167s`; `6×20` tạo `6` tệp nhỏ (`19.400 B`, `+31.8%` so với `14.717 B` của `4×30`).
- `scripts/lab2_e2_scale.py` (E2): So sánh `1×` (`17.544` dòng, `0.7767 MB`, median `0.1540s`), `5×` (`87.720` dòng, `2.8479 MB`, median `0.1595s`), `10×` (`175.440` dòng, `5.0954 MB`, median `0.1507s`); chỉ là bản sao kiểm thử, không phải mẫu độc lập hoặc cluster thực.
- `reports/lab3_quality.json`: thống kê lỗi và số bản ghi Silver.
- `reports/lab4_models.json`: mô hình LR, RF, baseline; RMSE/MAE/R²; tách train/test theo thời gian.
- `reports/lab4_nn.json`: kết quả MLP CPU.
- `reports/lab4_temporal.json`: thống kê dữ liệu động theo năm/tháng.

## Đóng góp và phân định mã nguồn
- **Học viên thực hiện:** Lê Tú Anh (`B26CHHT009`) — Khai phá dữ liệu nâng cao, PTIT 2026.
- **Mã starter có sẵn:** `scripts/common.py`, `scripts/generate_data.py`, `scripts/lab1_smoke.py` và khung cơ sở của `lab2_batch.py`, `lab2_query.py`, `lab2_stream.py`.
- **Mã tự viết / mở rộng & AI hỗ trợ:**
  - Lab 1: `scripts/lab1_explore.py`, `scripts/lab1_e1_benchmark.py`, `scripts/lab1_e2_query.py`.
  - Lab 2: Tùy chỉnh `scripts/lab2_batch.py` (`--scale`, đo dung lượng Parquet, in schema), `scripts/lab2_query.py` (truy vấn theo `hr` và `weathersit`, xuất JSON và biểu đồ), `scripts/lab2_stream.py` (`--max-files-per-trigger`, log `recentProgress`); viết mới `scripts/lab2_e1_microbatch.py` (E1) và `scripts/lab2_e2_scale.py` (E2).
  - Trợ lý AI hỗ trợ hoàn thiện mã mở rộng, trực quan hóa biểu đồ và biên tập báo cáo; toàn bộ lệnh, kết quả JSON và PDF được chạy kiểm chứng trực tiếp trên máy cá nhân.

## Sử dụng trong chấm điểm
Mã nguồn là ví dụ tham chiếu có thể chạy, **không phải đáp án cho điểm tối đa**. Học viên cần giải thích, thực hiện tối thiểu 2 thay đổi được kiểm chứng, kiểm tra đầu ra, phân tích hạn chế và demo được trên máy mình. Xem 4 tài liệu Lab Guide và tài liệu Kế hoạch - Rubric.

## Tài liệu nguồn
1. Đề cương PTIT Advanced Data Mining 2026 (user-provided).
2. Apache Spark 3.5.10: https://spark.apache.org/docs/3.5.10/
3. Spark Structured Streaming: https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html
4. UCI Bike Sharing: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset — Fanaee-T, H., 2013, DOI:10.24432/C5W894, CC BY 4.0.

## Deep Learning mở rộng tùy chọn — PyTorch CPU

Có thể cài riêng PyTorch CPU, không thay đổi requirements.txt bắt buộc:

```powershell
.\.venv\Scripts\python.exe -m pip install torch --index-url https://download.pytorch.org/whl/cpu
.\.venv\Scripts\python.exe scripts\lab4_torch_optional.py
```

Mô hình minh họa gồm hai hidden layers (32,16), 100 epochs, chạy CPU; kết quả tại `reports/lab4_torch_optional.json`. **Không cần làm phần này để hoàn thành các yêu cầu cốt lõi.**
