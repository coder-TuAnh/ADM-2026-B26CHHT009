# BÁO CÁO THỰC HÀNH LAB 01 — THIẾT LẬP SPARK LOCAL VÀ KHẢO SÁT DỮ LIỆU

## 1. Thông tin học viên và Mục tiêu
- **Họ và tên:** Lê Tú Anh
- **Mã học viên:** `B26CHHT009`
- **Học phần:** Khai phá dữ liệu nâng cao (PTIT — 2026)
- **Mục tiêu Lab 01:**
  1. Giải thích được quy trình KDD (Knowledge Discovery in Databases) và vị trí các bước ingestion, preprocessing, modeling trong pipeline 4 Lab.
  2. Cài đặt và kiểm chứng môi trường local gồm Python 3.11, JDK 17 và PySpark 3.5.10 chạy chế độ `local[2]`, không sử dụng cloud hay Docker.
  3. Thực thi Spark DataFrame (`groupBy`, `count`, `collect`), đọc kết quả JSON và đo số phân vùng.
  4. Thực hiện một thay đổi có kiểm chứng trên `scripts/lab1_smoke.py` và ghi nhận nhật ký cấu hình, xử lý sự cố.
  5. Nhận diện bài toán Bike Sharing, nguồn dữ liệu, 17 thuộc tính, biến mục tiêu `cnt` và nguy cơ rò rỉ dữ liệu (Data Leakage) từ `casual`/`registered`.

---

## 2. Môi trường, Input và Nguồn dữ liệu

### 2.1. Bảng cấu hình máy và phần mềm đã cài đặt

| Thành phần | Giá trị thực tế trên máy |
| :--- | :--- |
| **Hệ điều hành** | macOS 26.6.2 (Build `25G83`), kiến trúc `arm64` |
| **CPU** | Apple M2 — 8 nhân logic |
| **RAM** | 16 GB (`17,179,869,184` bytes) |
| **Dung lượng đĩa trống** | 32 GiB |
| **Python** | `3.11.18` (cài qua Homebrew `python@3.11`, dùng qua `.venv`) |
| **Java / JDK** | OpenJDK Amazon Corretto `17.0.20.1` (`JAVA_HOME=/Users/letuanh/Library/Java/JavaVirtualMachines/corretto-17.0.20.1/Contents/Home`) |
| **Thư viện Python** | `pyspark==3.5.10`, `numpy==1.26.4`, `pandas==2.2.3`, `scikit-learn==1.5.2` (cài thêm `matplotlib` cho biểu đồ E1/E2) |
| **Thư mục dự án** | `~/ADM_Labs` (đường dẫn không dấu, không khoảng trắng) |

*Nhận xét (Bảng 1):* Cấu hình phần cứng và phần mềm đáp ứng đầy đủ yêu cầu tối thiểu của Lab 01 (RAM ≥ 8 GB, CPU ≥ 2 nhân, Python 3.11, JDK 17, PySpark 3.5.10). Nhật ký kiểm tra lưu tại `reports/lab1/evidence/env_check.txt`.

### 2.2. Nguồn dữ liệu Bike Sharing và Data Dictionary
- **Phương án đã chọn:** Phương án A — Dữ liệu mô phỏng `data/raw/hour.csv` tạo bằng `scripts/generate_data.py` (`seed = 2026`), gồm **17.544 dòng** quan sát theo giờ (2011–2012) và **17 cột** (đã cập nhật đầy đủ trong `data/PROVENANCE.md`). Dữ liệu mô phỏng dùng để thực hành kỹ thuật offline, không phải dữ liệu quan sát thực tế.
- **Tham chiếu nguồn UCI gốc:** Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894` (CC BY 4.0, 17.379 dòng).

**Bảng 2: Từ điển 17 thuộc tính của tập dữ liệu Bike Sharing (`data/raw/hour.csv`)**

| STT | Thuộc tính | Kiểu dữ liệu (`inferSchema`) | Vai trò | Ý nghĩa |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `instant` | `integer` | ID / Định danh | Mã bản ghi tăng dần (không dùng làm đặc trưng dự báo) |
| 2 | `dteday` | `date` | Thời gian | Ngày quan sát (`YYYY-MM-DD`) |
| 3 | `season` | `integer` | Phân loại | Mùa (1–4) |
| 4 | `yr` | `integer` | Nhị phân | Năm (0: 2011; 1: 2012) |
| 5 | `mnth` | `integer` | Số nguyên | Tháng (1–12) |
| 6 | `hr` | `integer` | Số nguyên | Giờ trong ngày (0–23) |
| 7 | `holiday` | `integer` | Nhị phân | Ngày lễ (0/1) |
| 8 | `weekday` | `integer` | Phân loại | Ngày trong tuần (0–6) |
| 9 | `workingday` | `integer` | Nhị phân | Ngày làm việc (0/1) |
| 10 | `weathersit` | `integer` | Phân loại | Mức điều kiện thời tiết (1: tốt, 2: sương/mây, 3: mưa/tuyết nhẹ) |
| 11 | `temp` | `double` | Số thực | Nhiệt độ chuẩn hóa `[0, 1]` |
| 12 | `atemp` | `double` | Số thực | Nhiệt độ cảm nhận chuẩn hóa `[0, 1]` |
| 13 | `hum` | `double` | Số thực | Độ ẩm chuẩn hóa `[0, 1]` |
| 14 | `windspeed` | `double` | Số thực | Tốc độ gió chuẩn hóa `[0, 1]` |
| 15 | `casual` | `integer` | Thành phần mục tiêu | Lượt thuê không đăng ký (nguy cơ Data Leakage) |
| 16 | `registered` | `integer` | Thành phần mục tiêu | Lượt thuê đã đăng ký (nguy cơ Data Leakage) |
| 17 | `cnt` | `integer` | **Biến mục tiêu** | Tổng lượt thuê trong giờ (`cnt = casual + registered`) |

*Nhận xét (Bảng 2):* Hai cột `casual` và `registered` cộng lại bằng đúng biến mục tiêu `cnt`, do đó không được đưa vào tập đặc trưng đầu vào khi dự báo `cnt` để tránh Data Leakage.

---

## 3. Quy trình KDD và Mã trọng tâm

### 3.1. Sơ đồ Pipeline KDD 4 Lab
![Hình 1: Sơ đồ Pipeline KDD 4 Lab](figures/kdd_pipeline_4labs.png)
*Hình 1: Sơ đồ ánh xạ quy trình KDD vào pipeline thực hành 4 Lab trên Apache Spark local.*

*Nhận xét (Hình 1):* Pipeline tách rõ 4 chặng KDD: *Selection & Exploration* (Lab 1), *Ingestion & Storage* thành Bronze Parquet và Streaming JSON (Lab 2), *Preprocessing/Validation* tạo Silver Parquet (Lab 3), và *Modeling & Evaluation* với Spark ML/ANN (Lab 4).

### 3.2. Trích đoạn mã trọng tâm và giải thích

**1) Khởi tạo SparkSession dùng chung (`scripts/common.py`, dòng 10–20):**
```python
def spark_session(name: str) -> SparkSession:
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    return (SparkSession.builder.appName(name)
            .master('local[2]')
            .config('spark.sql.shuffle.partitions', '4')
            .config('spark.default.parallelism', '2')
            .config('spark.driver.memory', '2g')
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate())
```
*Giải thích:* `SparkSession` là điểm vào thống nhất cho Spark SQL/DataFrame; `.master('local[2]')` chạy driver và executor trong một JVM local với 2 luồng xử lý, đồng thời ép `PYSPARK_PYTHON` trỏ đúng vào `.venv`.

**2) Smoke test DataFrame (`scripts/lab1_smoke.py`, dòng 8–21):**
```python
spark = spark_session('ADM-Lab1-Smoke')
try:
    df = spark.range(0, 10000).withColumn('group_id', (F.col('id') % 5))
    summary = [(int(r['group_id']), int(r['count'])) for r in df.groupBy('group_id').count().orderBy('group_id').collect()]
    result = {'spark_version': spark.version, 'python': platform.python_version(),
              'master': spark.sparkContext.master, 'rows': df.count(),
              'partitions': df.rdd.getNumPartitions(), 'groups': summary}
    ...
finally:
    spark.stop()
```
*Giải thích Lazy Evaluation:* Các phép biến đổi `withColumn`, `groupBy`, `orderBy` chỉ xây dựng kế hoạch thực thi (DAG) mà chưa tính toán ngay. Khi gặp **Spark action** (`df.count()` và `.collect()`), Spark mới tối ưu hóa qua Catalyst và thực thi các task để trả kết quả về driver; `spark.stop()` giải phóng JVM khi kết thúc.

**3) Khảo sát Bike Sharing (`scripts/lab1_explore.py`, dòng 4–14):**
```python
spark = spark_session("Lab1-BikeSharing-Exploration")
try:
    df = spark.read.csv(str(ROOT / "data/raw/hour.csv"),
                        header=True, inferSchema=True)
    df.printSchema()
    df.show(10, truncate=False)
    print("Number of rows:", df.count())
    print("Number of columns:", len(df.columns))
    df.select("temp", "hum", "windspeed", "cnt").describe().show()
finally:
    spark.stop()
```

### 3.3. Trả lời 5 câu hỏi bài tập ngắn (Mục 6 đề bài)
1. **Tại sao `local[2]` không phải là cluster nhiều máy?** `local[2]` chạy toàn bộ driver và executor trong một tiến trình JVM duy nhất trên máy cá nhân với 2 worker threads, không có Cluster Manager phân tán (YARN/Standalone/Kubernetes) hay truyền thông mạng giữa nhiều node vật lý.
2. **Sơ đồ pipeline:** Trình bày tại Hình 1 (`Input → Spark → Parquet → Silver → Machine Learning → Metrics`).
3. **Lazy evaluation, 1 transformation và 1 action:** Lazy evaluation trì hoãn tính toán đến khi có action để Spark tối ưu toàn chuỗi phép biến đổi. Transformation: `withColumn(...)` / `groupBy(...)`; Action: `count()` / `collect()`.
4. **Phiên bản & cấu hình cài đặt:** Java `17.0.20.1` (Amazon Corretto), Python `3.11.18`, PySpark `3.5.10`, RAM `16 GB`, macOS `26.6.2` (`arm64`); tổng thời gian cài đặt và cấu hình khoảng 5 phút.
5. **Biến mục tiêu, ≥ 5 đặc trưng tiềm năng và nguy cơ Data Leakage:** Biến mục tiêu là `cnt`. Năm đặc trưng tiềm năng: `hr`, `workingday`, `temp`, `weathersit`, `hum`. Vì `cnt = casual + registered`, đưa `casual` hoặc `registered` của giờ cần dự báo vào đầu vào sẽ gây Data Leakage, khiến mô hình đạt sai số gần 0 giả tạo nhưng không dùng được trong dự báo thực tế.

---

## 4. Kết quả thực nghiệm bắt buộc và Minh chứng chụp màn hình

### 4.1. Kiểm tra môi trường và thư mục dự án
![Hình 2: Kiểm tra môi trường Java/Python/PySpark và thư mục dự án](evidence/anh1_env.png)
*Hình 2: Ảnh chụp màn hình terminal kiểm tra `JAVA_HOME` (Corretto 17.0.20.1), Python `3.11.18`, PySpark `3.5.10` và cấu trúc thư mục `~/ADM_Labs` (có `.venv`, không nộp `.venv` lên GitHub).*

### 4.2. Kết quả `lab1_smoke.py` (`reports/lab1_environment.json`)
![Hình 3: Kết quả thực thi lab1_smoke.py](evidence/anh2_smoke.png)
*Hình 3: Kết quả chạy `scripts/lab1_smoke.py` đạt `master="local[2]"`, `rows=10000`, `partitions=2` và 5 nhóm (`0`–`4`), mỗi nhóm đúng `2000` bản ghi.*

### 4.3. Kết quả `lab1_explore.py` (`data/raw/hour.csv`)
![Hình 4: Kết quả thực thi lab1_explore.py](evidence/anh3_explore.png)
*Hình 4: Kết quả chạy `scripts/lab1_explore.py` gồm `printSchema()` (17 cột), 10 dòng đầu, tổng `17.544` dòng × `17` cột và bảng thống kê mô tả 4 thuộc tính.*

**Bảng 3: Thống kê mô tả 4 thuộc tính trọng tâm từ `lab1_explore.py` (n = 17.544 dòng)**

| Chỉ số | `temp` (chuẩn hóa) | `hum` (chuẩn hóa) | `windspeed` (chuẩn hóa) | `cnt` (lượt/giờ) |
| :--- | :---: | :---: | :---: | :---: |
| `count` | 17544 | 17544 | 17544 | 17544 |
| `mean` | 0.4992 | 0.5994 | 0.2504 | 143.0926 |
| `stddev` | 0.2210 | 0.1483 | 0.0897 | 77.1616 |
| `min` | 0.0192 | 0.0000 | 0.0000 | 1 |
| `max` | 0.9951 | 1.0000 | 0.5956 | 388 |

*Nhận xét (Bảng 3):* Các biến thời tiết đều nằm hợp lệ trong khoảng chuẩn hóa `[0, 1]`; `cnt` dao động từ `1` đến `388` lượt/giờ với trung bình `143.09` và độ lệch chuẩn `77.16`, cho thấy nhu cầu biến thiên mạnh theo khung giờ.

---

## 5. Thay đổi cá nhân có kiểm chứng, Lỗi và Cách xử lý

### 5.1. Thay đổi tham số trên `lab1_smoke.py` (5 nhóm → 10 nhóm)
Thay biểu thức chia dư từ `F.col('id') % 5` thành `F.col('id') % 10` và cập nhật kiểm tra `len(groups) == 10`, mỗi nhóm `1000` bản ghi; sau khi kiểm chứng đã khôi phục lại mặc định 5 nhóm.

**Bảng 4: Đối chiếu kết quả trước và sau thay đổi số nhóm trong `lab1_smoke.py`**

| Chỉ tiêu | Trước thay đổi (Mặc định) | Sau thay đổi (10 nhóm) |
| :--- | :---: | :---: |
| Tham số chia nhóm | `id % 5` | `id % 10` |
| Tổng số dòng (`rows`) | 10.000 | 10.000 |
| Số phân vùng (`partitions`) | 2 | 2 |
| Số nhóm (`len(groups)`) | 5 (`group_id`: 0–4) | 10 (`group_id`: 0–9) |
| Số bản ghi mỗi nhóm | 2.000 dòng/nhóm | 1.000 dòng/nhóm |
| Tệp JSON lưu chứng cứ | `lab1_environment_5groups.json` | `lab1_environment_10groups.json` |

*Nhận xét (Bảng 4):* Tổng số dòng và số partition không đổi, số nhóm tăng gấp đôi và số dòng mỗi nhóm giảm một nửa (`10.000 / 10 = 1.000`), xác nhận phép `groupBy` hoạt động đúng theo biểu thức chia dư.

### 5.2. Nhật ký cấu hình và lỗi gặp phải trong quá trình thực hành

**Bảng 5: Nhật ký sự cố môi trường và thao tác thực tế**

| Sự cố / Cảnh báo | Nguyên nhân | Cách xử lý đã thực hiện |
| :--- | :--- | :--- |
| Mặc định `java -version` là OpenJDK `26.0.2.1`, `JAVA_HOME` chưa đặt | Máy có nhiều bản JDK; PySpark 3.5.10 yêu cầu JDK 17 | Thiết lập `JAVA_HOME` trỏ tới `corretto-17.0.20.1/Contents/Home` trong `~/.zshrc` |
| `python3` mặc định là `3.15.2`, chưa có `python3.11` | Phiên bản mới không tương thích `pyspark==3.5.10` / `numpy==1.26.4` | Cài `brew install python@3.11` (`3.11.18`), tạo `.venv` bằng `python3.11 -m venv .venv` |
| Thư mục gốc chứa dấu cách & dấu tiếng Việt | Nguy cơ lỗi URI của Spark/Hadoop ở các Lab sau | Sao chép dự án sang `~/ADM_Labs` (đường dẫn không dấu) |
| `zsh: command not found: lab1_smoke.py` | Gọi trực tiếp tên tệp thay vì chạy qua `.venv/bin/python scripts/...` | Chạy `.venv/bin/python scripts/lab1_smoke.py` tại thư mục gốc `~/ADM_Labs` |
| `WARN NativeCodeLoader: Unable to load native-hadoop library` | Spark local trên macOS dùng fallback Java class thuần | Cảnh báo bình thường trên macOS, không ảnh hưởng kết quả xử lý |

---

## 6. Nhiệm vụ mở rộng (E1 & E2)

### 6.1. E1 — So sánh hiệu năng song song `local[1]` và `local[2]`
- **Thiết lập (`scripts/lab1_e1_benchmark.py`):** Cố định dữ liệu `2.000.000` dòng, `4` partitions, `spark.sql.shuffle.partitions=4`, `driver.memory=2g`; thực hiện biến đổi cột + `groupBy('g').agg(count, avg, stddev).orderBy('g').collect()`. Mỗi cấu hình chạy trong tiến trình JVM riêng với 1 lần warm-up sau khi khởi động và **5 lần đo chính thức** trên Apple M2 (8 logical cores, 16 GB RAM).

**Bảng 6: So sánh thời gian thực thi giữa `local[1]` và `local[2]` (đơn vị: giây)**

| Cấu hình | `defaultParallelism` | `num_partitions` | Các lần chạy (s) | Min (s) | **Median (s)** | Mean (s) | Max (s) |
| :--- | :---: | :---: | :--- | :---: | :---: | :---: | :---: |
| `local[1]` | 1 | 4 | 0.2215, 0.2627, 0.2992, 0.2198, 0.2130 | 0.2130 | **0.2215** | 0.2432 | 0.2992 |
| `local[2]` | 2 | 4 | 0.2554, 0.2344, 0.2241, 0.2191, 0.2054 | 0.2054 | **0.2241** | 0.2277 | 0.2554 |

![Hình 5: So sánh local[1] vs local[2]](figures/e1_local1_vs_local2.png)
*Hình 5: Thời gian thực thi median (và biên độ min–max) giữa `local[1]` và `local[2]` trên cùng workload 2 triệu dòng.*

*Phân tích (Bảng 6 & Hình 5):* Trên cùng workload nhỏ (~0.22 giây), `local[2]` có thời gian trung bình thấp hơn (`0.2277 s` so với `0.2432 s`, nhanh hơn 6.4%) nhưng median gần tương đương (`0.2241 s` so với `0.2215 s`, tỉ lệ `0.988x`), **không đạt tốc độ gấp đôi (2.0x)**. Nguyên nhân là do theo định luật Amdahl, chi phí tuần tự và overhead điều phối (lập lịch task trên driver, đồng bộ shuffle qua 4 partitions, thu thập kết quả `collect()` về 1 luồng driver, tranh chấp cache/GC trong cùng JVM và dao động lập lịch hệ điều hành ở mức vài chục mili-giây) chiếm tỷ trọng lớn khi thời gian tính toán thuần quá ngắn.

### 6.2. E2 — Truy vấn tự thiết kế trên Bike Sharing Dataset
- **Thiết kế (`scripts/lab1_e2_query.py`):** Lọc ngày làm việc (`filter(col("workingday") == 1)`), nhóm theo giờ (`groupBy("hr")`), tính trung bình tổng lượt thuê (`avg_cnt`), lượt vãng lai (`avg_casual`), lượt đăng ký (`avg_registered`), min/max và sắp xếp giảm dần theo `avg_cnt` (`orderBy(desc("avg_cnt"))`).

**Bảng 7: Một số mốc giờ tiêu biểu và đối chiếu kiểm chứng độc lập bằng Python thuần**

| Giờ (`hr`) | Số quan sát (`n_hours`) | Spark `avg_cnt` (lượt/giờ) | Python thuần `sum_cnt / n_hours` | Sai lệch | `avg_registered` | `avg_casual` | Min–Max `cnt` |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **18** (Cao điểm chiều) | 519 | 258.9846 | `134413 / 519 = 258.9846` | 0.0 | 207.1753 | 51.8092 | 137 – 370 |
| **17** (Cao điểm chiều) | 519 | 258.3931 | `134106 / 519 = 258.3931` | 0.0 | 206.7168 | 51.6763 | 135 – 388 |
| **08** (Cao điểm sáng) | 519 | 256.8285 | `133294 / 519 = 256.8285` | 0.0 | 205.4701 | 51.3584 | 158 – 347 |
| **04** (Thấp điểm đêm) | 519 | 73.9923 | `38402 / 519 = 73.9923` | 0.0 | 59.2274 | 14.7649 | 1 – 184 |

![Hình 6: Nhu cầu thuê xe đạp theo giờ ngày làm việc](figures/e2_workingday_hourly_demand.png)
*Hình 6: Nhu cầu thuê xe đạp trung bình theo giờ vào ngày làm việc (`workingday = 1`), tách theo nhóm `registered` và `casual`.*

![Hình 7: Kết quả chạy thực tế phần mở rộng E1 và E2 trên Terminal](evidence/anh4_e1_e2.png)
*Hình 7: Ảnh chụp màn hình terminal thực thi `lab1_e1_benchmark.py` và `lab1_e2_query.py`, hiển thị bảng kết quả 24 giờ và đối chiếu kiểm chứng Python thuần.*

*Nhận xét & Kiểm chứng (Bảng 7, Hình 6 & 7):* Cả 24 khung giờ giữa PySpark và script Python thuần (`csv.DictReader`) đều khớp tuyệt đối (`diff = 0.0`). Vào ngày làm việc, nhu cầu có hai đỉnh rõ rệt lúc đi làm (`7h–8h`, ~257 lượt/giờ) và tan tầm (`17h–18h`, ~259 lượt/giờ), trong đó nhóm khách đăng ký (`registered`) chiếm ~80% tổng lượt thuê.

---

## 7. Kết luận, Tài liệu tham khảo, Khai báo AI và GitHub

- **Kết luận:** Đã thiết lập thành công môi trường PySpark 3.5.10 local trên Python 3.11.18 và JDK 17 tại `~/ADM_Labs`, hoàn thành toàn bộ kiểm chứng smoke test, thay đổi tham số có đối chiếu, khảo sát bộ dữ liệu Bike Sharing cùng hai thí nghiệm mở rộng E1, E2 có chứng cứ và khả năng tái lập đầy đủ.
- **Tài liệu tham khảo:**
  1. Tài liệu hướng dẫn Lab 01 — Học phần Khai phá dữ liệu nâng cao, PTIT 2026.
  2. Apache Spark 3.5.10 Documentation: https://spark.apache.org/docs/3.5.10/
  3. Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894`.
- **Khai báo sử dụng AI & Phân định phần mã:**
  - *Mã có sẵn (Starter):* `scripts/common.py`, `scripts/lab1_smoke.py`, `scripts/generate_data.py`.
  - *Mã tự viết / AI hỗ trợ:* `scripts/lab1_explore.py` (theo đặc tả đề bài), `scripts/lab1_e1_benchmark.py`, `scripts/lab1_e2_query.py`. Trợ lý AI hỗ trợ kiểm tra môi trường macOS, cấu hình Python 3.11 / JDK 17, viết script mở rộng E1/E2, vẽ biểu đồ và biên tập cấu trúc báo cáo; toàn bộ lệnh và kết quả được học viên trực tiếp chạy kiểm chứng trên máy cá nhân.
- **Thông tin GitHub nộp bài:**
  - Repository: `https://github.com/coder-TuAnh/ADM-2026-B26CHHT009`
  - Tag: `lab01`
  - Commit SHA: Đối chiếu trực tiếp với tag `lab01` và mã commit đầy đủ (`git rev-parse HEAD`) nộp kèm trên hệ thống LMS.
