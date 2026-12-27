# BÁO CÁO THỰC HÀNH LAB 02 — THU THẬP, LƯU TRỮ & STREAMING LOCAL

## 1. Thông tin học viên và Mục tiêu
- **Họ và tên:** Lê Tú Anh
- **Mã học viên:** `B26CHHT009`
- **Học phần:** Khai phá dữ liệu nâng cao — Advanced Data Mining (`INT4332`, PTIT 2026)
- **Mục tiêu Lab 02:**
  1. Hiểu nguồn dữ liệu, schema (`inferSchema`), provenance và phân biệt rạch ròi dữ liệu thật với dữ liệu mô phỏng/nhân bản.
  2. Thực hiện batch ingestion từ CSV sang tầng Bronze Parquet (`partitionBy('yr', 'mnth')`), giải thích cơ chế phân vùng.
  3. Thực thi truy vấn Spark SQL, kiểm tra kế hoạch vật lý `PartitionFilters` (partition pruning) và chứng minh `row-count` bảo toàn sau chuyển đổi định dạng.
  4. Vận hành Spark Structured Streaming local từ nguồn thư mục JSON được ghi bổ sung theo chu kỳ, hiểu cơ chế micro-batch và checkpoint.
  5. Phân biệt dữ liệu lớn thực tế và phép nhân bản dữ liệu (`scale_demo`) khi kiểm thử hiệu năng, đồng thời thực hiện hai mở rộng E1, E2.

---

## 2. Môi trường, Input và Nguồn dữ liệu

### 2.1. Môi trường thực thi local đã kiểm chứng
Thực thi hoàn toàn offline trên máy cá nhân, không sử dụng cloud computing:
- **OS & Phần cứng:** macOS `26.6.2` (Build `25G83`), `arm64`, Apple M2 (8 nhân logic), RAM `16 GB` (`17,179,869,184` bytes).
- **Runtime:** Python `3.11.18` (`.venv`), Java Amazon Corretto `17.0.20.1`, PySpark `3.5.10` (`master = local[2]`, `spark.sql.shuffle.partitions = 4`, `spark.driver.memory = 2g`), `numpy 1.26.4`, `pandas 2.2.3`, `matplotlib 3.11.2`.

### 2.2. Nguồn dữ liệu, Giấy phép và Trích dẫn (Provenance)
- **Nguồn được chọn:** Dữ liệu **mô phỏng (synthetic)** tại `data/raw/hour.csv` tạo bằng `scripts/generate_data.py` với `seed = 2026` (không truy cập internet; không chạy `--force` để giữ nguyên nhất quán với Lab 1). Quy mô: **17.544 dòng quan sát theo giờ** (17.545 dòng tính cả tiêu đề), **17 cột** theo đúng cấu trúc UCI Bike Sharing (2011–2012).
- **Khẳng định tính chất dữ liệu:** Dữ liệu trong `data/raw/hour.csv` là **dữ liệu nhân tạo phục vụ học tập và kiểm thử kỹ thuật trên máy local, KHÔNG phải dữ liệu quan sát thật**, và tập `lake/scale_demo` (10× / 15×) chỉ là bản sao nhân bản nhằm thử thao tác Spark, **không phải "Big Data thật"**.
- **Nguồn tham chiếu gốc & Giấy phép:**
  - Bộ dữ liệu gốc: *Bike Sharing Dataset* (17.379 dòng thật, 17 cột).
  - Trích dẫn: Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894`.
  - URL: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset — **Giấy phép: Creative Commons Attribution 4.0 International (CC BY 4.0)**.

**Bảng 1: Tổng hợp đầu vào, đầu ra và quy mô các tầng dữ liệu trong Lab 02**

| Tệp / Thư mục | Vai trò trong pipeline | Quy mô / Đặc điểm thực tế đo được |
| :--- | :--- | :--- |
| `data/raw/hour.csv` | CSV input | `17.544` dòng × `17` cột (Synthetic, `seed=2026`) |
| `lake/bronze/` | Parquet output phân vùng | `17.544` dòng × `18` cột (`+event_ts`), `48` tệp Parquet (`1,0201 MB`), partition `yr/mnth` |
| `lake/scale_demo/` | Parquet nhân bản kiểm thử | Mặc định `10×`: `175.440` dòng (`5,0954 MB`, `4` tệp); thử `15×`: `263.160` dòng (`7,3238 MB`) |
| `stream/inbox/*.json` | Nguồn sự kiện JSON mô phỏng | `4` tệp (`batch_00.json`–`batch_03.json`) × `30` sự kiện = `120` sự kiện |
| `stream/checkpoint/` | Nhật ký trạng thái streaming | Gồm `commits/`, `offsets/`, `sources/`, `metadata` |
| `lake/stream_bronze/` | Parquet streaming output | `120` sự kiện (`4` tệp Snappy Parquet + `_spark_metadata/`) |
| `reports/lab2_*.json` | Báo cáo thực nghiệm JSON | `lab2_batch.json`, `lab2_stream.json`, `lab2_query_*.json`, `lab2_e1_*.json`, `lab2_e2_*.json` |

*Nhận xét (Bảng 1):* Đường ống tách biệt rõ tầng lưu trữ tĩnh (`lake/bronze/`) với tầng dữ liệu luồng (`lake/stream_bronze/`), đồng thời không đưa `lake/` và `stream/` lên GitHub theo đúng `.gitignore`.

---

## 3. Quy trình và Mã trọng tâm

![Hình 1: Kiến trúc Pipeline Thu thập, Lưu trữ & Streaming Local — Lab 02](figures/lab2_pipeline_architecture.png)
*Hình 1: Kiến trúc hai luồng Batch Ingestion (Bronze Parquet + Scale Demo) và Streaming File Source (JSON → Checkpoint → Stream Bronze) trên PySpark local.*

*Nhận xét (Hình 1):* Cả hai nhánh đều xuất phát từ `data/raw/hour.csv` nhưng phục vụ hai bài toán khác nhau: nhánh batch chuẩn hóa toàn bộ 17.544 bản ghi lịch sử thành Parquet phân vùng phục vụ Spark SQL, còn nhánh streaming mô phỏng luồng sự kiện đến dần (4 tệp × 30 sự kiện) qua cơ chế checkpoint.

### 3.1. Batch Ingestion và Phân vùng (`scripts/lab2_batch.py`)
1. **Đọc CSV và kiểm tra schema:** `spark.read.option('header', True).option('inferSchema', True).csv(...)` suy diễn kiểu 17 cột (`instant`, `yr`, `mnth`, `hr`, `cnt` kiểu `integer`; `dteday` kiểu `date`; `temp`, `atemp`, `hum`, `windspeed` kiểu `double`). Kiểm tra đủ 8 cột bắt buộc `{'instant','dteday','yr','mnth','hr','temp','hum','cnt'}`.
2. **Tạo dấu thời gian `event_ts`:** Ghép `dteday` và `hr` (`lpad(..., 2, '0') + ':00:00'`) rồi chuyển bằng `F.to_timestamp(..., 'yyyy-MM-dd HH:mm:ss')`; kiểm tra `null_ts == 0`.
3. **Ghi Bronze Parquet phân vùng & đối soát:** `df.repartition(2).write.mode('overwrite').partitionBy('yr', 'mnth').parquet(...)` tạo `2 × 12 = 24` thư mục phân vùng (`yr=0..1/mnth=1..12`), mỗi phân vùng gồm 2 tệp Parquet (tổng `48` tệp). Đọc lại `spark.read.parquet(bronze).count()` xác nhận khớp tuyệt đối `17.544 == 17.544`.
4. **Nhân bản dữ liệu kiểm thử (`scale_demo`):** Dùng `df.crossJoin(spark.range(0, scale).toDF('replica'))` kết hợp `synthetic_id = concat_ws('-', instant, replica)` để nhân bản `10×` (`175.440` dòng) hoặc `15×` (`263.160` dòng). Vì mọi bản ghi được lặp lại từ 17.544 dòng gốc, đây chỉ là bản sao phục vụ thử thao tác Spark, **không phải các quan sát độc lập về thống kê**.

### 3.2. Truy vấn Spark SQL và Partition Pruning (`scripts/lab2_query.py`)
- Tạo bảng tạm `bike_bronze` từ `lake/bronze/` và thực thi truy vấn cơ sở `GROUP BY yr, mnth`, cùng hai truy vấn tự chỉnh sửa nhóm theo `hr` và `weathersit`.
- Khi lọc `df.filter((F.col('yr') == 0) & (F.col('mnth') == 1)).explain()`, Catalyst Optimizer xuất ra kế hoạch vật lý:
  ```text
  +- FileScan parquet [...] Format: Parquet,
     Location: InMemoryFileIndex(1 paths)[file:/Users/letuanh/ADM_Labs/lake/bronze],
     PartitionFilters: [isnotnull(yr#16), isnotnull(mnth#17), (yr#16 = 0), (mnth#17 = 1)],
     PushedFilters: []
  ```
- **Lợi ích của Partition Pruning:** Nhờ `PartitionFilters` đẩy điều kiện lọc xuống tầng đọc tệp thư mục `yr=0/mnth=1`, Spark chỉ quét **1/24 phân vùng** (`744` bản ghi) và bỏ qua hoàn toàn 23 thư mục phân vùng còn lại (`16.800` bản ghi), giúp giảm mạnh chi phí I/O đĩa và CPU giải mã Parquet khi truy vấn theo năm/tháng.

### 3.3. Streaming File Source và Checkpoint (`scripts/lab2_stream.py`)
- Định nghĩa `StructType` tường minh cho 7 trường JSON (`event_id`, `event_time`, `hr`, `temp`, `hum`, `cnt`, `source`) vì Structured Streaming yêu cầu schema cố định khi đọc JSON.
- Đọc luồng qua `spark.readStream.schema(schema).option('maxFilesPerTrigger', 1).json(inbox)`, sinh thêm cột `event_ts`, và ghi xuống Parquet qua `writeStream.format('parquet').option('checkpointLocation', checkpoint).trigger(processingTime='2 seconds')`.
- Producer ghi 4 tệp (mỗi tệp 30 dòng JSON) qua bước đệm `.tmp` rồi `pending.replace(target)` (atomic rename) cách nhau `2.5s` để Spark không đọc nhầm tệp đang ghi dở. File source chỉ là **mô phỏng nguồn gần thời gian thực trên đĩa cục bộ**, không phải một message broker phân tán như Apache Kafka.
- **Lưu ý vận hành:** `lab2_stream.py` xóa `stream/inbox`, `stream/checkpoint`, `lake/stream_bronze` trước mỗi lần chạy lại để bảo đảm thí nghiệm tái lập từ đầu; **trong hệ thống thực tế tuyệt đối không xóa thư mục checkpoint** nếu muốn tiếp tục xử lý nối tiếp.

---

## 4. Kết quả thực nghiệm bắt buộc và Minh chứng

### 4.1. Kết quả Batch Ingestion và Đối soát bắt buộc
![Hình 2: Ảnh chụp màn hình Terminal bước 1 & bước 2 (Schema CSV và Batch Ingestion 10×)](evidence/anh1_batch_schema.png)
*Hình 2: Ảnh chụp màn hình Terminal thực tế chạy `generate_data.py`, `head -n 4 data/raw/hour.csv` và `lab2_batch.py`, thể hiện đủ 17 cột schema và đối soát JSON (`reports/lab2_batch.json`).*

**Bảng 2: Bảng đối soát các chỉ số bắt buộc của Lab 02**

| Tiêu chí kiểm chứng (Mục 6 đề bài) | Giá trị kỳ vọng | Kết quả đo thực tế | Trạng thái |
| :--- | :--- | :--- | :---: |
| `source_rows == bronze_rows` | `TRUE` | `17.544 == 17.544` (`row_count_match: true`) | **ĐẠT** |
| `scale_demo_rows = 10 × source_rows` | `TRUE` | `175.440 = 10 × 17.544` (`scale_match: true`) | **ĐẠT** |
| Số tệp JSON & sự kiện mỗi tệp | `4` tệp × `30` sự kiện | `4` tệp (`batch_00`–`batch_03.json`), `emitted_files = 4` | **ĐẠT** |
| Tổng sự kiện streaming nhận được | `received_events = 120` | `expected_events = 120`, `received_events = 120` | **ĐẠT** |
| Minh bạch nguồn giả lập | Không gửi thành Big Data thật | Khai báo rõ `Synthetic` & bản sao `10×/15×` trong báo cáo & JSON | **ĐẠT** |

*Nhận xét (Bảng 2):* Cả 5 chỉ số nghiệm thu bắt buộc đều khớp 100% với kỳ vọng ở lần chạy mặc định (`lab2_batch.json`, `lab2_stream.json`).

### 4.2. Cây phân vùng Bronze Parquet, Spark SQL và Truy vấn tự chỉnh sửa
![Hình 3: Ảnh chụp màn hình Terminal cấu trúc phân vùng lake/bronze và Spark SQL + PartitionFilters](evidence/anh2_bronze_tree_query.png)
*Hình 3: Ảnh chụp màn hình Terminal cây thư mục phân vùng `yr=0..1/mnth=1..12` trong `lake/bronze/`, dung lượng lưu trữ (`1.3M` vs `5.2M`), bảng `AVG(cnt)` theo `yr, mnth`, dòng `PartitionFilters` và kết quả hai truy vấn tự chỉnh sửa.*

**Bảng 3: Kết quả truy vấn Spark SQL tự chỉnh sửa — Nhóm theo `hr` (top/bottom) và `weathersit`**

| Bảng A: Theo giờ (`hr`) | `n` (giờ) | `avg_cnt` | `avg_casual` | `avg_registered` | Bảng B: Theo thời tiết (`weathersit`) | `n` (giờ) | `avg_cnt` | `min`–`max` |
| :---: | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :---: |
| **`hr = 17` (Cao điểm nhất)** | **731** | **250.81** | **66.99** | **183.81** | **`weathersit = 1` (Trời quang/mây nhẹ)** | **11.431** | **152.37** | **1–388** |
| `hr = 18` | 731 | 231.35 | 58.16 | 173.20 | `weathersit = 2` (Sương mù/nhiều mây) | 4.680 | 130.23 | 1–338 |
| `hr = 07` | 731 | 230.27 | 57.85 | 172.41 | `weathersit = 3` (Mưa nhẹ/tuyết nhẹ) | 1.433 | 111.08 | 1–310 |
| `hr = 08` | 731 | 229.42 | 57.66 | 171.76 | — | — | — | — |
| `hr = 01` (Thấp điểm nhất) | 731 | 71.76 | 19.41 | 52.36 | **Tổng số giờ kiểm chứng** | **17.544** | — | — |

```sql
-- Truy vấn tự chỉnh sửa A (lưu tại reports/lab2/lab2_query_hr.json)
SELECT hr, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt,
       ROUND(AVG(casual), 2) AS avg_casual, ROUND(AVG(registered), 2) AS avg_registered,
       MIN(cnt) AS min_cnt, MAX(cnt) AS max_cnt
FROM bike_bronze GROUP BY hr ORDER BY avg_cnt DESC;

-- Truy vấn tự chỉnh sửa B (lưu tại reports/lab2/lab2_query_weathersit.json)
SELECT weathersit, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt,
       ROUND(AVG(casual), 2) AS avg_casual, ROUND(AVG(registered), 2) AS avg_registered,
       MIN(cnt) AS min_cnt, MAX(cnt) AS max_cnt
FROM bike_bronze GROUP BY weathersit ORDER BY avg_cnt DESC;
```

![Hình 4: Biểu đồ cột AVG(cnt) theo giờ (hr) và điều kiện thời tiết (weathersit)](figures/lab2_avg_cnt_by_hr_weathersit.png)
*Hình 4: Biểu đồ cột kết quả truy vấn Spark SQL tự chỉnh sửa trên tầng Bronze Parquet (`n = 17.544` giờ), chỉ rõ nhóm có `AVG(cnt)` lớn nhất là `hr = 17` (`250.81` lượt/giờ) và `weathersit = 1` (`152.37` lượt/giờ).*

*Nhận xét (Bảng 3 & Hình 4):* Khung giờ cao điểm nhất là **`17h`** (`250.81` lượt/giờ), kế tiếp là `18h`, `7h`, `8h` phản ánh quy luật đi làm/tan tầm được mô phỏng; khi trời quang (`weathersit = 1`), nhu cầu cao hơn 37,2% so với khi có mưa/tuyết nhẹ (`weathersit = 3`).

### 4.3. Kết quả Streaming File Source và Thư mục Checkpoint
![Hình 5: Ảnh chụp màn hình Terminal Structured Streaming (4 file JSON, checkpoint, 120 events)](evidence/anh3_stream_checkpoint.png)
*Hình 5: Ảnh chụp màn hình Terminal chạy `scripts/lab2_stream.py`, gồm 4 micro-batch (`numInputRows = 30` mỗi batch), JSON kết quả `120` sự kiện, 4 tệp trong `stream/inbox/` và cấu trúc `stream/checkpoint/`, `lake/stream_bronze/`.*

*Nhận xét (Hình 5):* Trong lần chạy chụp ảnh, micro-batch `#0` tốn `1622 ms` do chi phí khởi tạo codegen/Parquet sink lần đầu, các micro-batch `#1`–`#3` ổn định ở mức `237–254 ms` (`118–127` rows/s, tổng `10.8665 s`); lần chạy khôi phục mặc định lưu tại `reports/lab2_stream.json` đạt `10.6231 s` (`1480 ms`, `249–273 ms`). Bốn thư mục `commits/`, `offsets/`, `sources/` và `metadata` trong `stream/checkpoint/` được ghi đầy đủ cho cả 4 batch.

---

## 5. Thay đổi cá nhân, Lý thuyết Batch/Streaming và Xử lý sự cố

### 5.1. Tổng hợp 3 thay đổi cá nhân tự kiểm chứng (Mục 5 đề bài)

**Bảng 4: Đối chiếu kết quả thay đổi `maxFilesPerTrigger` (`1 → 2`) trên `lab2_stream.py` (120 events)**

| Cấu hình thử nghiệm | `maxFilesPerTrigger` | `sleep` giữa 2 file | Số trigger có dữ liệu | Số event theo từng micro-batch (`numInputRows`) | Thời gian chạy (s) |
| :--- | :---: | :---: | :---: | :--- | :---: |
| Mặc định (`lab2_stream.json`) | `1` | `2.5 s` | `4` (`batch 0..3`) | `30, 30, 30, 30` | `10.6231` |
| Đổi `1 → 2`, giữ `sleep=2.5s` | `2` | `2.5 s` | `4` (`batch 0..3`) | `30, 30, 30, 30` | `10.7262` |
| Đổi `1 → 2`, phát nhanh `0.2s` | `2` | `0.2 s` | **`3`** (`batch 0..2`) | **`30, 60, 30`** (batch `#1` gom 2 tệp) | `4.6410` |

*Nhận xét (Bảng 4):* Khi chỉ tăng `maxFilesPerTrigger` từ `1 → 2` nhưng giữ tốc độ phát `2.5 s/tệp` (> chu kỳ trigger `2 s`), mỗi lần Spark thức dậy trong `inbox` mới có tối đa `1` tệp nên vẫn tạo `4` trigger (`30` sự kiện/trigger) — chứng tỏ `maxFilesPerTrigger` là **giới hạn trên (upper cap)** chứ không buộc Spark đợi đủ 2 tệp. Khi rút ngắn `sleep = 0.2 s`, tệp đến dồn kịp trong lúc batch `#0` đang xử lý (`1471 ms`), nên micro-batch `#1` gom đúng `2` tệp (`60` sự kiện, `240 ms`) và giảm xuống còn `3` trigger (`4.641 s`).

**Bảng 5: Đối chiếu tăng bản sao `scale_demo` từ `10× → 15×` (`lab2_batch.py`)**

| Hệ số nhân bản | Số dòng (`scale_demo_rows`) | Số tệp Parquet | Dung lượng Parquet (bytes) | Dung lượng (MB) | Ghi chú đánh giá |
| :---: | :---: | :---: | :---: | :---: | :--- |
| `10×` (mặc định) | `175.440` (`10 × 17.544`) | `4` | `5.342.888` | `5.0954` | Tệp baseline `reports/lab2_batch.json` |
| `15×` (thay đổi) | **`263.160`** (`15 × 17.544`) | `4` | **`7.679.595`** | **`7.3238`** | Tệp chứng cứ `reports/lab2/lab2_batch_15x.json` |

*Nhận xét (Bảng 5):* Khi tăng số dòng lên `1.50×` (`175.440 → 263.160`), dung lượng Parquet trên đĩa chỉ tăng `1.44×` (`5.0954 → 7.3238 MB`) do nén Snappy/từ điển trên giá trị lặp. Dữ liệu nhân bản này chỉ chạy trên `local[2]` với ổ đĩa nội bộ nên **không đủ để đánh giá hiệu năng Spark cluster phân tán thực** (vốn chịu chi phối bởi network shuffle, phân tán I/O và độ đa dạng dữ liệu thật).

![Hình 6: Ảnh chụp màn hình Terminal minh chứng scale_demo 15× và maxFilesPerTrigger=2](evidence/anh4_changes_e1_e2.png)
*Hình 6: Ảnh chụp màn hình Terminal khi chạy `lab2_batch.py --scale 15` (`263.160` dòng, `7.3238 MB`) và `lab2_stream.py --max-files-per-trigger 2 --sleep-sec 0.2` (3 micro-batch: `30, 60, 30`, hoàn tất trong `4.641 s`).*

### 5.2. Khác biệt giữa Batch vs Streaming và Vai trò của Checkpoint
**1) Hai (và ba) khác biệt cốt lõi giữa Batch và Streaming:**
- *Đặc tính dữ liệu đầu vào:* Batch xử lý tập dữ liệu **hữu hạn (bounded)** đã tồn tại hoàn chỉnh trên đĩa (`hour.csv` 17.544 dòng); Streaming xử lý luồng dữ liệu **vô hạn (unbounded)** đến liên tục theo thời gian qua `stream/inbox/*.json`.
- *Mô hình thực thi & độ trễ:* Batch chạy một lần từ đầu đến cuối khi được kích hoạt (latency tính theo giây/phút/giờ); Streaming liên tục chia luồng thành các micro-batch ngắn theo `trigger(processingTime='2 seconds')` để phản hồi gần thời gian thực.
- *Quản lý trạng thái ghi dữ liệu:* Batch thường dùng `mode('overwrite')` ghi toàn bộ bảng; Streaming ghi nối tiếp (`append`) kèm metadata giao dịch (`_spark_metadata`) và sổ nhật ký trạng thái.

**2) Vai trò của Checkpoint khi khởi động lại (restart):**
- Thư mục `stream/checkpoint/` lưu giữ nhật ký tiến độ gồm `sources/` (danh sách các tệp đầu vào đã phát hiện), `offsets/` (ghi trước offset/tệp nào thuộc về `batchId` nào — Write-Ahead Log) và `commits/` (xác nhận `batchId` đã ghi xong xuống Parquet sink).
- Khi ứng dụng bị ngắt giữa chừng và khởi động lại trỏ vào **cùng `checkpointLocation`**, Spark đối chiếu `offsets/` và `commits/` để xử lý nốt batch dang dở hoặc chỉ đọc các tệp mới chưa ghi trong `sources/`, bảo đảm **không bỏ sót và không ghi trùng dữ liệu (exactly-once)**.

### 5.3. Lỗi/Cảnh báo thực tế gặp phải và cách xử lý

**Bảng 6: Nhật ký cảnh báo và phòng tránh lỗi trong quá trình chạy Lab 02**

| Cảnh báo / Rủi ro | Nguyên nhân | Cách xử lý đã áp dụng |
| :--- | :--- | :--- |
| `WARN ResolveWriteToStream: spark.sql.adaptive.enabled is not supported in streaming` | Adaptive Query Execution (AQE) không áp dụng cho Streaming DataFrame | Spark tự động tắt AQE riêng cho query streaming; không ảnh hưởng tính đúng đắn |
| `WARN ProcessingTimeExecutor: Current batch is falling behind` (trong E1) | Ở batch `#0`, khởi tạo JVM/Parquet sink mất `2.2–3.8s`, vượt `trigger=1s` | Thực hiện bước warm-up trước khi đo và ghi nhận rõ ở phần phân tích độ trễ E1 |
| Rủi ro `FileAlreadyExists` / xung đột checkpoint khi chạy lại | Chạy job mới khi job cũ chưa `stop()` hoặc dùng chung checkpoint cho dữ liệu mới | Đảm bảo `query.stop()` trong khối `finally`; tách thư mục riêng (`stream/e1_*`) cho từng thí nghiệm |
| Khôi phục trạng thái chuẩn sau khi kiểm thử `15×` và `maxFilesPerTrigger=2` | Các lần chạy thay đổi cá nhân ghi đè `lake/scale_demo` và `stream/*` | Chạy lại cấu hình chuẩn cuối cùng (`10×`, `maxFilesPerTrigger=1`) và lưu riêng JSON thử nghiệm vào `reports/lab2/` |

---

## 6. Nhiệm vụ mở rộng (E1 & E2)

### 6.1. E1 — Thí nghiệm micro-batch: Kịch bản `4×30` và `6×20`
- **Điều kiện tương đương (`scripts/lab2_e1_microbatch.py`):** Cả hai kịch bản đều phát **cùng 120 sự kiện đầu** của `hour.csv` với **cùng tốc độ nguồn 20 events/giây** (tổng thời gian phát ~`6.0 s`: `4×30` phát mỗi `1.5 s`, `6×20` phát mỗi `1.0 s`), cùng `trigger(processingTime='1 second')`, `maxFilesPerTrigger=1`, thư mục inbox/checkpoint/outbox riêng (`stream/e1_4x30`, `stream/e1_6x20`), tiến trình JVM độc lập đã warm-up `spark.range(0,100).count()` và lặp **3 lần**.

**Bảng 7: Kết quả so sánh E1 giữa kịch bản `4×30` và `6×20` (120 sự kiện, lặp 3 lần)**

| Kịch bản | Số batch | Events/batch | `Emit` median (s) | `Drain` median (s) | `End-to-End` median (s) | Tổng `triggerExec` median (ms) | Tệp Parquet đầu ra (bytes) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`4×30`** | `4` | `30, 30, 30, 30` | `6.0230` | `1.8147` | `7.8380` | `2914` *(lượt 1: `1554`)* | `4` tệp (`14.717` B) |
| **`6×20`** | `6` | `20, 20, 20, 20, 20, 20` | `6.0343` | `1.6862` | `7.7167` | `2023` *(lượt 3: `2010`)* | `6` tệp (**`19.400`** B) |

![Hình 7: Biểu đồ so sánh micro-batch 4×30 và 6×20 (E1)](figures/lab2_e1_microbatch.png)
*Hình 7: Số sự kiện mỗi micro-batch và thời gian phát / end-to-end / tổng thời gian xử lý Spark giữa `4×30` và `6×20` (median 3 lần lặp).*

*Phân tích độ trễ (Bảng 7 & Hình 7):*
1. **Chi phí cố định mỗi micro-batch lấn át kích thước dữ liệu nhỏ:** Ở trạng thái ổn định (từ batch `#1` trở đi), `4×30` mất `246–264 ms/batch` còn `6×20` mất `236–252 ms/batch` (trong đó riêng `walCommit` checkpoint đã chiếm `35–36 ms` và `addBatch` Parquet sink chiếm `91–107 ms`). Do đó `6×20` phải gánh **6 lần overhead** thay vì 4 lần ở trạng thái ổn định (`6 × ~243 ms` vs `4 × ~253 ms`), đồng thời sinh ra **nhiều tệp nhỏ hơn** làm dung lượng Parquet tăng `+31.8%` (`19.400 B` so với `14.717 B`).
2. **Biến động JIT/GC cục bộ ở lần chạy đầu:** Trong thực nghiệm, lượt 2 và 3 của `4×30` gặp trễ cục bộ ở batch đầu (`2914 ms` và `4482 ms`, kèm cảnh báo `falling behind` của `ProcessingTimeExecutor`), khiến median `sum_trigger_exec_ms` của `4×30` cao hơn dù chỉ chạy 4 batch; trong khi ở lượt 1 ổn định (`1554 ms`), `4×30` nhanh hơn `6×20` (`2010–2023 ms`) đúng như lý thuyết.
3. **Đánh đổi buffering vs overhead:** Gom 20 sự kiện/tệp (`6×20`) giảm độ trễ chờ gom tại producer từ `1.5 s` xuống `1.0 s`, nhưng làm tăng số tệp nhỏ và chi phí commit checkpoint gấp 1.5 lần.

### 6.2. E2 — Thí nghiệm quy mô và lưu trữ: `1×`, `5×`, `10×`
- **Thiết lập (`scripts/lab2_e2_scale.py`):** Chuẩn bị 3 thư mục `lake/e2_scale_{1,5,10}x` có **cùng schema**, **cùng 4 tệp Snappy Parquet**; chạy cùng truy vấn tổng hợp `SELECT yr, mnth, weathersit, COUNT(*), ROUND(AVG(cnt),2), MAX(cnt) ... GROUP BY yr, mnth, weathersit ORDER BY yr, mnth, weathersit` (72 nhóm đầu ra) trong JVM riêng, 1 lần warm-up + **3 lần đo chính thức**.

**Bảng 8: Kết quả đo dung lượng Parquet và thời gian truy vấn (median 3 lần) ở quy mô `1×`, `5×`, `10×`**

| Quy mô | Số dòng | Dung lượng Parquet (bytes) | Dung lượng (MB) | Tỉ lệ dung lượng | Byte / dòng | 3 lần chạy (giây) | **Median (giây)** |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- | :---: |
| **`1×`** | `17.544` | `814.458` | `0.7767` | `1.00×` | `46.42` | `0.1769, 0.1540, 0.1432` | **`0.1540`** |
| **`5×`** | `87.720` | `2.986.275` | `2.8479` | `3.67×` | `34.04` | `0.1888, 0.1595, 0.1458` | **`0.1595`** |
| **`10×`** | `175.440` | `5.342.888` | `5.0954` | `6.56×` | `30.45` | `0.1716, 0.1507, 0.1418` | **`0.1507`** |

![Hình 8: Biểu đồ so sánh dung lượng Parquet và thời gian truy vấn E2 (1×, 5×, 10×)](figures/lab2_e2_scale_storage_time.png)
*Hình 8: Dung lượng Parquet (MB, byte/dòng) và thời gian truy vấn median (kèm min–max qua 3 lần chạy) trên dữ liệu nhân bản `1×`, `5×`, `10×`.*

*Phân tích (Bảng 8 & Hình 8):*
1. **Dung lượng tăng chậm hơn số dòng (sub-linear):** Số dòng tăng `5×` và `10×`, nhưng dung lượng Parquet chỉ tăng **`3.67×`** và **`6.56×`** (mức byte/dòng giảm từ `46.42` xuống `30.45 B/dòng`). Nguyên nhân là chi phí header/footer của 4 tệp Parquet được phân bổ đều hơn và dữ liệu lặp lại giúp Dictionary Encoding + RLE + Snappy nén hiệu quả hơn.
2. **Thời gian thực thi phẳng (~`0.151–0.160 s`):** Toàn bộ dữ liệu `0.78–5.10 MB` nằm gọn trong bộ nhớ đệm trang của macOS và truy vấn chỉ đọc 4 cột dạng cột (columnar projection pushdown), nên thời gian ~`0.15 s` chủ yếu là **chi phí lập lịch driver, shuffle 4 partition và `collect()`** hơn là đọc dữ liệu. Do đó **không được coi bản sao `5×`, `10×` là mẫu quan sát độc lập hay bằng chứng hiệu năng cluster thực**.

---

## 7. Kết luận, Tài liệu tham khảo, Khai báo AI và GitHub
- **Kết luận:** Đã hoàn thiện pipeline Batch Ingestion (CSV → Bronze Parquet phân vùng `yr, mnth`), truy vấn Spark SQL kèm kiểm chứng `PartitionFilters`, luồng Spark Structured Streaming (4 × 30 sự kiện = 120 events với checkpoint), hoàn thành cả 5 yêu cầu tự thực hiện và 2 thí nghiệm mở rộng E1, E2 trên `local[2]`.
- **Tài liệu tham khảo:**
  1. Đề cương & Hướng dẫn Lab 02 — Học phần Khai phá dữ liệu nâng cao, PTIT 2026.
  2. Apache Spark 3.5.10 SQL & Structured Streaming Guide: https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html
  3. Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894` (CC BY 4.0).
- **Khai báo sử dụng AI & Phân định phần mã:**
  - *Mã có sẵn (Starter gốc):* `scripts/common.py`, `scripts/generate_data.py` và khung cơ sở của `scripts/lab2_batch.py`, `scripts/lab2_query.py`, `scripts/lab2_stream.py`.
  - *Phần tự viết / tùy chỉnh & AI hỗ trợ:* Mở rộng `lab2_batch.py` (in schema, đo dung lượng thư mục, hỗ trợ `--scale 15`), `lab2_query.py` (truy vấn nhóm `hr` và `weathersit`, xuất JSON và biểu đồ cột), `lab2_stream.py` (hỗ trợ `--max-files-per-trigger`, log `recentProgress`), cùng 2 script mở rộng tự viết `scripts/lab2_e1_microbatch.py` và `scripts/lab2_e2_scale.py`. Trợ lý AI hỗ trợ hoàn thiện mã mở rộng, trực quan hóa dữ liệu và biên tập báo cáo; toàn bộ lệnh, JSON và biểu đồ được thực thi kiểm chứng trực tiếp trên máy cá nhân.
- **Thông tin GitHub nộp bài:**
  - Repository: `https://github.com/coder-TuAnh/ADM-2026-B26CHHT009`
  - Tag: `lab02` (mã commit đầy đủ đối chiếu qua `git rev-parse HEAD` khi nộp trên LMS).
