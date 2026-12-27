# Dữ liệu đầu vào (Data Provenance)

## Nguồn được chọn cho cả 4 Lab: Phương án A — Dữ liệu mô phỏng (Synthetic)

- **Tệp dữ liệu**: `data/raw/hour.csv`
- **Nguồn / Trình tạo**: Được tạo sẵn bằng `scripts/generate_data.py` với `seed = 2026` (không truy cập mạng).
- **Ngày kiểm tra / xác nhận**: 2026-12-12
- **Quy mô**: 17.544 dòng dữ liệu theo giờ (tổng 17.545 dòng gồm 1 dòng tiêu đề), 17 cột, giai đoạn 2011-01-01 đến 2012-12-31.
- **Giấy phép & Phạm vi sử dụng**: Dữ liệu nhân tạo phục vụ học tập và thực hành kỹ thuật trên máy cá nhân (local); **không phải dữ liệu quan sát thực tế** và không dùng để suy rộng thành kết luận hành vi người dùng thật.
- **Đảm bảo tính nhất quán**: Giữ nguyên tệp `data/raw/hour.csv` này cho cả 4 Lab; không chạy `scripts/generate_data.py --force` nếu chuyển sang dữ liệu thật.

## Tham chiếu nguồn dữ liệu UCI gốc (nếu đối chiếu / thay thế sang Phương án B)

- **Tên bộ dữ liệu**: Bike Sharing Dataset
- **Trích dẫn**: Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: `10.24432/C5W894`.
- **URL**: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset
- **Giấy phép**: CC BY 4.0 (17.379 dòng, 17 cột).

## Lưu ý về dữ liệu nhân bản & Streaming mô phỏng (Lab 2)

- Thư mục `lake/scale_demo` (mặc định `10× = 175.440` dòng; kiểm thử `15× = 263.160` dòng) và các tập `lake/e2_scale_{1,5,10}x` trong E2 là bản sao nhân bản từ dữ liệu gốc bằng `crossJoin(range)` chỉ nhằm kiểm thử kỹ thuật trên `local[2]`, **không phải các quan sát độc lập** và **không phải Big Data thực tế**.
- Luồng `stream/inbox/*.json` (`120` sự kiện đầu tiên từ `data/raw/hour.csv`) là cơ chế phát lại tệp cục bộ mô phỏng gần thời gian thực, không phải Kafka broker production.
