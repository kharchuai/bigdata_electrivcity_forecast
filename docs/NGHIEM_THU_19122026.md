# Nghiệm thu dự báo điện ngày 19/12/2026

Tài liệu này giữ biên bản và số liệu nghiệm thu lịch sử. Lệnh vận hành hiện tại và cách tách dữ liệu HDFS khỏi lượt feature/train/predict mới được cập nhật tại [DATA_REUSE.md](DATA_REUSE.md) và [README](../README.md); không cần ingest lại nguồn mỗi lần đổi model.

**Luồng CSV → HDFS/Iceberg → Spark XGBoost → Kafka → PostgreSQL → dbt đạt sau khi tiếp tục từ checkpoint.** Hai hộ có đủ 48 cặp, MAE 0,020257 kW và RMSE 0,028956 kW. Đây là kết quả chạy Docker trên CSV tổng hợp của dự án. Hai DAG chưa chạy trên Airflow Scheduler và chưa đo tải benchmark trong lượt này.

| Thông tin | Giá trị |
|---|---|
| Mã dự báo | `accept-191909-demo-2013-12-31-step14-forecast` |
| Cấu hình | `configs/demo-portable.yaml`, tốc độ replay 0 |
| Đầu vào | `data/demo/LCL-June2015v2_0.csv`, 42.447 byte, MAC900001 và MAC900002 |
| Khoảng lịch sử | 21/12 đến hết 30/12/2013 |
| Mốc phát | 00:00–23:00 ngày 31/12/2013 theo đồng hồ nguồn |
| Phiên bản | `spark_xgboost-20131231T000000-s2013744314735962648-93485eee` |
| Thời gian | Bắt đầu chuẩn bị khoảng 19:09, dbt test xong lúc 21:50 giờ Việt Nam. Thời gian này gồm cả khởi động và phục hồi, không dùng làm benchmark. |

## Bảng nghiệm thu

| Bước | Tiêu chí và kết quả | Bằng chứng trong gói log |
|---|---|---|
| Khởi tạo | HDFS có 5 thư mục, Kafka 3 partition, PostgreSQL và 5 bảng Iceberg sẵn sàng | `hdfs-init-retry.log`, `kafka-init-retry.log`, `init-retry.log` |
| Nạp dữ liệu | Quét 1.060 dòng, lấy 960 dòng lịch sử, 96 dòng replay và 4 dòng actual | `stages.json` |
| Silver | Đủ 480 giờ-hộ, 0 chờ, 0 cách ly | `spark/history-process.log` |
| Huấn luyện | MAE tập test 0,022527 kW, RMSE 0,032638 kW. Mô hình chỉ dùng cho lượt demo | `spark/training.log` |
| Kafka và Spark Streaming | 96 tin → 48 giờ-hộ, 4 tin bổ sung → 2 giờ-hộ. Cả hai luồng có 0 chờ, 0 cách ly | `stages.json`, `actual-commit.json` |
| Dự báo | 2 hộ × 24 mốc = 48 dự báo, 48 actual, 48 GENERATED | `forecast.log`, `pairs.csv` |
| dbt Step 12 | Build 33/33, test 31/31, rebuild 33/33. 9 dòng chi tiết và kết quả chạy lại khớp | `fixture/`, `fixture.log` |
| dbt trên dữ liệu vừa chạy | Build 33/33, test 31/31. Không cảnh báo, lỗi hay bỏ qua trong hai lệnh dbt | `dbt-build.log`, `dbt-test.log` |
| Đối soát | 48/48 cặp, 0 sai giờ, 2 cặp qua nửa đêm. MAE và RMSE khớp trong 10⁻⁹ kW | `check.sql`, `reconciliation.json`, `verification.json` |
| Theo dõi | 8/8 job trong ops.job_runs có trạng thái SUCCESS. Phiên CLI đầu bị lỗi sau khi ghi actual | `jobs.csv`, `demo.log`, `stream.log` |
| Airflow và benchmark | Kiểm tra được đầu vào 24 giờ bằng build_job, đọc được snapshot bằng demo_baseline. Đạt 18/18 kiểm thử Python | `tests.log`, `verification.json` |

## Đối soát giờ mục tiêu

dbt ghép theo mã lượt, hộ, đầu và cuối khoảng mục tiêu. Để kiểm tra độc lập, truy vấn `check.sql` tính lại hai biên bằng giờ phát cộng 1 giờ và cộng 2 giờ. Chỉ nhận actual có hai mẫu. Sau đó so từng actual với view dbt và so các chỉ số tổng hợp. Phép tính từ CSV kiểm tra thêm tính duy nhất của 48 khóa hộ–giờ phát.

| Nguồn | Cặp | MAE (kW) | RMSE (kW) |
|---|---:|---:|---:|
| Spark | 48 | 0,020257049208 | 0,028956147217 |
| PostgreSQL tính theo giờ phát + 1 | 48 | 0,020257049208 | 0,028956147217 |
| dbt theo ngày phát | 48 | 0,020257049208 | 0,028956147217 |
| Tính lại từ CSV | 48 | 0,020257049208 | 0,028956147217 |

Dự báo lúc 23:00 ngày 31/12 ghép actual từ 00:00 đến 01:00 ngày 01/01/2014. Hộ MAC900001 dự báo 0,228823 kW, thực tế 0,209 kW. Hộ MAC900002 dự báo 0,338843 kW, thực tế 0,335 kW. Hai dòng này vẫn thuộc báo cáo ngày phát 31/12.

## Sự cố và phạm vi kết luận

- Kiểm tra HDFS quá thời gian, một số tiến trình Java tồn tại sau khi kiểm tra kết thúc. Dùng cấu hình Compose tạm để giãn tần suất kiểm tra và giới hạn luồng Java. Các dịch vụ được tạo lại trên volume cũ, kể cả PostgreSQL khi không có kết nối khách khác. Không xóa volume.
- Máy có khoảng 8 GB RAM. Windows từng báo chỉ còn khoảng 10 MB trống. Spark có lỗi RPC lúc khởi động, Kafka có lần hết thời gian chờ, PostgreSQL ghi nhận các lần phục hồi. Chưa đủ bằng chứng để kết luận nguyên nhân PostgreSQL đóng kết nối.
- CLI dừng sau khi ghi actual. Đã kiểm tra trạng thái SUCCESS, 4 dòng mới và snapshot `5526122291954915468` trong PostgreSQL. Chạy tiếp phase stream nhận sự kiện resume, sau đó phase forecast trả demo_complete. Bảng jobs chỉ có một lần ingest actual. Đây là tình huống phục hồi thực tế, chưa kiểm hết bốn ca phục hồi riêng của dự án.
- Đã dừng build Airflow khi máy quá tải. Không xác nhận scheduler, kiểm thử tải sản xuất hay độ ổn định dài hạn. Sau khi thu log, đã dừng Kafka, DataNode và NameNode như lúc bắt đầu, giữ PostgreSQL để xem báo cáo. Các tệp cấu hình tạm trong gói log chỉ ghi lại môi trường nghiệm thu.

## Tái chạy và trình bày

Xem [hướng dẫn chuẩn bị Docker](../README.md) và [lệnh chạy từng phase](DEMO_ACCEPTANCE.md). Dùng prefix mới cho lượt mới. Lượt này có log gốc tại `artifacts/portable-demo/accept-191909-demo-2013-12-31-step14/` và kết quả tổng hợp tại `artifacts/accept-191909/`. Không dùng lại prefix đã hoàn tất để chạy full.

Để xem báo cáo đã lưu mà không chạy Spark lại, dùng PowerShell ở thư mục dự án khi PostgreSQL đang hoạt động.

```powershell
docker compose exec -T postgres psql -U electricity -d electricity -c "select forecast_date, matched_prediction_rows, mae_kw, rmse_kw from dbt_reporting.forecast_metrics_daily where run_id='accept-191909-demo-2013-12-31-step14-forecast';"
```

**Kịch bản 3 phút** — Phút đầu mở `stages.json`, giải thích 960 + 96 + 4 dòng. Phút thứ hai mở hai dòng cuối `pairs.csv`, chỉ ra giờ mục tiêu qua nửa đêm và so chỉ số với `reconciliation.json`. Phút cuối mở `jobs.csv` và `stream.log` để giải thích cách tiếp tục từ snapshot sau sự cố. Kết thúc bằng phạm vi Airflow và benchmark đã kiểm tra.
