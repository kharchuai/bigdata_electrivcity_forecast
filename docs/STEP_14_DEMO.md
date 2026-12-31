# Step 14 — Demo và phục hồi

`scripts/run_demo.py` là entrypoint chạy từ máy host có Python 3.10, PyYAML và Docker Compose. Script gọi các CLI ứng dụng trong Spark runner. Một prefix và ngày demo xác định lượt mô hình và dự báo mới. Với `reload`, history/replay/actual cũng được tạo riêng; với `reuse`, các pha mô hình dùng lại run/snapshot dữ liệu cũ. Nhật ký dùng JSON từng dòng. Trạng thái tiến độ lưu trong thư mục artifacts của run và đối chiếu với `ops.job_runs` khi tiếp tục một giai đoạn.

## Chạy demo

```powershell
docker compose build spark
python scripts/run_demo.py --config artifacts/step14-20261214/demo.yaml --date 2013-12-31 --end-date 2014-01-01 --phase full --data-mode reload --speed 0
python scripts/run_demo.py --config artifacts/step14-20261214/demo.yaml --date 2013-12-31 --end-date 2014-01-01 --phase recovery --speed 0
```

Ngày và ngày kết thúc mặc định lấy từ YAML. `--date` và `--end-date` ghi đè hai giá trị đó. `--run-prefix` chọn nhóm run mới. `--speed 0` phát thông điệp ngay. Các giá trị dương điều chỉnh nhịp từ `demo.replay_sleep_seconds`. Cấu hình mẫu nghiệm thu dùng hai hộ có đủ dữ liệu trong 10 ngày lịch sử, ngày demo và giờ sau nửa đêm. Dòng CSV được trích từ tệp gốc và có bảng đối chiếu số dòng trong artifacts. Ở nhánh reload, runner mount thư mục CSV nguồn chỉ đọc; nhánh reuse không mount thư mục này.

Luồng nạp nguồn (`--data-mode reload`) kiểm tra bảng nguồn và topic, nạp lịch sử, xử lý Silver, huấn luyện hoặc sử dụng model ghim, sau đó phát và ingest riêng hai phase `replay` và `actual`. Forecast đọc 24 origin theo đồng hồ nguồn sau khi cả hai cửa sổ Silver đã đủ mẫu. Nếu dùng model pin, YAML phải khai báo history run, snapshot và cohort hash tương thích với manifest. Nếu huấn luyện, artifact mới nằm dưới `step14/<run>/models` và dùng `report_only`.

Mặc định `--data-mode auto` chọn dữ liệu tương thích từ state cũ, nếu có, để bỏ qua quét CSV và ingest. `--data-mode reuse` bắt buộc dùng dữ liệu HDFS/Iceberg có sẵn và vẫn chạy lại feature/train/predict. Xem [vòng đời dữ liệu](DATA_REUSE.md); model của lượt trước không được dùng lại khi `model.version` là null. Các ca recovery cần dữ liệu thử riêng được nạp bằng `reload`.

Khi một giai đoạn gián đoạn, giữ nguyên config và prefix rồi gọi `--phase history`, `--phase stream` hoặc `--phase forecast` tương ứng. Ở nhánh reload, `stream` tiếp tục với checkpoint riêng của run; ở nhánh reuse, `stream` chỉ xác minh các snapshot nguồn đã ghim. Khi kết thúc `full`, `forecast` hoặc `recovery`, script dừng các dịch vụ nguồn của chế độ chạy, trừ khi có `--keep-services`: nhánh nạp nguồn dùng PostgreSQL, Kafka, namenode, datanode; nhánh reuse dùng PostgreSQL, namenode, datanode. Metadata Airflow và trạng thái pause của DAG thuộc môi trường Step 13.

## Các ca phục hồi

| Ca | Cách kiểm tra |
| --- | --- |
| Duplicate | Phát lại cùng giờ actual sau khi đã có `GENERATED`, đối chiếu Silver và checksum ba bảng forecast/status. |
| Missing | Giữ thiếu giờ actual qua nửa đêm, kiểm tra `WAITING_FOR_DATA` cùng `missing_intervals`, sau đó backfill và xác nhận cập nhật lên `GENERATED`. |
| Restart | Chờ Spark commit batch đầu, gửi SIGTERM tới đúng container ingest thử nghiệm, phát nốt mẫu và đối chiếu offset khi khởi động lại trên cùng checkpoint. |
| Retry | Gọi lại cùng origin, snapshot và model, đối chiếu metric và số dòng mới bằng 0. |

Thư mục `artifacts/step14-20261214/` chứa log theo giai đoạn, log recovery theo ca, dấu vân tay bảo toàn và kết quả `verification.json`.

## Nghiệm thu ngày 14/12/2026

Run `london-demo-2013-12-31-step14-forecast` xử lý đủ 24 mốc ngày 31/12/2013 cho hai hộ Low Carbon London. Lịch sử gồm 960 mẫu nửa giờ và 480 giờ Silver hoàn chỉnh. Cửa sổ replay gồm 96 mẫu, cửa sổ actual bổ sung gồm 4 mẫu. Demo ghi 48 prediction, 48 actual và 48 trạng thái `GENERATED`. MAE là 0,162460 kW và RMSE là 0,209614 kW. Model XGBoost của demo lưu trong namespace Step 14 với `promoted=false`.

| Ca | Kết quả |
| --- | --- |
| Duplicate | Phát lại 4 thông điệp, thêm 0 dòng Silver hợp lệ. Dữ liệu prediction, actual và status cho cùng origin có cùng checksum. |
| Missing | Hai trạng thái ở origin 23:00 ghi chính xác các mốc actual còn thiếu 00:30 và 01:00. Backfill thêm 2 actual, chuyển cả hai trạng thái sang `GENERATED` và thêm 0 prediction. |
| Restart | SIGTERM làm attempt đầu kết thúc với lỗi được ghi nhận. Attempt sau mở cùng checkpoint, đọc offset `[57,58)` ở phân vùng 0 và 2, thêm đúng 2 mẫu sau pha gián đoạn và commit batch 1. |
| Retry | Cùng origin, snapshot và model cho cùng metric, thêm 0 prediction, 0 actual và cập nhật 0 status. |

Suite phát hiện 145 test. 112 test đạt gồm 5 test Recovery, 33 test tích hợp opt-in được bỏ qua trong lượt hồi quy. Bốn ca recovery ở trên được chạy riêng trên stack thật qua `--phase recovery`.

Kiểm tra cuối cho kết quả PASS. Run Step 11 và Step 13 giữ nguyên số dòng và checksum, các file Iceberg thuộc run cũ khớp snapshot baseline, hai DAG giữ `paused` với cùng số lượt chạy và hai checkpoint baseline còn nguyên. Docker Compose đã dừng bốn dịch vụ nguồn và xác nhận đủ bốn volume dữ liệu.
