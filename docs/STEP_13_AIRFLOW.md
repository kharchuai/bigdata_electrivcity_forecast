# Step 13 — Orchestration Airflow

Vòng đời dữ liệu: DAG train/forecast đọc run và snapshot đã ghim. Script host có chế độ tự dùng lại dữ liệu, vẫn chạy mới feature/train/predict; việc chọn dataset đó không tự trigger DAG Airflow. Xem [DATA_REUSE.md](DATA_REUSE.md).

Airflow 3.4.1 chạy trên Python 3.12 với LocalExecutor. Task gọi cùng CLI Python mà Spark runner sử dụng. Image dùng Java 17, Spark 4.1.3, các JAR Iceberg/JDBC và một virtualenv riêng cho dependency của ứng dụng. Metadata Airflow nằm trong database `airflow_metadata` của service `airflow-postgres`. Scheduler dùng network `pipeline` để kết nối PostgreSQL ứng dụng và HDFS. UI theo `.env.example` ở `http://127.0.0.1:28080`; cổng lấy từ `AIRFLOW_PUBLISHED_PORT` trong `.env`. Compose dùng fallback `18080` nếu biến này chưa được đặt.

## DAG và dữ liệu đầu vào

| DAG | Lịch UTC | Thứ tự task |
| --- | --- | --- |
| `electricity_training` | `0 0 2 2,5,8,11 *`, catchup lịch sử | `validate_inputs` → `check_inputs` → `retrain_model` |
| `electricity_hourly_forecast` | `0 * * * *`, catchup tắt | `validate_inputs` → `check_inputs` → `generate_forecast` |

Hai DAG khởi tạo ở trạng thái paused và giới hạn một run hoạt động cho mỗi DAG. LocalExecutor giới hạn một task cùng lúc. Readiness là bước chỉ đọc và có một retry. Forecast có một retry với cùng origin, model, snapshot và checksum cấu hình. Training không tự retry task xuất model vì mỗi lượt CLI tạo phiên bản mới. Khi một lượt training gián đoạn, kiểm tra log và manifest HDFS trước khi chạy lại.

Training nhận `run_id` của dữ liệu lịch sử, `hourly_snapshot_id`, `cutoff` và tên `config`. Lượt theo lịch đọc Variables `LOW_CARBON_LONDON_RUN_ID` và `LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID` rồi lấy ngày cuối interval UTC làm ngày cutoff theo đồng hồ nguồn. Readiness tìm lần xử lý lịch sử thành công đúng snapshot và kiểm tra cả ba tập dữ liệu trước khi fit. CLI lưu model với `promoted=false`.

Forecast nhận `run_id` riêng cho mốc, `forecast_origin`, `history_hourly_snapshot_id`, `replay_hourly_snapshot_id`, `actual_hourly_snapshot_id`, `model_version` và tên `config`. Snapshot lịch sử, snapshot replay và model phải khớp cấu hình được mount chỉ đọc. Snapshot actual có thể là `null`, nghĩa là lượt đơn-origin không lấy snapshot bổ sung cho giờ qua nửa đêm. Với lịch tự động, Variable `LOW_CARBON_LONDON_FORECAST_SCHEDULE` chứa payload theo key `data_interval_end` UTC dạng ISO-8601. Mỗi payload cung cấp riêng origin London không có timezone. Đầu vào không hợp lệ dừng tại task validate hoặc readiness. Dữ liệu nghiệp vụ thiếu được ghi theo trạng thái forecast hiện có.

CLI `forecast-generate` nhận `--forecast-origin 2013-12-31T23:00:00` để chọn một mốc và `--actual-hourly-snapshot-id 2331023216305604460` khi cần actual bổ sung. Lệnh mặc định tiếp tục xử lý toàn bộ origin theo YAML. `--check-only` của cả hai lệnh kiểm tra đầu vào trước khi công bố kết quả.

## Khởi động và kiểm tra

Đặt `AIRFLOW_METADATA_PASSWORD`, `AIRFLOW_METADATA_CONN`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY`, `AIRFLOW_LOCAL_ADMIN_PASSWORD` trong một env file riêng ngoài repository. Connection URI trỏ tới database `airflow_metadata` trên service `airflow-postgres`. Dùng `ELECTRICITY_AIRFLOW_CONFIGS` để chỉ định thư mục cấu hình sẽ được mount chỉ đọc vào scheduler. Ví dụ PowerShell khi `$airflowEnv` trỏ tới tệp đó:

```powershell
$af = @('compose', '--env-file', '.env', '--env-file', $airflowEnv, '--profile', 'airflow')
docker @af build airflow-scheduler
docker @af up -d --wait --wait-timeout 240 airflow-api-server airflow-dag-processor airflow-scheduler
docker @af exec -T airflow-scheduler airflow dags list
docker @af exec -T airflow-scheduler airflow dags list-import-errors
```

Với ca kiểm thử hồi cứu, dùng `airflow dags test --use-executor` và truyền JSON cấu hình của run cô lập. Chạy CLI với cùng tham số trước, sau đó đối chiếu trạng thái task Airflow, các attempt trong `ops.job_runs`, bản ghi forecast/actual, provenance và manifest model. Training CLI và Airflow xuất hai phiên bản riêng trong namespace HDFS thử nghiệm. So sánh nguồn, cutoff, tập dữ liệu và metrics giữa hai artifact.

## Nghiệm thu ngày 14/12/2026

- Airflow nhận cả hai DAG và báo 0 lỗi import. API server, scheduler, DAG processor và PostgreSQL metadata qua healthcheck. Cả hai ca hồi cứu chạy đủ ba task thành công bằng `airflow dags test --use-executor`. Scheduler vẫn giữ DAG paused để kiểm chứng một mốc có kiểm soát.
- Ca forecast `london-forecast-20131231-step13-01` chọn origin 23:00 ngày 31/12/2013 theo đồng hồ London. CLI xếp 50 dự báo vào target `[2014-01-01 00:00, 01:00)` và ghi 50 actual đủ mẫu, 50 trạng thái `GENERATED`. Lượt Airflow cho cùng MAE 0,146294 kW, RMSE 0,238148 kW, cùng bộ snapshot và ghi thêm 0 dòng. Đối chiếu độc lập trong PostgreSQL thấy cùng checksum trên prediction, actual và status giữa hai lượt.
- Ca training đọc snapshot `6644567837513832446` tại cutoff `2013-12-31T00:00:00` với cửa sổ thử 10 ngày. Train, validation và test lần lượt có 1.150, 1.150 và 1.200 dòng. Hai lượt xuất hai phiên bản trong namespace HDFS riêng `/electricity-step13-20261214`, cùng test MAE 0,226241 kW và RMSE 0,429215 kW. Cả hai trả `promoted=false`.
- Ca thiếu cấu hình thất bại ở `validate_inputs`. Hai task sau có trạng thái `upstream_failed` và database ứng dụng có 0 run nghiệp vụ từ ca này.
- Kiểm tra trước và sau khớp checksum các bản ghi PostgreSQL đã có, định nghĩa view dbt, model HDFS, checkpoint và offset Kafka. Snapshot hiện hành của cả năm bảng Iceberg cũng khớp bằng chứng Step 11.
- Spark runner phát hiện 140 test. 107 test đạt và 33 test tích hợp opt-in được bỏ qua trong lượt hồi quy. Bằng chứng dạng JSON nằm tại `artifacts/step13-20261214/verification.json`.
