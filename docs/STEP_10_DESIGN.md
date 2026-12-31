# Step 10 — Replay Kafka và xử lý streaming

Vận hành hiện tại: dữ liệu Bronze/Silver trên HDFS có thể được dùng chung cho nhiều lượt mô hình mới. `run_demo.py` mặc định chọn dữ liệu tương thích nếu có; `--data-mode reuse` bắt buộc dùng dữ liệu đã lưu. CSV/Kafka chỉ được nhập khi chọn `--data-mode reload` hoặc chế độ `auto` chưa tìm được bộ phù hợp. Feature, train và predict vẫn chạy mới. Các lệnh ingest và số liệu nghiệm thu trong tài liệu này mô tả bước tạo dữ liệu; xem [DATA_REUSE.md](DATA_REUSE.md) cho quy trình dùng lại.

## Run và cửa sổ

Run mới lưu cấu hình qua `ops.runs`. File override riêng giữ 367 ngày lịch sử và dùng `demo.date: "2013-12-31"`, `demo.end_date: "2014-01-01"` cùng một giờ actual. Các mốc và run ID trong phần này thuộc lượt nghiệm thu Step 10; khi vận hành hiện tại, dùng profile và snapshot của máy bạn theo [DATA_REUSE.md](DATA_REUSE.md). Tham chiếu lịch sử bằng run `london-training-367d-20131231-check`, snapshot giờ `6644567837513832446` và hash cohort `ed8e70060906a9215552d014f3fd711d4fc49eb9c5f2c0614ab393289c7d12ba`. Cohort và checksum CSV lấy từ manifest HDFS, có đối chiếu với metrics PostgreSQL.

Replay lấy `reading_end` trong `(2013-12-31 00:00, 2014-01-01 00:00]`. Actual lấy `(2014-01-01 00:00, 2014-01-01 01:00]`. Runner thực tế chỉ phát replay. Phần actual có thể chạy trong run có cấu hình cho phép, sau khi được giao thực hiện.

## Producer và consumer

- `stream-replay` xác minh tên, kích thước và SHA-256 nguồn. Dùng cùng parser CSV và biên thời gian của batch, sắp xếp theo thời điểm đo rồi provenance. Kafka key là mã hộ. Producer dùng Kafka Java client từ JAR Spark hiện có và đợi xác nhận `acks=all`. `--dry-run` chỉ đọc và đếm số message/khóa. `--speed 0` bỏ khoảng chờ.
- Payload JSON v1 mang `run_id`, mã hộ, giờ kết thúc, kWh dưới dạng chuỗi thập phân gốc hoặc null cùng lý do, URI tệp, số dòng, phase và thời điểm phát. Giữ `run_id` trong đúng một Kafka header để định tuyến cả JSON hỏng. Khi payload và header lệch nhau, quarantine theo run sở hữu header. Bản ghi thiếu header sở hữu được bỏ qua trong run này.
- `stream-ingest` dùng Spark Structured Streaming với `availableNow` hoặc processing-time. Mỗi run/query có checkpoint HDFS riêng và một tiến trình ghi. `foreachBatch` MERGE Bronze theo SHA-256 của topic/partition/offset. Sau khi ghi Bronze, đọc snapshot của chính run để phục hồi giá trị gốc khi chống trùng và tiếp tục được nếu lần trước dừng giữa các lần MERGE.
- Dùng logic Step 07 cho đổi kWh sang kW, phân giải xung đột và lưới hai mốc. Giữ nguyên giá trị 0. Quarantine giữ nguyên Kafka payload và kèm provenance. `WAITING_FOR_DATA` chỉ được cập nhật khi số mẫu hợp lệ tăng. Giờ đã `COMPLETE` được giữ.
- Mỗi lần chạy consumer có attempt trong `ops.job_runs`. Lưu khoảng offset theo partition, snapshot dưới dạng chuỗi, batch đã xử lý và số dòng. Checkpoint chỉ tiến sau khi callback kết thúc. Các MERGE theo khóa cho phép phát lại hoặc chạy lại phần đã ghi một phần.

## Kiểm chứng

Dùng topic riêng cho fixture với 2–3 hộ và run test mới. Dùng topic hiện có cho lượt thật 50 hộ, giới hạn theo run header và checkpoint mới. Xác minh biên, 0 kW, giờ thiếu rồi đủ mẫu, giá trị mâu thuẫn, payload lỗi, chạy lại cùng checkpoint và công thức trung bình giờ. Lượt thật dự kiến 2.400 khóa số đo và 1.200 giờ hoàn chỉnh. Số sự kiện Bronze có thể cao hơn nếu có dòng nguồn trùng.

Phạm vi dừng ở Bronze, Silver, quarantine, checkpoint và metadata job. Bảng dự báo, actual nghiệp vụ, Gold, dbt và Airflow thuộc các bước khác.

## Chạy trên môi trường đã khởi tạo

Các lượt trên máy kiểm chứng dùng override tại `artifacts/step10-20261213/replay.yaml` và `artifacts/step10-20261213/fixture.yaml`. File override giữ cấu trúc của `configs/local.yaml` và thêm các khóa sau vào `streaming`.

```yaml
history_run_id: london-training-367d-20131231-check
history_hourly_snapshot_id: "6644567837513832446"
history_cohort_sha256: ed8e70060906a9215552d014f3fd711d4fc49eb9c5f2c0614ab393289c7d12ba
phase: replay
```

Sau khi xác minh tệp override và volume CSV, chạy producer rồi consumer bằng cùng một run.

```powershell
$cfg = (Resolve-Path 'artifacts/step10-20261213/replay.yaml').Path
$configMount = ('{0}:/tmp/step10.yaml:ro' -f $cfg)
$sourceMount = 'electricity-forecast-phase-g-london-stage:/app/data:ro'
$runId = 'london-stream-20131231-step10'
docker compose build spark
docker compose run --rm --no-deps -v $configMount -v $sourceMount runner python3 -m electricity_forecast stream-replay --config /tmp/step10.yaml --run-id $runId --phase replay --speed 0
docker compose run --rm --no-deps -v $configMount runner python3 -m electricity_forecast stream-ingest --config /tmp/step10.yaml --run-id $runId
```

Dùng `--dry-run` trên lệnh producer để kiểm tra dữ liệu và số khóa trước khi phát. Khi kiểm tra phục hồi, chạy lại consumer với cùng run và checkpoint. Dùng run mới cho thí nghiệm độc lập.

Fixture ghi cô lập bằng `RUN_STREAM_STACK_TESTS=1` và `STEP10_FIXTURE_CONFIG=/tmp/step10.yaml` khi mount override fixture. Fixture yêu cầu topic `electricity_readings_step10_test`, `KAFKA_TOPIC` cùng tên, `source.customer_count: 2` và `streaming.run_type: TEST`. Test tạo run mới và giữ Kafka cùng checkpoint làm bằng chứng. Với bộ test thông thường, giữ fixture này ở chế độ opt-in. Khi chạy cả bộ trong runner, mount `dags/` và `notebooks/` chỉ đọc tại `/app/dags` và `/app/notebooks` cho các test tài liệu có sẵn.
