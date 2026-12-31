# Step 15 — Benchmark Low Carbon London

Vòng đời dữ liệu: benchmark có thể nhận `--demo-state` của lượt hai hộ đã dùng lại HDFS. Baseline lấy run dữ liệu, snapshot, topic và checkpoint nguồn từ provenance, còn model và forecast thuộc lượt mới; không yêu cầu nhập lại CSV chỉ để tạo baseline. Các fixture/ca recovery cần dữ liệu thử riêng vẫn dùng `--data-mode reload`. Xem [DATA_REUSE.md](DATA_REUSE.md).

Chạy từ thư mục gốc bằng Python có các dependency của project và Docker Compose.

```powershell
python scripts/run_benchmark.py --config configs/local.yaml --benchmark-id step15-local-v1
```

Có thể bỏ `--benchmark-id` để tự tạo ID hoặc dùng `--output-dir` để chọn thư mục cha của báo cáo. Mỗi lần chạy cần một ID mới, kể cả khi chạy lại sau lỗi. Runner dùng image Spark sẵn có cùng PostgreSQL, HDFS, Kafka và PostgreSQL metadata của Airflow. Các dịch vụ này cần ở trạng thái `healthy` trước khi chạy. Entrypoint chỉ tạo container runner dùng một lần.

## Ma trận mặc định

| Workload | Kịch bản | Một lượt đo thực hiện |
| --- | --- | --- |
| Spark feature job | 50, 100 và 370 hộ × 30 và 60 ngày | Dựng tập đầu vào, chạy `build_feature_frames`, đo số dòng và tổng các cột đặc trưng, đếm dòng thiếu. Mỗi hộ có 24 origin. |
| Kafka producer | 100, 500 và 1.000 messages/s | Gửi 1.000 bản tin JSON tổng hợp lên topic riêng, đợi broker ACK và kiểm tra mức tăng offset. |

Mỗi kịch bản có một lượt làm nóng và ba lượt đo, tổng cộng 36 lượt. Báo cáo lưu đủ lượt làm nóng, lượt đo và lỗi. Median, min, max, range và độ lệch chuẩn mẫu chỉ dùng lượt đo thành công trong cùng kịch bản. Mức phát Kafka là mục tiêu pacing. Kết quả dùng throughput thực tế và số ACK, không áp ngưỡng hiệu năng ngoài cấu hình.

Spark dùng snapshot giờ của Step 14. Hai profile 240 giờ của lịch sử được lặp theo chu kỳ để dựng tập 30/60 ngày. Mỗi profile được nối thêm 24 giờ từ snapshot replay để các origin trong ngày có thể dùng các giờ đã qua. Runner cũng đối chiếu snapshot actual Step 14. Dữ liệu phóng đại dùng hộ và dòng thời gian được tạo riêng, dựa trên hai hộ thật của lần demo quét 1.060 dòng CSV. Dấu giờ giữ nguyên dạng timezone-naive. Các ID snapshot được truyền vào Spark dưới dạng số nguyên và lưu trong báo cáo dưới dạng chuỗi thập phân chính xác.

Thời gian Spark tính từ lúc dựng tập đầu vào đến lúc thu được số dòng và tổng giá trị đặc trưng. Thời gian Kafka tính từ lúc bắt đầu pacing đến lúc nhận đủ ACK, bao gồm tạo payload và gửi. Thời gian khởi động, xác minh snapshot/offset, ghi báo cáo và dọn runner nằm ngoài phép đo. Hai phép đo có đơn vị throughput riêng. Workload không bật cache ứng dụng. Cache của JVM, hệ điều hành và dịch vụ vẫn hoạt động bình thường.

Tài liệu bàn giao chỉ nêu tên Step 15. Điều kiện yêu cầu pause/catch-up và các workload khác chưa xác minh được từ kế hoạch gốc. `verification.json` ghi rõ phạm vi này và giữ cấu hình recovery để đối chiếu.

## Bằng chứng từng lượt và kiểm tra baseline

- `plan.json` lưu cấu hình đã băm, tên run, topic và đường dẫn HDFS theo từng lượt. `tracking.json` đối chiếu `BENCHMARK` run/job trong PostgreSQL.
- Nếu đồng hồ PostgreSQL lùi làm thời điểm hoàn tất sớm hơn thời điểm bắt đầu, runner thử ghi lại trạng thái trong tối đa 30 giây. Số lần thử được lưu ở từng lượt và nằm ngoài thời gian đo workload.
- `results.json` và `results.csv` lưu các phép đo. `raw-results.json` được cập nhật nguyên tử sau mỗi lượt. `runner.log` lưu log runner. Nếu có lỗi, lượt thiếu hoặc lệch trạng thái, `verification.json` ghi `NEEDS_FIX`.
- `protected-before.json` và `protected-after.json` lưu fingerprint PostgreSQL, định nghĩa view dbt, snapshot Iceberg hiện hành, archive nguồn, HDFS model/checkpoint, Kafka offset và consumer group. `airflow-before.json` và `airflow-after.json` lưu trạng thái pause và lịch sử chạy của hai DAG.
- Run Kafka dùng topic riêng theo lượt, ghi ACK/offset và kết quả dưới namespace `/electricity/benchmark/<benchmark-id>/`. Workload feature ghi số đo vào cùng namespace benchmark. Hai workload không tạo model hoặc checkpoint streaming. Các topic và kết quả benchmark được giữ để đối soát.

Chạy bộ test không opt-in bằng image hiện có.

```powershell
docker compose run --rm --no-deps -T -v './src:/app/src:ro' -v './tests:/app/tests:ro' -v './dags:/app/dags:ro' -v './notebooks:/app/notebooks:ro' runner python3 -m unittest discover -s tests -v
```
