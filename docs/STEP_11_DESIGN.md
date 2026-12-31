# Step 11 — Dự báo theo giờ và đối chiếu actual

Vận hành hiện tại: dữ liệu Bronze/Silver trên HDFS có thể được dùng chung cho nhiều lượt mô hình mới. `run_demo.py` mặc định chọn dữ liệu tương thích nếu có; `--data-mode reuse` bắt buộc dùng dữ liệu đã lưu. CSV/Kafka chỉ được nhập khi chọn `--data-mode reload` hoặc chế độ `auto` chưa tìm được bộ phù hợp. Feature, train và predict vẫn chạy mới. Các lệnh ingest và số liệu nghiệm thu trong tài liệu này mô tả bước tạo dữ liệu; xem [DATA_REUSE.md](DATA_REUSE.md) cho quy trình dùng lại.

## Nguồn dữ liệu

Run Step 11 lưu cấu hình riêng trong PostgreSQL. Lịch sử lấy từ run huấn luyện và snapshot giờ `6644567837513832446`. Replay lấy từ run Step 10 và snapshot giờ `7384831663247957126`. Các thông số này đặt trong override. `stream_plan()` xác minh cohort và hash theo manifest lịch sử. Step 11 xác minh quan hệ của từng snapshot với job nguồn trước khi sử dụng. Cấu hình hiện tại dùng 367 ngày lịch sử và replay một ngày. Mốc `demo.end_date` trong mã hiện hành xác định ngày kết thúc replay.

Hai nguồn lịch sử và replay được lọc theo đúng run, cohort và biên thời gian trước khi ghép dưới khóa run Step 11 trong Spark. `build_feature_frames()` chỉ ghép giờ cần thiết có `hour_start < forecast_origin`. Actual cuối ngày có run Kafka và checkpoint riêng vì run Step 10 chỉ cho phép phase replay. Giờ actual được dùng trong đối chiếu, tách khỏi đầu vào mô hình.

`stream_plan()` truy job `process_history` thành công và ghép với `load_history` qua cùng snapshot Bronze. Nó đối chiếu danh sách hộ trong manifest HDFS, hash cohort, ngày bắt đầu lịch sử và cutoff. `stream_replay.replay()` phát payload schema v1 cùng Kafka header `run_id`. `stream.ingest()` lọc header trước khi ghi Bronze rồi kiểm tra lại `run_id`, phase và mốc đo trong payload. `StreamPlan.hour_bounds` cho replay cửa sổ từ đầu ngày demo đến đầu ngày sau, actual từ đầu ngày sau đến hết giờ bổ sung. CSV gắn timestamp ở cuối khoảng đo, nên actual cho target cuối cần đúng hai mốc 00:30 và 01:00 ngày 01/01/2014.

`build_feature_frames()` ghép theo `run_id`, `customer_id` và giờ nguồn. Mỗi origin gồm giờ cuối hoàn chỉnh, trung bình 24 giờ trước origin, giá trị cùng giờ target của ngày và tuần trước, giờ target và thứ trong tuần. Step 11 giới hạn đọc lịch sử theo khoảng nhìn lại dài nhất. Spark nhận hai snapshot trong metadata đặc trưng và chỉ tạo DataFrame phục vụ model. Các timestamp nghiệp vụ dùng nguyên đồng hồ nguồn với `TIMESTAMP_NTZ` và `timestamp without time zone`.

## Mô hình, chất lượng và kết quả

Đọc PipelineModel đã định phiên bản và kiểm tra manifest theo snapshot lịch sử, cutoff, cohort và thuật toán. Chính sách vẫn là `report_only`. Mỗi hộ có 24 origin, từ 00:00 đến 23:00 theo đồng hồ nguồn. Target của origin (t) là `[t+1h, t+2h)`. Đầu ra model hữu hạn được hậu xử lý bằng `max(0, prediction)` trước khi ghi công suất tiêu thụ. Giá trị thiếu, NaN hoặc vô cực vẫn làm job thất bại; actual âm cũng bị từ chối. `baseline_kw` để trống theo hợp đồng hiện có.

Chính sách hậu xử lý được ghi trong metrics của `forecast_generate` với `prediction_postprocessing: clip_zero_v1`. `clipped_negative_predictions` đếm toàn bộ dự báo âm, `minimum_raw_prediction_kw` giữ giá trị nhỏ nhất trước xử lý, `clipped_prediction_examples` giữ tối đa 20 ví dụ có hộ, origin, giá trị gốc và giá trị lưu. MAE/RMSE forecast tính trên giá trị đã hậu xử lý; các metric test của lần train cũ vẫn phản ánh đầu ra model gốc. Model HDFS và dữ liệu actual không bị sửa khi áp dụng bước hậu xử lý.

Giờ actual lấy từ Silver giờ hoàn chỉnh có đúng hai mẫu. Với target nằm trong ngày, dùng snapshot replay. Với target cuối từ 00:00 đến 01:00 ngày hôm sau, dùng snapshot từ run actual riêng. Nếu run actual chưa hoàn tất, ghi trạng thái `WAITING_FOR_DATA` cùng mốc thiếu. Nếu thiếu đặc trưng, ghi `MISSING_FEATURES` theo kết quả Spark. Dự báo có actual đối chiếu ghi `GENERATED`.

Predictions, actual và trạng thái ghi trong cùng transaction PostgreSQL. Khóa theo schema hiện hành, giữ bản ghi đã lưu khi chạy lại dùng cùng giá trị. Mâu thuẫn ở cùng khóa làm transaction rollback. Chỉ cập nhật trạng thái khi nội dung đổi và giữ trạng thái đã hoàn tất. `ops.job_runs` ghi số origin, số dự báo và actual, số dòng mới, MAE/RMSE theo cặp khớp, snapshot IDs, model version và checkpoint/offset của run actual khi có.

`forecast.predictions` có khóa `(run_id, customer_id, forecast_origin, target_start, model_version)`. `forecast.actual_hourly` có khóa `(run_id, customer_id, hour_start)` và CHECK đúng hai mẫu. `ops.forecast_status` có khóa `(run_id, customer_id, forecast_origin)`. Các mốc target chịu CHECK `origin + 1 giờ` và `target_start + 1 giờ`. Step 11 dùng upsert theo hợp đồng của `record_forecast_status()` ngay trong batch transaction để dữ liệu và trạng thái có cùng kết quả commit. Hai snapshot đặc trưng trong JSON được lưu dạng chuỗi và khóa snapshot actual là `bigint`.

## Cách chạy

Từ override replay Step 10, chỉ định `forecast.replay_run_id`, `forecast.replay_hourly_snapshot_id`, `forecast.actual_run_id` và `model.version`. Nhánh reuse còn ghim `forecast.actual_hourly_snapshot_id` trong YAML cho cả cửa sổ forecast, để không tự chuyển sang snapshot actual mới hơn. Với override riêng cho producer/consumer actual, chọn `streaming.phase: actual`. Chạy `stream-replay --phase actual` và `stream-ingest` dưới run actual mới, sau đó chạy `forecast-generate` dưới run Step 11 mới. Truyền cùng `--config` khi chạy lại Step 11. Giữ các run đã công bố và model HDFS để tái lập.

```powershell
$overrides = './artifacts/step11-20261213:/step11:ro'
$source = 'electricity-forecast-phase-g-london-stage:/app/data:ro'
$actualRun = 'london-stream-20131231-step11-actual'
$forecastRun = 'london-forecast-20131231-step11'

docker compose run --rm --no-deps -v $overrides -v $source runner python3 -m electricity_forecast stream-replay --config /step11/actual.yaml --run-id $actualRun --phase actual --speed 0
docker compose run --rm --no-deps -v $overrides runner python3 -m electricity_forecast stream-ingest --config /step11/actual.yaml --run-id $actualRun
docker compose run --rm --no-deps -v $overrides runner python3 -m electricity_forecast forecast-generate --config /step11/forecast.yaml --run-id $forecastRun
```

Producer được chạy một lần cho run actual. Khi retry forecast, chỉ chạy lại lệnh cuối. Ghim replay run `london-stream-20131231-step10` và model `spark_xgboost-20131231T000000-s6644567837513832446-974e92b8` trong override forecast cho lượt London này.

Fixture hai hộ dùng dữ liệu Spark tổng hợp để kiểm tra ba mốc đầu, giữa và cuối ngày, thiếu đặc trưng, thiếu một mẫu actual, chất lượng dự báo, transaction và retry. Lượt thật đối chiếu 50 × 24 origin, target cuối qua nửa đêm và provenance của cả hai nguồn actual.

## Nghiệm thu ngày 13/12/2026

Fixture `london-forecast-step11-test-b175a1a30b09` đánh giá 48 origin, tạo 27 prediction và 46 actual ở lần đầu. Hộ thiếu một mẫu cuối ngày có `WAITING_FOR_DATA` kèm đúng mốc thiếu. Khi bổ sung mẫu, số actual tăng một và một origin chuyển sang `GENERATED`. Lượt ghi lại tiếp theo thêm 0 prediction, 0 actual và cập nhật 0 trạng thái. Suite trong Docker phát hiện 136 test, 135 đạt và fixture Kafka riêng của Step 10 giữ kết quả PASS từ lượt nghiệm thu Step 10.

Run `london-stream-20131231-step11-actual` phát 100 mẫu nửa giờ và tạo 50 giờ Silver `COMPLETE`, không có quarantine. Phạm vi offset producer theo dạng `[first, end_exclusive)` là phân vùng 0 `[1008,1050)`, phân vùng 1 `[720,750)`, phân vùng 2 `[672,700)`. Consumer khởi tạo checkpoint `hdfs://namenode:8020/electricity/checkpoints/london-stream-20131231-step11-actual/ingest` và lọc theo header của run actual.

| Nguồn Silver | Snapshot giờ | Snapshot nửa giờ | Actual đối chiếu |
| --- | --- | --- | ---: |
| Lịch sử huấn luyện | `6644567837513832446` | `8192730821687734526` | |
| Replay Step 10 | `7384831663247957126` | `4293191489996594581` | 1.150 |
| Actual qua nửa đêm | `2331023216305604460` | `505826714494317518` | 50 |

Run `london-forecast-20131231-step11` tạo 1.200 dự báo hợp lệ, 1.200 actual và 1.200 trạng thái `GENERATED`. Không có `MISSING_FEATURES` hoặc `WAITING_FOR_DATA` trong lượt thật. Đối chiếu 1.200 cặp cho MAE 0,191404 kW và RMSE 0,371543 kW. Target cuối cho 50 hộ là `[2014-01-01 00:00, 2014-01-01 01:00)` theo đồng hồ nguồn.

Lượt `forecast-generate` thứ hai cùng `run_id` ghi thêm 0 prediction, 0 actual và cập nhật 0 trạng thái.

Đối soát độc lập trong PostgreSQL cho cùng MAE/RMSE. Với cả 50 hộ, trung bình công suất của hai mốc Silver 00:30 và 01:00 khớp `forecast.actual_hourly`. Đối chiếu trước và sau cho cùng checksum model HDFS, checkpoint Step 10, dữ liệu Bronze/Silver của run replay và metadata PostgreSQL của năm run cũ. Hai snapshot Gold và quarantine giữ cùng giá trị trong phép đối chiếu. Bằng chứng máy đọc nằm trong `artifacts/step11-20261213/verification.json`.
