# Step 16 — Tài liệu và bàn giao cuối

Tài liệu này giữ biên bản và số liệu nghiệm thu lịch sử. Lệnh vận hành hiện tại và cách tách dữ liệu HDFS khỏi lượt feature/train/predict mới được cập nhật tại [DATA_REUSE.md](DATA_REUSE.md) và [README](../README.md); không cần ingest lại nguồn mỗi lần đổi model.

Đây là bản bàn giao cho pipeline Low Carbon London từ tạo đặc trưng đến benchmark. Nghiệm thu tài liệu dùng artifact đã có. Các lệnh tái lập có ghi dữ liệu ở cuối tài liệu dành cho môi trường thử riêng, với run ID, topic, checkpoint và model namespace riêng.

## Source code và bằng chứng bàn giao

Repo nhóm là [bigdata_electrivcity_forecast](https://github.com/kharchuai/bigdata_electrivcity_forecast). Tại thời điểm bàn giao, phần việc Step 08–15 cần được lấy từ working tree local trên branch `feature/verify-steps-08-09`, HEAD `d798c15`. Các thay đổi còn ở local cần được bàn giao cùng checkout. Git ignore dữ liệu, reports và artifacts. Bản clone riêng cần bản sao bằng chứng và nguồn đã được phép chia sẻ. Giữ thông tin kết nối trong env riêng. [Điểm vào dự án](../README.md)

| Bước | Phạm vi đã có bằng chứng | Bằng chứng chính |
| --- | --- | --- |
| 08 — Đặc trưng | Nguồn giờ và đặc trưng theo mốc origin phục vụ các tập train, validation, test; pin được ghi trong manifest. | [Model manifest](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/model-manifest.json), [kiểm tra nạp lại model](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/model-reload-verification.json) |
| 09 — Huấn luyện | Model HDFS có phiên bản. Bằng chứng nạp lại bằng Spark và dự báo mẫu có cùng version, run nguồn và snapshot. | [Cấu hình train đã lưu](../artifacts/verify-steps-08-09/london-training-367d.yaml), [runtime và nguồn](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/local-runtime-summary.json), [kết quả nạp lại](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/model-reload-verification.json) |
| 10 — Kafka / streaming | Producer replay, Structured Streaming, ghi Bronze/Silver, quarantine và checkpoint, kèm kết quả fixture cô lập. | [Verification](../artifacts/step10-20261213/verification.json), [Step 10](STEP_10_DESIGN.md) |
| 11 — Dự báo / actual | Dự báo theo giờ, actual từ replay và giờ bổ sung, ghi dự báo/actual/trạng thái trong cùng transaction; đối chiếu lại metric và retry. | [Verification](../artifacts/step11-20261213/verification.json), [Step 11](STEP_11_DESIGN.md) |
| 12 — dbt | View chi tiết và tổng hợp ngày, kiểm chứng fixture và báo cáo thật, đối chiếu fingerprint của nguồn. | [Verification](../artifacts/step12-20261213/verification.json), [Step 12](STEP_12_DBT.md) |
| 13 — Airflow | Kiểm tra import, task thử hồi cứu cho train và forecast, thử cấu hình lỗi; đối chiếu CLI với DAG. Hai DAG vẫn paused trong bằng chứng bảo toàn. | [Verification](../artifacts/step13-20261214/verification.json), [Step 13](STEP_13_AIRFLOW.md) |
| 14 — Demo / recovery | Luồng demo và bốn ca phục hồi duplicate, missing, restart, retry. | [Verification](../artifacts/step14-20261214/verification.json), [Step 14](STEP_14_DEMO.md) |
| 15 — Benchmark | Ma trận Spark feature job và Kafka producer, tracking từng lượt và fingerprint trước/sau. | [Verification](../reports/benchmark/step15-20261214-matrix-v6/verification.json), [Step 15](STEP_15_BENCHMARK.md) |

## Hợp đồng dữ liệu

- CSV nguồn lấy từ bộ **SmartMeter Energy Consumption Data in London Households (Low Carbon London)**. `KWH/hh (per half hour)` là năng lượng kWh trong nửa giờ. Timestamp nguồn là cuối khoảng đo. Silver đổi kWh nửa giờ sang kW bằng cách chia cho độ dài khoảng đo tính theo giờ. Hai mẫu hợp lệ ở hai mốc khác nhau mới cho giờ `COMPLETE`. Ví dụ mẫu kết thúc đúng đầu giờ thuộc giờ vừa kết thúc. Giá trị 0 hợp lệ. Dòng lỗi hoặc xung đột có provenance trong quarantine. [Cấu hình](../configs/local.yaml) · [Hợp đồng](../src/electricity_forecast/contracts.py) · [Step 06–07](../README_STEPS_06_07.md)
- Khóa số đo Silver là `(run_id, customer_id, reading_end)`. Khóa Silver giờ là `(run_id, customer_id, hour_start)` và khóa đặc trưng là `(run_id, customer_id, forecast_origin)`. Feature builder chỉ dùng giờ nguồn trước origin. Actual dùng giờ `COMPLETE` của target; nếu qua nửa đêm, snapshot actual bổ sung phải được ghim. [Mã đặc trưng](../src/electricity_forecast/features.py) · [Step 11](STEP_11_DESIGN.md)
- Target là `[origin+1h, origin+2h)`. Giữ timestamp nghiệp vụ timezone-naive xuyên suốt. Python dùng `datetime` không `tzinfo`, Spark dùng `TIMESTAMP_NTZ` <!-- check:runtime.timestamp-type --> và PostgreSQL dùng `timestamp without time zone`. Lịch UTC của scheduler là một tham số điều phối riêng. Nguồn và origin trong payload giữ đồng hồ nguồn. [DDL](../sql/001_initial.sql) · [Step 13](STEP_13_AIRFLOW.md)
- Snapshot Iceberg là số nguyên int64 chính xác. PostgreSQL lưu `source_snapshot_id` của actual dưới dạng `bigint`; các pin trong bằng chứng và JSON/YAML dùng chuỗi thập phân khi cần giữ nguyên độ chính xác. Khi truyền vào Spark, dùng số nguyên chính xác; tránh Excel/JavaScript `Number` cho các ID này. [Step 11](STEP_11_DESIGN.md) · [Step 15](STEP_15_BENCHMARK.md)

| Bảng PostgreSQL | Khóa và thông tin đối chiếu |
| --- | --- |
| `forecast.predictions` | PK `(run_id, customer_id, forecast_origin, target_start, model_version)`; lưu công suất dự báo và pin nguồn. |
| `forecast.actual_hourly` | PK `(run_id, customer_id, hour_start)`; actual đủ mẫu, `source_table`, `source_snapshot_id`. |
| `ops.forecast_status` | PK `(run_id, customer_id, forecast_origin)`; mốc target, trạng thái, lý do và `missing_intervals`. |
| `ops.runs` | PK `run_id`; loại, cấu hình, trạng thái và thời điểm run. |
| `ops.job_runs` | PK `execution_id`; unique `(run_id, job_key, attempt)`; lưu snapshot, số dòng, metric và lỗi theo attempt. |

[DDL PostgreSQL ứng dụng](../sql/001_initial.sql)

## Kết quả đã đối chiếu

Mỗi ô số liệu trong phần này gắn với một trường hoặc phép tính từ artifact local. `docs/verify_handover.py` kiểm tra các giá trị hiển thị, gồm snapshot ID chính xác và trung vị benchmark làm tròn ba chữ số thập phân.

### Step 08–10

<!-- evidence-table:start -->
| Bước | Chỉ số hoặc định danh | Giá trị |
| --- | --- | --- |
| 08–09 | History run | `london-training-367d-20131231-check` <!-- check:early.run --> |
| 08–09 | Cutoff | `2013-12-31T00:00:00` <!-- check:early.cutoff --> |
| 08–09 | Số hộ trong cohort | `50` <!-- check:early.cohort --> |
| 08–09 | Số dòng giờ đã kiểm tra khi nạp lại model | `440400` <!-- check:early.rows --> |
| 08–09 | Snapshot giờ | `6644567837513832446` <!-- check:early.hourly --> |
| 09 | Model đã nạp lại | `spark_xgboost-20131231T000000-s6644567837513832446-974e92b8` <!-- check:early.model --> |
| 09 | Promoted | `false` <!-- check:early.promoted --> |
| 10 | Run replay | `london-stream-20131231-step10` <!-- check:s10.run --> |
| 10 | Bản tin producer | `2400` <!-- check:s10.messages --> |
| 10 | Bronze / số đo Silver / giờ hoàn chỉnh | `2400` <!-- check:s10.bronze --> / `2400` <!-- check:s10.readings --> / `1200` <!-- check:s10.hours --> |
| 10 | Quarantine lượt thật | `0` <!-- check:s10.quarantine --> |
| 10 | Snapshot giờ replay | `7384831663247957126` <!-- check:s10.hourly --> |
| 10 | Checkpoint | `hdfs://namenode:8020/electricity/checkpoints/london-stream-20131231-step10/ingest` <!-- check:s10.checkpoint --> |
| 10 | Fixture Kafka đã đạt | `true` <!-- check:s10.fixture --> |
<!-- evidence-table:end -->

### Step 11–14

<!-- evidence-table:start -->
| Step | Run | Predictions | Actuals | GENERATED | MAE (kW) | RMSE (kW) | Verdict |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 11 | `london-forecast-20131231-step11` <!-- check:s11.run --> | `1200` <!-- check:s11.pred --> | `1200` <!-- check:s11.actual --> | `1200` <!-- check:s11.status --> | `0.19140354451627659` <!-- check:s11.mae --> | `0.37154255045089324` <!-- check:s11.rmse --> | `PASS` <!-- check:s11.verdict --> |
| 13 | `london-forecast-20131231-step13-01` <!-- check:s13.run --> | `50` <!-- check:s13.pred --> | `50` <!-- check:s13.actual --> | `50` <!-- check:s13.status --> | `0.14629397606558417` <!-- check:s13.mae --> | `0.23814771976575802` <!-- check:s13.rmse --> | `PASS` <!-- check:s13.verdict --> |
| 14 | `london-demo-2013-12-31-step14-forecast` <!-- check:s14.run --> | `48` <!-- check:s14.pred --> | `48` <!-- check:s14.actual --> | `48` <!-- check:s14.status --> | `0.1624603126772369` <!-- check:s14.mae --> | `0.209613793125284` <!-- check:s14.rmse --> | `PASS` <!-- check:s14.verdict --> |
<!-- evidence-table:end -->

MAE/RMSE của Step 11 lấy từ đối soát PostgreSQL trong `recalculated_error_metrics`. Step 13 dùng kết quả forecast attempt Airflow cuối. Step 14 dùng kết quả forecast trong verification đã nghiệm thu. Các run có cohort và cửa sổ khác nhau.

<!-- evidence-table:start -->
| Bước | Chỉ số hoặc định danh | Giá trị |
| --- | --- | --- |
| 12 | Nghiệm thu dbt | `PASS` <!-- check:s12.verdict --> |
| 12 | Mục pass của live build / live test | `33` <!-- check:s12.build --> / `31` <!-- check:s12.test --> |
| 12 | Báo cáo chạy lại giống nhau | `true` <!-- check:s12.rerun --> |
| 13 | Model của lượt forecast | `spark_xgboost-20131231T000000-s6644567837513832446-974e92b8` <!-- check:s13.model --> |
| 13 | Lỗi import DAG | `0` <!-- check:s13.import-errors --> |
| 13 | Dòng mới khi chạy lại qua Airflow, theo thứ tự prediction / actual / status | `0` <!-- check:s13.rerun-pred --> / `0` <!-- check:s13.rerun-actual --> / `0` <!-- check:s13.rerun-status --> |
| 14 | Hộ thực đo trong demo | `2` <!-- check:s14.customers --> — `MAC000002, MAC000006` <!-- check:s14.ids --> |
| 14 | Dòng CSV đọc trong fixture demo, ngoài header | `1060` <!-- check:s14.csv --> |
| 14 | Origin / ngày | `24` <!-- check:s14.origins --> / `2013-12-31` <!-- check:s14.date --> |
| 14 | Wrong-window | `0` <!-- check:s14.wrong-window --> |
| 14 | Model / promoted | `spark_xgboost-20131231T000000-s6102591171771932134-06b3fdfb` <!-- check:s14.model --> / `false` <!-- check:s14.promoted --> |
| 14 | Snapshot giờ history / replay / actual | `6102591171771932134` <!-- check:s14.pin-history --> / `5838275609683324472` <!-- check:s14.pin-replay --> / `2982223479076788515` <!-- check:s14.pin-actual --> |
| 14 | Duplicate / missing / restart / retry | `PASS` <!-- check:s14.duplicate --> / `PASS` <!-- check:s14.missing --> / `PASS` <!-- check:s14.restart --> / `PASS` <!-- check:s14.retry --> |
<!-- evidence-table:end -->

Fixture demo lấy dòng từ CSV gốc, giữ bảng truy vết dòng trong `source-lineage.csv`. Con số CSV ở trên là kích thước fixture được quét trong demo. Tổng số dòng bộ trích fixture phải duyệt ở tập CSV gốc là `NOT VERIFIED` trong hồ sơ này. [Truy vết dòng](../artifacts/step14-20261214/source-lineage.csv) · [CSV fixture](../artifacts/step14-20261214/source/LCL-June2015v2_0.csv)

### Step 15 — Benchmark có phạm vi xác nhận

<!-- evidence-table:start -->
| Chỉ số | Kết quả |
| --- | --- |
| ID / verdict phạm vi xác nhận | `step15-20261214-matrix-v6` <!-- check:s15.id --> / `PASS` <!-- check:s15.verdict --> |
| Số cell | `9` <!-- check:s15.cells --> |
| Mỗi cell, warm-up / đo | `1` <!-- check:s15.warm --> / `3` <!-- check:s15.repetitions --> |
| Toàn ma trận, warm-up / đo / tổng / lỗi | `9` <!-- check:s15.warm-observed --> / `27` <!-- check:s15.measured-observed --> / `36` <!-- check:s15.total --> / `0` <!-- check:s15.trial-errors --> |
| Ca feature lớn nhất, dòng vào / feature rows | `541680` <!-- check:s15.input-largest --> / `8880` <!-- check:s15.output-largest --> |
| Bản tin mỗi lượt Kafka / tổng ACK | `1000` <!-- check:s15.messages --> / `12000` <!-- check:s15.acks --> |
| Snapshot Step 14 benchmark ghim, history / replay / actual | `6102591171771932134` <!-- check:s15.pin-history --> / `5838275609683324472` <!-- check:s15.pin-replay --> / `2982223479076788515` <!-- check:s15.pin-actual --> |
| Pause/catch-up theo kế hoạch gốc | `UNRESOLVED` <!-- check:s15.unresolved --> |
<!-- evidence-table:end -->

<!-- evidence-table:start -->
| Số hộ | `30` <!-- check:s15.days-0 --> ngày, trung vị giây | `60` <!-- check:s15.days-1 --> ngày, trung vị giây |
| --- | ---: | ---: |
| `50` <!-- check:s15.customers-0 --> | `11.702` <!-- check:s15.feature-c50-d30 --> | `9.175` <!-- check:s15.feature-c50-d60 --> |
| `100` <!-- check:s15.customers-1 --> | `9.824` <!-- check:s15.feature-c100-d30 --> | `9.905` <!-- check:s15.feature-c100-d60 --> |
| `370` <!-- check:s15.customers-2 --> | `11.226` <!-- check:s15.feature-c370-d30 --> | `12.822` <!-- check:s15.feature-c370-d60 --> |
<!-- evidence-table:end -->

<!-- evidence-table:start -->
| Pacing, bản tin/giây | Trung vị thực đo, ACK/giây |
| --- | ---: |
| `100` <!-- check:s15.rate-0 --> | `98.304` <!-- check:s15.producer-r100 --> |
| `500` <!-- check:s15.rate-1 --> | `183.822` <!-- check:s15.producer-r500 --> |
| `1000` <!-- check:s15.rate-2 --> | `229.120` <!-- check:s15.producer-r1000 --> |
<!-- evidence-table:end -->

**Giới hạn nguồn.** Feature job dùng dữ liệu **PHÓNG ĐẠI** bằng cách lặp profile lịch sử của chính hai hộ thật ở fixture Step 14 và nối profile replay. Các quy mô hộ và lịch sử trong bảng là các tập sinh từ profile, không phải quy mô đo lường thật. Kafka dùng payload JSON tổng hợp trên topic riêng cho từng lượt. Thời gian Spark gồm dựng input và chạy feature job. Thời gian Kafka gồm pacing, tạo payload, gửi và chờ ACK. Warm-up lưu trong dữ liệu thô và nằm ngoài trung vị. Hai pacing cao có thông lượng thực thấp hơn mức đặt; phạm vi nghiệm thu dùng tính toàn vẹn và hoàn tất ma trận, kế hoạch chưa có ngưỡng hiệu năng. [Kết quả thô](../reports/benchmark/step15-20261214-matrix-v6/results.json) · [Cách đo và nguồn dữ liệu](../reports/benchmark/step15-20261214-matrix-v6/worker-verification.json)

Fingerprint Step 15 bảo toàn PostgreSQL, view dbt, snapshot Iceberg, nguồn/model/checkpoint HDFS, offset Kafka và metadata DAG. Trình đối chiếu so sánh trực tiếp trạng thái trước và sau của benchmark. [Baseline trước](../reports/benchmark/step15-20261214-matrix-v6/protected-before.json) · [Baseline sau](../reports/benchmark/step15-20261214-matrix-v6/protected-after.json) · [Airflow trước](../reports/benchmark/step15-20261214-matrix-v6/airflow-before.json) · [Airflow sau](../reports/benchmark/step15-20261214-matrix-v6/airflow-after.json)

## Tái lập từng bước

**Đối chiếu trên checkout hiện tại:** từ thư mục gốc, chạy `python docs/verify_handover.py` hoặc `python docs/verify_handover.py --json` để lấy kết quả từng claim. Với suite thường, dùng runner hiện có, giữ toàn bộ opt-in tắt. Có thể chạy local với `PYTHONPATH=src` khi thiếu runner; ghi rõ môi trường trong log.

```powershell
docker compose run --rm --no-deps --pull never -T -v './src:/app/src:ro' -v './tests:/app/tests:ro' -v './dags:/app/dags:ro' -v './notebooks:/app/notebooks:ro' runner python3 -m unittest discover -s tests -v
```

**Tái lập luồng nghiệp vụ trên môi trường thử riêng:** đọc cấu hình/log lịch sử ở cột cuối trước khi thay bằng đường dẫn, run, snapshot và namespace trên môi trường thử. Các bước sinh dữ liệu có thể sinh snapshot/model ID mới. Đối chiếu hợp đồng, lineage, số dòng và metric theo cùng dữ liệu đã ghim. Các lệnh dưới đây là chỉ dẫn tái lập, Step 16 chỉ thực thi checker và suite thường.

| Bước | Thứ tự tái lập và cách đối chiếu | Cấu hình hoặc log đã lưu |
| --- | --- | --- |
| 08 | Dùng `load-history` và `process-history` nếu cần dựng snapshot từ CSV đã xác minh. Giữ cùng cohort, cutoff và time split. Chạy bộ test feature với `RUN_FEATURE_TESTS=1` trên Spark fixture thử; kiểm tra origin, cửa sổ nhìn lại và xử lý giờ thiếu. | [Cấu hình lịch sử/train](../artifacts/verify-steps-08-09/london-training-367d.yaml), [feature tests](../tests/test_features.py) |
| 09 | Dùng `retrain-model --config <yaml> --run-id <history-run> --hourly-snapshot-id <id> --cutoff <timestamp> --check-only`. Nếu chủ động tái lập fit trong stack thử, chạy lệnh bỏ `--check-only`, giữ `report_only`, đọc manifest và nạp lại model thử. | [Model manifest](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/model-manifest.json), [bằng chứng nạp lại](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/model-reload-verification.json) |
| 10 | Mount CSV và YAML. Kiểm tra producer bằng `stream-replay --dry-run`; phát phase `replay` rồi `stream-ingest` cùng run thử. Kiểm tra offset, giờ đủ mẫu và retry trên đúng checkpoint thử. Fixture Kafka opt-in trong môi trường cô lập. | [Replay YAML](../artifacts/step10-20261213/replay.yaml), [fixture YAML](../artifacts/step10-20261213/fixture.yaml), [lệnh chi tiết](STEP_10_DESIGN.md#chạy-trên-môi-trường-đã-khởi-tạo) |
| 11 | Tạo lượt actual bổ sung riêng bằng `stream-replay --phase actual` và `stream-ingest`. Ghim model và nguồn trong `forecast-generate`, dùng `--check-only` trước khi ghi trên stack thử. Đối chiếu actual qua nửa đêm và chạy lại forecast thử để kiểm tra idempotency. | [Actual YAML](../artifacts/step11-20261213/actual.yaml), [forecast YAML](../artifacts/step11-20261213/forecast.yaml), [log forecast](../artifacts/step11-20261213/forecast.log), [log retry](../artifacts/step11-20261213/forecast-retry.log) |
| 12 | Dùng `dbt/fixtures/run_step12.ps1` trên fixture riêng. Với database thử có dữ liệu forecast, chạy `dbt build` rồi `dbt test`, đối chiếu view và báo cáo ngày với SQL. | [Log build](../artifacts/step12-20261213/live-build.log), [log test](../artifacts/step12-20261213/live-test.log), [SQL đối chiếu](../artifacts/step12-20261213/verify_live.sql) |
| 13 | Trên metadata và stack thử riêng, đối chiếu `airflow dags list` và lỗi import. Nếu chủ động chạy lại ca hồi cứu, dùng `airflow dags test --use-executor` với cấu hình cô lập và so sánh CLI, task state, snapshot/model. Giữ các DAG baseline paused. | [Task state](../artifacts/step13-20261214/airflow-task-state.json), [log forecast DAG](../artifacts/step13-20261214/forecast-dag.log), [log train DAG](../artifacts/step13-20261214/training-dag.log) |
| 14 | Dùng YAML demo đã điều chỉnh cho stack thử. `run_demo.py --config <yaml> --run-prefix <prefix-moi> --phase full --data-mode reload`, sau đó `--phase recovery` với cùng prefix thử. Đối chiếu các log từng ca, giữ dịch vụ nguồn tách biệt vì entrypoint có phase tự dừng chúng. | [Demo YAML](../artifacts/step14-20261214/demo.yaml), [log demo](../artifacts/step14-20261214/demo.log), [log recovery](../artifacts/step14-20261214/recovery.log) |
| 15 | Dùng `run_benchmark.py --config configs/local.yaml --benchmark-id <id-moi>` trên stack benchmark đã chuẩn bị và dùng thư mục báo cáo mới. So sánh `plan.json`, từng trial, `tracking.json`, fingerprint và verdict. | [Ma trận đã chạy](../reports/benchmark/step15-20261214-matrix-v6/plan.json), [tracking](../reports/benchmark/step15-20261214-matrix-v6/tracking.json), [log runner](../reports/benchmark/step15-20261214-matrix-v6/runner.log) |

## Phần còn mở và checklist nhận bàn giao

- **`UNRESOLVED` — Pause/catch-up của Step 15.** YAML có phần cấu hình recovery, nhưng hồ sơ kế hoạch gốc tìm được chỉ nêu tên Benchmark. Chưa thực hiện kịch bản pause/catch-up trong Step 15. [Trạng thái trong báo cáo](../reports/benchmark/step15-20261214-matrix-v6/verification.json)
- **`NOT VERIFIED` — Biên bản `verification.json` riêng của Step 08 và Step 09.** Bản bàn giao dùng manifest và kết quả nạp lại model sẵn có cho hai bước này. [Gói bằng chứng](../artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence/)
- **`NOT VERIFIED` — Tổng số dòng CSV gốc bộ trích fixture đã duyệt.** `source-lineage.csv` truy được từng dòng demo. [Lineage Step 14](../artifacts/step14-20261214/source-lineage.csv)
- **`NOT VERIFIED` — Throughput production và vận hành Airflow bật lịch liên tục.** Bằng chứng hiện có là một benchmark local dùng dữ liệu sinh, các ca Airflow thử hồi cứu và dấu vân tay DAG paused. [Bằng chứng Airflow](../artifacts/step13-20261214/verification.json) · [Bằng chứng benchmark](../reports/benchmark/step15-20261214-matrix-v6/verification.json)

Người nhận cần đúng working tree, cấu hình không chứa bí mật, quyền truy cập dữ liệu và các artifact được dẫn. Giữ các run/snapshot/model/checkpoint baseline để người khác đối chiếu. Kết quả tài liệu và log suite của Step 16 nằm trong `artifacts/step16-20261214/`. [Verification Step 16](../artifacts/step16-20261214/verification.json)
