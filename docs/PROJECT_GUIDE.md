# Hồ sơ triển khai và hướng dẫn vận hành trên máy cá nhân

[Chạy nhanh từ bản clone](../README.md) · [Kết quả nghiệm thu trích từ hồ sơ gốc](../evidence/accepted-results.json)

## Mục tiêu và hợp đồng dữ liệu

Dự án dự báo công suất trung bình theo giờ từ số đo điện nửa giờ. Mỗi lần chạy có `run_id`; job ghi `attempt`, trạng thái, snapshot và số dòng vào `ops`. `forecast.predictions`, `forecast.actual_hourly` và `ops.forecast_status` phục vụ đối chiếu. PostgreSQL còn có database catalog Iceberg riêng. HDFS giữ archive CSV, warehouse, checkpoint và model. [DDL ứng dụng](../sql/001_initial.sql) · [Cấu hình](../configs/local.yaml)

CSV dùng `LCLid`, `stdorToU`, `DateTime`, `KWH/hh (per half hour)`. `DateTime` là thời điểm kết thúc khoảng đo theo đồng hồ nguồn. Công suất kW bằng năng lượng kWh chia cho độ dài khoảng đo theo giờ. Hai mẫu hợp lệ ở hai mốc khác nhau tạo một giờ `COMPLETE`. Mẫu thiếu hoặc xung đột vẫn để lại trạng thái hoặc bằng chứng quarantine.

Target của origin `t` là `[t+1h, t+2h)`. Feature lấy dữ liệu đã sẵn sàng trước origin; actual dùng giờ target đầy đủ. Forecast 23:00 cần actual từ 00:00 đến 01:00 ngày kế tiếp. Python dùng datetime naive, Spark dùng `TIMESTAMP_NTZ`, PostgreSQL dùng `timestamp without time zone`. ID Iceberg là int64; giữ nguyên chuỗi thập phân trong artifact và truyền số nguyên chính xác vào Spark. [Hợp đồng](../src/electricity_forecast/contracts.py) · [Luồng forecast](STEP_11_DESIGN.md)

## Dự án đã làm những gì

| Bước | Thay đổi và cách kiểm chứng |
| --- | --- |
| 01 | Chuẩn bị package Python, CLI, Compose và môi trường biến cấu hình. Thực thi `validate-config` để kiểm tra cấu hình trước khi kết nối. |
| 02 | Chuẩn hóa hợp đồng run, số đo, timestamp, target forecast, khóa nghiệp vụ và trạng thái. Các test xem trong `tests/test_foundation.py`. |
| 03 | Kết nối PostgreSQL ứng dụng và JDBC catalog riêng. Tạo schema `ops`/`forecast` bằng SQL. Iceberg quản lý metadata catalog và file trên HDFS. |
| 04 | Khởi tạo thư mục HDFS, topic Kafka và bảng Iceberg. Healthcheck của Compose kiểm tra điều kiện sẵn sàng trước init. |
| 05 | Ổn định model lưu trữ, job tracking và workflow kiểm chứng hạ tầng. Dùng `check-infra` trên stack thử khi cần kiểm thử đọc/ghi. |
| 06 | Adapter CSV London đọc khung giờ half-hour, xác minh file và checksum, chọn cohort theo độ phủ, lưu archive/lineage rồi ghi lịch sử vào Bronze. Cửa sổ replay/actual được kiểm tra riêng. |
| 07 | Chống trùng theo khóa, giữ xung đột trong quarantine, đổi kWh sang kW, ghi Silver nửa giờ và trung bình giờ khi đủ mẫu. Kiểm tra retry/idempotency và cho phép chuyển từ thiếu mẫu sang `COMPLETE`. |
| 08 | Dùng lịch sử Silver giờ để tính feature theo origin, gồm trung bình lịch sử gần, giờ hoàn chỉnh trước origin, lag ngày/tuần và đặc trưng lịch. Các phép join kiểm tra thiếu dữ liệu và ngăn dùng giờ tương lai. |
| 09 | Chia dữ liệu theo thời gian thành train, validation và test. Huấn luyện XGBoost qua Spark, lưu manifest/cutoff/cohort/snapshot/metrics và version model trên HDFS. Mô hình thử dùng `report_only`. |
| 10 | Producer kiểm tra checksum, phát theo pha và header `run_id`. Spark Structured Streaming đọc Kafka, ghi Bronze/Silver và offset theo checkpoint từng run. Fixture kiểm tra payload lỗi, duplicate, batch và restart. |
| 11 | Nạp actual riêng cho giờ qua nửa đêm. Ghép history/replay theo cohort, chạy forecast bằng model pin và ghi predictions, actuals, status trong một transaction. Đối chiếu MAE/RMSE và phép chạy lại. |
| 12 | dbt tạo `dbt_reporting.forecast_errors` theo prediction và `dbt_reporting.forecast_metrics_daily` theo run/ngày. Kiểm tra coverage, MAE, RMSE, MAPE, zero actual và tính lặp lại bằng fixture, SQL đối chứng và build/test. |
| 13 | Airflow điều phối train và forecast qua CLI, có task validate/readiness, ràng buộc origin, snapshot, model và cấu hình. Kiểm chứng DAG bằng các lượt hồi cứu cô lập, kiểm thử cấu hình lỗi và giữ DAG baseline paused. |
| 14 | `run_demo.py` điều phối history, train, replay/actual Kafka và forecast. Bốn ca recovery đã kiểm chứng là duplicate, missing, restart và retry. Model demo ở namespace riêng và không promote. |
| 15 | Đo feature Spark theo số hộ/cửa sổ lịch sử và tốc độ producer Kafka. Có warm-up, lặp đo, row/offset validation, kết quả theo trial và fingerprint tài nguyên được bảo vệ. Pause/catch-up vẫn `UNRESOLVED` vì thiếu căn cứ trong kế hoạch gốc. |
| 16 | Hoàn thiện README và tài liệu bàn giao, viết checker Markdown ↔ artifact, so sánh fingerprint đã lưu và chạy suite không opt-in. Các hạn chế được giữ trong hồ sơ. |

[Step 06–07](../README_STEPS_06_07.md) · [Kafka](STEP_10_DESIGN.md) · [Forecast](STEP_11_DESIGN.md) · [dbt](STEP_12_DBT.md) · [Airflow](STEP_13_AIRFLOW.md) · [Demo](STEP_14_DEMO.md) · [Benchmark](STEP_15_BENCHMARK.md) · [Bàn giao nghiệm thu gốc](STEP_16_HANDOVER.md)

### Những quyết định và lỗi đã xử lý

- **Đổi dữ liệu từ UCI sang Low Carbon London.** Hợp đồng cũ dùng mốc 15 phút. Dữ liệu London dùng kWh mỗi nửa giờ, nên adapter, cách tính giờ hoàn chỉnh, fixture và ràng buộc actual được chuyển sang hai mẫu mỗi giờ. Bảng London hiện tại là `lakehouse.silver.readings_30min`. Tài liệu storage và bằng chứng migration cũ còn giữ thông tin về bảng legacy. [Bàn giao lịch sử](../README_STEPS_06_07.md)
- **HDFS và Iceberg JDBC V0.** Tra bảng bằng API catalog phù hợp để tránh Spark thử tra view mà JDBC V0 chưa hỗ trợ. Lượt nạp nguồn lớn từng gặp lỗi mã hóa dấu cách và giới hạn bộ nhớ khi bind mount CSV qua Windows. Adapter xử lý tên file và đường dẫn nguồn riêng. Quickstart dùng CSV nhỏ, còn lượt nghiệm thu nguồn lớn dùng volume stage đã kiểm tra checksum. [Bàn giao lịch sử](../README_STEPS_06_07.md)
- **Chất lượng dữ liệu và phục hồi.** Kafka header `run_id` giúp định tuyến payload lỗi. Bronze dùng định danh topic/partition/offset để merge, Silver chống trùng theo khóa đo, và giờ đủ mẫu được giữ nguyên khi gặp event trùng hoặc retry. Lượt forecast kiểm tra target qua nửa đêm và giữ transaction chung cho prediction, actual và trạng thái. [Thiết kế Kafka](STEP_10_DESIGN.md) · [Thiết kế forecast](STEP_11_DESIGN.md)
- **Tái lập mô hình và báo cáo.** Model manifest khóa cohort, cutoff và snapshot. dbt dùng view để tách xử lý dự báo khỏi truy vấn báo cáo. Airflow gọi lại CLI hiện hữu và kiểm tra tham số trước khi chạy. Demo có namespace riêng cho model, topic và checkpoint để đối soát mà giữ nguyên các lượt trước. [Thiết kế dbt](STEP_12_DBT.md) · [Thiết kế Airflow](STEP_13_AIRFLOW.md) · [Demo](STEP_14_DEMO.md)
- **Benchmark có bằng chứng từng lượt.** Spark ghi số dòng và feature row; Kafka đối chiếu số ACK với delta offset. Producer xử lý kiểu collection Java trả về qua Py4J. Ghi job/run chỉ retry có giới hạn với đúng lỗi ràng buộc PostgreSQL khi đồng hồ lùi. Báo cáo giữ warm-up và lỗi để kiểm tra độc lập. [Benchmark](STEP_15_BENCHMARK.md) · [Worker](../scripts/benchmark_worker.py)

| Muốn đọc hoặc sửa | File bắt đầu |
| --- | --- |
| Cấu hình, timestamp và khóa nghiệp vụ | [`config.py`](../src/electricity_forecast/config.py), [`contracts.py`](../src/electricity_forecast/contracts.py), [`001_initial.sql`](../sql/001_initial.sql) |
| Archive, Bronze/Silver và đọc snapshot | [`replay.py`](../src/electricity_forecast/replay.py), [`processing.py`](../src/electricity_forecast/processing.py), [`storage.py`](../src/electricity_forecast/storage.py) |
| Kafka, replay và Structured Streaming | [`stream_replay.py`](../src/electricity_forecast/stream_replay.py), [`stream.py`](../src/electricity_forecast/stream.py) |
| Feature, train và forecast | [`features.py`](../src/electricity_forecast/features.py), [`ml.py`](../src/electricity_forecast/ml.py), [`forecast.py`](../src/electricity_forecast/forecast.py) |
| Tracking, orchestration và demo | [`metrics.py`](../src/electricity_forecast/metrics.py), [`dags/pipeline.py`](../dags/pipeline.py), [`run_demo.py`](../scripts/run_demo.py), [`run_benchmark.py`](../scripts/run_benchmark.py) |

### Kết quả London thật đã nghiệm thu

| Run | Phạm vi | Kết quả |
| --- | --- | --- |
| Step 08–09 | Cohort 50 hộ, snapshot giờ `6644567837513832446` | Manifest và lượt nạp lại model đối chiếu 440.400 dòng giờ. |
| Step 10 | Replay London ngày 31/12/2013 | 2.400 bản tin, 2.400 dòng Silver half-hour, 1.200 giờ hoàn chỉnh. |
| Step 11 | Dự báo đủ ngày | 1.200 prediction / 1.200 actual / 1.200 `GENERATED`, MAE 0,191403545 kW, RMSE 0,371542550 kW. |
| Step 12 | Báo cáo PostgreSQL/dbt của run Step 11 | Live build pass 33 mục, live test pass 31 test, dữ liệu và định danh view giữ nguyên sau build lại. |
| Step 13 | Forecast qua Airflow với mốc 23:00 | 50 prediction / 50 actual / 50 `GENERATED`, MAE 0,146293976 kW, RMSE 0,238147720 kW. |
| Step 14 | Hai hộ, 24 mốc ngày 31/12/2013 | 48 prediction / 48 actual / 48 `GENERATED`, MAE 0,162460313 kW, RMSE 0,209613793 kW. Bốn ca phục hồi PASS. |
| Step 15 | `step15-20261214-matrix-v6` | 9 cell, 9 warm-up và 27 lượt đo, 0 lỗi, 12.000 ACK; ca feature lớn nhất có 541.680 dòng vào và 8.880 dòng ra. |
| Step 16 | Đối chiếu bàn giao | 107/107 trích dẫn và 5/5 kiểm tra chéo khớp. Suite có 119 pass, 0 fail, 33 skip trên 152 test. |

Benchmark gốc dùng profile mở rộng từ hai hộ thật, với mô hình dữ liệu 50/100/370 hộ × 30/60 ngày. Trung vị Spark theo thứ tự 30/60 ngày là 11,702/9,175 giây cho 50 hộ, 9,824/9,905 giây cho 100 hộ và 11,226/12,822 giây cho 370 hộ. Pacing Kafka 100/500/1.000 tin/giây cho trung vị thực đo 98,304/183,822/229,120 ACK/giây. Các mức pacing là tốc độ đặt, throughput tính theo ACK thực. Số liệu là lab local trên dữ liệu phóng đại. [Kết quả và các giới hạn gốc](../evidence/accepted-results.json)

Ba mục `NOT VERIFIED` còn trong hồ sơ là biên bản riêng Step 08/09, tổng số dòng gốc đã duyệt khi trích fixture thật Step 14 và throughput production/vận hành Airflow bật lịch liên tục. `docs/verify_handover.py` là checker của hồ sơ gốc; chạy nó cần cây artifact nguyên gốc gồm CSV fixture thật. `evidence/accepted-results.json` trong repo là bản trích dữ liệu nghiệm thu, còn clone mới tự tạo bằng chứng riêng sau khi chạy demo hoặc benchmark.

## Dùng dữ liệu Low Carbon London thật

1. Chạy `python scripts/download_hf_data.py` để tải các CSV `LCL-June2015v2_*.csv` từ [dataset trên Hugging Face](https://huggingface.co/datasets/Sufiyan83/Low-Carbon-London-Smart-Meter-Cleaned-FeatureReady) vào `data/london/Small LCL Data/`, đúng `source.path`/`source.file_glob` trong `configs/local.yaml`. Bộ này khoảng 8.5 GB; script bỏ qua tải khi thư mục đã có CSV. Có thể tiếp tục dùng gói **low-carbon-london-data-168-files** từ [Greater London Authority](https://www.data.gov.uk/dataset/df8e55d4-c6d0-498e-abd8-f4c678766cbe/smartmeter-energy-consumption-data-in-london-households1) nếu muốn lấy trực tiếp từ nguồn gốc. Dữ liệu tải riêng và Git ignore.
2. Chọn bản sao YAML với cửa sổ thực sự có đủ lịch sử, replay và giờ actual sau ngày demo. Điền `source.customer_ids` nếu cần cohort cố định và để `source.customer_count` khớp danh sách. Khi dùng dữ liệu đầy đủ cần nhiều đĩa và thời gian hơn fixture.
3. Kiểm tra YAML bằng CLI. `load-history` lưu archive/checksum/cohort manifest, rồi `process-history` tạo Silver giờ cho run đó. Ghi lại `hourly_snapshot_id` từ kết quả. Trên máy RAM hạn chế, ưu tiên lát CSV nhỏ được phép sử dụng. [Chi tiết archive và cohort](../README_STEPS_06_07.md)
4. Chạy retrain với `--check-only` trước để soát đủ train/validation/test. Khi tái lập forecast, từ artifact của run mới lấy snapshot history/replay/actual và model version mới. Các ID cũ trong tài liệu lịch sử dùng để đối chiếu hồ sơ gốc.

```powershell
docker compose run --rm --no-deps runner python3 -m electricity_forecast load-history --config configs/local.yaml --run-id london-history-first
docker compose run --rm --no-deps runner python3 -m electricity_forecast process-history --config configs/local.yaml --run-id london-history-first
```

## Chạy lại notebook EDA và ablation

Xem **[NOTEBOOK_SETUP.md](NOTEBOOK_SETUP.md)** để có quy trình Linux đầy đủ: bật
PostgreSQL/HDFS bằng cả `compose.yaml` và `compose.notebook.yaml`, kiểm tra hostname,
mở Jupyter bằng `.venv_lin`, chọn kernel và chạy lại từng notebook. Tài liệu có
run/snapshot đã chuẩn bị, cấu hình cutoff, cách theo dõi Spark/HDFS, dừng và retry
job, cùng các lỗi đã gặp trong quá trình dựng môi trường.

- [Notebook 01](../notebooks/01_london_eda.ipynb): EDA trên tối đa 5 hộ, 20 ngày
  đầu train và 5.000 dòng Pandas; tự pin Silver readings snapshot.
- [Notebook 02](../notebooks/02_small_model_ablation.ipynb): so sánh bốn model
  trên tối đa 3 hộ, dùng train/validation và hiển thị winner theo validation MAE.
  Notebook không lưu model, checkpoint hay manifest.
  Test vẫn có split nhưng không được đánh giá trong notebook.

Với dữ liệu Silver hiện có, không cần chạy lại `load-history`/`process-history`
chỉ để mở notebook. Các lệnh CLI `retrain-model` và luồng forecast ở phần khác
là workflow riêng; cách dùng test của notebook 02 không thay đổi các lệnh đó.

## Chạy các thành phần còn lại

### dbt và truy vấn báo cáo

Sau lượt demo, build dbt rồi chạy trên database của project Compose này. Việc chạy lại `dbt build` thay thế định nghĩa các view và kiểm tra dữ liệu nguồn.

```powershell
docker compose build dbt
docker compose run --rm --no-deps dbt build --target local
docker compose run --rm --no-deps dbt test --target local
docker compose exec -T postgres psql -U electricity -d electricity -c "select * from dbt_reporting.forecast_metrics_daily order by forecast_date desc limit 6;"
```

Để kiểm tra các ca biên bằng database fixture riêng trên PowerShell, chạy `.\dbt\fixtures\run_step12.ps1` sau khi đã build dbt và dựng network Compose. Script dừng đúng container PostgreSQL fixture khi hoàn tất.

### Airflow

`.env` do `setup_local.py` tạo có cả credential metadata, JWT và mật khẩu UI. Dùng `AIRFLOW_LOCAL_ADMIN_PASSWORD` trong `.env` của chính máy đó để đăng nhập tài khoản `step13`. Giữ cả hai DAG paused khi làm quen. Lịch UTC của Airflow và origin nghiệp vụ timezone-naive là hai thông tin riêng.

```powershell
docker compose --profile airflow build airflow-scheduler
docker compose --profile airflow up -d --wait --wait-timeout 300 airflow-api-server airflow-dag-processor airflow-scheduler
```

Mở [Airflow](http://127.0.0.1:28080). Với lượt thử manual, dùng `state.json` của demo để lấy config, origin mẫu, snapshot giờ và model version. Scheduler mount `configs/` theo mặc định. Đặt YAML đã chuẩn bị dưới thư mục mount hoặc trỏ `ELECTRICITY_AIRFLOW_CONFIGS` đến thư mục muốn mount. Dùng run ID mới cho thử forecast. [Tham số DAG và điều kiện readiness](STEP_13_AIRFLOW.md)

### Recovery và benchmark trên stack cá nhân

Recovery dùng đúng prefix của một ngày demo đã hoàn tất. Ca restart chỉ gửi tín hiệu tới runner ingest của chính test. Các bước tạo topic/model/checkpoint thử có namespace tương ứng với run.

```powershell
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase recovery --speed 0 --keep-services
```

Trước benchmark, cần chạy demo, build view dbt và bật Airflow ở trạng thái paused để thu fingerprint. Dùng `--demo-state` để benchmark pin snapshot và tài nguyên của lượt demo local. Lượt thử ghi report mới dưới `reports/benchmark/` và không dùng lại ID đã có.

```powershell
.\.venv\Scripts\python.exe scripts/run_benchmark.py --config configs/demo-portable.yaml --demo-state artifacts/portable-demo/team-first-demo-2013-12-31-step14/state.json --benchmark-id step15-team-first
```

Kết quả local gồm `plan.json`, `results.json`, CSV, `verification.json`, tracking và fingerprint trước/sau. Dữ liệu feature được mở rộng từ fixture của lượt demo đã chọn. Mặc định có một warm-up và ba lượt đo mỗi cell. Các tốc độ đặt Kafka và throughput thực đo được xem riêng. [Thiết kế benchmark](STEP_15_BENCHMARK.md)

### Kiểm tra và dừng stack

```powershell
docker compose run --rm --no-deps --pull never -T -v './dags:/app/dags:ro' -v './notebooks:/app/notebooks:ro' runner python3 -m unittest discover -s tests -v
docker compose --profile airflow ps -a
docker compose --profile airflow stop
```

Suite thường bỏ qua các test cần opt-in. Khi chạy test tích hợp, dùng riêng fixture và cờ `RUN_*_TESTS` theo tài liệu Step liên quan. `stop` giữ volume để lần sau dùng tiếp. Khi gửi demo cho nhóm, chia sẻ log và báo cáo đã xem lại nội dung. Giữ `.env`, mật khẩu Airflow, dữ liệu riêng và dump DB trên máy bạn.

## Xử lý lỗi thường gặp

| Hiện tượng | Cách kiểm tra |
| --- | --- |
| Docker báo thiếu image Hadoop hoặc Spark | Chạy `docker compose build namenode spark`. `namenode`, `datanode` và `hdfs-init` dùng cùng một image Hadoop của repo. |
| Port bị chiếm | Đổi cổng host trong `.env`. Kafka dùng `KAFKA_PUBLISHED_PORT` cho cả publish và advertised listener. Container vẫn kết nối bằng tên service. |
| NameNode không `healthy` | Đọc `docker compose logs namenode datanode`. Tìm lỗi volume, địa chỉ RPC hoặc safe mode trước khi thử lại. Giữ nguyên volume hiện có. |
| Thiếu Ivy/Maven JAR | Cho phép Docker truy cập kho Maven đã khai báo. Lần đầu lấy gói Iceberg/JDBC/Kafka; volume Ivy giữ cache cho lần sau. |
| PostgreSQL báo sai password sau khi sửa `.env` | Mật khẩu PostgreSQL được tạo lần đầu trong volume. Dùng lại env phù hợp với volume đó, hoặc cấu hình một Compose project thử riêng. |
| Forecast thiếu dòng cuối ngày | Kiểm tra producer và checkpoint actual của giờ sau nửa đêm, đủ hai mẫu cho mỗi hộ. Xem `waiting_hours` và `missing_intervals`. |
| `Full demo requires a fresh prefix` | Đổi prefix để chạy mới. Nếu tiếp tục run cũ, dùng đúng YAML/prefix và chọn phase đã bị ngắt. |
| Mở GitHub báo 404 | Kiểm tra URL repo và tên branch. Nếu GitHub yêu cầu quyền truy cập, dùng tài khoản có quyền đọc repo nhóm. |
