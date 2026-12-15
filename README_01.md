# Low Carbon London Portable — Hướng dẫn dự án và số liệu đánh giá

Dự án dự báo **công suất điện trung bình theo giờ của từng hộ** từ dữ liệu công tơ Low Carbon London. Pipeline dùng Spark để xử lý và huấn luyện, Kafka để phát lại dữ liệu, Iceberg trên HDFS để lưu các tầng dữ liệu, PostgreSQL để lưu kết quả, và dbt để tính sai số. Airflow cung cấp DAG điều phối train và forecast.

Bắt đầu với [README chạy nhanh](README.md) nếu chỉ cần demo. Xem [tài liệu lưu trữ](README_STORAGE.md) để tra schema, khóa, snapshot và volume, hoặc [hồ sơ Step 01–16](docs/PROJECT_GUIDE.md) để xem các lần nghiệm thu.

## 1. Dữ liệu và bài toán dự báo

### Hai cấu hình dữ liệu

| Cấu hình | Nguồn | Phạm vi |
| --- | --- | --- |
| [configs/demo-portable.yaml](configs/demo-portable.yaml) | CSV tổng hợp do [setup_local.py](scripts/setup_local.py) sinh tại `data/demo/LCL-June2015v2_0.csv` | 1.060 dòng số đo, hai hộ `MAC900001` và `MAC900002`. Dùng 10 ngày lịch sử, phát lại ngày 31/12/2013 và lấy thêm một giờ actual sau nửa đêm. Kỳ vọng 48 cặp dự báo–thực tế. |
| [configs/local.yaml](configs/local.yaml) | CSV thật từ [bộ Low Carbon London](https://www.data.gov.uk/dataset/df8e55d4-c6d0-498e-abd8-f4c678766cbe/smartmeter-energy-consumption-data-in-london-households1), đặt dưới `data/london/Small LCL Data/` | Cấu hình mẫu chọn 50 hộ và dùng 367 ngày lịch sử cho một cửa sổ huấn luyện. Dữ liệu nhà cung cấp được tải riêng. Các kết quả nghiệm thu ở mục 5 gắn với cohort, ngày và snapshot cụ thể của từng lượt chạy. |

Adapter đọc các file `LCL-June2015v2_*.csv`. Các trường nguồn gồm `LCLid` (mã hộ), `stdorToU` (nhóm biểu giá trong CSV), `DateTime` (cuối khoảng đo) và `KWH/hh (per half hour)` (điện năng trong nửa giờ). Lịch sử được lưu lại trên HDFS kèm SHA-256 và manifest. Pipeline kiểm tra độ phủ lịch sử trước khi chọn nhóm hộ. Nếu khai báo `source.customer_ids`, số ID phải khớp `source.customer_count`.

### Đơn vị và timestamp

CSV ghi **kWh trong 30 phút**. Silver đổi sang công suất trung bình **kW** bằng cách chia cho `0,5 giờ`. Ví dụ một khoảng đo có `0,25 kWh` tương ứng `0,5 kW`. Một giờ chỉ có giá trị `hourly_avg_kw` khi đủ hai mốc nửa giờ hợp lệ khác nhau.

Mẫu kết thúc lúc `09:30` đo khoảng `09:00–09:30`. Mẫu kết thúc lúc `10:00` đo khoảng `09:30–10:00`. Cả hai cùng thuộc giờ `09:00–10:00`. Khóa số đo ở Silver là `(run_id, customer_id, reading_end)`.

Các mốc nghiệp vụ giữ ngày giờ gốc của CSV London. Python dùng `datetime` không có `tzinfo`, Spark/Iceberg dùng `TIMESTAMP_NTZ` và PostgreSQL dùng `timestamp without time zone`. Mốc nghiệp vụ có `Z` hoặc offset bị từ chối. Lịch Airflow dùng UTC, còn `forecast_origin` là mốc nghiệp vụ được truyền rõ trong cấu hình chạy. Xem [hợp đồng dữ liệu](src/electricity_forecast/contracts.py) và [cách tổng hợp giờ](src/electricity_forecast/processing.py).

Tại origin tròn giờ `t`, model dự báo công suất trung bình của khoảng `[t + 1 giờ, t + 2 giờ)`. Origin `09:00` dùng các giờ đã hoàn tất đến `09:00` để dự báo `10:00–11:00`. Origin `23:00` dự báo giờ `00:00–01:00` ngày kế tiếp, nên demo nạp thêm một giờ actual. Mỗi ngày có 24 origin cho mỗi hộ.

## 2. Pipeline và nơi lưu đầu ra

```mermaid
flowchart LR
    History[CSV lịch sử] --> Archive[HDFS archive và checksum]
    Archive --> Bronze[Iceberg Bronze]
    Replay[CSV replay và actual] --> Kafka[Kafka]
    Kafka --> Stream[Spark Structured Streaming]
    Stream --> Bronze
    Bronze --> Quality[Kiểm tra và chống trùng]
    Quality --> Quarantine[Iceberg quarantine]
    Quality --> HalfHour[Silver 30 phút]
    HalfHour --> Hourly[Silver theo giờ]
    Hourly --> Feature[Đặc trưng tại origin]
    Feature --> Train[Huấn luyện Spark XGBoost]
    Train --> Model[Model và manifest trên HDFS]
    Model --> Forecast[Dự báo và đối chiếu actual]
    Feature --> Forecast
    Hourly --> Forecast
    Forecast --> PG[PostgreSQL]
    PG --> DBT[View dbt]
```

| Công đoạn | Mã chính | Đầu ra |
| --- | --- | --- |
| Nạp lịch sử | [replay.py](src/electricity_forecast/replay.py) | Archive và manifest trên HDFS, bảng `lakehouse.bronze.raw_events`. |
| Replay và streaming | [stream_replay.py](src/electricity_forecast/stream_replay.py), [stream.py](src/electricity_forecast/stream.py) | Sự kiện có `run_id` qua Kafka, Bronze có topic/partition/offset và checkpoint theo lượt chạy. Replay cung cấp phần số đo cần cho dự báo, còn pha actual thu phần bổ sung sau ngày cuối. |
| Làm sạch và tổng hợp | [processing.py](src/electricity_forecast/processing.py), [storage.py](src/electricity_forecast/storage.py) | `silver.readings_30min`, `silver.consumption_hourly` và `ops.quarantine_events` trong catalog Iceberg `lakehouse`. Giờ thiếu mẫu mang trạng thái `WAITING_FOR_DATA`. |
| Đặc trưng và huấn luyện | [features.py](src/electricity_forecast/features.py), [ml.py](src/electricity_forecast/ml.py) | Đặc trưng gồm giờ hoàn tất gần nhất, trung bình 24 giờ trước, cùng giờ mục tiêu của ngày trước và tuần trước, giờ trong ngày và thứ trong tuần. Train chia dữ liệu theo thời gian, lưu model và manifest theo phiên bản trên HDFS. |
| Dự báo và ghi kết quả | [forecast.py](src/electricity_forecast/forecast.py) | Dùng các snapshot history/replay/actual và `model_version` đã chốt. Ghi `forecast.predictions`, `forecast.actual_hourly` và `ops.forecast_status` trong một transaction PostgreSQL. |
| Báo cáo và điều phối | [dbt/models/](dbt/models/), [dags/pipeline.py](dags/pipeline.py) | Hai view `dbt_reporting.forecast_errors` và `dbt_reporting.forecast_metrics_daily`. Airflow có hai DAG `electricity_training` và `electricity_hourly_forecast`. |

Hai profile mẫu chọn **Spark XGBoost** với chính sách `report_only`. Cửa sổ Portable chia thành 7 ngày warm-up và mỗi tập train, validation, test có 1 ngày. Cấu hình London thật dùng 7 ngày warm-up, 240 ngày train, 60 ngày validation và 60 ngày test. Bảng `lakehouse.gold.forecast_features` có schema và hàm ghi. Các lệnh train và forecast mặc định tính đặc trưng trực tiếp từ snapshot Silver theo giờ.

Dữ liệu vận hành được truy vết bằng `run_id`, snapshot Iceberg, phiên bản model và log. Các bảng `ops.runs` và `ops.job_runs` ghi trạng thái, lần thử, số dòng và thông tin đầu vào. PostgreSQL có một database ứng dụng và một database riêng cho Iceberg JDBC catalog. File dữ liệu và metadata Iceberg nằm trên HDFS. [Chi tiết bảng và vị trí lưu](README_STORAGE.md)

## 3. Cấu trúc thư mục

| Đường dẫn | Vai trò |
| --- | --- |
| [src/electricity_forecast/](src/electricity_forecast/) | Các module nghiệp vụ, hợp đồng dữ liệu, cấu hình và CLI. `cli.py` là điểm vào từng job. |
| [scripts/](scripts/) | `setup_local.py` tạo môi trường và fixture. `run_demo.py` ghép các bước chạy demo. `demo_recovery.py` kiểm tra phục hồi. `run_benchmark.py` điều phối benchmark. |
| [configs/](configs/) | Profile Portable và London thật, cùng thiết lập lịch sử, forecast, nguồn, kho lưu trữ và benchmark. |
| [compose.yaml](compose.yaml), [infra/](infra/) | Hạ tầng Docker cho Hadoop, Kafka, Spark, PostgreSQL, dbt và Airflow. Các profile bật công cụ theo nhu cầu. |
| [sql/](sql/), [dbt/](dbt/), [dags/](dags/) | DDL PostgreSQL, view và test báo cáo, DAG điều phối. |
| [tests/](tests/), [notebooks/](notebooks/) | Test hợp đồng, nghiệp vụ, tích hợp và notebook khám phá dữ liệu. |
| [docs/](docs/), [evidence/](evidence/) | Thiết kế từng bước, hướng dẫn vận hành và bản trích số liệu nghiệm thu. |
| `data/`, `artifacts/`, `reports/` | Thư mục local được tạo hoặc nạp khi chạy. Chứa CSV, trạng thái/log demo và kết quả benchmark. |

## 4. Cách chạy

Các lệnh dùng **PowerShell** từ thư mục con chứa `compose.yaml`. Dùng Python **3.10–3.12**, Docker Desktop ở chế độ Linux containers và Docker Compose V2. Lần dựng đầu cần mạng để tải dependency, base image và JAR. Trên Linux/macOS, thay `.\.venv\Scripts\python.exe` bằng `.venv/bin/python`.

### 4.1. Chuẩn bị và khởi tạo stack

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts/setup_local.py

docker compose config --quiet
docker compose build namenode spark
docker compose up -d --wait postgres namenode datanode kafka
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps init

docker compose run --rm --no-deps runner python3 -m electricity_forecast.cli check-infra --config configs/demo-portable.yaml
```

`setup_local.py` tạo `.env` và CSV tổng hợp khi thiếu. Chạy lại giữ file đã có. `hdfs-init` và `kafka-init` chuẩn bị thư mục và topic, sau đó `init` tạo bảng PostgreSQL và Iceberg. [Dockerfile Hadoop](infra/Dockerfile.hadoop) dùng base image Apache Hadoop đã ghim digest.

| Thành phần | Địa chỉ mặc định trên host |
| --- | --- |
| PostgreSQL ứng dụng | `127.0.0.1:25432`, database `electricity` |
| Kafka | `127.0.0.1:29092`, trong Compose dùng `kafka:9092` |
| HDFS NameNode UI | [127.0.0.1:29870](http://127.0.0.1:29870) |
| Spark UI | [127.0.0.1:24040](http://127.0.0.1:24040) khi ứng dụng Spark chạy trong service `spark` |
| Airflow UI | [127.0.0.1:28080](http://127.0.0.1:28080) sau khi bật profile `airflow` |

Các cổng host và thông tin đăng nhập được đọc từ `.env`. Dùng giá trị của máy mình khi kết nối SQL client hoặc Airflow.

### 4.2. Chạy demo end-to-end

```powershell
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase full --speed 0 --keep-services
```

`--phase full` chạy lần lượt lịch sử, train, replay, actual và forecast. `--speed 0` phát sự kiện với độ trễ mô phỏng bằng 0. `--keep-services` giữ stack chạy để truy vấn kết quả. Đổi `--run-prefix` cho lượt mới. Dùng lại prefix cùng phase `history`, `stream` hoặc `forecast` để tiếp tục sau lỗi khi đã hoàn thành bước phụ thuộc.

Khi thành công, log có sự kiện `demo_complete` với 48 dự báo khớp 48 số thực tế. Với prefix ở trên, trạng thái và log nằm trong `artifacts/portable-demo/team-first-demo-2013-12-31-step14/`. Xem `state.json` để lấy snapshot và phiên bản model, rồi xem `forecast.log` để đọc kết quả dự báo. Có thể kiểm tra trực tiếp trong PostgreSQL.

```powershell
docker compose exec -T postgres psql -U electricity -d electricity -c "select customer_id, forecast_origin, target_start, predicted_kw from forecast.predictions where run_id = 'team-first-demo-2013-12-31-step14-forecast' order by forecast_origin, customer_id limit 8;"
```

### 4.3. Tạo view báo cáo dbt

Sau demo, build và kiểm tra view trên database ứng dụng. Nếu đã đổi prefix, thay `run_id` tương ứng.

```powershell
docker compose build dbt
docker compose run --rm --no-deps dbt build --target local
docker compose run --rm --no-deps dbt test --target local

docker compose exec -T postgres psql -U electricity -d electricity -c "select forecast_date, expected_origins, matched_origins, matched_coverage, mae_kw, rmse_kw from dbt_reporting.forecast_metrics_daily where run_id = 'team-first-demo-2013-12-31-step14-forecast';"
```

Dùng `forecast_errors` để lấy các cột `customer_id`, `target_start`, `predicted_kw` và `actual_kw` khi vẽ biểu đồ. Dùng `forecast_metrics_daily` để tổng hợp theo lượt và ngày origin.

### 4.4. Chạy với dữ liệu London thật

Tải bộ CSV theo [hướng dẫn dữ liệu London](docs/PROJECT_GUIDE.md#dùng-dữ-liệu-low-carbon-london-thật) rồi đặt file đúng `source.path` và `source.file_glob`. Chọn cohort và khoảng ngày có đủ lịch sử, replay và giờ actual sau ngày cuối. Có thể kiểm tra riêng bước nạp/xử lý lịch sử sau khi đã dựng stack.

```powershell
docker compose run --rm --no-deps runner python3 -m electricity_forecast.cli validate-config --config configs/local.yaml --require-connections
docker compose run --rm --no-deps runner python3 -m electricity_forecast.cli load-history --config configs/local.yaml --run-id london-history-first
docker compose run --rm --no-deps runner python3 -m electricity_forecast.cli process-history --config configs/local.yaml --run-id london-history-first
```

Ghi lại `hourly_snapshot_id` từ lượt mới. Khi kiểm tra đầu vào huấn luyện, dùng `retrain-model --check-only` với run ID, cutoff và snapshot của chính lượt đó. Khi tái lập dự báo, chốt snapshot history/replay/actual và model version phù hợp với cohort. [Hướng dẫn huấn luyện và forecast](docs/STEP_11_DESIGN.md)

### 4.5. Airflow, phục hồi, benchmark và test

Airflow là đường chạy điều phối riêng. Bật profile `airflow` sau khi đã tạo `.env`. Đăng nhập UI bằng tài khoản `step13` và `AIRFLOW_LOCAL_ADMIN_PASSWORD` của máy đó. Với lượt thử thủ công, dùng tham số từ `state.json`, chọn run ID mới và xem [hướng dẫn DAG](docs/STEP_13_AIRFLOW.md). Hai DAG được cấu hình để bắt đầu ở trạng thái paused.

```powershell
docker compose --profile airflow build airflow-scheduler
docker compose --profile airflow up -d --wait --wait-timeout 300 airflow-api-server airflow-dag-processor airflow-scheduler
```

Dùng lượt Portable đã hoàn tất để thử phục hồi. Chạy benchmark sau demo, dbt và Airflow ở trạng thái paused để công cụ ghi trạng thái trước/sau. Đổi ID mỗi lượt benchmark.

```powershell
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase recovery --speed 0 --keep-services
.\.venv\Scripts\python.exe scripts/run_benchmark.py --config configs/demo-portable.yaml --demo-state artifacts/portable-demo/team-first-demo-2013-12-31-step14/state.json --benchmark-id step15-team-first

docker compose run --rm --no-deps --pull never -T -v './dags:/app/dags:ro' -v './notebooks:/app/notebooks:ro' runner python3 -m unittest discover -s tests -v
docker compose --profile airflow stop
```

Báo cáo benchmark nằm dưới `reports/benchmark/<benchmark-id>/`. Suite thông thường bỏ qua các ca tích hợp cần cờ `RUN_*_TESTS`. Lệnh `stop` giữ lại volume. Xem [hướng dẫn xử lý lỗi](docs/PROJECT_GUIDE.md#xử-lý-lỗi-thường-gặp) nếu stack hoặc lượt chạy dừng giữa chừng.

## 5. Metrics và kết quả đánh giá

### 5.1. Độ chính xác và độ phủ dự báo

| Chỉ số | Cách đọc |
| --- | --- |
| MAE (kW) | Trung bình độ lệch tuyệt đối giữa dự báo và actual trên các cặp khớp. |
| RMSE (kW) | Căn bậc hai của trung bình bình phương sai số. Sai số lớn có ảnh hưởng mạnh hơn. |
| Bias (kW) | Trung bình của `predicted_kw − actual_kw`. Số dương cho thấy dự báo trung bình cao hơn thực tế. |
| MAPE (%) | Trung bình phần trăm sai số trên các cặp có actual khác 0. dbt ghi số mẫu được tính và số mẫu actual bằng 0 bị loại. |
| Độ phủ | dbt tính tỷ lệ origin có dự báo, có actual, và có cả hai trên số origin kỳ vọng được ghi trạng thái. Khi làm báo cáo, đối chiếu mẫu số này với số hộ × số origin của lượt chạy. |

dbt ghép theo `run_id`, `customer_id` và đúng hai biên `target_start/target_end` của khoảng mục tiêu. Các trường hợp thiếu actual hoặc thiếu feature được phản ánh trong cột trạng thái và độ phủ. Sai số chỉ tính trên các cặp đủ dữ liệu.

| Lượt nghiệm thu | Phạm vi | Cặp khớp | MAE (kW) | RMSE (kW) |
| --- | --- | ---: | ---: | ---: |
| Portable | Fixture tổng hợp, 2 hộ × 24 origin | 48/48 | 0,020257 | 0,028956 |
| London thật, Step 11 | 50 hộ × 24 origin | 1.200/1.200 | 0,191404 | 0,371543 |
| London thật, Step 14 | 2 hộ × 24 origin, kèm thử phục hồi | 48/48 | 0,162460 | 0,209614 |

[Số liệu Portable](evidence/portable-verification.json) · [Số liệu nghiệm thu London](evidence/accepted-results.json)

Đọc sai số theo phạm vi trong bảng. Kết quả fixture kiểm chứng khả năng tái chạy. Để kết luận model cải thiện bao nhiêu, so với baseline trên cùng hộ, origin và snapshot test. View dbt có hỗ trợ `baseline_kw` và các cột sai số baseline. Luồng forecast mặc định hiện để `baseline_kw` trống. Baseline đơn giản để bổ sung phép so sánh là công suất trung bình của giờ đã hoàn tất gần nhất trước origin.

### 5.2. Hiệu năng xử lý

Benchmark gốc có **9 kịch bản**, mỗi kịch bản gồm 1 warm-up và 3 lượt đo. Mỗi ô kết quả là trung vị của ba lượt đo trong kịch bản tương ứng. Workload Spark mở rộng từ profile của hai hộ thật. Workload Kafka dùng payload tổng hợp và đo ACK của broker.

| Quy mô Spark | Lịch sử 30 ngày (giây) | Lịch sử 60 ngày (giây) |
| --- | ---: | ---: |
| 50 hộ mô phỏng | 11,702 | 9,175 |
| 100 hộ mô phỏng | 9,824 | 9,905 |
| 370 hộ mô phỏng | 11,226 | 12,822 |

Kịch bản Spark lớn nhất có **541.680 dòng đầu vào** và **8.880 dòng đặc trưng đầu ra**. Thời gian gồm dựng input và tính đặc trưng. Để đọc sâu hơn, báo cáo lưu số dòng, feature rows/s và độ phân tán theo từng kịch bản.

| Tốc độ đặt Kafka (tin/giây) | Thông lượng thực đo trung vị (ACK/giây) |
| ---: | ---: |
| 100 | 98,304 |
| 500 | 183,822 |
| 1.000 | 229,120 |

Thông lượng trong bảng thuộc **producer Kafka**. Nếu đánh giá tốc độ toàn tuyến Kafka → Bronze → Silver, đo riêng thời gian từ lúc phát đến khi dữ liệu được xác nhận trong Silver cùng số dòng xử lý thành công. [Phạm vi và cách đo benchmark](docs/STEP_15_BENCHMARK.md) · [Ma trận nghiệm thu](evidence/accepted-results.json)

### 5.3. Độ đúng dữ liệu và phục hồi

- **Kết quả theo tầng.** Step 10 trên dữ liệu London thật ghi nhận 2.400 dòng Bronze, 2.400 dòng Silver half-hour và 1.200 giờ hoàn chỉnh. Hồ sơ ghi 0 dòng quarantine trong lượt đó.
- **Phục hồi.** Step 14 ghi nhận 4 ca đạt gồm gửi trùng, thiếu rồi bổ sung mẫu, restart stream từ checkpoint và retry.
- **Tái lập Portable.** Hồ sơ chạy từ volume trống ghi 119 test pass, 33 skip theo môi trường và 0 lỗi trên tổng 152 test. dbt trên dữ liệu demo có 33 mục build và 31 test pass. [Hồ sơ Portable](evidence/portable-verification.json)
- **Kiểm tra nhanh benchmark Portable.** Hồ sơ ghi hai kịch bản thử thành công và xác nhận trạng thái dữ liệu được bảo vệ giữ nguyên trước và sau khi đo. Ma trận đầy đủ chín kịch bản thuộc hồ sơ benchmark gốc. [Bằng chứng Portable](evidence/portable-verification.json)
- **Phạm vi đã kiểm chứng.** Benchmark hiện xác nhận hai workload trên máy local. Kịch bản pause/catch-up dài và throughput production vẫn là phần mở rộng. Airflow trong hồ sơ đã được thử ở các lượt hồi cứu, với hai DAG được giữ paused sau kiểm tra. [Giới hạn nghiệm thu](docs/PROJECT_GUIDE.md#kết-quả-london-thật-đã-nghiệm-thu)
