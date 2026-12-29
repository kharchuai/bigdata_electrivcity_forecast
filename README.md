# Low Carbon London — Dự báo công suất điện theo giờ

Repo bàn giao cho nhóm. Luồng bắt đầu: **dựng Docker → khởi tạo database và bảng → nạp CSV mẫu bằng `load_history_data()`**. Sau đó có thể chạy demo streaming replay/actual và dự báo. Kết quả nghiệm thu London thật và benchmark của dự án được trình bày riêng trong [hồ sơ triển khai Step 01–16](docs/PROJECT_GUIDE.md).

[Kết quả thử cài và chạy từ volume trống trên Windows/Docker Desktop](evidence/portable-verification.json)

```text
CSV → archive và checksum trên HDFS → Bronze Iceberg
CSV demo → Kafka replay/actual → Spark Structured Streaming ↗
Bronze → Silver nửa giờ và theo giờ → đặc trưng → XGBoost → model HDFS
Silver actual + model → PostgreSQL dự báo/actual/trạng thái → dbt
Airflow → điều phối các lệnh train và forecast
```

## 1. Chuẩn bị môi trường và dựng Docker

Cài **Git**, **Docker Desktop** (Linux containers, Compose V2) và **Python 3.10–3.12**. Chạy các lệnh PowerShell từ thư mục gốc repo. Lần đầu cần Internet để tải image, thư viện Python và các JAR Spark/Iceberg.

```powershell
git clone --branch feature/separate-load-history-data --single-branch https://github.com/kharchuai/bigdata_electrivcity_forecast.git low-carbon-london-forecast
cd low-carbon-london-forecast
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts/setup_local.py

docker compose config --quiet
docker compose build namenode spark
```

`setup_local.py` tạo `.env` với mật khẩu ngẫu nhiên và CSV tổng hợp `data/demo/LCL-June2015v2_0.csv` gồm hai khách hàng `MAC900001`, `MAC900002`. Chạy lại giữ nguyên file đã có. Trên macOS/Linux, dùng `python3 -m venv .venv` và `.venv/bin/python` thay cho `.\.venv\Scripts\python.exe`.

Image Hadoop được dựng từ Apache Hadoop ghim digest trong [Dockerfile](infra/Dockerfile.hadoop). Image Spark bao gồm mã nguồn và script history; không cần cài PySpark trên máy host. Không đưa `.env` hoặc dữ liệu runtime vào Git.

## 2. Khởi tạo database và các bảng

Khởi động PostgreSQL và HDFS:

```powershell
docker compose up -d --wait postgres namenode datanode
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps init
```

Các bước này có nhiệm vụ:

| Bước | Kết quả |
| --- | --- |
| `postgres` | Với volume mới, tạo application database `electricity`; script bootstrap tạo catalog database `iceberg_catalog` và role cấu hình trong `.env` |
| `namenode`, `datanode`, `hdfs-init` | Khởi động HDFS và chuẩn bị các thư mục source, warehouse, models, checkpoints, spark-events |
| `init` | Tạo các bảng PostgreSQL trong `ops`, `forecast` và các bảng Iceberg Bronze/Silver/Gold/quarantine |

Tên database/role thực tế lấy từ `.env`, tên bảng lấy từ `configs/local.yaml`. `--no-deps` cho phép khởi tạo bảng sau PostgreSQL/HDFS mà không kéo Kafka vào luồng nạp batch; lệnh init hiện kiểm tra cấu hình Kafka nhưng không kết nối broker. Bootstrap database PostgreSQL chỉ chạy khi volume còn mới; nếu dùng volume cũ, giữ đúng credentials của volume đó. Lệnh init giữ dữ liệu và bảng đã tương thích; schema cũ không tương thích cần migration riêng theo [hướng dẫn dự án](docs/PROJECT_GUIDE.md).

## 3. Nạp dữ liệu CSV mẫu vào Bronze và Silver

`prepare_history.py` đọc chung `configs/local.yaml`, mặc định chạy bằng Docker qua service `runner` của `compose.yaml`. Bước nạp chỉ dùng các bảng đã có, không tạo schema/bảng và không huấn luyện model.

Kiểm tra CSV mẫu trước khi nạp:

```powershell
.\.venv\Scripts\python.exe scripts/prepare_history.py --source data/demo --check-only
```

Nạp 10 ngày lịch sử mẫu trước mốc bắt đầu replay:

```powershell
.\.venv\Scripts\python.exe scripts/prepare_history.py `
  --source data/demo --run-id history-sample-001 `
  --start "2013-12-21T00:00:00" --end "2013-12-31T00:00:00"
```

Lệnh gọi `load_history_data()` để thực hiện:

```text
CSV → archive/manifest trên HDFS → Bronze raw_events
    → kiểm tra dữ liệu và xử lý trùng/xung đột
    → Silver readings_30min + consumption_hourly
    → quarantine cho các dòng lỗi
```

| Nơi lưu | Nội dung |
| --- | --- |
| HDFS `source/low_carbon_london/archives/<hash>` | CSV gốc và manifest SHA-256 |
| Iceberg `bronze.raw_events` | Dòng CSV nguyên bản và provenance |
| Iceberg `silver.readings_30min` | Số đo hợp lệ; kWh/30 phút đổi sang kW bằng nhân 2 |
| Iceberg `silver.consumption_hourly` | Công suất trung bình giờ và trạng thái đầy đủ/thiếu dữ liệu |
| Iceberg `ops.quarantine_events` | Dòng lỗi và giá trị xung đột |
| PostgreSQL `ops.runs`, `ops.job_runs` | Trạng thái, metrics và snapshot của lần nạp |

Với CSV do `setup_local.py` sinh và khoảng trên, một run mới có **960 dòng Bronze, 960 số đo Silver và 480 giờ hoàn chỉnh**. Xem JSON kết quả của lệnh hoặc kiểm tra tracking:

```powershell
docker compose exec -T postgres psql -U electricity -d electricity -c "select job_key, status, input_rows, output_rows from ops.job_runs where run_id='history-sample-001' order by started_at;"
```

Bỏ `--start`/`--end` để tự suy ra toàn bộ khoảng CSV. `start < DateTime <= end` vì timestamp là thời điểm kết thúc số đo. `source.customer_ids: []` nạp tất cả khách hàng; `customer_count` của demo không giới hạn batch. Dùng cùng ID/cấu hình/CSV để tiếp tục lượt bị ngắt; đổi ID tạo một bộ dữ liệu mới theo `run_id`.

Khi dùng dữ liệu thật, đặt `source.path` trong `local.yaml` hoặc truyền `--source "E:/datasets/LCL"`. Đường dẫn nguồn mặc định `data/london/Small LCL Data` chưa được tạo bởi setup, vì vậy quickstart chỉ rõ `--source data/demo`. Xem [parser và vị trí các hàm history](scripts/PREPARE_HISTORY.md).

## 4. Chạy tiếp demo streaming và dự báo

Tác vụ batch ở bước 3 chỉ nạp dữ liệu: nó không xuất `prepared.yaml`, không huấn luyện model và không tự gắn lần nạp đó vào trạng thái demo. Để chạy demo đầy đủ, khởi tạo Kafka rồi dùng pha history của demo để chuẩn bị model và cấu hình tương thích:

```powershell
docker compose up -d --wait kafka
docker compose run --rm --no-deps kafka-init
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase history --keep-services
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase stream --speed 0 --keep-services
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase forecast --keep-services
```

Ba pha dùng cùng config và prefix. Pha history của demo tạo run riêng, nạp lịch sử của run đó và huấn luyện XGBoost; pha stream chạy replay/actual qua Kafka. Vì các bảng có `run_id` trong khóa, dữ liệu batch `history-sample-001` và dữ liệu demo thuộc hai run khác nhau. Để tái sử dụng trực tiếp run batch cho dự báo tùy chỉnh, cần huấn luyện model và cấu hình đúng history run, hourly snapshot và cohort tương ứng.

Hoặc sau khi bật Kafka, chạy demo đầy đủ bằng một lệnh:

```powershell
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase full --speed 0 --keep-services
```

Demo thành công có event `demo_complete` với 48 dự báo và 48 actual khớp cho hai hộ. Xem `artifacts/portable-demo/team-first-demo-2013-12-31-step14/state.json` và `forecast.log`. Chạy lại cùng phase/prefix để tiếp tục; dùng prefix mới cho lượt khác. `--keep-services` giữ stack sau khi chạy.

Để xem các dòng dự báo và số đo tương ứng, mở SQL client kết nối PostgreSQL local hoặc dùng lệnh sẵn có. Với PostgreSQL GUI, dùng `PGUSER` và `PGPASSWORD` trong `.env`, database `electricity`, cổng mặc định `25432`.

```powershell
docker compose exec -T postgres psql -U electricity -d electricity -c "select customer_id, forecast_origin, predicted_kw from forecast.predictions where run_id='team-first-demo-2013-12-31-step14-forecast' order by forecast_origin, customer_id limit 8;"
```

| Thành phần | Địa chỉ máy cá nhân |
| --- | --- |
| Airflow, sau khi bật profile `airflow` | [127.0.0.1:28080](http://127.0.0.1:28080), tài khoản `step13` |
| HDFS NameNode | [127.0.0.1:29870](http://127.0.0.1:29870) |
| PostgreSQL | `127.0.0.1:25432` |
| Kafka | `127.0.0.1:29092`, bên trong Compose dùng `kafka:9092` |

Repo có UI quản trị Airflow và HDFS. Kết quả dự báo được xem qua SQL và view dbt. [Hướng dẫn đầy đủ về dbt, Airflow, recovery, benchmark và dừng stack](docs/PROJECT_GUIDE.md#chạy-các-thành-phần-còn-lại)

## File trong repo

| Thư mục | Nội dung |
| --- | --- |
| `src/electricity_forecast/`, `sql/` | Pipeline Python, CLI, tracking, forecast và schema PostgreSQL |
| `configs/`, `infra/`, `compose.yaml` | Profile demo, cấu hình lakehouse, Dockerfile Hadoop/Spark/Airflow/dbt |
| `dags/`, `dbt/` | Hai DAG, hai view báo cáo và fixture SQL |
| `scripts/` | Setup local, nạp CSV riêng bằng `load_history_data()`, demo, recovery và benchmark |
| `notebooks/`, `tests/` | EDA, unit test, và các test tích hợp opt-in |
| `docs/`, `evidence/` | Tài liệu bàn giao, thiết kế, và số liệu nghiệm thu đã chọn |

`.env`, dữ liệu nhà cung cấp, artifact runtime, volume Docker, model và checkpoint được tạo hoặc lấy trên từng máy. Chỉ dùng fixture tổng hợp cho quickstart. Để chạy trên dữ liệu London thật, tải CSV từ [danh mục Greater London Authority](https://www.data.gov.uk/dataset/df8e55d4-c6d0-498e-abd8-f4c678766cbe/smartmeter-energy-consumption-data-in-london-households1) và làm theo hướng dẫn dữ liệu trong [PROJECT_GUIDE](docs/PROJECT_GUIDE.md). Các tài liệu Step cũ mô tả môi trường nghiệm thu ban đầu, còn các lệnh trong README và PROJECT_GUIDE dùng các tên và cổng của bản bàn giao này.
