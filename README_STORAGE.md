# Bảng dữ liệu và lưu trữ — Low Carbon London

Tài liệu mô tả schema và nơi lưu dữ liệu của bản Low Carbon London Portable. Dùng [README](README.md) để dựng stack và chạy demo, hoặc [PROJECT_GUIDE](docs/PROJECT_GUIDE.md) để chạy với dữ liệu London thật, dbt, Airflow và benchmark.

## 1. Tổng quan nơi lưu dữ liệu

Code hiện định nghĩa **5 bảng Iceberg** cho dữ liệu xử lý và **5 bảng PostgreSQL nghiệp vụ** cho kết quả, trạng thái. PostgreSQL còn có database riêng phục vụ JDBC catalog của Iceberg.

| Thành phần | Nơi lưu theo cấu hình mẫu | Vai trò |
|---|---|---|
| Kafka | Topic mặc định `electricity_readings`, volume `kafka-data` | Giữ sự kiện replay và actual theo lượt chạy. Demo tạo topic riêng cho từng pha. |
| HDFS | `hdfs://namenode:8020/electricity` | Lưu file bảng Iceberg, thư mục nguồn, model, checkpoint và Spark event log. |
| Iceberg warehouse | `hdfs://namenode:8020/electricity/warehouse` | Chứa file dữ liệu Parquet và các file metadata của bảng Iceberg. |
| PostgreSQL nghiệp vụ | Database `electricity`, lấy tên từ `PGDATABASE` | Lưu 5 bảng trong schema `ops` và `forecast`. |
| PostgreSQL catalog | Database `iceberg_catalog`, lấy tên từ `ICEBERG_DATABASE` | JDBC catalog quản lý đăng ký bảng/namespace và tham chiếu vị trí metadata Iceberg. Các dòng số đo không được lưu trong database này. |
| Kết quả trên máy cá nhân | `artifacts/portable-demo/`, `reports/benchmark/` | Trạng thái, log demo và kết quả benchmark theo lượt chạy. Runner mount `reports/` thành `/app/reports`. |
| Báo cáo dbt | Schema `dbt_reporting` trong database ứng dụng | View `forecast_errors` đối chiếu theo dự báo. View `forecast_metrics_daily` tổng hợp sai số và độ bao phủ theo ngày. |

Các tên database ở trên là giá trị mẫu trong `.env.example` và giá trị mặc định trong Compose; tên hiệu lực lấy từ môi trường chạy. Không đọc mật khẩu từ tài liệu này.

### Luồng dữ liệu

```mermaid
flowchart TD
    F[CSV lịch sử] --> AR[Bản nguồn và checksum trên HDFS]
    AR --> B[Iceberg Bronze raw_events]
    D[CSV replay và actual] --> K[Kafka]
    K --> S[Spark Structured Streaming và checkpoint HDFS]
    S --> B
    B --> R[Iceberg Silver readings_30min]
    B --> Q[Iceberg quarantine_events]
    R --> H[Iceberg Silver consumption_hourly]
    H --> G[Đặc trưng tính từ snapshot giờ]
    G --> T[Huấn luyện và lưu model HDFS]
    G --> P[Dự báo bằng model đã chốt]
    T --> P
    P --> PG[PostgreSQL predictions và forecast_status]
    H --> A[PostgreSQL actual_hourly]
    PG --> DBT[dbt đối chiếu dự báo và thực tế]
    A --> DBT
```

Airflow gọi lệnh train và forecast. Script demo điều phối lịch sử, huấn luyện, hai pha Kafka replay/actual và dự báo.

## 2. Code tạo bảng và cấu hình nằm ở đâu?

| File | Thành phần cần xem | Chức năng |
|---|---|---|
| [local.yaml](configs/local.yaml) | `hdfs`, `iceberg`, `postgres` | Khai báo root HDFS, alias catalog, ánh xạ tên bảng và tên biến môi trường kết nối. |
| [config.py](src/electricity_forecast/config.py) | `Settings.warehouse`, `Settings.table()`, `postgres_kwargs()` | Ghép warehouse từ root HDFS; ghép tên bảng đầy đủ; chọn database nghiệp vụ hoặc catalog. |
| [storage.py](src/electricity_forecast/storage.py) | `ICEBERG_SCHEMAS`, `PARTITIONS` | Định nghĩa cột và partition của 5 bảng Iceberg. |
| [storage.py](src/electricity_forecast/storage.py) | `create_spark()` | Nối Spark với JDBC catalog PostgreSQL và warehouse HDFS. |
| [storage.py](src/electricity_forecast/storage.py) | `init_iceberg_tables()` | Thực thi SQL tạo namespace và bảng Iceberg. |
| [001_initial.sql](sql/001_initial.sql) | Các lệnh `CREATE SCHEMA`, `CREATE TABLE`, `CREATE INDEX` | Định nghĩa đầy đủ 5 bảng PostgreSQL nghiệp vụ. |
| [storage.py](src/electricity_forecast/storage.py) | `init_postgres()` | Đọc và thực thi file SQL trong một transaction. |
| [infrastructure.py](src/electricity_forecast/infrastructure.py) | `initialize()` | Điều phối tạo bảng PostgreSQL rồi tạo Spark và bảng Iceberg. |
| [cli.py](src/electricity_forecast/cli.py) | Lệnh `init`, `check-infra` | Điểm gọi từ dòng lệnh và Compose. |
| [compose.yaml](compose.yaml) | `postgres`, `hdfs-init`, `kafka-init`, `init`, `volumes` | Dựng dịch vụ, tạo thư mục HDFS/topic Kafka, chạy khởi tạo bảng, gắn volume lưu bền. |
| [postgres-init.sh](infra/postgres-init.sh) | Script entrypoint PostgreSQL | Tạo role/database catalog nếu chưa có; chạy khi khởi tạo volume PostgreSQL mới. Database nghiệp vụ được image PostgreSQL tạo qua `POSTGRES_DB`. |
| [metrics.py](src/electricity_forecast/metrics.py) | `start_run()`, `finish_run()`, `start_job()`, `finish_job()`, `record_forecast_status()` | Ghi/cập nhật các bảng vận hành PostgreSQL. |
| [contracts.py](src/electricity_forecast/contracts.py) | Các hằng khóa và `ReadingEvent` | Quy ước khóa nghiệp vụ, thời gian, đơn vị và kiểm tra sự kiện số đo. |

Luồng khởi tạo trong code:

```text
Compose
├── postgres: tạo database nghiệp vụ và database catalog trên volume mới
├── hdfs-init: tạo các thư mục gốc
├── kafka-init: tạo/kiểm tra topic
└── init: python3 -m electricity_forecast.cli init
    └── infrastructure.initialize(settings)
        ├── settings.validate_connections()
        ├── storage.init_postgres(settings)
        │   └── chạy sql/001_initial.sql
        ├── storage.create_spark(settings)
        └── storage.init_iceberg_tables(spark, settings)
```

`init` tạo cấu trúc bảng. `load-history` nạp lịch sử. `stream-replay` và `stream-ingest` xử lý replay và actual. `forecast-generate` ghi kết quả dự báo. Iceberg kiểm tra schema bảng có sẵn và hợp đồng của bảng readings London. PostgreSQL kiểm tra kiểu timestamp hiện có và ràng buộc hai mẫu mỗi giờ.

## 3. Vị trí logic, vị trí file và volume vật lý

### 3.1. Tên bảng Iceberg

`Settings.table(key)` ghép alias catalog và giá trị `iceberg.tables[key]`:

```text
lakehouse.silver.readings_30min
───────── ────── ──────────────
catalog   namespace  tên bảng
```

| Khóa trong YAML | Tên đầy đủ mặc định khi Spark truy vấn | Nơi lưu file |
|---|---|---|
| `iceberg.tables.bronze` | `lakehouse.bronze.raw_events` | Warehouse HDFS; location cụ thể do catalog/Iceberg xác định. |
| `iceberg.tables.readings` | `lakehouse.silver.readings_30min` | Warehouse HDFS; location cụ thể do catalog/Iceberg xác định. |
| `iceberg.tables.hourly` | `lakehouse.silver.consumption_hourly` | Warehouse HDFS; location cụ thể do catalog/Iceberg xác định. |
| `iceberg.tables.features` | `lakehouse.gold.forecast_features` | Warehouse HDFS; location cụ thể do catalog/Iceberg xác định. |
| `iceberg.tables.quarantine` | `lakehouse.ops.quarantine_events` | Warehouse HDFS; location cụ thể do catalog/Iceberg xác định. |

Code không gán `LOCATION` riêng cho từng bảng. Không nên coi đường dẫn tự ghép từ tên namespace/bảng là đường dẫn đã kiểm chứng. Muốn biết location thực tế, xem mục 9.

`lakehouse.ops.quarantine_events` là bảng Iceberg trên HDFS. Nó thuộc hệ thống khác với `ops.runs` trong PostgreSQL, dù đều có nhóm tên `ops`.

### 3.2. Các thư mục HDFS

Service `hdfs-init` tạo các thư mục sau dưới `hdfs.root_uri`:

```text
hdfs://namenode:8020/electricity/
├── source/         # CSV lưu trữ, checksum và manifest của từng lượt nạp
├── warehouse/      # file dữ liệu và metadata của bảng Iceberg
├── models/         # model Low Carbon London theo phiên bản, kèm manifest
├── checkpoints/    # tiến độ Structured Streaming theo run_id và tên query
└── spark-events/   # Spark event log, được create_spark() cấu hình sử dụng
```

`load-history` lưu bản nguồn dưới `source/low_carbon_london/archives/`. `stream-ingest` dùng `checkpoints/<run_id>/<query_name>/` để phục hồi offsets. Model của lượt demo cô lập nằm dưới `step14/<namespace>/models/low_carbon_london/`.

### 3.3. Docker volume và thư mục bên trong container

| Thành phần | Tên volume trong Compose | Mount trong container | Nội dung |
|---|---|---|---|
| PostgreSQL | `postgres18-data` | `/var/lib/postgresql` | File của database nghiệp vụ và database catalog. Đây là mount gốc; xem `SHOW data_directory` để biết thư mục database hiệu lực. |
| HDFS NameNode | `namenode-data` | `/hadoop/dfs/name` | Metadata hệ thống file HDFS. |
| HDFS DataNode | `datanode-data` | `/hadoop/dfs/data` | Các block chứa nội dung file HDFS. |
| Kafka | `kafka-data` | `/var/lib/kafka/data` | Log message của topic Kafka. |
| Spark | `ivy-cache` | `/tmp/.ivy2` | Cache JAR phụ thuộc; không phải dữ liệu bảng. |

Đây là **named volume do Docker quản lý**, không phải các thư mục cùng tên trong project. Tên volume thực tế thường có tiền tố project Compose; cần inspect runtime để biết chính xác. Không giả định chúng là đường dẫn thư mục trực tiếp trên ổ E:.

HDFS có URI logic `/electricity/...`, nhưng nội dung vật lý được lưu thành block trong DataNode; không tìm nguyên đường dẫn HDFS bên dưới `/hadoop/dfs/data` như một cây thư mục thông thường. `hdfs-site.xml` hiện đặt `dfs.replication = 1`.

Runner còn mount `data/` thành `/app/data` ở chế độ chỉ đọc và `reports/` thành `/app/reports` để xuất artifact. Các bind mount này khác named volume chứa bảng.

## 4. Quy ước đọc các schema dưới đây

- **NULL: Không** nghĩa là cột bắt buộc; **NULL: Có** nghĩa là được để NULL. PostgreSQL primary key cũng ngầm bắt buộc NOT NULL.
- Timestamp nguồn dùng giờ ghi trong dữ liệu, không mang múi giờ: Spark/Iceberg dùng `TIMESTAMP_NTZ`, PostgreSQL dùng `timestamp without time zone`.
- Timestamp số đo là **cuối khoảng đo**. `reading_end = 10:00` thuộc khoảng `09:30–10:00` và được tính vào giờ bắt đầu lúc `09:00`.
- CSV London ghi năng lượng **kWh trong 30 phút**. Silver đổi sang **kW** bằng phép chia cho `0,5 giờ`. Tổng hợp giờ lấy trung bình của hai công suất tại hai mốc khác nhau. Ví dụ `0,25 kWh` trong nửa giờ tương ứng `0,5 kW`.
- `run_id` phân biệt các lần chạy; cùng khách hàng và thời điểm nhưng khác `run_id` vẫn là các bản ghi khác nhau.
- Khóa Iceberg bên dưới là khóa mà hàm Python dùng khi MERGE, không phải primary key/foreign key SQL đã được khai báo trên bảng Iceberg.
- Các bước xử lý kiểm tra hợp đồng dữ liệu trước khi ghi. DDL và hàm `MERGE` bảo vệ schema, khóa và các điều kiện ghi lại được nêu dưới mỗi bảng.

## 5. Chi tiết 5 bảng Iceberg

Các schema lấy từ `storage.ICEBERG_SCHEMAS`. Tất cả bảng được tạo với `USING iceberg`, `format-version = 2`, định dạng ghi mặc định `parquet`. Không có default tự sinh cho các cột trong DDL Iceberg hiện tại; bên ghi phải chuẩn bị giá trị.

### 5.1. `lakehouse.bronze.raw_events`

Giữ sự kiện gốc trước khi chuẩn hóa. Một sự kiện Kafka được nhận diện bằng thông tin giao nhận; hai message khác offset có thể chứa cùng một số đo nghiệp vụ.

- Khóa MERGE: `(run_id, event_id)`.
- Partition: `run_id, days(received_at)` — ngày nhận, không phải ngày đo điện.
- Hàm ghi: `append_bronze()`; bên trong vẫn dùng `merge_rows()` để chống ghi lặp sự kiện.

| Cột | Kiểu | NULL | Ý nghĩa |
|---|---|---|---|
| `event_id` | `STRING` | Không | ID ổn định. Với Kafka, code băm topic, partition và offset. Với lịch sử, code băm định danh nguồn và dòng CSV. |
| `run_id` | `STRING` | Không | Lần chạy sở hữu sự kiện. |
| `source` | `STRING` | Không | Nhãn nguồn. |
| `raw_payload` | `STRING` | Không | Nội dung gốc, lưu dưới dạng chuỗi. |
| `received_at` | `TIMESTAMP_NTZ` | Không | Thời điểm nhận sự kiện. |
| `producer_sent_at` | `TIMESTAMP_NTZ` | Có | Thời điểm producer gửi, nếu có. |
| `kafka_topic` | `STRING` | Có | Topic của sự kiện Kafka. |
| `kafka_partition` | `INT` | Có | Partition Kafka. |
| `kafka_offset` | `BIGINT` | Có | Offset trong partition. |
| `source_file` | `STRING` | Có | Tham chiếu file nguồn của nhánh batch. |
| `source_row_number` | `BIGINT` | Có | Số dòng nguồn của nhánh batch. |

Các cột Kafka/file được phép NULL để dùng chung schema cho hai nguồn. DDL chưa ép điều kiện phải có đủ một trong hai bộ thông tin nguồn.

### 5.2. `lakehouse.silver.readings_30min`

Mỗi dòng là một số đo 30 phút hợp lệ của một khách hàng sau khi đổi kWh sang kW, kiểm tra giá trị và chống trùng khóa.

- Khóa MERGE: `(run_id, customer_id, reading_end)`; khai báo tại `contracts.READING_KEY`.
- Partition: `run_id, days(reading_end)`.
- Hàm ghi: `merge_readings()`.

| Cột | Kiểu | NULL | Ý nghĩa |
|---|---|---|---|
| `run_id` | `STRING` | Không | Lần chạy. |
| `customer_id` | `STRING` | Không | ID khách hàng/điểm tiêu thụ. |
| `interval_start` | `TIMESTAMP_NTZ` | Không | Đầu khoảng đo. |
| `reading_end` | `TIMESTAMP_NTZ` | Không | Cuối khoảng đo, tham gia khóa nghiệp vụ. |
| `power_kw` | `DOUBLE` | Không | Công suất của khoảng đo, đơn vị kW. |
| `source` | `STRING` | Không | Nhãn nguồn. |
| `source_event_id` | `STRING` | Không | ID sự kiện Bronze dùng để truy vết. |
| `processed_at` | `TIMESTAMP_NTZ` | Không | Thời điểm xử lý. |

`ReadingEvent` kiểm tra độ dài đúng 30 phút, mốc kết thúc ở phút `00` hoặc `30`, và công suất hữu hạn, không âm. Luồng lịch sử và streaming cách ly số đo lỗi hoặc xung đột trước khi ghi. `source_event_id` liên kết logic với Bronze. Bảng London được xác nhận bằng thuộc tính `electricity.readings.contract = low_carbon_london:30min:kw:v1`.

### 5.3. `lakehouse.silver.consumption_hourly`

Mỗi dòng theo dõi một giờ của một khách hàng, bao gồm cả giờ chưa đủ mẫu.

- Khóa MERGE: `(run_id, customer_id, hour_start)`; khai báo tại `contracts.HOURLY_KEY`.
- Partition: `run_id, days(hour_start)`.
- Hàm ghi: `merge_hourly()`.

| Cột | Kiểu | NULL | Ý nghĩa |
|---|---|---|---|
| `run_id` | `STRING` | Không | Lần chạy. |
| `customer_id` | `STRING` | Không | Khách hàng. |
| `hour_start` | `TIMESTAMP_NTZ` | Không | Đầu giờ tổng hợp. |
| `hour_end` | `TIMESTAMP_NTZ` | Không | Cuối giờ tổng hợp. |
| `hourly_avg_kw` | `DOUBLE` | Có | Công suất trung bình giờ; có thể NULL khi thiếu dữ liệu. |
| `sample_count` | `INT` | Không | Số khoảng đo đã dùng. |
| `status` | `STRING` | Không | `COMPLETE` khi đủ hai mốc. `WAITING_FOR_DATA` khi còn thiếu mẫu. |
| `missing_intervals` | `ARRAY<TIMESTAMP_NTZ>` | Có | Các mốc cuối khoảng đo bị thiếu, theo thứ tự thời gian. |
| `source_snapshot_id` | `BIGINT` | Không | Snapshot của bảng nguồn dùng khi tổng hợp. |
| `updated_at` | `TIMESTAMP_NTZ` | Không | Thời điểm cập nhật. |

`processing.py` chỉ tính `hourly_avg_kw` khi có đủ hai khoảng 30 phút khác nhau. Ví dụ giờ `09:00–10:00` cần mẫu kết thúc lúc `09:30` và `10:00`. Giờ thiếu mẫu có `hourly_avg_kw = NULL`. `merge_hourly()` cho cập nhật giờ đang `WAITING_FOR_DATA` khi số mẫu hợp lệ tăng.

### 5.4. `lakehouse.gold.forecast_features`

Mỗi dòng là bộ đặc trưng cho một khách hàng tại một `forecast_origin`.

- Khóa MERGE: `(run_id, customer_id, forecast_origin)`; khai báo tại `contracts.FEATURE_KEY`.
- Partition: `run_id, days(forecast_origin)`.
- Hàm ghi: `merge_features()`.

| Cột | Kiểu | NULL | Ý nghĩa |
|---|---|---|---|
| `run_id` | `STRING` | Không | Lần chạy. |
| `customer_id` | `STRING` | Không | Khách hàng. |
| `forecast_origin` | `TIMESTAMP_NTZ` | Không | Mốc đưa ra dự báo. |
| `target_start` | `TIMESTAMP_NTZ` | Không | Đầu khoảng mục tiêu. |
| `target_end` | `TIMESTAMP_NTZ` | Không | Cuối khoảng mục tiêu. |
| `last_completed_hour_kw` | `DOUBLE` | Không | Công suất trung bình giờ vừa hoàn tất tại/trước origin. |
| `same_target_hour_previous_day_kw` | `DOUBLE` | Không | Công suất cùng khoảng mục tiêu của ngày trước. |
| `same_target_hour_previous_week_kw` | `DOUBLE` | Không | Công suất cùng khoảng mục tiêu của tuần trước. |
| `mean_previous_24h_kw` | `DOUBLE` | Không | Trung bình của 24 giờ hoàn tất gần nhất. |
| `target_hour` | `INT` | Không | Giờ trong ngày của mục tiêu. |
| `target_day_of_week` | `INT` | Không | Thứ của giờ mục tiêu. Thứ hai bằng `1`, chủ nhật bằng `7`. |
| `source_snapshots` | `MAP<STRING, BIGINT>` | Không | Ánh xạ nguồn sang snapshot ID để truy lại đầu vào. |
| `created_at` | `TIMESTAMP_NTZ` | Không | Thời điểm tạo bộ đặc trưng. |

Khi train, code ghép nhãn từ `silver.consumption_hourly` theo giờ mục tiêu. Train và forecast đều gọi `build_feature_frames()` từ dữ liệu giờ đã chốt snapshot. Bảng Gold được khởi tạo và có helper `merge_features()`. Các lệnh mặc định tính đặc trưng trong Spark rồi dùng trực tiếp cho train hoặc forecast. Dự báo được ghi vào PostgreSQL.

### 5.5. `lakehouse.ops.quarantine_events`

Giữ payload lỗi và lý do. Một sự kiện có thể có nhiều dòng nếu có nhiều `reason_code`.

- Khóa MERGE: `(run_id, event_id, reason_code)`.
- Partition: `run_id`.
- Hàm ghi: `merge_quarantine()`.

| Cột | Kiểu | NULL | Ý nghĩa |
|---|---|---|---|
| `run_id` | `STRING` | Không | Lần chạy. |
| `event_id` | `STRING` | Không | Sự kiện liên quan. |
| `raw_payload` | `STRING` | Không | Nội dung gốc để điều tra. |
| `reason_code` | `STRING` | Không | Mã loại lỗi; chưa có enum cưỡng chế trong DDL. |
| `reason_detail` | `STRING` | Có | Mô tả chi tiết. |
| `quarantined_at` | `TIMESTAMP_NTZ` | Không | Thời điểm ghi nhận lỗi. |

## 6. Chi tiết 5 bảng PostgreSQL nghiệp vụ

Nguồn định nghĩa: `sql/001_initial.sql`. Các bảng thuộc database được chọn bởi `PGDATABASE`; với cấu hình mẫu là `electricity`. DDL hiện tạo trực tiếp schema `ops`, `forecast`; tên hai schema này cũng được validator chốt cố định.

Trong các bảng dưới đây, viết ngắn `timestamp` để chỉ chính xác kiểu `timestamp without time zone`. Các bảng không có khai báo partition PostgreSQL.

### 6.1. `electricity` → `ops.runs`

Một dòng là một lần chạy tổng thể. Primary key: `(run_id)`.

| Cột | Kiểu | NULL | Default | Ý nghĩa |
|---|---|---|---|---|
| `run_id` | `text` | Không | Không | ID lần chạy, phải có nội dung sau trim. |
| `run_type` | `text` | Không | Không | Loại lần chạy: `INIT`, `DEMO`, `BENCHMARK`, `TEST`. |
| `config` | `jsonb` | Không | Không | Cấu hình YAML đã đọc; `start_run()` lưu `settings.data`, không lưu toàn bộ môi trường. |
| `status` | `text` | Không | Không | `RUNNING`, `SUCCESS`, `FAILED`, `CANCELLED`. |
| `started_at` | `timestamp` | Không | `LOCALTIMESTAMP` | Bắt đầu lần chạy. |
| `completed_at` | `timestamp` | Có | Không | Kết thúc lần chạy. |
| `error_message` | `text` | Có | Không | Thông báo lỗi. |

CHECK yêu cầu thời điểm kết thúc không trước bắt đầu; `RUNNING` tương đương với chưa có `completed_at`. `start_run()` không cho tái sử dụng ID đã kết thúc hoặc cùng ID với loại/cấu hình khác. `finish_run()` cập nhật trạng thái cuối. Lệnh `init` hiện không tự gọi `start_run()`, dù DDL cho phép `run_type = INIT`.

### 6.2. `electricity` → `ops.job_runs`

Một dòng là một lần thực thi/thử lại của một job.

- Primary key: `(execution_id)`.
- Foreign key: `run_id` → `ops.runs(run_id)`.
- UNIQUE: `(run_id, job_key, attempt)`.
- Index bổ sung: `job_runs_lookup(run_id, job_name, started_at)`.

| Cột | Kiểu | NULL | Default | Ý nghĩa |
|---|---|---|---|---|
| `execution_id` | `uuid` | Không | Không | ID thực thi; `start_job()` sinh UUID. |
| `run_id` | `text` | Không | Không | Lần chạy cha. |
| `job_key` | `text` | Không | Không | Khóa logic để nhóm các lần thử cùng công việc. |
| `job_name` | `text` | Không | Không | Tên job. |
| `attempt` | `integer` | Không | Không | Số lần thử, phải > 0. |
| `status` | `text` | Không | Không | `RUNNING`, `SUCCESS`, `FAILED`. |
| `source_snapshots` | `jsonb` | Không | `'{}'::jsonb` | Snapshot đầu vào. |
| `input_rows` | `bigint` | Có | Không | Số dòng vào; nếu có phải >= 0. |
| `output_rows` | `bigint` | Có | Không | Số dòng ra; nếu có phải >= 0. |
| `metrics` | `jsonb` | Không | `'{}'::jsonb` | Metric của job, ví dụ `runtime_seconds`. |
| `started_at` | `timestamp` | Không | `LOCALTIMESTAMP` | Thời điểm bắt đầu. |
| `completed_at` | `timestamp` | Có | Không | Thời điểm kết thúc. |
| `error_message` | `text` | Có | Không | Lỗi của lần thực thi. |

CHECK về thời gian/trạng thái tương tự `ops.runs`. `start_job()` yêu cầu run cha đang `RUNNING`, khóa dòng run khi xác định `attempt`. `track_job()` đo thời gian và ghi thành công/thất bại qua `finish_job()`.

### 6.3. `electricity` → `ops.forecast_status`

Một dòng theo dõi tình trạng dự báo của một khách hàng tại một origin, độc lập với việc đã có giá trị dự báo hay chưa.

- Primary key: `(run_id, customer_id, forecast_origin)`.
- Foreign key: `run_id` → `ops.runs(run_id)`.
- Hàm ghi: `record_forecast_status()` dùng `INSERT ... ON CONFLICT ... DO UPDATE`.

| Cột | Kiểu | NULL | Default | Ý nghĩa |
|---|---|---|---|---|
| `run_id` | `text` | Không | Không | Lần chạy. |
| `customer_id` | `text` | Không | Không | Khách hàng, không được rỗng sau trim. |
| `forecast_origin` | `timestamp` | Không | Không | Mốc dự báo, phải tròn giờ. |
| `target_start` | `timestamp` | Không | Không | Bắt đầu mục tiêu, bằng origin + 1 giờ. |
| `target_end` | `timestamp` | Không | Không | Kết thúc mục tiêu, bằng target_start + 1 giờ. |
| `status` | `text` | Không | Không | `WAITING_FOR_DATA`, `MISSING_FEATURES`, `READY`, `GENERATED`, `LATE`, `FAILED`. |
| `reason` | `text` | Có | Không | Lý do của trạng thái. |
| `missing_intervals` | `timestamp[]` | Không | `'{}'` | Các mốc thời gian còn thiếu. |
| `updated_at` | `timestamp` | Không | `LOCALTIMESTAMP` | Lần cập nhật gần nhất. |

### 6.4. `electricity` → `forecast.predictions`

Một dòng là một dự báo của một khách hàng tại một origin, cho một phiên bản model.

- Primary key: `(run_id, customer_id, forecast_origin, target_start, model_version)`.
- Foreign key: `run_id` → `ops.runs(run_id)`.
- Index bổ sung: `predictions_target_lookup(run_id, customer_id, target_start)`.
- Chưa có hàm ứng dụng ghi dự báo trong `storage.py`; hiện có DDL và kiểm thử PostgreSQL.

| Cột | Kiểu | NULL | Default | Ý nghĩa |
|---|---|---|---|---|
| `run_id` | `text` | Không | Không | Lần chạy. |
| `customer_id` | `text` | Không | Không | Khách hàng, không được rỗng sau trim. |
| `forecast_origin` | `timestamp` | Không | Không | Mốc đưa ra dự báo, phải tròn giờ. |
| `target_start` | `timestamp` | Không | Không | Đầu khoảng mục tiêu, origin + 1 giờ. |
| `target_end` | `timestamp` | Không | Không | Cuối khoảng mục tiêu, target_start + 1 giờ. |
| `model_version` | `text` | Không | Không | Phiên bản model, không được rỗng sau trim. |
| `predicted_kw` | `double precision` | Không | Không | Công suất dự báo, phải >= 0 và < Infinity. |
| `baseline_kw` | `double precision` | Có | Không | Dự báo đối chứng; nếu có phải >= 0 và < Infinity. |
| `generated_at` | `timestamp` | Không | Không | Thời điểm tạo dự báo, bên ghi phải cung cấp. |
| `source_snapshots` | `jsonb` | Không | `'{}'::jsonb` | Snapshot dữ liệu dùng để tạo dự báo. |

Ví dụ origin `2013-12-31 09:00` dự báo công suất trung bình cho khoảng `10:00–11:00`. `forecast.py` kiểm tra các dự báo đã có theo khóa, giá trị nghiệp vụ và snapshot. Retry giữ nguyên dự báo đã ghi khi các giá trị này khớp.

### 6.5. `electricity` → `forecast.actual_hourly`

Lưu số thực tế theo giờ được xuất từ dữ liệu đã tổng hợp, phục vụ đối chiếu dự báo.

- Primary key: `(run_id, customer_id, hour_start)`.
- Foreign key: `run_id` → `ops.runs(run_id)`.
- `forecast-generate` xuất actual cho các giờ mục tiêu đầy đủ từ snapshot Silver của pha actual.

| Cột | Kiểu | NULL | Default | Ý nghĩa |
|---|---|---|---|---|
| `run_id` | `text` | Không | Không | Lần chạy. |
| `customer_id` | `text` | Không | Không | Khách hàng, không được rỗng sau trim. |
| `hour_start` | `timestamp` | Không | Không | Đầu giờ thực tế, phải tròn giờ. |
| `hour_end` | `timestamp` | Không | Không | Cuối giờ, bằng hour_start + 1 giờ. |
| `actual_kw` | `double precision` | Không | Không | Công suất trung bình thực tế, phải >= 0 và < Infinity. |
| `sample_count` | `integer` | Không | Không | Bằng `2` theo CHECK `actual_hourly_sample_count_check`. |
| `source_table` | `text` | Không | Không | Tên đầy đủ của bảng Iceberg `silver.consumption_hourly`. |
| `source_snapshot_id` | `bigint` | Không | Không | Snapshot nguồn để truy vết. |
| `updated_at` | `timestamp` | Không | `LOCALTIMESTAMP` | Thời điểm cập nhật. |

`forecast.actual_hourly` nhận giờ `COMPLETE` có đúng hai mẫu và danh sách mốc thiếu rỗng. `forecast.py` kiểm tra điều kiện từ snapshot Iceberg. PostgreSQL cưỡng chế `sample_count = 2`.

## 7. Khóa, quan hệ và chống ghi trùng

### 7.1. Các quan hệ

Trong PostgreSQL, cả bốn bảng `ops.job_runs`, `ops.forecast_status`, `forecast.predictions`, `forecast.actual_hourly` có foreign key tới `ops.runs`. Không có bảng dimension khách hàng trong DDL hiện tại; `customer_id` là chuỗi được truyền theo dữ liệu.

Các quan hệ sau là quan hệ logic, chưa có foreign key xuyên hệ thống:

| Nguồn | Đích | Cách liên hệ |
|---|---|---|
| Bronze | Silver readings | `run_id` + `source_event_id` tham chiếu `event_id`. |
| Bronze | Quarantine | `run_id` + `event_id`. |
| Silver readings | Hourly | Tổng hợp theo `run_id`, `customer_id`, giờ; lưu snapshot nguồn. |
| Hourly | Đặc trưng | Tính từ snapshot history và replay. Dữ liệu đầu vào giới hạn theo origin. |
| Đặc trưng và model HDFS | Predictions | Khóa theo `run_id`, `customer_id`, `forecast_origin`, `target_start`, `model_version`. |
| Predictions | Actual hourly | Đối chiếu cùng `run_id`, `customer_id`, `target_start = hour_start`, `target_end = hour_end`. |

dbt ghép dự báo và actual theo `run_id`, `customer_id` và hai biên của **khoảng mục tiêu**. Kết quả giữ cả các dự báo đang chờ actual để tính độ bao phủ.

### 7.2. `merge_rows()` đang bảo vệ dữ liệu Iceberg thế nào?

Các hàm `append_bronze`, `merge_readings`, `merge_hourly`, `merge_features`, `merge_quarantine` dùng chung `merge_rows()`:

1. Kiểm tra đầu vào có đủ cột và đúng tập tên cột của bảng đích.
2. Chặn NULL ở các cột khóa.
3. Chặn cùng khóa nhưng khác các giá trị nghiệp vụ được chọn để so sánh trong một batch.
4. Loại bản ghi trùng khóa trong batch.
5. Kiểm tra bảng đích chưa có khóa trùng.
6. Chặn ghi lại cùng khóa với giá trị nghiệp vụ khác, trừ cập nhật hourly được phép.
7. Thực thi `MERGE INTO`; thêm dòng chưa có, giữ dòng đã có khi dữ liệu tương đương.
8. Trả về snapshot hiện tại của bảng sau thao tác.

Các timestamp xử lý không được dùng để xác định xung đột nghiệp vụ. Không phải mọi cột truy vết cũng nằm trong `value_columns`; ví dụ snapshot/created_at của features không được so sánh để quyết định xung đột. Đây là cơ chế retry theo các cột được code lựa chọn, không phải so sánh tuyệt đối toàn bộ dòng.

Với hourly, chỉ được sửa giá trị đã có khi `t.status = 'WAITING_FOR_DATA' AND s.sample_count > t.sample_count`. Dữ liệu hoàn tất không được âm thầm ghi đè bằng giá trị nghiệp vụ khác.

Code giả định **một writer cho mỗi bảng tại một thời điểm**. Các bước kiểm tra rồi MERGE chưa tạo ràng buộc uniqueness cho nhiều writer chạy đồng thời. Hàm ghi cũng không tự chuyển dữ liệu lỗi sang quarantine; job xử lý phải gọi nhánh phù hợp.

### 7.3. Snapshot

`current_snapshot_id()` đọc snapshot gần nhất từ bảng metadata `.history`; có thể trả về `None` nếu chưa có snapshot. `read_iceberg(..., snapshot_id=...)` đọc theo snapshot cụ thể; bỏ tham số thì đọc phiên bản hiện hành.

Snapshot ID thuộc từng bảng. `forecast-generate` kiểm tra các snapshot được chốt cho history, replay và actual, cùng `model_version` và manifest trên HDFS. Iceberg lưu snapshot dưới dạng `BIGINT`, PostgreSQL dùng `bigint` cho snapshot actual. Khi cần bảo toàn độ chính xác trong JSON/YAML, truyền ID dưới dạng chuỗi thập phân.

## 8. Dữ liệu do các bước tạo ra

| Bước | Đầu ra |
|---|---|
| `load-history` và `process-history` | Bản CSV lưu trên HDFS và manifest checksum, Bronze lịch sử, Silver nửa giờ và theo giờ, quarantine và snapshot nguồn. |
| `stream-replay` và `stream-ingest` | Tin Kafka mang `run_id`, Bronze có topic/partition/offset, Silver theo từng pha và checkpoint để phục hồi. |
| `retrain-model` | Đặc trưng và nhãn chia theo thời gian, model Spark theo phiên bản và `manifest.json` trên HDFS. Cấu hình mẫu dùng XGBoost với chính sách `report_only`. |
| `forecast-generate` | Dự báo, actual đủ mẫu và trạng thái trong một transaction PostgreSQL. Kết quả giữ tham chiếu snapshot và phiên bản model. |
| dbt | Hai view `dbt_reporting.forecast_errors` và `dbt_reporting.forecast_metrics_daily`. |
| Airflow | Hai DAG `electricity_training` và `electricity_hourly_forecast`, qua profile `airflow`. Metadata Airflow dùng database và volume riêng. |

Xem [hướng dẫn vận hành](docs/PROJECT_GUIDE.md#chạy-các-thành-phần-còn-lại) để chạy các lệnh theo từng bước. [Bằng chứng Portable](evidence/portable-verification.json) ghi nhận 48 dự báo khớp 48 actual trên fixture tổng hợp. [Hồ sơ nghiệm thu](evidence/accepted-results.json) tổng hợp lượt chạy London thật và benchmark.

## 9. Cách kiểm tra tên bảng và vị trí lưu thực tế

Chạy từ thư mục chứa [compose.yaml](compose.yaml) sau khi dựng stack theo [README](README.md#chạy-lần-đầu-trên-máy-cá-nhân). Sau `init`, kiểm tra PostgreSQL, JDBC và Iceberg/HDFS bằng CLI.

```powershell
docker compose run --rm --no-deps runner python3 -m electricity_forecast.cli check-infra --config configs/demo-portable.yaml
```

Lệnh tạo một bảng Iceberg thử, ghi và đọc dữ liệu, kiểm tra snapshot rồi dọn bảng thử. Các truy vấn kết quả nghiệp vụ cần có lượt demo đã hoàn tất.

### 9.1. PostgreSQL: xem bảng và cột

Mở psql trong service PostgreSQL (thay tên user/database nếu đã đổi cấu hình):

```powershell
docker compose exec postgres psql -U electricity -d electricity
```

Trong psql:

```sql
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema IN ('ops', 'forecast')
  AND table_type = 'BASE TABLE'
ORDER BY table_schema, table_name;

SELECT column_name, data_type, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = 'forecast' AND table_name = 'predictions'
ORDER BY ordinal_position;

SHOW data_directory;
```

Lệnh psql để xem thêm khóa/index/CHECK:

```text
\d+ ops.runs
\d+ ops.job_runs
\d+ ops.forecast_status
\d+ forecast.predictions
\d+ forecast.actual_hourly
```

Để xem các bảng nội bộ catalog, kết nối database `iceberg_catalog` rồi dùng `\dt *.*`; không nhầm chúng với bảng nghiệp vụ trong `electricity`.

### 9.2. dbt và kết quả dự báo

Sau khi chạy demo và [build các view dbt](docs/PROJECT_GUIDE.md#dbt-và-truy-vấn-báo-cáo), chạy truy vấn ví dụ trên database ứng dụng. Đổi user và tên database nếu đã đổi cấu hình.

```powershell
docker compose exec -T postgres psql -U electricity -d electricity -c "select * from dbt_reporting.forecast_metrics_daily order by forecast_date desc limit 6;"
```

### 9.3. Iceberg: xem location, schema và snapshot

Mở Python trong runner rồi chạy đoạn PySpark bên dưới.

```powershell
docker compose run --rm --no-deps runner python3
```

```python
from electricity_forecast.config import load_config
from electricity_forecast.storage import create_spark

settings = load_config('configs/demo-portable.yaml')
spark = create_spark(settings, 'inspect-storage')
try:
    for key in settings['iceberg']['tables']:
        table = settings.table(key)
        print(table)
        spark.sql(f'DESCRIBE TABLE EXTENDED {table}').show(200, truncate=False)
        spark.sql(f'SELECT * FROM {table}.history').show(truncate=False)
finally:
    spark.stop()
```

Trong kết quả `DESCRIBE TABLE EXTENDED`, tìm `Location` để biết đường dẫn thật của từng bảng. Không cần đoán thư mục theo tên bảng. Bảng mới chưa ghi dữ liệu có thể chưa có dòng lịch sử snapshot.

### 9.4. HDFS: xem các thư mục

Với root mẫu `/electricity`:

```powershell
docker compose exec namenode hdfs dfs -ls /electricity
docker compose exec namenode hdfs dfs -ls -R /electricity/warehouse
```

Nếu đổi `hdfs.root_uri`, thay đường dẫn tương ứng. Hai lệnh này chỉ liệt kê, không nạp hay xóa dữ liệu.

### 9.5. Docker: xem volume thật

```powershell
docker volume ls --filter label=com.docker.compose.project=low-carbon-london-forecast
```

Sau đó lấy tên chính xác trong kết quả để inspect, ví dụ nếu tên project vẫn theo Compose hiện tại:

```powershell
docker volume inspect low-carbon-london-forecast_postgres18-data
docker volume inspect low-carbon-london-forecast_namenode-data
docker volume inspect low-carbon-london-forecast_datanode-data
docker volume inspect low-carbon-london-forecast_kafka-data
```

`Mountpoint` thuộc môi trường Docker; với Docker Desktop trên Windows, nó có thể là đường dẫn trong môi trường Linux của Docker. Không đồng nhất đường dẫn đó với thư mục project Windows.

## 10. Lưu ý khi sửa cấu hình hoặc schema

- Sửa `iceberg.tables` thay tên bảng mà code sẽ truy cập; không tự đổi tên hay di chuyển bảng cũ.
- Sửa `hdfs.root_uri` đổi warehouse được suy ra và các thư mục liên quan; không tự chuyển file đã có.
- Sửa `.env` đổi database/kết nối; không tự chuyển dữ liệu giữa database. Script tạo database catalog chỉ tự chạy trong giai đoạn khởi tạo volume PostgreSQL mới.
- Sửa `ICEBERG_SCHEMAS` không tự migrate bảng đã tồn tại; `init_iceberg_tables()` báo lỗi khi schema không khớp.
- Với database cũ còn CHECK bốn mẫu mỗi giờ, xem hướng dẫn [chuyển hợp đồng lưu trữ London](README_STEPS_06_07.md). CLI `migrate-london-postgres` kiểm tra dữ liệu cũ trước khi đổi ràng buộc. `provision-london-iceberg` tạo hoặc kiểm tra bảng London riêng.
- Sửa `001_initial.sql` không tự cập nhật bảng đã tồn tại qua `CREATE TABLE IF NOT EXISTS`; cần migration riêng nếu đổi cấu trúc.
- Dừng hoặc tạo lại container với volume còn giữ sẽ dùng lại vùng lưu. Xóa volume sẽ xóa phần dữ liệu thuộc volume đó.
- SQL PostgreSQL hiện chốt origin tròn giờ, target bắt đầu sau origin 1 giờ và kéo dài 1 giờ. Đổi horizon cần sửa đồng bộ hợp đồng, schema/validation và code xử lý khi triển khai.

Đối chiếu schema và hành vi ghi với [storage.py](src/electricity_forecast/storage.py), [SQL khởi tạo](sql/001_initial.sql), [processing.py](src/electricity_forecast/processing.py), [forecast.py](src/electricity_forecast/forecast.py) và [Compose](compose.yaml) khi các thành phần này thay đổi.
