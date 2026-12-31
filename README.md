# Low Carbon London — Dự báo công suất điện theo giờ

Repo bàn giao cho nhóm. Clone về máy cá nhân để chạy pipeline từ CSV qua Spark, Iceberg, Kafka đến dự báo và báo cáo PostgreSQL. Bộ demo mặc định sinh dữ liệu riêng nên có thể chạy ngay sau khi dựng stack. Kết quả nghiệm thu London thật và benchmark của dự án được trình bày riêng trong [hồ sơ triển khai Step 01–16](docs/PROJECT_GUIDE.md).

[Tóm tắt pipeline: timeline nhiều hộ, giả lập streaming, train/test, retrain và dashboard](docs/PIPELINE_SUMMARY.md)

[Kết quả thử cài và chạy từ volume trống trên Windows/Docker Desktop](evidence/portable-verification.json)

```text
CSV → archive và checksum trên HDFS → Bronze Iceberg
CSV theo cấu hình → Kafka replay/actual → Spark Structured Streaming ↗
Bronze → Silver nửa giờ và theo giờ → đặc trưng → XGBoost → model HDFS
Silver actual + model → PostgreSQL dự báo/actual/trạng thái → dbt
Airflow → điều phối các lệnh train và forecast
```

## Chọn chế độ chạy

| Chế độ | Cấu hình | Phạm vi và kết quả kỳ vọng |
| --- | --- | --- |
| Demo dữ liệu tổng hợp | `configs/demo-portable.yaml` | 2 hộ giả lập, 1 ngày, 48 dự báo khớp actual |
| Pipeline dữ liệu London thật | `configs/london-full.yaml` | Quét 168 CSV, chọn cố định 50 hộ thật, 57 ngày, 68.400 dự báo khớp actual |

`--phase full` chạy đủ các bước mô hình theo cấu hình đã chọn. Mặc định `--data-mode auto` dùng lại dữ liệu HDFS/Iceberg phù hợp; chỉ ingest nếu chưa có dữ liệu. `--data-mode reuse` bắt buộc dùng dữ liệu đã lưu, còn `--data-mode reload` nạp lại CSV. Xem [vòng đời dữ liệu và mô hình](docs/DATA_REUSE.md). Nó không có nghĩa là xử lý toàn bộ hộ trong nguồn. Tải CSV thật hoặc chạy notebook cũng chưa tạo ra dự báo cho Superset. Xem [lệnh chạy dữ liệu thật](#chạy-toàn-bộ-pipeline-trên-dữ-liệu-london-thật) hoặc [quy trình vận hành chi tiết](docs/PROJECT_GUIDE.md#dùng-dữ-liệu-low-carbon-london-thật).

## Chạy lần đầu trên máy cá nhân

Cài **Git**, **Docker Desktop** (Linux containers, Docker Compose V2) và **Python 3.10–3.12**. Máy x86-64 là môi trường đã dùng để kiểm chứng. Lần đầu cần Internet để Docker tải base image và Apache Hadoop, Spark tải JAR, pip tải thư viện. Dành đủ bộ nhớ cho Docker và dung lượng trống cho image/volume. Khi chạy thêm Airflow, ưu tiên chạy demo và benchmark nối tiếp nhau nếu máy ít RAM. [Hướng dẫn cài Docker Desktop](https://docs.docker.com/desktop/)

Các lệnh sau dùng PowerShell và lấy đúng branch bàn giao trong repo của nhóm.

```powershell
git clone --branch handover/low-carbon-london-portable --single-branch https://github.com/kharchuai/bigdata_electrivcity_forecast.git low-carbon-london-forecast
cd low-carbon-london-forecast
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts/setup_local.py
docker compose config --quiet
docker compose build namenode spark
docker compose up -d --wait postgres namenode datanode kafka
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps init
```

Trên macOS/Linux, thay `.\.venv\Scripts\python.exe` bằng `.venv/bin/python` và dùng `python3 -m venv .venv` nếu lệnh Python là `python3`. Dùng `docker compose version` để kiểm tra Compose trước khi cài. `scripts/setup_local.py` tạo `.env` với mật khẩu ngẫu nhiên và sinh `data/demo/LCL-June2015v2_0.csv`. Chạy lại script giữ nguyên các file local đã có. Cấu hình demo dùng hai mã hộ tổng hợp `MAC900001` và `MAC900002`.

Image Hadoop ghim digest của `apache/hadoop:3.4.3` trên Docker Hub, nên máy nhóm không cần image `de-labs/hadoop` của lớp. Compose tạo project `low-carbon-london-forecast` với các volume riêng. NameNode chỉ format thư mục trống. [Image Apache Hadoop](https://hub.docker.com/r/apache/hadoop/tags) · [Dockerfile](infra/Dockerfile.hadoop)

## Chạy lại notebook 01 và 02 trên Linux

Hướng dẫn đầy đủ, gồm thiết lập một lần, dữ liệu đã nạp, theo dõi tiến độ và xử lý
lỗi: **[docs/NOTEBOOK_SETUP.md](docs/NOTEBOOK_SETUP.md)**.

Máy đã có `.venv_lin` và dữ liệu Silver thì mở terminal tại thư mục gốc repo:

```bash
source .venv_lin/bin/activate
docker compose -f compose.yaml -f compose.notebook.yaml \
  up -d --wait postgres namenode datanode
getent hosts namenode datanode
python -m jupyterlab
```

Hai hostname phải trỏ về `127.0.0.1`; phần thiết lập một lần trong hướng dẫn chỉ
cách thêm `/etc/hosts` nếu chưa có. Trong Jupyter, chọn kernel `.venv_lin`, restart
kernel rồi chạy các cell theo thứ tự. Chạy notebook 01 để EDA, shutdown kernel
khi xong rồi chạy notebook 02 để so sánh model; mỗi notebook cũng có thể chạy
độc lập từ dữ liệu Silver. Notebook 02 chọn winner bằng **validation MAE**;
test được chia và để dành, không tính metric. Không cần nạp lại CSV mỗi phiên.

## Chạy demo dữ liệu tổng hợp và xem dự báo

Để chạy từng phần với dữ liệu mẫu tự sinh, xem [bốn script demo, bảng nghiệm thu và kịch bản trình bày](docs/DEMO_ACCEPTANCE.md).

```powershell
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix team-first --phase full --speed 0 --keep-services
```

Demo nạp lịch sử, build đặc trưng, huấn luyện model XGBoost, phát replay và actual qua Kafka rồi tạo dự báo. Lượt thành công có event `demo_complete` với **48 dự báo và 48 actual khớp** cho 24 mốc của hai hộ, cùng MAE/RMSE của dữ liệu tổng hợp. Xem `artifacts/portable-demo/team-first-demo-2013-12-31-step14/state.json` và `forecast.log`. Cho lần chạy mới, đổi `--run-prefix`. Dùng cùng prefix và phase `history`, `stream` hoặc `forecast` khi tiếp tục lượt bị ngắt. `--keep-services` giữ stack chạy sau demo.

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

## Chạy toàn bộ pipeline trên dữ liệu London thật

Đã có dữ liệu HDFS từ lượt trước thì chỉ chạy lệnh dưới đây: dữ liệu Silver được dùng lại, còn feature engineering, train và predict chạy mới cho prefix mới. Không cần tải CSV hoặc khởi tạo lại dữ liệu mỗi lần.

```bash
source .venv_lin/bin/activate
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full --data-mode reuse --keep-services
```

`reuse` báo lỗi nếu thiếu dữ liệu phù hợp, không tự quét lại CSV. Nếu bỏ `--data-mode`, mặc định `auto` tự dùng dữ liệu có sẵn hoặc ingest khi chưa có. Có thể ghim bộ dữ liệu bằng `--reuse-data-from <state.json>`; xem [hướng dẫn chi tiết](docs/DATA_REUSE.md).

### Nạp dữ liệu lần đầu hoặc chủ động nạp lại

Hoàn tất phần khởi tạo ở trên trước. Cấu hình [london-full.yaml](configs/london-full.yaml) dùng lịch sử từ `2012-12-30` đến trước `2014-01-01`, gồm 7 ngày warmup, 240 ngày train, 60 ngày validation và 60 ngày test. Replay chạy từ `2014-01-01` đến trước `2014-02-27`, kèm một giờ actual sau mốc kết thúc. Kỳ vọng `50 × 57 × 24 = 68.400` cặp dự báo/actual khi chạy thành công; đây là tiêu chí kiểm tra, chưa phải bằng chứng lượt chạy đã hoàn tất.

Cấu hình cố định 50 hộ có đủ lịch sử và replay theo báo cáo độ phủ đã kiểm tra trên bộ CSV hiện có. Toàn bộ nguồn có 5.566 hộ; để mở rộng cần kiểm tra lại độ phủ, tài nguyên và danh sách hộ. Dùng profile này cho luồng đầy đủ; `local.yaml` hiện phục vụ lịch sử/notebook, có mốc kết thúc `2014-02-28` thiếu giờ actual trên bộ nguồn đã kiểm tra.

Khối chuẩn bị nguồn bên dưới chỉ cần cho lần nạp đầu hoặc khi chủ động nạp lại CSV. Các lệnh dùng Bash tại thư mục gốc repo. Nếu môi trường của bạn là `.venv`, thay dòng kích hoạt `.venv_lin` tương ứng. Dừng tại bước báo lỗi và chỉ thực hiện bước tiếp theo khi bước trước thành công.

```bash
source .venv_lin/bin/activate
python scripts/download_hf_data.py

docker compose build spark dbt
docker compose up -d --wait postgres namenode datanode kafka
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps init
docker compose run --rm --no-deps runner python3 -m electricity_forecast \
  validate-config --config configs/london-full.yaml
```

Script tải bỏ qua khi thư mục đã có CSV; kiểm tra bộ nguồn dự kiến có đủ 168 tệp trước khi chạy. Nếu Airflow đang bật, đặt cả `electricity_training` và `electricity_hourly_forecast` ở trạng thái **Paused**. Sau đó chạy một lượt mới:

```bash
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full --data-mode reload --speed 0 --keep-services
```

Trên PowerShell, dùng môi trường đã tạo ở phần cài đặt và chạy lệnh tương đương:

```powershell
$runPrefix = "london-real-$(Get-Date -Format yyyyMMdd-HHmmss)"
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/london-full.yaml --run-prefix $runPrefix --phase full --data-mode reload --speed 0 --keep-services
```

Dù tên là `run_demo.py`, script đọc nguồn CSV theo config: lượt này chạy dữ liệu London thật. Ở chế độ `reload`, script nạp Bronze, tạo Silver, tính feature và train XGBoost, phát Kafka replay/actual, ingest bằng Spark Structured Streaming, rồi ghi dự báo/actual vào PostgreSQL. Ở chế độ `reuse`, script giữ các run/snapshot dữ liệu cũ, bỏ qua nhập CSV/Kafka và chạy lại feature, train, predict với model và run kết quả mới. Kafka phát lại dữ liệu lịch sử; `--speed 0` bỏ chờ giữa các lần phát. Model được lưu theo version với `report_only`, không tự promote. Lượt chạy trực tiếp này ghi log/SQL và không tự tạo DAG run trong Airflow.

Khi xuất hiện event `demo_complete`, tạo báo cáo và kiểm tra kết quả:

```bash
docker compose run --rm --no-deps dbt build --target local
docker compose exec -T postgres psql -U electricity -d electricity -c "
SELECT run_id, count(DISTINCT customer_id) AS households,
       count(predicted_kw) AS predictions, count(error_kw) AS matched
FROM dbt_reporting.forecast_errors
WHERE run_id LIKE 'london-real-%'
GROUP BY run_id ORDER BY run_id DESC;"
```

Lượt mới phải có **50 hộ, 68.400 dự báo và 68.400 cặp khớp**. Lệnh SQL dùng user/database mặc định; nếu đã tùy chỉnh, dùng `PGUSER`/`PGDATABASE` của máy bạn. Log và `state.json` nằm trong `artifacts/london-full/<prefix>-demo-2014-01-01-step14/`. Khi bị ngắt, giữ nguyên YAML/prefix và chạy lại theo phase; xem [cách theo dõi và tiếp tục](docs/PROJECT_GUIDE.md#theo-dõi-và-tiếp-tục-lượt-bị-ngắt).

Để xem biểu đồ, bật [Superset](#apache-superset-tùy-chọn), tạo kết nối/dataset và chọn `run_id` bắt đầu bằng `london-real-`. Superset chưa có dashboard dựng sẵn; xem [các bước tạo biểu đồ](docs/PROJECT_GUIDE.md#superset-và-dashboard).

## File trong repo

| Thư mục | Nội dung |
| --- | --- |
| `src/electricity_forecast/`, `sql/` | Pipeline Python, CLI, tracking, forecast và schema PostgreSQL |
| `configs/`, `infra/`, `compose.yaml` | Profile demo, cấu hình lakehouse, Dockerfile Hadoop/Spark/Airflow/dbt |
| `dags/`, `dbt/` | Hai DAG, hai view báo cáo và fixture SQL |
| `scripts/` | Tạo môi trường local, demo, recovery và benchmark |
| `notebooks/`, `tests/` | EDA, unit test, và các test tích hợp opt-in |
| `docs/`, `evidence/` | Tài liệu bàn giao, thiết kế, và số liệu nghiệm thu đã chọn |

`.env`, dữ liệu nhà cung cấp, artifact runtime, volume Docker, model và checkpoint được tạo hoặc lấy trên từng máy. Chỉ dùng fixture tổng hợp cho quickstart. Để chạy trên dữ liệu London thật, tải CSV từ [danh mục Greater London Authority](https://www.data.gov.uk/dataset/df8e55d4-c6d0-498e-abd8-f4c678766cbe/smartmeter-energy-consumption-data-in-london-households1) và làm theo hướng dẫn dữ liệu trong [PROJECT_GUIDE](docs/PROJECT_GUIDE.md). Các tài liệu Step cũ mô tả môi trường nghiệm thu ban đầu, còn các lệnh trong README và PROJECT_GUIDE dùng các tên và cổng của bản bàn giao này.

## Apache Superset (tùy chọn)

Superset chạy riêng trong profile `superset`, dùng SQLite trên volume `superset-home` cho metadata và chiếm tối đa khoảng 2 GB RAM. Dịch vụ bind vào `127.0.0.1:18088`; đổi cổng bằng `SUPERSET_PUBLISHED_PORT` trong `.env`. Nếu `.env` đã có từ trước, chạy lại `python scripts/setup_local.py` để bổ sung các secret Superset còn thiếu; các giá trị đã có được giữ nguyên.

```powershell
python scripts/setup_local.py
docker compose --profile superset config --quiet
docker compose --profile superset up -d --build --wait superset
# Mở http://127.0.0.1:18088; xem username/password tại SUPERSET_ADMIN_USERNAME và SUPERSET_ADMIN_PASSWORD trong .env.
```

Chạy `dbt build --target local` sau khi forecast thành công để có schema/view báo cáo. `setup_local.py` sinh các secret còn thiếu trong `.env` nhưng chưa tạo user PostgreSQL. Mật khẩu đăng nhập web là `SUPERSET_ADMIN_PASSWORD`; mật khẩu kết nối dữ liệu là `SUPERSET_DB_PASSWORD`.

Trước khi dùng datasource, tạo role đọc báo cáo một lần trong PostgreSQL. Vào psql bằng tài khoản quản trị database (`electricity` là mặc định), lấy `SUPERSET_DB_PASSWORD` từ `.env` tại máy cá nhân rồi thay vào placeholder dưới đây. Không dùng password ứng dụng cho Superset.

```powershell
docker compose exec -it postgres psql -U electricity -d electricity
```

```sql
CREATE ROLE superset_readonly LOGIN PASSWORD '<SUPERSET_DB_PASSWORD>';
GRANT CONNECT ON DATABASE electricity TO superset_readonly;
GRANT USAGE ON SCHEMA dbt_reporting, forecast, ops TO superset_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA dbt_reporting, forecast, ops TO superset_readonly;
ALTER ROLE superset_readonly SET default_transaction_read_only = on;
ALTER DEFAULT PRIVILEGES FOR ROLE electricity IN SCHEMA dbt_reporting GRANT SELECT ON TABLES TO superset_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE electricity IN SCHEMA forecast GRANT SELECT ON TABLES TO superset_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE electricity IN SCHEMA ops GRANT SELECT ON TABLES TO superset_readonly;
```

Trong Superset, vào **Settings → Database Connections → + Database → PostgreSQL**; host `postgres`, port `5432`, database `electricity`, user `superset_readonly`, password `SUPERSET_DB_PASSWORD`. Chỉ chọn/khám phá các schema `dbt_reporting`, `forecast`, `ops`. Chạy thử `SELECT * FROM dbt_reporting.forecast_metrics_daily ORDER BY forecast_date DESC LIMIT 5;` trong SQL Lab. Hai view dbt là view thường, nên cần chạy `dbt build --target local` sau khi có dữ liệu forecast trước khi query.

Chart gợi ý từ `dbt_reporting.forecast_metrics_daily`: MAE/RMSE và baseline MAE theo `forecast_date`; coverage dự báo/actual/matched theo ngày; số origin `waiting_for_data_origins` hoặc `failed_origins` dạng bar. Từ `dbt_reporting.forecast_errors`: scatter `predicted_kw` so với `actual_kw`, và histogram `error_kw`, có thể lọc theo `run_id`/`customer_id`. Các mốc giờ nguồn London vẫn là timestamp không múi giờ.

Nếu role `superset_readonly` đã được tạo với đúng mật khẩu thì bỏ qua `CREATE ROLE`. Nếu cần đồng bộ lại mật khẩu, dùng `ALTER ROLE superset_readonly PASSWORD '<SUPERSET_DB_PASSWORD>';` trong psql, rồi chạy lại các lệnh cấp quyền. Thay placeholder bằng giá trị thật từ `.env`, không để nguyên chuỗi placeholder. `SUPERSET_DB_USER` mặc định là `superset_readonly`; nếu đã đổi biến này, dùng đúng tên đó trong SQL và giao diện.

Superset chưa có dashboard dựng sẵn. Xem [hướng dẫn tạo dataset, biểu đồ và dashboard](docs/PROJECT_GUIDE.md#superset-và-dashboard). Để dừng riêng Superset và giữ dữ liệu cấu hình: `docker compose --profile superset stop superset`.
