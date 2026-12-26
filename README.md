# Low Carbon London — Dự báo công suất điện theo giờ

Repo bàn giao cho nhóm. Clone về máy cá nhân để chạy pipeline từ CSV qua Spark, Iceberg, Kafka đến dự báo và báo cáo PostgreSQL. Bộ demo mặc định sinh dữ liệu riêng nên có thể chạy ngay sau khi dựng stack. Kết quả nghiệm thu London thật và benchmark của dự án được trình bày riêng trong [hồ sơ triển khai Step 01–16](docs/PROJECT_GUIDE.md).

[Kết quả thử cài và chạy từ volume trống trên Windows/Docker Desktop](evidence/portable-verification.json)

```text
CSV → archive và checksum trên HDFS → Bronze Iceberg
CSV demo → Kafka replay/actual → Spark Structured Streaming ↗
Bronze → Silver nửa giờ và theo giờ → đặc trưng → XGBoost → model HDFS
Silver actual + model → PostgreSQL dự báo/actual/trạng thái → dbt
Airflow → điều phối các lệnh train và forecast
```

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

## Chạy demo và xem dự báo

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
