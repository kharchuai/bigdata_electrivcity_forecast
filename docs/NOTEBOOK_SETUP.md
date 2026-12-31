# Chạy lại notebook 01 và 02 trên Linux

Vận hành hiện tại: dữ liệu Bronze/Silver trên HDFS có thể được dùng chung cho nhiều lượt mô hình mới. `run_demo.py` mặc định chọn dữ liệu tương thích nếu có; `--data-mode reuse` bắt buộc dùng dữ liệu đã lưu. CSV/Kafka chỉ được nhập khi chọn `--data-mode reload` hoặc chế độ `auto` chưa tìm được bộ phù hợp. Feature, train và predict vẫn chạy mới. Các lệnh ingest và số liệu nghiệm thu trong tài liệu này mô tả bước tạo dữ liệu; xem [DATA_REUSE.md](DATA_REUSE.md) cho quy trình dùng lại.

Hướng dẫn dành cho Jupyter chạy trên máy host, dùng `.venv_lin`; PostgreSQL và
HDFS chạy trong Docker Compose. Mở terminal tại **thư mục gốc repository**.

## 1. Chạy lại sau khi tắt máy

Máy đã cài môi trường và có dữ liệu Silver thì chỉ cần các bước sau. Không cần
build image, chạy init hoặc nạp lại 168 CSV mỗi lần mở notebook.

```bash
source .venv_lin/bin/activate
docker compose -f compose.yaml -f compose.notebook.yaml \
  up -d --wait postgres namenode datanode
getent hosts namenode datanode
python -m jupyterlab
```

Hai hostname phải trỏ về `127.0.0.1` trên máy host. Nếu chưa có, xem phần thiết
lập một lần bên dưới. Luôn dùng **cả hai file Compose** khi chạy `up` cho phiên
notebook để giữ cổng HDFS đã mở.

Trong Jupyter:

1. Mở [01_london_eda.ipynb](../notebooks/01_london_eda.ipynb).
2. Chọn kernel của `.venv_lin`, restart kernel, rồi chạy các cell theo thứ tự.
3. Sau khi xem xong EDA, shutdown kernel notebook 01 để giải phóng RAM.
4. Mở [02_small_model_ablation.ipynb](../notebooks/02_small_model_ablation.ipynb),
   chọn cùng môi trường `.venv_lin`, restart kernel và chạy các cell theo thứ tự.
5. Chạy cell dọn tài nguyên cuối notebook 02 khi hoàn tất, rồi shutdown kernel.

Có thể kiểm tra kernel bằng một cell tạm:

```python
import sys
print(sys.executable)
```

Đường dẫn phải trỏ tới `.venv_lin/bin/python` trong repository. Chạy hai notebook
lần lượt để tránh nhiều JVM Spark cùng chiếm RAM. Notebook 02 có thể chạy độc
lập; đầu vào của nó là Silver hourly, không phải file mẫu EDA của notebook 01.

## 2. Mỗi notebook làm gì?

| Notebook | Đầu vào và phạm vi | Kết quả |
| --- | --- | --- |
| 01 — EDA | Silver readings nửa giờ; tối đa 5 hộ, 20 ngày đầu train, không quá 5.000 dòng Pandas | Biểu đồ, kiểm tra chất lượng, `reports/eda/london_sample.parquet` và `sample_manifest.json` |
| 02 — Ablation | Silver hourly; tối đa 3 hộ; feature builder dùng chung với pipeline | Hiển thị kết quả validation của Spark GBT, XGBoost, LightGBM, Random Forest và winner theo validation MAE |

Notebook 02 huấn luyện bằng train, dùng validation để early stopping cho các mô
hình boosting và chọn winner theo **validation MAE thấp nhất**. Validation RMSE
được báo cáo để tham khảo. Test vẫn có split nhưng không count, cache, dự đoán
hoặc tính metric. Notebook chỉ hiển thị kết quả và winner, không lưu model,
checkpoint hoặc manifest. Khi xem xong, chạy cell dọn tài nguyên để dừng Spark.

Cả bốn estimator và bộ tham số được khai báo trực tiếp trong notebook 02, tại
ô code dưới **Validation comparison**. XGBoost dùng
`xgboost.spark.SparkXGBRegressor` trên CPU; sửa `candidates["spark_xgboost"]` để
đổi tham số. Notebook không gọi `build_estimator()` của pipeline và không lấy
tham số model từ `training.algorithm`/`training.params` trong YAML. Cấu hình dữ
liệu, feature và mốc chia tập vẫn dùng chung. Kết quả hiển thị kèm tham số đã dùng.

Cả hai notebook tự chọn run và pin snapshot hiện tại. Notebook 01 ghi thông tin
nguồn vào manifest mẫu EDA; notebook 02 in thông tin nguồn trong phần dữ liệu.
Không cần nhập run ID hoặc snapshot vào `.env`. Notebook 01 vẫn hỗ trợ
`EDA_DATA_RUN_ID` và `EDA_READINGS_SNAPSHOT_ID` nếu chủ động muốn pin một nguồn cụ
thể; để các biến này trống khi muốn tự chọn.

## 3. Cấu hình và dữ liệu hiện tại

Các giá trị sau lấy từ [configs/local.yaml](../configs/local.yaml):

| Biến | Giá trị hiện tại | Ý nghĩa |
| --- | --- | --- |
| `demo.date` | `2014-01-01` | Cutoff; notebook dùng dữ liệu lịch sử trước mốc này |
| `demo.history_days` | 367 | Tổng warmup + train + validation + test |
| `training.warmup_days` | 7 | Lịch sử để tạo đặc trưng lag ngày/tuần |
| `training.train_days` | 240 | Tập huấn luyện |
| `training.validation_days` | 60 | Tập validation |
| `training.test_days` | 60 | Tập test được để dành trong notebook 02 |
| `spark.driver_memory` | `4g` | Heap Java của Spark |
| `spark.shuffle_partitions` | 128 | Số partition cho shuffle |

Với cấu hình này, lịch sử bắt đầu `2012-12-30`; train bắt đầu `2013-01-06`,
validation bắt đầu `2013-09-03`, test bắt đầu `2013-11-02`, và cutoff là
`2014-01-01`. Notebook 01 lấy mẫu từ `2013-01-06` đến trước `2013-01-26`.
Các notebook tính lại mốc từ YAML mỗi lần chạy; cần restart kernel khi đổi cấu hình.

Cutoff cũ `2012-11-02` yêu cầu lịch sử từ `2011-11-01`; báo cáo local không tìm
được hộ nào đủ 367 ngày. Báo cáo trước đó xác nhận 612 hộ có đủ cửa sổ replay
`2012-11-02` đến `2014-02-28`, bao trùm lịch sử mới.

Kết quả local ngày 31/12/2026 để tra cứu; notebook vẫn tự pin snapshot khi chạy,
không cần chép các ID này vào cấu hình:

| Mục | Kết quả |
| --- | --- |
| Run | `ablation-history-03` |
| Nguồn | 168 CSV, 8.542.826.421 byte |
| Cohort | 50 hộ |
| Bronze | 881.400 bản ghi; snapshot `5921091397326442579` |
| Silver readings | 880.800 bản ghi mới; snapshot `6612200587919677668` |
| Silver hourly | 440.400 giờ COMPLETE; snapshot `4745190794103533108` |
| Chất lượng | 0 bản ghi quarantine, 0 giờ waiting |

## 4. Thiết lập một lần trên máy mới

### Python và Java

Nếu chưa có môi trường Python:

```bash
python3 -m venv .venv_lin
source .venv_lin/bin/activate
python -m pip install -r requirements.txt
```

Nếu Jupyter chưa liệt kê kernel của môi trường này, đăng ký một lần:

```bash
.venv_lin/bin/python -m ipykernel install --user \
  --name electricity-forecast \
  --display-name 'Electricity Forecast (.venv_lin)'
```

Chọn kernel **Electricity Forecast (.venv_lin)** trong Jupyter. Spark 4.1.3 cần
Java 17 hoặc 21; kiểm tra bằng `java -version`. Notebook kiểm tra Java, nạp
`SPARK_CONF_DIR`/`HADOOP_CONF_DIR` từ `infra/`, và đặt Python worker bằng đúng
Python executable của kernel. Không cần cài dependencies lại mỗi phiên.

### Kết nối HDFS từ máy host

[compose.notebook.yaml](../compose.notebook.yaml) bổ sung các cổng chỉ trên
loopback. Lệnh `up` có thể tạo lại container HDFS nhưng giữ data volumes; chạy
khi không có job nạp/xử lý dữ liệu đang hoạt động.

```bash
docker compose -f compose.yaml -f compose.notebook.yaml \
  up -d --wait postgres namenode datanode
```

| Dịch vụ | Địa chỉ từ máy host |
| --- | --- |
| PostgreSQL | `127.0.0.1:${PG_PUBLISHED_PORT}`; `.env` của máy này dùng `25432` |
| HDFS NameNode RPC | `namenode:8020` → `127.0.0.1:8020` |
| HDFS DataNode transfer | `datanode:9866` → `127.0.0.1:9866` |
| HDFS web UI | [127.0.0.1:29870](http://127.0.0.1:29870), theo `HDFS_UI_PORT` |

Kiểm tra tên host bằng `getent hosts namenode datanode`. `/etc/hosts` cần có dòng
sau; máy đã thiết lập thì không thêm lại:

```text
127.0.0.1 namenode datanode # electricity-notebook
```

Nếu chưa có ánh xạ cho cả hai tên, thêm một lần bằng lệnh cần sudo:

```bash
printf '\n127.0.0.1 namenode datanode # electricity-notebook\n' \
  | sudo tee -a /etc/hosts
```

Nếu đã có ánh xạ khác, xem và sửa dòng hiện có để tránh trùng hoặc xung đột.
Restart kernel sau khi thay đổi. Iceberg metadata chứa URI `hdfs://namenode:8020`
và HDFS trả địa chỉ DataNode theo hostname, nên chỉ mở web UI hoặc chỉ đổi
warehouse URI sang localhost là chưa đủ.

## 5. Chỉ nạp lại khi chưa có Silver hoặc muốn tạo run mới

Máy đang có run `ablation-history-03` thành công thì bỏ qua phần này khi chỉ muốn
chạy lại notebook. Với máy mới, làm bootstrap trong [README](../README.md)
trước; image Spark của repo được build bằng `docker compose build spark`.

Dùng cùng cấu hình và cùng run ID cho hai bước, trong cùng terminal. Tạo run ID
riêng để không trùng với cấu hình đã lưu của lần cũ:

```bash
history_run_id="ablation-history-$(date +%Y%m%d-%H%M%S)"
echo "$history_run_id"
docker compose run --rm --no-deps \
  -e PYSPARK_SUBMIT_ARGS='--driver-memory 4g pyspark-shell' \
  runner python3 -m electricity_forecast load-history \
  --config configs/local.yaml \
  --run-id "$history_run_id"
```

**Chỉ khi `load-history` thành công và có `bronze_snapshot_id` mới chạy:**

```bash
docker compose run --rm --no-deps \
  -e PYSPARK_SUBMIT_ARGS='--driver-memory 4g pyspark-shell' \
  runner python3 -m electricity_forecast process-history \
  --config configs/local.yaml \
  --run-id "$history_run_id"
```

`process-history` tự lấy snapshot từ lượt load thành công mới nhất của run đó.
Kết quả cần có `readings_snapshot_id` và `hourly_snapshot_id`. Không chạy hai job
lịch sử đồng thời vì chúng dùng chung khóa PostgreSQL.

## 6. Theo dõi tiến độ và kết quả

### Notebook đang chạy trên host

Mở [Spark UI localhost:4040](http://127.0.0.1:4040), xem **Jobs**, **Stages** và
**SQL / DataFrame**. UI chỉ tồn tại khi Spark đang hoạt động; nếu cổng đã bị
chiếm, xem cổng thực tế trong `spark.sparkContext.uiWebUrl`. Notebook 01 dừng
Spark sau khi lấy mẫu về Pandas, nên UI có thể đóng trước các cell biểu đồ.

Mở [HDFS UI](http://127.0.0.1:29870), chọn **Utilities → Browse the file system**,
rồi vào `/electricity/source/low_carbon_london/`. `archives` là bản sao nguồn
dùng chung; `runs` giữ manifest/báo cáo theo run. Không xóa archive đang được
các run tham chiếu. Cột `0 B` của thư mục không phải tổng dung lượng các file con.

### Job load/process đang chạy trong runner

Mở terminal khác. Mỗi lần chạy lại cần tìm tên container hiện tại:

```bash
runner_name=$(docker ps \
  --filter label=com.docker.compose.service=runner \
  --format '{{.Names}}' | head -n 1)

if [ -n "$runner_name" ]; then
  docker stats --no-stream "$runner_name"
  docker inspect --format \
    '{{range .NetworkSettings.Networks}}http://{{.IPAddress}}:4040{{println}}{{end}}' \
    "$runner_name"
else
  echo 'Không có runner đang chạy; xem kết quả ở terminal nạp dữ liệu.'
fi
```

Link Spark UI theo IP container dùng được với Docker Engine trực tiếp trên
Linux nếu host truy cập được mạng bridge. Không mặc định áp dụng cách này cho
Docker Desktop. Số task hoàn thành là tiến độ từng job; Spark có thể tạo thêm
job nên không quy đổi thành phần trăm toàn bộ pipeline hoặc thời gian còn lại.

Khi container đã kết thúc và bị `--rm` xóa, xem kết quả lưu trong PostgreSQL:

```bash
docker compose exec -T postgres sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -P pager=off' <<'SQL'
SELECT run_id, job_key, attempt, status, started_at, completed_at,
       metrics->>'bronze_snapshot_id' AS bronze_snapshot_id,
       metrics->>'hourly_snapshot_id' AS hourly_snapshot_id,
       left(error_message, 600) AS error_message
FROM ops.job_runs
WHERE run_id LIKE 'ablation-history-%'
ORDER BY started_at DESC
LIMIT 10;
SQL
```

## 7. Dừng và chạy tiếp hôm khác

Khi notebook chạy xong, dọn tài nguyên và shutdown kernel. Có thể dừng dịch vụ
để giải phóng RAM mà vẫn giữ data volumes:

```bash
docker compose -f compose.yaml -f compose.notebook.yaml \
  stop postgres namenode datanode
```

Lần sau dùng lại phần **1. Chạy lại sau khi tắt máy**. Không xóa volumes, archive
hoặc warehouse nếu muốn giữ dữ liệu hiện có.

Nếu đang load/process, Ctrl+C ở terminal của job sẽ ngắt job. Có thể retry cùng
run ID khi run còn active và cấu hình không đổi; nếu đổi cấu hình thì dùng run
ID mới. Bước load không có checkpoint tiếp tục từ task đang dở: nó phải tính
lại, nhưng archive nguồn hoàn chỉnh có thể được tái sử dụng. Kiểm tra trạng thái
job cũ trước khi retry. Ctrl+C ở terminal chỉ chạy lệnh theo dõi không dừng job
ở terminal khác.

## 8. Lỗi thường gặp

| Hiện tượng | Cách xử lý |
| --- | --- |
| `UnknownHostException: postgres` | Kiểm tra notebook đã cập nhật, `.env` có `PG_PUBLISHED_PORT`, PostgreSQL đang healthy; notebook tự chuyển sang endpoint host khi tên `postgres` không resolve. |
| PostgreSQL `Connection refused` | Xem `docker compose ps -a postgres`, `docker compose port postgres 5432`, `docker compose logs --tail=60 postgres`. |
| `namenode`/`datanode` không resolve hoặc không kết nối được | Kiểm tra `/etc/hosts`, dùng cả hai file Compose khi `up`, rồi restart kernel. |
| `relation iceberg_tables does not exist` | Catalog chưa được init; làm bootstrap trong README, không chỉ tạo database PostgreSQL. |
| Snapshot `None` hoặc không có dữ liệu trong train window | Kiểm tra load/process đã SUCCESS và cutoff phù hợp dữ liệu; hai notebook dùng các bảng Silver khác nhau. |
| `Java heap space` | Kiểm tra `4g`/128 partition trong YAML, đủ RAM máy, chạy tuần tự; với runner dùng `PYSPARK_SUBMIT_ARGS` như phần 5. Restart kernel sau thay đổi heap. |
| `Only 0 households have complete historical coverage` | Đọc `coverage_uri`, chọn cửa sổ có đủ dữ liệu; cấu hình local đã đổi cutoff sang `2014-01-01`. |
| `run_id already exists with a different type/configuration` | Dùng run ID mới khi YAML thay đổi; không xóa dữ liệu cũ chỉ để tái sử dụng tên. |
| `Another history job is active` | Chờ job đang giữ khóa kết thúc; load và process phải chạy lần lượt. |
| `No such container` khi theo dõi | Container cũ đã kết thúc/bị xóa; tìm tên runner mới hoặc xem trạng thái trong PostgreSQL. |
| `No module named ...` trong notebook/worker | Kiểm tra kernel `.venv_lin`, dependencies, rồi restart kernel. |
| WARN native Hadoop hoặc JDBC V0 không hỗ trợ view | Riêng các WARN này không chứng minh job thất bại; xem ERROR, kết quả JSON và trạng thái job. |
