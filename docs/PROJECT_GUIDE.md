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

### Phạm vi và điều kiện đầu vào

Dùng [configs/london-full.yaml](../configs/london-full.yaml) để chạy liên tục từ CSV đến dự báo và báo cáo. [configs/demo-portable.yaml](../configs/demo-portable.yaml) chỉ dùng dữ liệu tổng hợp hai hộ. `--phase full` chạy đủ bước theo YAML; số hộ và cửa sổ vẫn do YAML quy định.

| Mục | Profile London thật |
| --- | --- |
| Nguồn | 168 CSV `LCL-June2015v2_*.csv`, khoảng 8,54 GB, 5.566 hộ trong bộ nguồn đã kiểm tra |
| Thư mục | `data/london/Small LCL Data/` |
| Hộ được xử lý | Danh sách cố định 50 hộ thật trong `source.customer_ids` |
| Lịch sử | `[2012-12-30, 2014-01-01)`, 367 ngày |
| Chia lịch sử | Warmup 7 ngày, train 240 ngày, validation 60 ngày, test 60 ngày |
| Replay | `[2014-01-01, 2014-02-27)`, 57 ngày |
| Actual bổ sung | `[2014-02-27 00:00, 2014-02-27 01:00)` |
| Thuật toán | `spark_xgboost`, lưu version model lên HDFS, `report_only` |
| Tiêu chí thành công | 50 hộ × 57 ngày × 24 origin = **68.400 dự báo khớp actual** |

Các mốc trong bảng biểu diễn khoảng đo; `DateTime` của CSV là thời điểm kết thúc khoảng đo. Cohort được chọn từ báo cáo độ phủ local có đủ lịch sử/replay và không có slot xung đột; giờ actual bổ sung nằm trong phần nguồn đã được kiểm tra. Cấu hình đã được kiểm tra cú pháp và độ phủ nguồn; mỗi lượt vẫn cần đối chiếu số dòng và trạng thái job sau khi chạy. Nếu dùng một bản CSV khác hoặc sửa ngày/danh sách hộ, cần kiểm tra lại coverage và checksum.

`configs/local.yaml` phục vụ workflow lịch sử/notebook hiện có. Mốc kết thúc `2014-02-28` của nó thiếu actual bổ sung trên bộ nguồn local, và cách chọn hộ mặc định chỉ ràng buộc đủ lịch sử. Vì vậy dùng `london-full.yaml` với cohort cố định cho quy trình bên dưới. Khi ingest, toàn bộ nguồn được quét để xác minh/chọn dữ liệu, nhưng chỉ 50 hộ được đưa qua train/forecast. Các lượt reuse đọc Silver đã lưu và không quét lại CSV. Không tăng `customer_count` đơn lẻ: khi đổi cohort, sửa cả `customer_ids`, kiểm tra độ phủ và dự trù RAM, đĩa, thời gian.

### Dùng dữ liệu đã lưu cho lượt mô hình mới

Mặc định `--data-mode auto` tìm bộ dữ liệu tương thích trong `demo.artifacts_dir` và dùng lại snapshot HDFS/Iceberg. Nếu chưa có dữ liệu phù hợp thì mới ingest. Mỗi prefix mới vẫn tính feature, train model mới và predict mới; model cũ không được lấy lại. Để bảo đảm không ingest, dùng `--data-mode reuse`:

```bash
source .venv_lin/bin/activate
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" --phase full --data-mode reuse --keep-services
```

Không cần chạy download/load-history/process-history khi đã có bộ dữ liệu phù hợp. Mode reuse cũng bỏ produce/ingest Kafka vì Silver replay/actual đã có. Console in `data_selected`; `state.json` mới lưu nguồn dưới `data_selection` và ghim các snapshot đó khi resume. Xem [DATA_REUSE.md](DATA_REUSE.md) về chọn bộ dữ liệu cụ thể, thay đổi nguồn và cách kiểm chứng không quét CSV.

### Chuẩn bị môi trường và dữ liệu lần đầu

Các lệnh Bash chạy tại thư mục gốc repo. Máy đã có `.venv_lin` và requirements thì bỏ qua bước tạo môi trường/cài thư viện, chỉ kích hoạt lại. Trên máy mới:

```bash
python3 -m venv .venv_lin
source .venv_lin/bin/activate
python -m pip install -r requirements.txt
python scripts/setup_local.py
python scripts/download_hf_data.py
```

Nếu dùng `.venv` thì kích hoạt `.venv/bin/activate`. Trên Windows, làm phần [cài đặt PowerShell trong README](../README.md#chạy-lần-đầu-trên-máy-cá-nhân), chạy `.\.venv\Scripts\python.exe scripts/download_hf_data.py`, rồi dùng lệnh PowerShell bên dưới. Bộ tải lấy các CSV từ dataset Hugging Face được cấu hình trong `scripts/download_hf_data.py`; có thể dùng gói **low-carbon-london-data-168-files** từ GLA nếu giữ đúng tên, nội dung và định dạng nguồn.

Script tải bỏ qua tải khi đã thấy CSV trong thư mục đích; điều đó không xác nhận bộ tải thủ công có đủ tệp. Kiểm tra số lượng trước khi chạy:

```bash
python -c "from pathlib import Path; p=Path('data/london/Small LCL Data'); files=list(p.glob('LCL-June2015v2_*.csv')); print('CSV:', len(files)); assert len(files) == 168, 'Bo CSV chua du 168 tep'"
```

CSV chiếm khoảng 8,54 GB ở máy host. HDFS còn cần archive nguồn, Bronze/Silver, model/checkpoint; Spark và Kafka cũng dùng đĩa tạm. Heap Spark của profile là `4g`, ngoài bộ nhớ của JVM, Python và các dịch vụ khác; chừa tài nguyên phù hợp và tránh chạy notebook/benchmark cùng lúc khi máy ít RAM.

### Khởi tạo hạ tầng

Chạy từng lệnh theo thứ tự; dừng nếu có lỗi. Với stack đã khởi tạo, các lệnh bootstrap dưới đây có thể chạy lại; giữ nguyên volume đang có.

```bash
docker compose config --quiet
docker compose build namenode spark dbt
docker compose up -d --wait postgres namenode datanode kafka
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps init
docker compose run --rm --no-deps runner python3 -m electricity_forecast \
  validate-config --config configs/london-full.yaml
```

Nếu Airflow đang bật, cả hai DAG `electricity_training` và `electricity_hourly_forecast` phải **Paused**. Có thể pause từ giao diện hoặc, khi scheduler đang chạy, dùng:

```bash
docker compose exec -T airflow-scheduler airflow dags pause electricity_training
docker compose exec -T airflow-scheduler airflow dags pause electricity_hourly_forecast
```

Không cần bật Airflow để chạy profile này. Script host điều phối các CLI trực tiếp; nó không tự trigger DAG Airflow.

### Chạy toàn bộ pipeline và chọn chế độ dữ liệu

Trong cùng terminal đã kích hoạt môi trường, đặt prefix mới và giữ lại để tìm log hoặc tiếp tục lượt bị ngắt. Lệnh mặc định dưới đây tự dùng lại dữ liệu; thêm `--data-mode reload` khi cần nạp lại CSV, hoặc `--data-mode reuse` để chỉ cho phép dữ liệu có sẵn:

```bash
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full --speed 0 --keep-services
```

PowerShell tương đương:

```powershell
$runPrefix = "london-real-$(Get-Date -Format yyyyMMdd-HHmmss)"
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/london-full.yaml --run-prefix $runPrefix --phase full --speed 0 --keep-services
```

Nguồn thật được xác định bởi `source.path` và `source.customer_ids` trong YAML dù entrypoint mang tên `run_demo.py`. Mỗi prefix tạo run mô hình, namespace model và run dự báo mới. Chỉ nhánh nạp dữ liệu (`reload`, hoặc `auto` chưa có dữ liệu phù hợp) tạo history/replay/actual, topic và checkpoint mới. Nhánh `reuse` giữ nguyên các run/snapshot dữ liệu nguồn. Khi nạp nguồn, pha `history` archive/checksum CSV vào HDFS, nạp Bronze, tạo Silver, tính đặc trưng và train model; pha `stream` phát replay/actual vào Kafka rồi ingest bằng Spark Structured Streaming; pha `forecast` pin snapshot/model mới và ghi predictions/actual/status vào PostgreSQL. Khi reuse, pha `history` chỉ tính lại đặc trưng và train từ Silver cũ; pha `stream` xác minh các snapshot replay/actual đã có. Snapshot ID và model version được chuyển giữa các pha qua state, không cần chép ID nghiệm thu cũ.

Kafka phát lại dữ liệu lịch sử CSV, không phải số đo đang thu trực tiếp. `--speed 0` bỏ chờ giữa các lần phát; ingest mặc định xử lý dữ liệu đang có bằng `available-now`. `--keep-services` giữ stack sau lượt chạy. Lượt này dùng model `report_only`, lưu artifact và kết quả đánh giá nhưng không tự promote model. Pipeline hoàn tất khi process trả mã 0 và có event **`demo_complete`** với **68.400 predictions / matched**. Đợi bước này thành công trước khi build báo cáo.

Công suất dự báo được giới hạn không âm bằng `max(0, prediction)` cho đầu ra model hữu hạn. Job ghi `prediction_postprocessing: clip_zero_v1`, số dự báo đã điều chỉnh, giá trị gốc nhỏ nhất và tối đa 20 ví dụ vào metrics; MAE/RMSE forecast tính sau bước này. Giá trị thiếu/NaN/vô cực và actual âm vẫn gây lỗi. Xem [hợp đồng forecast](STEP_11_DESIGN.md) để phân biệt hậu xử lý dự báo với kiểm tra dữ liệu nguồn.

### Tạo báo cáo và đối chiếu kết quả

```bash
docker compose run --rm --no-deps dbt build --target local
docker compose exec -T postgres psql -U electricity -d electricity -c "
SELECT run_id, count(DISTINCT customer_id) AS households,
       count(predicted_kw) AS predictions, count(error_kw) AS matched
FROM dbt_reporting.forecast_errors
WHERE run_id LIKE 'london-real-%'
GROUP BY run_id ORDER BY run_id DESC;"
```

Mỗi lượt mới thành công phải có **50 hộ, 68.400 predictions và 68.400 matched**. Nếu có nhiều lượt, chọn đúng `run_id` mang prefix vừa đặt. Lệnh SQL dùng user/database mặc định; nếu đã tùy chỉnh `.env`, thay `electricity` bằng `PGUSER`/`PGDATABASE` tương ứng. `dbt build` tạo hai view và chạy các test; có thể xem MAE/RMSE/coverage theo ngày:

```bash
docker compose exec -T postgres psql -U electricity -d electricity -c "
SELECT run_id, forecast_date, prediction_rows, matched_prediction_rows,
       mae_kw, rmse_kw, matched_coverage
FROM dbt_reporting.forecast_metrics_daily
WHERE run_id LIKE 'london-real-%'
ORDER BY run_id DESC, forecast_date LIMIT 12;"
```

[Superset và dashboard](#superset-và-dashboard) dùng chính hai view này. Dự báo mới xuất hiện trong dataset đã kết nối sau khi truy vấn/cập nhật chart; bộ lọc vẫn cần chọn đúng `run_id` mới.

Lượt local `london-real-20261231-222447` đã hoàn tất sau khi khôi phục riêng pha forecast với chính sách `clip_zero_v1`: 50 hộ, 68.400 cặp dự báo/actual, MAE 0,191739 kW, RMSE 0,356621 kW; 47 đầu ra âm được đưa về 0 kW. `dbt build` đạt 33/33 mục (2 view, 31 data test). Biên bản local nằm tại `artifacts/london-full/london-real-20261231-222447-demo-2014-01-01-step14/recovery-verification.json`; đây là artifact runtime trên máy chạy, không được Git theo dõi.

### Theo dõi và tiếp tục lượt bị ngắt

Artifact nằm trong `artifacts/london-full/<prefix>-demo-2014-01-01-step14/`. `state.json` ghi bước hoàn tất và đầu vào đã pin. Nhánh nạp nguồn có các log `history-load.log`, `history-process.log`, `training.log`, `replay-produce.log`, `replay-ingest.log`, `actual-produce.log`, `actual-ingest.log`, `forecast.log`. Nhánh reuse chỉ tạo `training.log` và `forecast.log`; nguồn và snapshot được ghi ở `data_selection` trong state mới. Console host in sự kiện bắt đầu/thành công/thất bại; log chi tiết Spark của bước đang chạy nằm trong file tương ứng.

Ví dụ theo dõi phần nạp nguồn từ terminal thứ hai; thay đường dẫn bằng prefix thật:

```bash
RUN_PREFIX="london-real-YYYYMMDD-HHMMSS" # Thay bang prefix da chay.
tail -f "artifacts/london-full/${RUN_PREFIX}-demo-2014-01-01-step14/history-load.log"
```

Khi cần tiếp tục, giữ **cùng prefix và nội dung YAML**, không chạy lại `--phase full`. Nếu mở terminal mới, đặt `RUN_PREFIX` về giá trị cũ. Chọn pha lỗi và chạy các pha còn lại theo thứ tự; chỉ chuyển pha khi lệnh trước thành công:

```bash
# Lỗi nạp/xử lý lịch sử hoặc train: tiếp tục history.
python scripts/run_demo.py --config configs/london-full.yaml --run-prefix "$RUN_PREFIX" --phase history --speed 0 --keep-services
# Sau history thành công: tiếp tục replay/actual và ingest.
python scripts/run_demo.py --config configs/london-full.yaml --run-prefix "$RUN_PREFIX" --phase stream --speed 0 --keep-services
# Sau stream thành công: chạy forecast.
python scripts/run_demo.py --config configs/london-full.yaml --run-prefix "$RUN_PREFIX" --phase forecast --speed 0 --keep-services
```

Nếu chỉ lỗi forecast thì chạy dòng forecast; nếu chỉ lỗi `dbt build` thì chạy lại dbt. Các bước đã ghi thành công được phục hồi từ state/tracking. Lượt độc lập mới cần prefix mới; sửa YAML rồi dùng lại prefix cũ sẽ bị từ chối. Không xóa checkpoint/volume để tiếp tục một lượt.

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

Sau lượt demo hoặc pipeline London thật, build dbt rồi chạy trên database của project Compose này. Việc chạy lại `dbt build` thay thế định nghĩa các view và kiểm tra dữ liệu nguồn.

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

### Superset và dashboard

Superset là giao diện xem dữ liệu; kết nối database thành công chưa tự tạo dataset, chart hoặc dashboard. Airflow dùng để xem DAG/task/log, còn biểu đồ dự báo và sai số nằm ở Superset. Sau khi forecast và `dbt build` thành công:

1. Chạy `python scripts/setup_local.py` để điền các secret Superset còn thiếu, rồi `docker compose --profile superset up -d --build --wait superset`.
2. Mở [Superset](http://127.0.0.1:18088), đăng nhập bằng `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD` trong `.env`.
3. Tạo role đọc báo cáo theo [SQL trong README](../README.md#apache-superset-tùy-chọn). Script setup chỉ lưu secret, chưa tạo role. Nếu role đã tồn tại đúng mật khẩu thì bỏ qua `CREATE ROLE`; nếu mật khẩu không khớp, đồng bộ bằng `ALTER ROLE` và cấp lại quyền đọc.
4. Vào **Settings → Database Connections → + Database → PostgreSQL**: host `postgres`, port `5432`, database `electricity`, username `superset_readonly`, password lấy từ **`SUPERSET_DB_PASSWORD`**. Dùng giá trị thật sau dấu `=`; mật khẩu này khác mật khẩu đăng nhập web. Các giá trị trên theo mặc định; nếu đã đổi `PGDATABASE`/`SUPERSET_DB_USER`, điền cấu hình tương ứng. Giữ SSL tắt cho kết nối nội bộ Compose mặc định.
5. Vào **Datasets → + Dataset**, chọn kết nối PostgreSQL, schema `dbt_reporting`, table `forecast_errors`, rồi thêm dataset. Thêm tiếp `forecast_metrics_daily` nếu muốn xem chỉ số theo ngày.
6. Vào **Charts → + Chart**, chọn `forecast_errors` và **Line Chart**. Đặt X-axis `target_start`, time grain `Hour`, các bộ lọc thời gian **No filter**. Với mỗi metric, chọn tab **Simple**: column `predicted_kw`, aggregate `AVG`, Save; thêm tương tự `actual_kw` / `AVG`. Tab **Saved** chỉ tìm metric đã được lưu sẵn.
7. Thêm filter `run_id` của lượt `london-real-...` và một `customer_id`. Nếu chọn toán tử `IN`, phải chọn ít nhất một giá trị trong ô **Value**, rồi Save; không để dòng `IN` trống. Bấm **Create chart / Update chart**.
8. Bấm **Save**, đặt tên “Dự báo và thực tế”, tạo dashboard “Dự báo điện” và lưu. Có thể thêm bảng theo ngày từ `forecast_metrics_daily` với `run_id`, `forecast_date`, `mae_kw`, `rmse_kw`, `prediction_rows`, `matched_prediction_rows`.

Dữ liệu lịch sử thuộc năm 2013–2014, nên bộ lọc “7 ngày gần đây” sẽ không có dòng. Nếu dropdown chỉ có `MAC900001`/`MAC900002`, dataset hiện mới thấy lượt demo hoặc đang bị lọc về run demo; kiểm tra lượt London thật đã hoàn tất và chọn đúng run. Lỗi `DB engine Error` cần xem chi tiết/log; với lỗi giá trị `IN` không hợp lệ, xóa filter đó để chạy lại rồi thêm bằng cách chọn Value. Superset đọc các view dbt thường nên không cần nạp CSV vào Superset.

### Recovery và benchmark trên stack cá nhân

Recovery dùng đúng prefix của một ngày demo đã hoàn tất bằng `--data-mode reload`. Các lượt reuse không chạy recovery vì dữ liệu nguồn được dùng chung. Ca restart chỉ gửi tín hiệu tới runner ingest của chính test. Các bước tạo topic/model/checkpoint thử có namespace tương ứng với run.

```powershell
$recoveryPrefix = "recovery-$(Get-Date -Format yyyyMMdd-HHmmss)"
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix $recoveryPrefix --phase full --data-mode reload --speed 0 --keep-services
.\.venv\Scripts\python.exe scripts/run_demo.py --config configs/demo-portable.yaml --run-prefix $recoveryPrefix --phase recovery --speed 0 --keep-services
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
| Replay/actual thiếu dữ liệu với `local.yaml` ở mốc `2014-02-28` | Dùng `configs/london-full.yaml` với ngày kết thúc và cohort đã chọn đủ dữ liệu. Với YAML khác, xem coverage theo cả history/replay/actual trước khi chạy. |
| Superset báo sai mật khẩu của `superset_readonly` | Kiểm tra role đã được tạo trong PostgreSQL và mật khẩu khớp `SUPERSET_DB_PASSWORD`; `setup_local.py` chưa tạo role. Xem SQL ở README. |
| Superset có kết nối nhưng dashboard trống | Tạo dataset/chart/dashboard; chọn đúng `run_id`, đặt thời gian No filter và kiểm tra `dbt build` đã thành công. |
| Superset lỗi sau khi thêm filter `IN` | Chọn ít nhất một Value và Save; nếu dòng filter không có giá trị hợp lệ, xóa rồi thêm lại. |
| Forecast thiếu dòng cuối ngày | Kiểm tra producer và checkpoint actual của giờ sau nửa đêm, đủ hai mẫu cho mỗi hộ. Xem `waiting_hours` và `missing_intervals`. |
| `Full demo requires a fresh prefix` | Đổi prefix để chạy mới. Nếu tiếp tục run cũ, dùng đúng YAML/prefix và chọn phase đã bị ngắt. |
| Mở GitHub báo 404 | Kiểm tra URL repo và tên branch. Nếu GitHub yêu cầu quyền truy cập, dùng tài khoản có quyền đọc repo nhóm. |
