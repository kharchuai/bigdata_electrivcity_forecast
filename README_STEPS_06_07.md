# Bàn giao Step 06–07 — Nạp và xử lý dữ liệu điện London

Vận hành hiện tại: dữ liệu Bronze/Silver trên HDFS có thể được dùng chung cho nhiều lượt mô hình mới. `run_demo.py` mặc định chọn dữ liệu tương thích nếu có; `--data-mode reuse` bắt buộc dùng dữ liệu đã lưu. CSV/Kafka chỉ được nhập khi chọn `--data-mode reload` hoặc chế độ `auto` chưa tìm được bộ phù hợp. Feature, train và predict vẫn chạy mới. Các lệnh ingest và số liệu nghiệm thu trong tài liệu này mô tả bước tạo dữ liệu; xem [DATA_REUSE.md](docs/DATA_REUSE.md) cho quy trình dùng lại.

Branch bàn giao là `feature/steps-06-07`. Mã triển khai đã được đưa lên GitHub trong commit `b3ab4c0`. Pipeline batch đã chạy trên bộ Low Carbon London thực tế và tạo dữ liệu lịch sử theo giờ cho 50 hộ, phục vụ bước xây dựng đặc trưng.

## 1. Điểm xuất phát và các lỗi đã sửa

Nhóm đã hoàn thành nền tảng Step 01–05 ở commit `c99c2e7`, gồm cấu trúc Python, Docker Compose, Kafka, HDFS, Spark, Iceberg JDBC Catalog, PostgreSQL, hợp đồng dữ liệu, theo dõi job và các hàm đọc/ghi bảng. Nền tảng ban đầu dùng dữ liệu `LD2011_2014.txt` với số đo kW mỗi 15 phút. Lần kiểm thử tích hợp trước khi chuyển nguồn đạt 60/60.

| Commit | Thay đổi |
| --- | --- |
| `1fff64c` | Đưa `streaming` về cấp gốc của YAML và đặt `starting_offsets: earliest` để cấu hình hợp lệ. |
| `b773356` | Sửa tình trạng `check-infra` treo khi dọn bảng Iceberg thử. Xác minh đường dẫn HDFS, bỏ đăng ký bảng qua catalog rồi dọn đúng thư mục thử. |
| `df03b45` | Sửa lỗi Spark Catalyst khi chuẩn bị nguồn cho Iceberg MERGE bằng `row_number()` theo khóa. Đọc snapshot bằng `versionAsOf`. Kiểm thử tích hợp xác minh tên và đường dẫn trước khi dọn bảng thử. |
| `b3ab4c0` | Chuyển hợp đồng sang London, bổ sung migration PostgreSQL và Iceberg, triển khai `load-history` và `process-history`, sửa lỗi đường dẫn Hadoop trên Docker và bổ sung kiểm thử. Commit gồm 14 tệp. |

Có thể tra cách dựng môi trường lab trong [README nền tảng](README.md). Các mô tả số đo 15 phút và danh sách bảng trong tài liệu nền tảng thuộc giai đoạn trước khi chuyển sang London.

## 2. Các giai đoạn triển khai

| Giai đoạn | Nội dung đã làm |
| --- | --- |
| A — Khảo sát | Rà soát repo, đối chiếu nguồn cũ với CSV London và xác định các thay đổi cần thiết về thời gian, đơn vị, bảng và kiểm thử. |
| B — Hợp đồng London | Cập nhật YAML, kiểm tra cấu hình, `ReadingEvent` và fixture. Dùng số đo nửa giờ, giờ nguồn giữ nguyên và dữ liệu chuẩn hóa theo kW. |
| C1 — Viết migration | Bổ sung lệnh kiểm tra và chuyển ràng buộc PostgreSQL từ 4 xuống 2 mẫu mỗi giờ. Tạo bảng Iceberg London riêng và kiểm tra schema, partition, định dạng, đường dẫn và thuộc tính hợp đồng trước khi dùng. |
| C2 — Chuyển môi trường local | Dừng các tiến trình ghi, sao lưu PostgreSQL nghiệp vụ và database catalog, lưu metadata Iceberg trước thay đổi. Khôi phục bước sao lưu khi PowerShell truyền sai tên tệp, xác minh bằng `pg_restore --list` và SHA-256, rồi chạy kiểm thử migration cô lập. Áp dụng và chạy lại migration PostgreSQL, tạo và kiểm tra lại bảng Iceberg London. Đối chiếu được cả 6 bảng Iceberg sau chuyển đổi. |
| D — Kiểm tra nền tảng sau migration | Xác nhận hợp đồng London, schema và các luồng PostgreSQL/Iceberg tích hợp. Bộ kiểm thử ở mốc này đạt 92/92. |
| E — Step 06 | Viết scanner CSV, checksum, archive bất biến trên HDFS, kiểm tra độ phủ, chọn hộ, tạo sự kiện Bronze và ghi thông tin run/job. |
| F — Step 07 | Đọc đúng snapshot Bronze, chuẩn hóa, chống trùng, ghi quarantine khi có lỗi, tạo Silver nửa giờ và công suất trung bình theo giờ. Kiểm thử cả trường hợp chạy lại sau khi một phần dữ liệu đã được ghi. |
| G — Chạy dữ liệu thật | Chạy Step 06 và Step 07 với toàn bộ 168 CSV, chạy lại cả hai bước và đối chiếu khóa, số dòng, giá trị theo giờ và nội dung snapshot. |

### Thay đổi lưu trữ

- PostgreSQL dùng ràng buộc đã xác thực `CHECK (sample_count = 2)` trên `forecast.actual_hourly`. Với database cũ, migration dùng transaction, khóa bảng có thời gian chờ giới hạn và kiểm tra các dòng hiện có trước khi đổi ràng buộc. Dữ liệu xung đột hoặc ràng buộc lạ khiến migration dừng.
- Iceberg dùng `lakehouse.silver.readings_30min` với hợp đồng `low_carbon_london:30min:kw:v1`, format v2, Parquet và partition theo `run_id` và ngày của `reading_end`. Bảng `lakehouse.silver.readings_15min` được giữ riêng cho dữ liệu cũ.
- Trong C2, Spark có thể thử kiểm tra view khi tra bảng chưa tồn tại qua JDBC Catalog V0. Cách sửa là gọi trực tiếp `tableExists` của catalog Iceberg. Sau khi chạy Step 06–07, metadata của bảng 15 phút và `lakehouse.gold.forecast_features` vẫn khớp checksum mốc C2.
- Bản sao lưu C2 nằm local tại `artifacts/phase-c2-20261127-163112-997/`, gồm hai PostgreSQL dump, metadata Iceberg và kết quả kiểm tra. Phạm vi bản sao lưu là PostgreSQL và metadata Iceberg.

Mã liên quan nằm trong [storage.py](src/electricity_forecast/storage.py) và [001_initial.sql](sql/001_initial.sql).

## 3. Đối chiếu với kế hoạch Step 06–07 trong ảnh

Kế hoạch ban đầu ghi nguồn UCI, Silver 15 phút và 4 mẫu riêng biệt mỗi giờ. Khi chuyển sang bộ Low Carbon London, nhóm cần dùng hợp đồng 30 phút vì mỗi dòng CSV London ghi điện năng tiêu thụ trong nửa giờ. Bản triển khai áp dụng hai thay đổi này cho nguồn và cấu trúc số đo, đồng thời kiểm tra các tiêu chí nạp lịch sử, truy vết, làm sạch, chống trùng và tổng hợp giờ theo hợp đồng London.

### Step 06 — Nạp dữ liệu lịch sử vào Bronze

| Yêu cầu trong kế hoạch | Cách thực hiện và bằng chứng |
| --- | --- |
| Đọc CSV, xác minh timestamp, chọn khách hàng và đưa vào schema chuẩn | Adapter kiểm tra bốn cột của CSV London, mã hộ và mốc thời gian cuối khoảng đo. Báo cáo độ phủ kiểm tra cả lịch sử, replay và actual. Run thật tìm được 3.766 hộ đủ điều kiện trong 5.566 hộ và chọn 50 hộ theo thứ tự mã. Schema sự kiện Bronze chứa payload gốc theo kWh cùng URI tệp và số dòng. Chuẩn hóa thành số đo kW diễn ra ở Step 07. |
| Lưu nguồn và checksum trên HDFS trước khi nạp lịch sử | `load-history` tính SHA-256 từng CSV, chép nguồn lên HDFS và xác minh nội dung đã chép trước khi ghi Bronze. Manifest chứa tên, kích thước và SHA-256 từng tệp. Đã đối chiếu cả 168 tệp với nguồn gốc. Câu trong ảnh về producer dùng CSV local đã đối chiếu là phương án cho luồng phát lại. Phần bàn giao này đã xác minh bản sao local bằng cùng checksum khi khôi phục job batch. Producer Kafka thuộc Step 10. |
| Thêm `load-history` để nạp 60 ngày trước demo và ghi nguồn, snapshot | Lệnh nhận `run_id`. PostgreSQL lưu từng lần thử cùng số dòng, snapshot Bronze và URI của manifest, báo cáo độ phủ, danh sách hộ. Iceberg MERGE theo `(run_id, event_id)` để chạy lại cùng run. |
| Số dòng và thời gian đúng, ngày demo tách khỏi lịch sử | Lịch sử tính theo `reading_end` từ sau `2013-11-01 00:00` đến hết `2013-12-31 00:00`. Dòng có mốc `2013-12-31 00:00` đại diện cho khoảng 23:30–00:00 của ngày trước. Khoảng đầu tiên của demo kết thúc lúc `00:30` và thuộc replay. Kiểm thử kiểm tra hai phía của mốc cắt. Run thật ghi 144.100 sự kiện lịch sử Bronze, trong đó 100 dòng nguồn lặp cùng giá trị sẽ được gộp ở Step 07. |

Step 06 được gọi từ [cli.py](src/electricity_forecast/cli.py), đọc và lưu nguồn trong [replay.py](src/electricity_forecast/replay.py), ghi qua [storage.py](src/electricity_forecast/storage.py) và kiểm tra bằng [test_history.py](tests/test_history.py).

### Step 07 — Làm sạch và tổng hợp theo giờ

| Yêu cầu trong kế hoạch | Cách thực hiện và bằng chứng |
| --- | --- |
| Kiểm tra schema, giá trị và tách quarantine | `process-history` kiểm tra cấu trúc sự kiện, nguồn gốc, mã hộ, mốc nửa giờ và giá trị điện năng trên snapshot Bronze đã chọn. Giá trị 0 hợp lệ. Dữ liệu sai kiểu, sai timestamp, thiếu, âm hoặc không hữu hạn được ghi quarantine kèm payload và mã lý do. Fixture xác nhận các mã như `INVALID_TIMESTAMP`, `NEGATIVE_ENERGY` và `INVALID_BRONZE_PAYLOAD`. |
| Chống trùng theo khóa và ghi nhận xung đột | Mỗi khóa `(run_id, customer_id, reading_end)` giữ một số đo khi các dòng có cùng giá trị. Các giá trị xung đột được ghi với mã `CONFLICTING_READING`. Fixture kiểm tra cả xung đột đến sau khi đã có số đo hợp lệ. Run thật giữ 144.000 khóa duy nhất và lần chạy lại ghi thêm 0 số đo. |
| Tạo Silver và chỉ tổng hợp giờ đủ mẫu | Kế hoạch UCI ghi 4 mốc 15 phút. Bảng London `lakehouse.silver.readings_30min` dùng 2 mốc nửa giờ đúng vị trí, tại phút 30 và cuối giờ. Mỗi giá trị kWh được đổi sang kW bằng cách nhân 2. Công suất trung bình giờ là trung bình của hai giá trị kW đã chuẩn hóa. |
| Ghi rõ giờ thiếu, kết quả đúng và chạy lại ổn định | Giờ có 0 hoặc 1 mẫu hợp lệ có trạng thái `WAITING_FOR_DATA`, giá trị trung bình rỗng và `missing_intervals` liệt kê mốc còn thiếu. Fixture kiểm tra giờ đủ mẫu, giờ thiếu và cách phục hồi khi job đã ghi một phần. Run thật có 72.000 giờ `COMPLETE`, 0 giờ chờ và 0 dòng quarantine. Đã tính lại toàn bộ giá trị trung bình giờ và so sánh dữ liệu trước/sau khi chạy lại. |

Ví dụ trong kiểm thử tích hợp, hai khoảng nửa giờ có điện năng 0,6 kWh và 0,8 kWh cho công suất lần lượt 1,2 kW và 1,6 kW. Trung bình giờ là 1,4 kW. Một dòng gửi lại có giá trị 0,6000 kWh được gộp cùng mẫu 0,6 kWh và kết quả vẫn là 1,4 kW. Một giờ chỉ có mẫu đầu ghi mốc cuối giờ vào danh sách thiếu. [test_processing.py](tests/test_processing.py)

Step 07 được gọi từ [cli.py](src/electricity_forecast/cli.py), xử lý trong [processing.py](src/electricity_forecast/processing.py) và kiểm tra bằng [test_processing.py](tests/test_processing.py). Kết quả nghiệm thu của branch áp dụng cho nguồn London, Silver 30 phút và 2 mẫu hợp lệ mỗi giờ.

## 4. Luồng dữ liệu Step 06–07

```text
CSV London → Step 06 ┬→ Archive và manifest SHA-256 trên HDFS
                     └→ Iceberg Bronze → Step 07 ┬→ Silver nửa giờ → Silver theo giờ
                                                 └→ Quarantine khi có lỗi hoặc xung đột

PostgreSQL ops.runs và ops.job_runs lưu run, lần thử, số dòng và snapshot.
```

**Đầu vào.** CSV ở `data/london/Small LCL Data` theo mẫu `LCL-June2015v2_*.csv`, có bốn cột `LCLid`, `stdorToU`, `DateTime` và `KWH/hh (per half hour)`. Mã hộ theo mẫu `MAC` và sáu chữ số. `DateTime` là cuối khoảng đo theo giờ nguồn. Ví dụ dòng kết thúc 09:00 thuộc khoảng 08:30–09:00.

**Step 06 — `load-history`.** Kiểm tra header, tính SHA-256 từng tệp, chép và xác minh đủ byte trên HDFS trước khi ghi Bronze. Tạo báo cáo độ phủ và chọn 50 hộ đủ cả lịch sử, replay và actual theo thứ tự mã hộ khi cấu hình để trống danh sách hộ. Bronze lưu payload gốc theo kWh, URI tệp và số dòng vật lý. Mã sự kiện xác định từ bộ dữ liệu, tên tệp, checksum và số dòng. MERGE theo `(run_id, event_id)`. Dữ liệu replay và actual được kiểm tra độ phủ, còn Bronze của job này phục vụ lịch sử và các sự kiện chẩn đoán chưa phân loại được. [replay.py](src/electricity_forecast/replay.py)

**Step 07 — `process-history`.** Dùng snapshot từ lượt Step 06 thành công mới nhất của cùng run và kiểm tra provenance. Đổi kWh trong nửa giờ sang kW một lần theo công thức `power_kw = energy_kwh × 2`. Giá trị 0 hợp lệ. Bản ghi sai định dạng, thiếu, âm, không hữu hạn hoặc xung đột được chuyển vào quarantine theo lý do. Các dòng cùng khóa và cùng giá trị được gộp theo `(run_id, customer_id, reading_end)`. Nếu một khóa đã có số đo, lần xử lý lại xác minh giá trị từ sự kiện nguồn trước khi giữ số đo đã lưu. [processing.py](src/electricity_forecast/processing.py)

**Tổng hợp giờ.** Khóa là `(run_id, customer_id, hour_start)`. Hai mẫu nửa giờ hợp lệ cho ra `COMPLETE` và công suất trung bình bằng trung bình của hai giá trị kW. Giờ thiếu mẫu có trạng thái `WAITING_FOR_DATA`, công suất trung bình rỗng và danh sách khoảng thiếu. Giá trị đã hoàn tất được bảo vệ khi chạy lại. [contracts.py](src/electricity_forecast/contracts.py) · [storage.py](src/electricity_forecast/storage.py)

| Cửa sổ demo | Khoảng áp dụng theo `reading_end` | Mẫu nửa giờ mỗi hộ |
| --- | --- | ---: |
| Lịch sử 60 ngày | `(2013-11-01 00:00, 2013-12-31 00:00]` | 2.880 |
| Replay 1 ngày | `(2013-12-31 00:00, 2014-01-01 00:00]` | 48 |
| Actual thêm 1 giờ | `(2014-01-01 00:00, 2014-01-01 01:00]` | 2 |

Các mốc trong bảng thuộc cửa sổ nghiệm thu Step 06–07 trước đây. Profile chạy London thật hiện tại là [configs/london-full.yaml](configs/london-full.yaml); cách dùng lại snapshot được mô tả trong [DATA_REUSE.md](docs/DATA_REUSE.md).

## 5. Kết quả chạy thật và đối soát

Run đã kiểm chứng ngày 29/11/2026 là `london-demo-20131231-phase-g`.

| Chỉ tiêu | Kết quả |
| --- | ---: |
| CSV lưu trữ và khớp SHA-256 với nguồn | 168 tệp, 8.542.826.421 byte |
| Dòng dữ liệu quét | 167.932.474 |
| Hộ trong tập nguồn / đủ cả ba cửa sổ / được chọn | 5.566 / 3.766 / 50 |
| Sự kiện lịch sử Bronze / chưa phân loại | 144.100 / 0 |
| Silver nửa giờ theo khóa duy nhất | 144.000 |
| Silver theo giờ `COMPLETE` / `WAITING_FOR_DATA` | 72.000 / 0 |
| Dòng quarantine | 0 |
| Số đo nửa giờ ghi thêm khi chạy lại Step 07 | 0 |

Chênh lệch 100 dòng giữa Bronze và Silver là các dòng nguồn lặp cùng khóa, cùng giá trị. Đã kiểm tra trực tiếp khóa duy nhất, đối chiếu số đo với payload nguồn và tính lại cả 72.000 giá trị trung bình giờ từ các cặp mẫu nửa giờ.

| Bảng | Snapshot sau lượt thành công đầu | Snapshot sau lượt chạy lại |
| --- | --- | --- |
| `lakehouse.bronze.raw_events` | `1882333487538913069` | `7196818785016997382` |
| `lakehouse.silver.readings_30min` | `6585396041720921699` | `6585396041720921699` |
| `lakehouse.silver.consumption_hourly` | `2332535225310012092` | `3912083962169189768` |

Đối chiếu hai chiều toàn bộ dòng cho thấy nội dung Bronze và bảng theo giờ giống nhau qua hai lượt. Lượt lặp Bronze tạo snapshot với 0 dòng thêm hoặc xóa. Lượt lặp bảng theo giờ ghi lại 60 tệp dữ liệu, với tổng số dòng vẫn là 72.000. Hai job thành công khi chạy lại và run tổng vẫn `RUNNING` để làm tiếp các bước của demo.

**Hai lỗi gặp khi nạp thật.** Lần 1 dừng vì Hadoop nhận đường dẫn chứa `%20` ở vị trí dấu cách. Đã sửa để truyền đường dẫn tệp dạng thường và bổ sung fixture có dấu cách. Lần 2 dừng do `Cannot allocate memory` khi đọc nguồn qua bind mount Windows trong Docker. Lần chạy thành công dùng bản sao trong volume Docker, đối chiếu SHA-256 đủ 168 tệp và gắn volume chỉ đọc vào runner. Container phụ đã dừng. Bản sao tạm khoảng 8 GiB nằm trong volume `electricity-forecast-phase-g-london-stage` trên máy chạy.

**Kiểm thử.** Mốc Step 06 đạt 99/99, mốc Step 07 đạt 104/104 với kiểm thử tích hợp được bật. Sau bản sửa đường dẫn ở Phase G, bộ Step 06 đạt 7/7. Bộ mặc định chạy 75 bài đạt và bỏ qua 29 bài cần bật tích hợp riêng.

## 6. Cách chạy lại

Thực hiện từ thư mục gốc của repo trên branch `feature/steps-06-07`. Chuẩn bị Docker Desktop chạy Linux containers, image Hadoop lab `de-labs/hadoop:3.4.3`, file `.env` theo mẫu và CSV London đúng đường dẫn. Runner đọc CSV qua mount chỉ đọc. Docker cần đủ dung lượng cho khoảng 8 GiB archive HDFS, kho Iceberg và dữ liệu tạm của Spark. Xem [hướng dẫn dựng image và dịch vụ](README.md).

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
docker compose build spark
docker compose up -d --wait postgres namenode datanode kafka
```

**Stack mới.** Chuẩn bị HDFS, Kafka và tạo schema London từ đầu theo thứ tự sau.

```powershell
docker compose run --rm --no-deps hdfs-init
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps init
```

**Stack đang dùng hợp đồng cũ.** Dừng các tiến trình ghi, kiểm tra hiện trạng và chuẩn bị bản sao lưu trước khi chạy migration. Nếu preflight báo có dòng không tương thích, nhóm cần thống nhất cách bảo toàn dữ liệu trước khi tiếp tục. Lệnh cuối chỉ kiểm tra lại cấu trúc.

```powershell
docker compose run --rm --no-deps runner python3 -m electricity_forecast migrate-london-postgres --preflight
docker compose run --rm --no-deps runner python3 -m electricity_forecast migrate-london-postgres
docker compose run --rm --no-deps runner python3 -m electricity_forecast provision-london-iceberg
docker compose run --rm --no-deps runner python3 -m electricity_forecast provision-london-iceberg --verify-only
```

**Nạp rồi xử lý.** Dùng một `run_id` mới cho lần chạy độc lập. Chỉ chạy Step 07 sau khi Step 06 thành công. Khi kiểm tra chạy lại, dùng cùng `run_id` và lấy `bronze_snapshot_id` từ lượt nạp thành công mới nhất.

```powershell
$runId = 'london-demo-20131231-team'
docker compose run --rm --no-deps runner python3 -m electricity_forecast load-history --run-id $runId
```

```powershell
$bronzeSnapshot = Read-Host 'Nhap bronze_snapshot_id tu ket qua load-history'
docker compose run --rm --no-deps runner python3 -m electricity_forecast process-history --run-id $runId --bronze-snapshot-id $bronzeSnapshot
```

Để kiểm tra mà chưa cần toàn bộ CSV nguồn, dùng fixture tích hợp. Các bài kiểm thử migration cần PostgreSQL có quyền tạo database thử.

```powershell
docker compose run --rm --no-deps -e RUN_STACK_TESTS=1 -e RUN_POSTGRES_MIGRATION_TESTS=1 -e RUN_HISTORY_TESTS=1 -e RUN_PROCESSING_TESTS=1 runner python3 -m unittest discover -s tests -v
```

## 7. Đầu vào bàn giao cho Step 08

- Dùng `lakehouse.silver.consumption_hourly` đã lọc theo `run_id` và trạng thái `COMPLETE` để tạo đặc trưng. Hợp đồng đầu ra dùng giờ nguồn và công suất kW. Chốt snapshot của bảng theo giờ nếu cần tái lập kết quả.
- Tra `ops.job_runs` theo `run_id` để lấy số dòng và snapshot. Các trường `manifest_uri`, `coverage_uri` và `cohort_uri` nằm trong `metrics` của job `load_history`. Các URI trỏ tới tệp dưới `/electricity/source/low_carbon_london/` trên HDFS của môi trường chạy.
- Commit GitHub chứa mã nguồn, cấu hình và kiểm thử. Từng môi trường chuẩn bị `.env`, CSV nguồn và tự tạo dữ liệu Iceberg/PostgreSQL khi chạy. Các số snapshot trong tài liệu là của run đối soát trên máy local.
- Các bước sau của nhóm bắt đầu từ Step 08, gồm đặc trưng, huấn luyện, streaming, dự báo và đối chiếu actual, dbt, Airflow, demo, benchmark và bàn giao cuối.
