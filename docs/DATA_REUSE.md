# Dùng lại dữ liệu HDFS và chạy lại mô hình

Dữ liệu được nạp một lần vào Bronze/Silver Iceberg trên HDFS. Mỗi lượt mô hình mới đọc lại Silver, tính lại feature, chia train/validation/test, huấn luyện model mới và tạo dự báo mới. Dữ liệu, model và kết quả dự báo có vòng đời riêng.

## Chọn chế độ dữ liệu

`scripts/run_demo.py` và các entrypoint `run_demo_history.py`, `run_demo_stream.py`, `run_demo_forecast.py` hỗ trợ:

| Chế độ | Hành vi |
| --- | --- |
| `--data-mode auto` (mặc định) | Chọn bộ dữ liệu tương thích từ `state.json` trong `demo.artifacts_dir`. Chỉ ingest nếu chưa có bộ phù hợp. |
| `--data-mode reuse` | Bắt buộc dùng dữ liệu đã lưu. Không tìm được dữ liệu phù hợp thì báo lỗi, không tự chuyển sang đọc CSV. |
| `--data-mode reload` | Chủ động quét CSV, kiểm checksum, nạp/xử lý lịch sử và replay/actual Kafka cho bộ dữ liệu mới. |
| `--reuse-data-from <state.json>` | Chỉ định bộ dữ liệu cụ thể để tái sử dụng, kể cả khi state nằm ngoài thư mục artifact hiện tại. Không kết hợp với `reload`. |

Với `model.version: null`, một prefix mới luôn tạo lượt train mới và version model mới. Đổi tham số huấn luyện hoặc feature không dùng lại model cũ. Nếu cấu hình đã ghim `model.version`, chế độ `auto` giữ workflow ghim model cũ bằng nhánh `reload`; chế độ `reuse` yêu cầu bỏ ghim để chạy lại train.

## Chạy lại trên London thật đã nạp

Kích hoạt môi trường tại thư mục gốc repo. Dữ liệu 50 hộ đã nạp nằm trong Iceberg trên HDFS. Thư mục `artifacts/london-full/` chỉ giữ state/log tham chiếu tới bộ dữ liệu, trùng `demo.artifacts_dir` của `configs/london-full.yaml`:

```bash
source .venv_lin/bin/activate
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full --data-mode reuse --keep-services
```

Lệnh cũ bỏ `--data-mode` cũng tự dùng dữ liệu phù hợp nhờ mặc định `auto`. Dùng `reuse` nếu muốn bảo đảm lệnh không ingest dù cache thiếu hoặc không tương thích.

Để chỉ định đúng bộ dữ liệu đã hoàn tất trước đó:

```bash
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full \
  --reuse-data-from artifacts/london-full/london-real-20261231-222447-demo-2014-01-01-step14/state.json \
  --keep-services
```

Chỉ chọn một lệnh cho mỗi prefix mới. Sau khi bắt đầu, muốn tiếp tục lượt bị ngắt thì giữ nguyên prefix/YAML và dùng `--phase history`, `stream` hoặc `forecast`; không gọi lại `full` trên cùng prefix đã đăng ký.

## Những gì được dùng lại và tính lại

| Bước | Khi reuse |
| --- | --- |
| Đọc/quét CSV local, checksum và archive nguồn | Bỏ qua; không cần thư mục CSV còn trên host |
| Nạp Bronze và tổng hợp Silver lịch sử | Bỏ qua; giữ run dữ liệu và snapshot cũ |
| Kafka produce/ingest replay và actual | Bỏ qua; đọc snapshot Silver replay/actual đã hoàn tất |
| Đọc Silver trên HDFS | Thực hiện theo snapshot đã ghim |
| Feature engineering, chia tập, train và đánh giá test | Tính lại cho lượt mô hình mới |
| Model artifact | Version mới dưới namespace của prefix mới |
| Predict và đối chiếu actual | Tính lại và ghi dưới run dự báo mới |
| dbt | Chạy sau forecast; view báo cáo đọc được lượt mới |

Nhánh reuse chỉ cần PostgreSQL, NameNode và DataNode; không khởi tạo topic mới hoặc khởi động Kafka. Kết nối JDBC catalog và metadata job trong PostgreSQL vẫn cần được giữ cùng dữ liệu HDFS. Các snapshot có thể đọc dữ liệu đã lưu mà không cần CSV gốc được mount vào job.

## Chọn dữ liệu và giữ tính tái lập

Script so sánh dataset, cohort, cửa sổ lịch sử/replay/actual, HDFS root và cấu hình bảng Iceberg. Khi có nhiều state phù hợp, `auto` chọn state được cập nhật gần nhất; dùng `--reuse-data-from` để cố định nguồn rõ ràng.

Script kiểm tra các job nạp/xử lý đã thành công, snapshot int64, cohort hash và độ phủ trước khi train. State của lượt mới lưu `data_selection` gồm nguồn và các snapshot đã chọn. Khi resume, nguồn này được giữ nguyên, không tự chuyển sang state mới hơn. Model và kết quả train cũ không nằm trong tham chiếu dữ liệu. Nếu metadata nguồn mất hoặc không khớp, job báo lỗi thay vì âm thầm quét lại CSV.

Không xóa PostgreSQL catalog, các job nguồn hoặc expire snapshot đang được tham chiếu. Nếu snapshot/file HDFS đã bị xóa, cần khôi phục nguồn hoặc chủ động nạp lại. `state.json` là con trỏ provenance, không phải bản sao dữ liệu.

`auto` không quét CSV để phát hiện nội dung local thay đổi. Khi thay bộ CSV, sửa cohort/cửa sổ hoặc muốn làm mới dữ liệu, dùng prefix mới với `--data-mode reload`. Hiện chưa có cơ chế tự động nạp phần CSV tăng thêm.

## Nạp lần đầu hoặc nạp lại nguồn

Chuẩn bị CSV và khởi tạo stack theo [README](../README.md#chạy-lần-đầu-trên-máy-cá-nhân), rồi chạy:

```bash
RUN_PREFIX="london-real-$(date +%Y%m%d-%H%M%S)"
python scripts/run_demo.py \
  --config configs/london-full.yaml \
  --run-prefix "$RUN_PREFIX" \
  --phase full --data-mode reload --speed 0 --keep-services
```

`reload` giữ dữ liệu của các run cũ; đây không phải lệnh xóa volume. Archive HDFS có checksum khớp vẫn có thể được dùng chung. Chế độ này dành cho bước nhập/xử lý dữ liệu và kiểm thử Kafka, không cần dùng mỗi lần thay model.

Các ca `--phase recovery` có thể sửa stream/checkpoint nên chỉ chạy trên một lượt đã tạo bằng `reload`, cùng prefix của lượt đó. Không chạy recovery trên dữ liệu dùng chung qua `reuse`.

## Theo dõi

Console bắt đầu bằng `data_selected` với `mode`, `source_state` và `history_run_id`. Khi reuse, các sự kiện job của lượt mới gồm train và forecast; không có `start load-history`, `process-history`, `stream-replay` hoặc `stream-ingest`.

Theo dõi `training.log`, `forecast.log` và `state.json` dưới thư mục artifact của prefix mới. Sau event `demo_complete`, chạy `docker compose run --rm --no-deps dbt build --target local` và chọn đúng run mới trong Superset. Airflow vẫn chỉ thấy các lượt được trigger qua DAG; script host không tự tạo DAG run.

## Kiểm chứng trên stack local

Lượt `reuse-pinned-20270101-004056` đã đọc lại bộ demo hai hộ trên HDFS, tạo version model mới và ghi 48 dự báo khớp 48 actual. PostgreSQL chỉ có hai job mới `retrain_model` và `forecast_generate`; không có job load/process history hoặc Kafka mới. Ba snapshot nguồn history/replay/actual giữ nguyên. Adapter benchmark cũng xác minh được topic và run nguồn cũ cùng model mới.

Biên bản local: `artifacts/portable-demo/reuse-pinned-20270101-004056-demo-2013-12-31-step14/data-reuse-verification.json` (artifact runtime, không Git theo dõi). Dataset London 50 hộ đã được xác minh tương thích bằng metadata PostgreSQL; lượt kiểm chứng train/predict trên đây dùng bộ hai hộ. Bộ hồi quy hiện có 173 test: 140 đạt, 33 fixture tích hợp opt-in được bỏ qua.
