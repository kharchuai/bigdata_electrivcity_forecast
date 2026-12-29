# Nạp CSV vào các bảng Bronze và Silver có sẵn

`prepare_history.py` chứa trực tiếp các hàm chỉ dùng cho history, để sửa quy tắc
nạp/xử lý tại một nơi. Những hàm streaming cũng sử dụng được giữ ở module dùng chung.

| Hàm trong prepare_history.py | Vai trò |
| --- | --- |
| `_HistoryArchive` | Giữ CSV gốc, checksum và manifest bất biến trên HDFS |
| `_coverage`, `_select_customers` | Kiểm tra độ phủ/chọn cohort khi chạy history của demo; batch cho phép thiếu dữ liệu bỏ qua bước này |
| `_bronze_events` | Tạo payload và provenance đúng schema Bronze |
| `load_history_data` | Điều phối nạp CSV, tiếp tục job và gọi hai bước Bronze/Silver |
| `load_history` | CSV → archive → Bronze; ghi metrics và snapshot của job |
| `_parse_reading`, `_normalize` | Kiểm tra riêng payload history và chuyển thành schema xử lý |
| `_history_job` | Xác nhận cấu hình, cohort và snapshot Bronze của job nạp |
| `_build_hourly` | Áp dụng phép tổng hợp dùng chung cho khoảng history |
| `process_history` | Bronze → readings/quarantine → hourly; ghi metrics và snapshot |

Các hàm tiếp tục import vì dùng chung:

- `load_config`, `ConfigError`: đọc/kiểm tra cấu hình toàn dự án.
- `safe_error`, `start_run`, `finish_run`, `track_job`: theo dõi các loại job, che thông tin nhạy cảm.
- `source_manifest`, `_scan_file`, `parse_london_clock`, `_json_bytes`: streaming replay cũng đọc CSV, kiểm tra nguồn và chuẩn hóa timestamp/JSON.
- `HistoryWindow`, `history_writer`: streaming cũng dùng khoảng thời gian và khóa chống ghi đồng thời.
- `_validated_reading`, `_reconcile_readings`, `_aggregate_hours`: kiểm tra số đo, xử lý trùng và tổng hợp giờ giống nhau cho history/streaming.
- `create_spark`, `postgres_connection`, `append_bronze`, `merge_*`, `read_iceberg`: kết nối và ghi/đọc bảng dùng chung, không chứa chính sách riêng của history.

`replay.load_history` và `processing.process_history` cũ chỉ còn là hàm chuyển tiếp
đến implementation trong script; không giữ hai bản logic. Các lệnh CLI và demo cũ
vẫn gọi được. Script được nạp khi gọi history, không nạp trong luồng streaming.
Khi dùng API cũ, `process_history` phân phối file Python cho Spark worker bằng
`addPyFile`, để worker tìm được hàm `_normalize` sau khi chuyển vị trí.

File không tạo bảng/database/role, không huấn luyện model và không gọi `run_demo.py`.
Cần giữ `src/` cùng `scripts/prepare_history.py`. Docker mount `src/` vào runner để
dùng đúng mã nguồn đang sửa mà không cần build lại image. Các môi trường khác gọi
CLI history cũng cần đóng gói script tại `<gốc dự án>/scripts/prepare_history.py`.
Hàm chuẩn bị model của demo cũ nằm trong `run_demo.py`.

## Bảng đích

Các bảng lấy từ `iceberg.tables` trong `local.yaml`:

| Khóa | Bảng hiện tại | Dữ liệu |
| --- | --- | --- |
| `bronze` | `bronze.raw_events` | Payload CSV và thông tin nguồn |
| `readings` | `silver.readings_30min` | Số đo hợp lệ, kWh/30 phút đổi sang kW bằng nhân 2 |
| `hourly` | `silver.consumption_hourly` | Trung bình giờ và trạng thái đầy đủ/thiếu số đo |
| `quarantine` | `ops.quarantine_events` | Dòng lỗi và các giá trị xung đột |

Dữ liệu đo được lưu bằng Iceberg trên HDFS. PostgreSQL dùng các bảng có sẵn
`ops.runs`, `ops.job_runs` để theo dõi lần nạp và kết quả job. Archive CSV gốc
trên HDFS được giữ vì hàm xử lý Silver kiểm tra nguồn gốc của từng dòng Bronze.
Không ghi bảng predictions/actual của forecast.

## Chạy

Mặc định dùng `configs/local.yaml`, service `runner` của `compose.yaml` và Docker:

```powershell
python scripts/prepare_history.py --run-id history-001
```

PostgreSQL, namenode và datanode phải chạy sẵn, các bảng phải tồn tại đúng schema.
Runner dùng `--no-deps`, không bật chuỗi init/Kafka của demo. Các file YAML/Compose
được giữ nguyên. Script không cần kết nối Kafka/Airflow.

`source.path` trong local.yaml hiện là `data/london/Small LCL Data`. Nếu chưa có
thư mục đó, chọn nguồn bằng `--source` hoặc cập nhật `source.path` trước khi nạp.
Ví dụ thử với dữ liệu demo có sẵn:

```powershell
python scripts/prepare_history.py --source data/demo --check-only
python scripts/prepare_history.py --source data/demo --run-id demo-import-001
```

Giới hạn thời gian:

```powershell
python scripts/prepare_history.py --run-id history-002 `
  --start "2012-01-01T00:00:00" --end "2013-01-01T00:00:00"
```

## Parser

| Tham số | Ý nghĩa |
| --- | --- |
| `--config` | Mặc định `<gốc dự án>/configs/local.yaml` |
| `--run-id` / `--run-prefix` | Tự tạo nếu bỏ trống; giữ cùng ID để tiếp tục khi lỗi |
| `--start`, `--end` | Biên giờ không có timezone; bỏ trống sẽ suy ra từ CSV |
| `--source` | Ghi đè thư mục CSV; đường dẫn tương đối tính từ cwd |
| `--bronze-only` | Chỉ archive và nạp Bronze, xử lý Silver sau |
| `--check-only` | Kiểm tra cấu hình, CSV và biên; không kết nối/ghi database |
| `--env-file` | File biến kết nối; mặc định `.env` tại gốc |
| `--project-root` | Gốc giải quyết đường dẫn CSV tương đối và `.env` |
| `--docker` / `--no-docker` | Docker mặc định; `--no-docker` chạy trực tiếp |
| `--compose-file` | Mặc định `<gốc dự án>/compose.yaml` |

Đường dẫn `source.path` tương đối trong `configs/*.yaml` tính từ gốc dự án.
`customer_ids: []` chọn tất cả khách hàng; không giới hạn theo `customer_count`
của demo. CSV vẫn phải dùng định dạng và tên file Low Carbon London.

Biên lọc là `start < DateTime <= end` vì DateTime đánh dấu kết thúc khoảng đo.
Bỏ một hoặc hai biên sẽ cần thêm một lượt quét timestamp với bộ nhớ cố định;
cung cấp cả hai để tránh lượt đọc đó. Không dùng ngày demo/training làm biên.
Dòng sai timestamp được quarantine, không được dùng để suy ra biên.
Các cấu hình khác vẫn được kiểm tra theo contract của local.yaml dùng chung.

## Chạy lại

Dùng cùng ID, cấu hình và bytes CSV để tiếp tục. Job thành công được dùng lại;
job dở dang được thử lại với MERGE. Thay đổi dữ liệu hoặc phạm vi cần ID mới.
Vì `run_id` nằm trong khóa, ID mới tạo một bộ dữ liệu riêng; không loại trùng
xuyên các run. Khi đọc bảng, lọc đúng `run_id`.

Ví dụ nạp Bronze trước rồi xử lý Silver:

```powershell
python scripts/prepare_history.py --run-id history-003 --bronze-only
python scripts/prepare_history.py --run-id history-003
```

CSV được đọc từng dòng, song song theo file. Với dữ liệu lớn, điều chỉnh tài
nguyên Docker và Spark trong cấu hình chung. Chưa benchmark toàn bộ tập dữ liệu.
