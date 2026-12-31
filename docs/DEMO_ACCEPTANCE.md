# Phần 4 — Airflow, dbt và nghiệm thu xuyên suốt

**Kết quả chạy mẫu ngày 19/12/2026** — Hai hộ có 48 dự báo. Khi thiếu số đo lúc 00:00 hôm sau, chỉ 46 dự báo ghép được. Bổ sung hai số đo đưa số cặp lên 48, sai lệch giờ mục tiêu bằng 0 và MAE bằng 1,5 kW.

Lượt này dùng Python 3.12 và PostgreSQL 18 cục bộ. Máy thiếu Docker và dbt CLI. Bộ mẫu dùng dự báo theo cùng giờ ngày trước, gọi hàm kiểm tra đầu vào Airflow và chạy trực tiếp SQL của dbt. Các kết quả Spark, Kafka, XGBoost, dbt CLI và Airflow trong bảng của nhóm bên dưới đến từ hồ sơ đã lưu.

## Tái chạy mẫu từ thư mục gốc

Cần Python 3.10–3.12, PyYAML và các lệnh PostgreSQL `initdb`, `pg_ctl`, `psql` trong PATH. Chạy bằng tài khoản thường. Bước cuối tạo cụm riêng trên localhost, tự dừng và xóa thư mục tạm.

```powershell
python -m pip install PyYAML==6.0.3 python-dotenv==1.2.2
python scripts/run_demo.py --sample
Get-Content artifacts/demo-sample/postgres.log
```

Trên máy nghiệm thu, Python hệ thống thiếu pip và trình thông dịch của môi trường ảo cũ không chạy được. Có thể dùng lại thư viện đã cài bằng lệnh PowerShell `$env:PYTHONPATH = ".venv\Lib\site-packages;src;tests"` rồi chạy `python scripts/run_demo.py --sample`. Giữ biến này khi chạy kiểm thử hồi quy bên dưới.

Để trình bày từng phần, chọn một lệnh dưới đây. Mỗi lệnh tự sinh lại dữ liệu từ đầu đến hết phần được chọn. Khi kiểm tra sai, chương trình trả mã khác 0. Mỗi lần chạy ghi lại các tệp tương ứng trong `artifacts/demo-sample/`.

| Lệnh | Đầu vào và phép kiểm tra | Kết quả đã chạy |
|---|---|---|
| `python scripts/run_demo_history.py --sample` | Hai dãy 24 giờ, kiểm tra cutoff và snapshot của lệnh train | Đạt · 48 giờ-hộ, `history.json` |
| `python scripts/run_demo_stream.py --sample` | Hai mẫu 30 phút mỗi giờ, gồm cả giờ phát đầu tiên và 00:00 hôm sau | Đạt · 100 bản ghi thành 50 giờ-hộ, `stream.json` |
| `python scripts/run_demo_forecast.py --sample` | Gọi `target_window` cho 24 mốc mỗi hộ | Đạt · 48 dự báo, `forecast.json` |
| `python scripts/run_demo_recovery.py --sample` | Nạp thiếu rồi bổ sung actual, so SQL báo cáo với bảng nguồn | Đạt · 46 → 48 cặp, `recovery.json` và `postgres.log` |

### Vì sao có 50 giờ-hộ nhưng chỉ 48 cặp?

Mỗi hộ có thêm một số đo tại 00:00 ngày 31/12 để phát hiện ghép nhầm giờ phát. Dự báo phát lúc 23:00 ngày 31/12 nhắm đến khoảng 00:00–01:00 ngày 01/01. Với hộ B, số đo lúc 23:00 là 27 kW. Giá trị cần ghép là 4 kW lúc 00:00, dự báo là 2 kW, nên sai số tuyệt đối là 2 kW.

[forecast_errors.sql](../dbt/models/forecast_errors.sql) ghép theo `run_id`, `customer_id`, `target_start = hour_start` và `target_end = hour_end`. Actual phải có hai mẫu, hữu hạn và không âm. LEFT JOIN giữ dự báo thiếu actual. [forecast_metrics_daily.sql](../dbt/models/forecast_metrics_daily.sql) nhóm theo ngày phát, đếm `error_kw` khác NULL và lấy trung bình trị tuyệt đối. Khi có nhiều phiên bản mô hình, dùng `matched_prediction_rows` để đếm cặp, vì một mốc có thể có nhiều dự báo.

Hộ A lệch 1 kW mỗi giờ, hộ B lệch 2 kW. Khi đủ dữ liệu, MAE = (24 × 1 + 24 × 2) / 48 = **1,5 kW**. Khi thiếu giờ cuối, mỗi hộ mất một cặp nên MAE vẫn bằng 1,5. Vì vậy phải kiểm tra cả số cặp.

```text
fixture_verified|9
CHECK|[48, 46, 1.5000000000000000, 2]
CHECK|[48, 48, 1.5000000000000000, 0]
{"matched" : 48, "mae_kw" : 1.5}
```

Bốn cột CHECK lần lượt là số dự báo, số cặp, MAE và số actual thiếu hoặc sai. Dòng cuối là truy vấn độc lập trên bảng nguồn. Bộ mẫu thay các tham chiếu `source` và `ref` bằng bảng và view PostgreSQL, kiểm tra thêm 9 dòng của bộ dữ liệu Step 12 và cả 3 tệp SQL trong `dbt/tests/`. Các kiểm thử YAML và macro tạo view cần dbt CLI.

## Airflow và kiểm thử hồi quy

[Hai DAG](../dags/pipeline.py) chạy theo thứ tự `validate_inputs → check_inputs → retrain_model/generate_forecast`. Lịch train là 00:00 UTC ngày 2 các tháng 2, 5, 8, 11 trong giai đoạn lịch sử. Lịch dự báo chạy đầu mỗi giờ, không tự chạy bù. [airflow_jobs.py](../src/electricity_forecast/airflow_jobs.py) ánh xạ lịch UTC sang giờ nguồn đã khai báo, kiểm tra phiên bản mô hình và snapshot, rồi kiểm tra lại mã băm cấu hình trước khi gọi CLI. Giữ cả hai DAG ở trạng thái paused khi demo.

```powershell
$env:PYTHONPATH = "src;tests;$env:PYTHONPATH"
python -m unittest test_airflow_dag test_benchmark test_recovery
```

Đã đạt 18/18 kiểm thử gồm 5 Airflow, 7 benchmark và 6 phục hồi/đối soát. Đây là kiểm thử mã điều phối, chưa chạy scheduler liên tục.

## Bảng nghiệm thu end-to-end của nhóm

Nguồn [hồ sơ London, bước 08–16](../evidence/accepted-results.json) và [lần chạy Docker từ volume trống](../evidence/portable-verification.json). Mỗi hàng có phạm vi riêng. Không so sánh MAE giữa các bộ dữ liệu để xếp hạng mô hình.

| Phần | Kết quả đã lưu | Nguồn |
|---|---|---|
| Lịch sử và huấn luyện | 50 hộ, 440.400 dòng giờ, MAE tập test 0,205881 kW | London 08–09 |
| Streaming | 2.400 bản ghi, 1.200 giờ hoàn chỉnh, 0 bản ghi cách ly | London 10 |
| Dự báo | 1.200/1.200 cặp, 0 sai mục tiêu, MAE 0,191404 kW | London 11 |
| dbt | Build 33 đạt, test 31 đạt, chạy lại cho cùng báo cáo | London 12 |
| Airflow | 50 GENERATED, 0 sai cửa sổ, MAE 0,146294 kW | London 13 |
| Demo London | 48/48 cặp, MAE 0,162460 kW. Bốn ca trùng, thiếu, khởi động lại và thử lại đều đạt | London 14 |
| Benchmark | 27/27 lượt đo, 12.000 tin được xác nhận. Chưa xác minh dừng và bắt kịp luồng | London 15 |
| Tổng kiểm | 119 đạt, 33 bỏ qua, 0 lỗi trong 152 kiểm thử | London 16 |
| Demo Docker dữ liệu tổng hợp | 1.060 dòng đầu vào, 48/48 cặp, MAE 0,020257 kW, dbt khớp 48 mốc | Portable |
| Benchmark nhỏ | 2 cấu hình, 4 bản ghi, 2.000 tin được xác nhận, trạng thái được bảo toàn | Portable |

## Tái chạy pipeline Docker và thu log

Hoàn thành [các bước cài đặt và khởi tạo](../README.md#chạy-lần-đầu-trên-máy-cá-nhân), kích hoạt môi trường Python của dự án và dùng cùng một prefix trong bốn lệnh. Chọn prefix mới cho lượt mới. Quy trình có recovery bên dưới dùng `--data-mode reload` để tạo dữ liệu thử riêng; lượt chỉ chạy lại mô hình trên HDFS có thể dùng [reuse](DATA_REUSE.md).

```powershell
$prefix = "team-" + (Get-Date -Format yyyyMMddHHmmss)
$opts = @("--config","configs/demo-portable.yaml","--run-prefix",$prefix,"--speed","0","--keep-services","--data-mode","reload")
foreach ($phase in "history","stream","forecast","recovery") {
    python "scripts/run_demo_$phase.py" @opts
    if ($LASTEXITCODE -ne 0) { throw "Demo failed at $phase" }
}
$dir = "artifacts/portable-demo/$prefix-demo-2013-12-31-step14"
docker compose run --rm --no-deps dbt build | Tee-Object "$dir/dbt-build.log"
docker compose run --rm --no-deps dbt test | Tee-Object "$dir/dbt-test.log"
docker compose exec -T postgres psql -U electricity -d electricity -c "select forecast_date, prediction_rows, matched_prediction_rows, mae_kw from dbt_reporting.forecast_metrics_daily where run_id='$prefix-demo-2013-12-31-step14-forecast';"
(Get-Content "$dir/state.json" -Raw | ConvertFrom-Json).target_check
```

Lệnh cũ `python scripts/run_demo.py @opts` chạy ba phần đầu. Phục hồi chạy riêng sau khi dự báo thành công. Đối chiếu 48 cặp và MAE của đúng run với `forecast.log` và `state.json → target_check`. Xem các tệp `recovery-*.log` ở thư mục cha. Khi chạy benchmark, truyền `--demo-state "$dir/state.json"` cho [run_benchmark.py](../scripts/run_benchmark.py) để lấy đúng snapshot. Thu `verification.json` trong thư mục kết quả benchmark, ghi riêng lượt khởi động và lượt đo.

## Kịch bản trình bày trong 3 phút

1. **0:00–0:40** — Mở DAG, chỉ ra ba task và giải thích vì sao cần cố định snapshot trước khi chạy lại.
2. **0:40–1:20** — Chạy `python scripts/run_demo.py --sample`. Mở dòng cuối của `forecast.json` để chỉ ra dự báo qua nửa đêm.
3. **1:20–2:20** — Mở `postgres.log`, so 46 với 48 cặp. Tính tay MAE và giải thích vì sao MAE giữ nguyên khi mất hai số đo.
4. **2:20–3:00** — Đối chiếu bảng nghiệm thu của nhóm. Nêu riêng kết quả London, demo tổng hợp và giới hạn chưa kiểm chứng về lịch chạy liên tục và tải sản xuất.
