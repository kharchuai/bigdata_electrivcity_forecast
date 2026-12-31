# Step 12 — Báo cáo dự báo bằng dbt

Hai view PostgreSQL trong `dbt_reporting` đọc `forecast.predictions`, `forecast.actual_hourly` và `ops.forecast_status`. `forecast_errors` giữ từng phiên bản model và provenance snapshot. `forecast_metrics_daily` tổng hợp theo run và ngày phát dự báo trên đồng hồ nguồn London.

## Cách đọc báo cáo

- `forecast_errors` có một dòng cho mỗi prediction theo khóa `(run_id, customer_id, forecast_origin, target_start, model_version)`. Origin chỉ có status vẫn xuất hiện với phần prediction bằng `NULL`. Actual khớp qua run, hộ và giờ target, đồng thời phải có đúng hai mẫu.
- `forecast_metrics_daily` có khóa `(run_id, forecast_date)`. `forecast_date` lấy từ `forecast_origin`. Origin 23:00 ngày 31/12 vẫn thuộc báo cáo ngày 31/12 dù target nằm ở ngày 01/01.
- `expected_origins` đếm khóa origin có status. `prediction_coverage`, `actual_coverage` và `matched_coverage` chia số origin tương ứng cho `expected_origins`. Mỗi origin được đếm một lần. `prediction_origins_without_status` theo dõi riêng các origin có prediction và thiếu status. Tỷ lệ có mẫu số 0 trả về `NULL`.
- Những dòng có prediction và actual được tính `error_kw = predicted_kw - actual_kw`. MAE là trung bình trị tuyệt đối sai số, RMSE là căn bậc hai của trung bình bình phương sai số và bias là trung bình sai số có dấu. Báo cáo ngày tính một mẫu sai số cho mỗi cặp, kể cả khi cùng origin có nhiều phiên bản model. Cột `model_versions` cho biết số phiên bản tham gia báo cáo ngày.
- MAPE tính theo phần trăm trên các cặp có actual khác 0. Cặp có actual bằng 0 vẫn tham gia MAE, RMSE và bias. Hai cột `mape_sample_count` và `mape_zero_actual_excluded` cho biết kích thước mẫu và số cặp bị loại khỏi MAPE.
- `baseline_coverage` chia số prediction có baseline cho tổng prediction. Các chỉ số baseline dùng tập cặp baseline–actual riêng. Khi không có cặp, chỉ số tương ứng là `NULL`.

## Chạy trong PowerShell

Image dùng Python 3.12, dbt Core `1.11.17` và adapter Postgres `1.11.0`. Service `dbt` nhận `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER` và ánh xạ `PGPASSWORD` thành `DBT_ENV_SECRET_PGPASSWORD` để dbt che giá trị nhạy cảm trong log. Profile `local` đích `dbt_reporting`. Profile `fixture` đích `dbt_step12_fixture` trong database riêng `electricity_step12_fixture`.

```powershell
docker compose build dbt

# Fixture trên PostgreSQL 18.6 riêng, kiểm tra đáp án và chạy lại.
.\dbt\fixtures\run_step12.ps1

# Báo cáo trên database dự án.
docker compose run --rm --no-deps dbt deps --target local
docker compose run --rm --no-deps dbt debug --target local
docker compose run --rm --no-deps dbt build --target local
docker compose run --rm --no-deps dbt test --target local
```

`dbt build` tạo schema đích nếu cần, tạo hoặc cập nhật `forecast_errors` và `forecast_metrics_daily`, rồi chạy test. Materialization dùng `CREATE OR REPLACE VIEW` của PostgreSQL để giữ định danh view và các phụ thuộc khi chạy lại. Fixture khởi tạo schema nguồn trong container riêng, đối chiếu dòng và chỉ số bằng SQL rồi dừng đúng container do lượt fixture tạo. Các test kiểm tra khóa tự nhiên, quan hệ ghép, khoảng thời gian, giá trị hợp lệ, mẫu số coverage và các trường hợp thiếu dữ liệu.

## Kết quả nghiệm thu ngày 13/12/2026

Fixture kiểm tra đúng 9 dòng chi tiết và 3 dòng theo ngày. Vào ngày 31/12, run fixture chính có 5 origin, 4 prediction, 3 cặp khớp, MAE 2,333333 kW, RMSE 2,645751 kW và MAPE 58,333333%. Có một actual bằng 0 và hai baseline, trong đó một baseline có actual đối chiếu. Ngày 01/01 có hai phiên bản model cùng dự báo một origin. Báo cáo tính hai cặp sai số và một origin có prediction. Cả hai lượt build tạo 2 view và pass 31 test. Lượt `dbt test` riêng cũng pass 31 test. Hai lượt cho cùng checksum và định danh view.

| Đối chiếu với run Step 11 | Kết quả |
| --- | ---: |
| Origin có status `GENERATED` | 1.200 |
| Prediction, actual và cặp khớp | 1.200 mỗi loại |
| Prediction coverage, actual coverage và matched coverage | 100% mỗi loại |
| MAE | 0,191403545 kW |
| RMSE | 0,371542550 kW |
| Bias | −0,012779718 kW |
| MAPE | 49,974712% |
| Baseline coverage | 0/1.200 |
| MAE, RMSE, bias và MAPE baseline | `NULL` |

Lượt `local` đã chạy `dbt deps`, `dbt debug`, `dbt build`, `dbt test` và build lại. Cả hai lượt build pass 33 mục gồm 2 model và 31 test. `dbt test` riêng pass 31 test. Truy vấn PostgreSQL đối soát số liệu và xác nhận hai lượt cho cùng dữ liệu và định danh view. Dấu vân tay trước và sau trùng khớp cho ba bảng nguồn, `ops.runs`, `ops.job_runs`, model HDFS, checkpoint và offset Kafka. Bằng chứng có trong `artifacts/step12-20261213/verification.json`.
