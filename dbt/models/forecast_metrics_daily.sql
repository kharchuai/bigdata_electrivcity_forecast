with details as (
    select *, forecast_origin::date as forecast_date
    from {{ ref('forecast_errors') }}
), origins as (
    select
        run_id,
        forecast_date,
        customer_id,
        forecast_origin,
        max(status) as status,
        bool_or(predicted_kw is not null) as has_prediction,
        bool_or(actual_kw is not null) as has_actual,
        bool_or(error_kw is not null) as has_match
    from details
    group by run_id, forecast_date, customer_id, forecast_origin
), coverage as (
    select
        run_id,
        forecast_date,
        count(*) as observed_origins,
        count(status) as expected_origins,
        count(*) filter (where status is null and has_prediction) as prediction_origins_without_status,
        count(*) filter (where status is not null and has_prediction) as prediction_origins,
        count(*) filter (where status is not null and has_actual) as actual_origins,
        count(*) filter (where status is not null and has_match) as matched_origins,
        count(*) filter (where status = 'WAITING_FOR_DATA') as waiting_for_data_origins,
        count(*) filter (where status = 'MISSING_FEATURES') as missing_features_origins,
        count(*) filter (where status = 'READY') as ready_origins,
        count(*) filter (where status = 'GENERATED') as generated_origins,
        count(*) filter (where status = 'LATE') as late_origins,
        count(*) filter (where status = 'FAILED') as failed_origins
    from origins
    group by run_id, forecast_date
), errors as (
    select
        run_id,
        forecast_date,
        count(distinct model_version) as model_versions,
        count(predicted_kw) as prediction_rows,
        count(error_kw) as matched_prediction_rows,
        avg(absolute_error_kw::numeric) as mae_kw,
        sqrt(avg(power(error_kw::numeric, 2))) as rmse_kw,
        avg(error_kw::numeric) as bias_kw,
        avg(absolute_percentage_error_pct) as mape_pct,
        count(absolute_percentage_error_pct) as mape_sample_count,
        count(*) filter (where error_kw is not null and actual_kw = 0) as mape_zero_actual_excluded,
        count(baseline_kw) as baseline_prediction_rows,
        count(baseline_error_kw) as matched_baseline_rows,
        avg(baseline_absolute_error_kw::numeric) as baseline_mae_kw,
        sqrt(avg(power(baseline_error_kw::numeric, 2))) as baseline_rmse_kw,
        avg(baseline_error_kw::numeric) as baseline_bias_kw,
        avg(baseline_absolute_percentage_error_pct) as baseline_mape_pct,
        count(baseline_absolute_percentage_error_pct) as baseline_mape_sample_count,
        count(*) filter (where baseline_error_kw is not null and actual_kw = 0) as baseline_mape_zero_actual_excluded
    from details
    group by run_id, forecast_date
)
select
    c.*,
    c.prediction_origins::numeric / nullif(c.expected_origins, 0) as prediction_coverage,
    c.actual_origins::numeric / nullif(c.expected_origins, 0) as actual_coverage,
    c.matched_origins::numeric / nullif(c.expected_origins, 0) as matched_coverage,
    e.model_versions,
    e.prediction_rows,
    e.matched_prediction_rows,
    e.mae_kw,
    e.rmse_kw,
    e.bias_kw,
    e.mape_pct,
    e.mape_sample_count,
    e.mape_zero_actual_excluded,
    e.baseline_prediction_rows,
    e.matched_baseline_rows,
    e.baseline_prediction_rows::numeric / nullif(e.prediction_rows, 0) as baseline_coverage,
    e.baseline_mae_kw,
    e.baseline_rmse_kw,
    e.baseline_bias_kw,
    e.baseline_mape_pct,
    e.baseline_mape_sample_count,
    e.baseline_mape_zero_actual_excluded
from coverage as c
join errors as e using (run_id, forecast_date)
