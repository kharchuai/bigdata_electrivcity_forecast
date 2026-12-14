with daily as (
    select * from {{ ref('forecast_metrics_daily') }}
)
select 'duplicate_daily_key' as violation, run_id, forecast_date
from daily
group by run_id, forecast_date
having count(*) > 1
union all
select 'daily_counts_or_coverage', run_id, forecast_date
from daily
where expected_origins <> waiting_for_data_origins + missing_features_origins + ready_origins
        + generated_origins + late_origins + failed_origins
    or observed_origins <> expected_origins + prediction_origins_without_status
    or prediction_origins > expected_origins or actual_origins > expected_origins
    or matched_origins > least(prediction_origins, actual_origins, matched_prediction_rows)
    or matched_prediction_rows > prediction_rows or baseline_prediction_rows > prediction_rows
    or matched_baseline_rows > least(baseline_prediction_rows, matched_prediction_rows)
    or mape_sample_count + mape_zero_actual_excluded <> matched_prediction_rows
    or baseline_mape_sample_count + baseline_mape_zero_actual_excluded <> matched_baseline_rows
    or prediction_coverage is distinct from prediction_origins::numeric / nullif(expected_origins, 0)
    or actual_coverage is distinct from actual_origins::numeric / nullif(expected_origins, 0)
    or matched_coverage is distinct from matched_origins::numeric / nullif(expected_origins, 0)
    or baseline_coverage is distinct from baseline_prediction_rows::numeric / nullif(prediction_rows, 0)
    or (mae_kw is null) <> (matched_prediction_rows = 0)
    or (rmse_kw is null) <> (matched_prediction_rows = 0)
    or (bias_kw is null) <> (matched_prediction_rows = 0)
    or (mape_pct is null) <> (mape_sample_count = 0)
    or (baseline_mae_kw is null) <> (matched_baseline_rows = 0)
    or (baseline_rmse_kw is null) <> (matched_baseline_rows = 0)
    or (baseline_bias_kw is null) <> (matched_baseline_rows = 0)
    or (baseline_mape_pct is null) <> (baseline_mape_sample_count = 0)
