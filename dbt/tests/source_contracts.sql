with predictions as (
    select * from {{ source('forecast', 'predictions') }}
), actuals as (
    select * from {{ source('forecast', 'actual_hourly') }}
), statuses as (
    select * from {{ source('ops', 'forecast_status') }}
)
select 'prediction_key' as violation, run_id, customer_id, forecast_origin as source_time
from predictions
group by run_id, customer_id, forecast_origin, target_start, model_version
having count(*) > 1
union all
select 'actual_key', run_id, customer_id, hour_start
from actuals
group by run_id, customer_id, hour_start
having count(*) > 1
union all
select 'status_key', run_id, customer_id, forecast_origin
from statuses
group by run_id, customer_id, forecast_origin
having count(*) > 1
union all
select 'prediction_interval_or_value', run_id, customer_id, forecast_origin
from predictions
where forecast_origin <> date_trunc('hour', forecast_origin)
    or target_start <> forecast_origin + interval '1 hour'
    or target_end <> target_start + interval '1 hour'
    or not (predicted_kw >= 0 and predicted_kw < 'Infinity'::double precision)
    or (baseline_kw is not null and not (baseline_kw >= 0 and baseline_kw < 'Infinity'::double precision))
union all
select 'actual_interval_or_value', run_id, customer_id, hour_start
from actuals
where hour_start <> date_trunc('hour', hour_start)
    or hour_end <> hour_start + interval '1 hour'
    or sample_count <> 2
    or not (actual_kw >= 0 and actual_kw < 'Infinity'::double precision)
union all
select 'status_interval', run_id, customer_id, forecast_origin
from statuses
where forecast_origin <> date_trunc('hour', forecast_origin)
    or target_start <> forecast_origin + interval '1 hour'
    or target_end <> target_start + interval '1 hour'
