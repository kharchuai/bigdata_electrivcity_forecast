with details as (
    select * from {{ ref('forecast_errors') }}
), predictions as (
    select * from {{ source('forecast', 'predictions') }}
), actuals as (
    select * from {{ source('forecast', 'actual_hourly') }}
), statuses as (
    select * from {{ source('ops', 'forecast_status') }}
)
select 'detail_key' as violation, run_id, customer_id, forecast_origin
from details
group by run_id, customer_id, forecast_origin, target_start, model_version
having count(*) > 1
union all
select 'prediction_relationship', coalesce(p.run_id, d.run_id), coalesce(p.customer_id, d.customer_id),
    coalesce(p.forecast_origin, d.forecast_origin)
from predictions as p
full outer join (select * from details where model_version is not null) as d
    using (run_id, customer_id, forecast_origin, target_start, model_version)
where p.predicted_kw is distinct from d.predicted_kw or p.baseline_kw is distinct from d.baseline_kw
union all
select 'status_relationship', coalesce(s.run_id, d.run_id), coalesce(s.customer_id, d.customer_id),
    coalesce(s.forecast_origin, d.forecast_origin)
from statuses as s
full outer join details as d using (run_id, customer_id, forecast_origin)
where s.status is distinct from d.status or (d.predicted_kw is null and d.status is null)
union all
select 'actual_relationship', d.run_id, d.customer_id, d.forecast_origin
from details as d
left join actuals as a on d.run_id = a.run_id and d.customer_id = a.customer_id
    and d.target_start = a.hour_start and d.target_end = a.hour_end
where d.actual_kw is distinct from a.actual_kw or d.actual_source_snapshot_id is distinct from a.source_snapshot_id
union all
select 'detail_arithmetic', run_id, customer_id, forecast_origin
from details
where error_kw is distinct from predicted_kw - actual_kw
    or baseline_error_kw is distinct from baseline_kw - actual_kw
    or absolute_error_kw is distinct from abs(error_kw)
    or baseline_absolute_error_kw is distinct from abs(baseline_error_kw)
    or absolute_percentage_error_pct is distinct from 100 * abs(error_kw::numeric) / nullif(actual_kw::numeric, 0)
    or baseline_absolute_percentage_error_pct is distinct from
        100 * abs(baseline_error_kw::numeric) / nullif(actual_kw::numeric, 0)
