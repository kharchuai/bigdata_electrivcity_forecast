with opportunities as (
    select
        coalesce(p.run_id, s.run_id) as run_id,
        coalesce(p.customer_id, s.customer_id) as customer_id,
        coalesce(p.forecast_origin, s.forecast_origin) as forecast_origin,
        coalesce(p.target_start, s.target_start) as target_start,
        coalesce(p.target_end, s.target_end) as target_end,
        p.model_version,
        p.predicted_kw,
        p.baseline_kw,
        p.generated_at,
        p.source_snapshots as prediction_source_snapshots,
        s.status,
        s.reason as status_reason,
        s.missing_intervals
    from {{ source('forecast', 'predictions') }} as p
    full outer join {{ source('ops', 'forecast_status') }} as s
        on p.run_id = s.run_id
        and p.customer_id = s.customer_id
        and p.forecast_origin = s.forecast_origin
), paired as (
    select
        o.*,
        a.actual_kw,
        a.sample_count as actual_sample_count,
        a.source_table as actual_source_table,
        a.source_snapshot_id as actual_source_snapshot_id,
        o.predicted_kw - a.actual_kw as error_kw,
        o.baseline_kw - a.actual_kw as baseline_error_kw
    from opportunities as o
    left join {{ source('forecast', 'actual_hourly') }} as a
        on o.run_id = a.run_id
        and o.customer_id = a.customer_id
        and o.target_start = a.hour_start
        and o.target_end = a.hour_end
        and a.sample_count = 2
        and a.actual_kw >= 0
        and a.actual_kw < 'Infinity'::double precision
)
select
    paired.*,
    abs(error_kw) as absolute_error_kw,
    100 * abs(error_kw::numeric) / nullif(actual_kw::numeric, 0) as absolute_percentage_error_pct,
    abs(baseline_error_kw) as baseline_absolute_error_kw,
    100 * abs(baseline_error_kw::numeric) / nullif(actual_kw::numeric, 0) as baseline_absolute_percentage_error_pct
from paired
