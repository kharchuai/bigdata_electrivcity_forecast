insert into ops.runs (run_id, run_type, config, status)
values ('step12-fixture-main', 'TEST', '{}', 'RUNNING'),
       ('step12-fixture-orphan', 'TEST', '{}', 'RUNNING');

insert into ops.forecast_status (
    run_id, customer_id, forecast_origin, target_start, target_end, status
)
select 'step12-fixture-main', customer_id, origin, origin + interval '1 hour', origin + interval '2 hours', status
from (values
    ('A', timestamp '2013-12-31 00:00', 'GENERATED'),
    ('B', timestamp '2013-12-31 01:00', 'GENERATED'),
    ('A', timestamp '2013-12-31 02:00', 'WAITING_FOR_DATA'),
    ('B', timestamp '2013-12-31 03:00', 'MISSING_FEATURES'),
    ('A', timestamp '2013-12-31 23:00', 'GENERATED'),
    ('A', timestamp '2014-01-01 03:00', 'GENERATED'),
    ('B', timestamp '2014-01-01 04:00', 'MISSING_FEATURES')
) as fixture(customer_id, origin, status);

insert into forecast.predictions (
    run_id, customer_id, forecast_origin, target_start, target_end, model_version,
    predicted_kw, baseline_kw, generated_at, source_snapshots
)
select 'step12-fixture-' || run_suffix, customer_id, origin, origin + interval '1 hour',
    origin + interval '2 hours', model_version, predicted_kw, baseline_kw, origin,
    '{"hourly_history_snapshot_id":"6644567837513832446"}'::jsonb
from (values
    ('main', 'A', timestamp '2013-12-31 00:00', 'v1', 5, 4),
    ('main', 'B', timestamp '2013-12-31 01:00', 'v1', 4, null),
    ('main', 'A', timestamp '2013-12-31 02:00', 'v1', 2, 6),
    ('main', 'A', timestamp '2013-12-31 23:00', 'v1', 1, null),
    ('main', 'A', timestamp '2014-01-01 03:00', 'v1', 4, null),
    ('main', 'A', timestamp '2014-01-01 03:00', 'v2', 8, null),
    ('orphan', 'A', timestamp '2013-12-31 02:00', 'v1', 8, null)
) as fixture(run_suffix, customer_id, origin, model_version, predicted_kw, baseline_kw);

insert into forecast.actual_hourly (
    run_id, customer_id, hour_start, hour_end, actual_kw, sample_count, source_table, source_snapshot_id
)
select 'step12-fixture-' || run_suffix, customer_id, target, target + interval '1 hour', actual_kw, 2,
    'lakehouse.silver.consumption_hourly', 2331023216305604460
from (values
    ('main', 'A', timestamp '2013-12-31 01:00', 3),
    ('main', 'B', timestamp '2013-12-31 02:00', 0),
    ('main', 'A', timestamp '2014-01-01 00:00', 2),
    ('main', 'A', timestamp '2014-01-01 04:00', 6),
    ('main', 'B', timestamp '2014-01-01 05:00', 5),
    ('orphan', 'A', timestamp '2013-12-31 03:00', 9)
) as fixture(run_suffix, customer_id, target, actual_kw);
