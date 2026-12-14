begin read only;

do $$
begin
    if exists (
        with expected as (
            select * from (values
                ('main', 'A', '2013-12-31 00:00:00', 'v1', 'GENERATED', 5, 4, 3, 2, 1, 66.666666667, 33.333333333),
                ('main', 'B', '2013-12-31 01:00:00', 'v1', 'GENERATED', 4, null, 0, 4, null, null, null),
                ('main', 'A', '2013-12-31 02:00:00', 'v1', 'WAITING_FOR_DATA', 2, 6, null, null, null, null, null),
                ('main', 'B', '2013-12-31 03:00:00', null, 'MISSING_FEATURES', null, null, null, null, null, null, null),
                ('main', 'A', '2013-12-31 23:00:00', 'v1', 'GENERATED', 1, null, 2, -1, null, 50, null),
                ('main', 'A', '2014-01-01 03:00:00', 'v1', 'GENERATED', 4, null, 6, -2, null, 33.333333333, null),
                ('main', 'A', '2014-01-01 03:00:00', 'v2', 'GENERATED', 8, null, 6, 2, null, 33.333333333, null),
                ('main', 'B', '2014-01-01 04:00:00', null, 'MISSING_FEATURES', null, null, 5, null, null, null, null),
                ('orphan', 'A', '2013-12-31 02:00:00', 'v1', null, 8, null, 9, -1, null, 11.111111111, null)
            ) as details(run_suffix, customer_id, origin, model, status, predicted, baseline, actual, error,
                         baseline_error, ape, baseline_ape)
        ), measured as (
            select replace(run_id, 'step12-fixture-', ''), customer_id, forecast_origin::text,
                model_version, status, predicted_kw, baseline_kw, actual_kw, error_kw, baseline_error_kw,
                round(absolute_percentage_error_pct, 9), round(baseline_absolute_percentage_error_pct, 9)
            from dbt_step12_fixture.forecast_errors
        )
        (select * from expected except all select * from measured)
        union all
        (select * from measured except all select * from expected)
    ) then raise exception 'Step 12 fixture detail does not match the nine expected rows';
    end if;

    if exists (
        with expected as (
            select * from (values
                ('main', '2013-12-31', 5, 5, 0, 4, 3, 3, 3, 1, 1, 1, 4, 3, 2, 1,
                 0.8, 0.6, 0.6, 2.333333333, 2.645751311, 1.666666667, 58.333333333, 0.5, 1, 1, 1, 33.333333333),
                ('main', '2014-01-01', 2, 2, 0, 1, 2, 1, 1, 1, 0, 2, 2, 2, 2, 0,
                 0.5, 1, 0.5, 2, 2, 0, 33.333333333, 0, null, null, null, null),
                ('orphan', '2013-12-31', 1, 0, 1, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 0,
                 null, null, null, 1, 1, -1, 11.111111111, 0, null, null, null, null)
            ) as metrics(run_suffix, day, observed, expected, without_status, predicted, actual, matched, generated,
                         missing, waiting, models, predictions, pairs, mape_samples, mape_zero_excluded,
                         prediction_coverage, actual_coverage, matched_coverage, mae, rmse, bias, mape,
                         baseline_coverage, baseline_mae, baseline_rmse, baseline_bias, baseline_mape)
        ), measured as (
            select replace(run_id, 'step12-fixture-', ''), forecast_date::text, observed_origins, expected_origins,
                prediction_origins_without_status, prediction_origins, actual_origins, matched_origins,
                generated_origins, missing_features_origins, waiting_for_data_origins, model_versions,
                prediction_rows, matched_prediction_rows, mape_sample_count, mape_zero_actual_excluded,
                prediction_coverage, actual_coverage, matched_coverage,
                round(mae_kw, 9), round(rmse_kw, 9), round(bias_kw, 9), round(mape_pct, 9),
                baseline_coverage, round(baseline_mae_kw, 9), round(baseline_rmse_kw, 9),
                round(baseline_bias_kw, 9), round(baseline_mape_pct, 9)
            from dbt_step12_fixture.forecast_metrics_daily
        )
        (select * from expected except all select * from measured)
        union all
        (select * from measured except all select * from expected)
    ) then raise exception 'Step 12 fixture daily metrics do not match the hand-calculated values';
    end if;
end $$;

select 'fixture_verified' as result, count(*) as details
from dbt_step12_fixture.forecast_errors;

select run_id, forecast_date, expected_origins, prediction_rows, matched_prediction_rows,
    prediction_coverage, actual_coverage, matched_coverage, mae_kw, rmse_kw, bias_kw, mape_pct, baseline_coverage
from dbt_step12_fixture.forecast_metrics_daily order by run_id, forecast_date;

select relation, to_regclass('dbt_step12_fixture.' || relation)::oid as view_oid, checksum from (
    select 'forecast_errors' as relation, md5(string_agg(to_jsonb(t)::text, '' order by to_jsonb(t)::text)) as checksum
    from dbt_step12_fixture.forecast_errors as t
    union all
    select 'forecast_metrics_daily', md5(string_agg(to_jsonb(t)::text, '' order by to_jsonb(t)::text))
    from dbt_step12_fixture.forecast_metrics_daily as t
) as fingerprints order by relation;

rollback;
