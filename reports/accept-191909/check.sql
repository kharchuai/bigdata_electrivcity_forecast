with pairs as (
 select p.customer_id,p.forecast_origin,p.target_start,p.target_end,p.predicted_kw,a.actual_kw,
        abs(p.predicted_kw-a.actual_kw) as ae,
        s.status, e.actual_kw as dbt_actual
 from forecast.predictions p
 left join forecast.actual_hourly a
   on p.run_id=a.run_id and p.customer_id=a.customer_id
   and a.hour_start=p.forecast_origin+interval '1 hour'
   and a.hour_end=p.forecast_origin+interval '2 hours' and a.sample_count=2
 left join ops.forecast_status s on s.run_id=p.run_id and s.customer_id=p.customer_id and s.forecast_origin=p.forecast_origin
 left join dbt_reporting.forecast_errors e on e.run_id=p.run_id and e.customer_id=p.customer_id
   and e.forecast_origin=p.forecast_origin and e.model_version=p.model_version
 where p.run_id=:'run_id'
), measured as (
 select count(*) predictions, count(distinct customer_id) customers, count(distinct forecast_origin) origins,
 count(*) filter(where status='GENERATED') generated,count(actual_kw) as matched,
 count(*) filter(where target_start<>forecast_origin+interval '1 hour' or target_end<>forecast_origin+interval '2 hours'
 or dbt_actual is distinct from actual_kw) as wrong_target,
 count(*) filter(where target_start::date<>forecast_origin::date and actual_kw is not null) as midnight_pairs,
 avg(ae) mae_kw,sqrt(avg(ae*ae)) rmse_kw from pairs
)
select row_to_json(report) from (
 select m.*,d.run_id,d.matched_prediction_rows as dbt_pairs,d.mae_kw as dbt_mae_kw,d.rmse_kw as dbt_rmse_kw,
 m.predictions=48 and m.customers=2 and m.origins=24 and m.generated=48 and m.matched=48 and m.wrong_target=0
 and m.midnight_pairs=2 and d.matched_prediction_rows=48 and abs(m.mae_kw-d.mae_kw)<1e-9
 and abs(m.rmse_kw-d.rmse_kw)<1e-9 as passed
 from measured m cross join dbt_reporting.forecast_metrics_daily d where d.run_id=:'run_id'
) report;
