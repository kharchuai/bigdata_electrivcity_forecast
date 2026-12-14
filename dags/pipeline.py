"""Orchestrate the London training and hourly forecast CLI jobs."""

from datetime import datetime, timedelta, timezone
import os

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Variable
from airflow.sdk.exceptions import AirflowFailException

from electricity_forecast.airflow_jobs import build_job, execute_job, scheduled_forecast_conf


def _validate(command, **context):
    run = context["dag_run"]
    conf = run.conf
    try:
        if not conf and getattr(run.run_type, "value", run.run_type) == "scheduled":
            interval_end = context["data_interval_end"]
            if command == "retrain-model":
                conf = {"run_id": Variable.get("LOW_CARBON_LONDON_RUN_ID"),
                        "hourly_snapshot_id": Variable.get("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID"),
                        "cutoff": interval_end.date().isoformat() + "T00:00:00"}
            else:
                schedule = Variable.get("LOW_CARBON_LONDON_FORECAST_SCHEDULE", deserialize_json=True, default={})
                conf = scheduled_forecast_conf(schedule, interval_end)
        directory = os.environ.get("ELECTRICITY_AIRFLOW_CONFIG_DIR", "/opt/electricity/configs")
        return build_job(command, conf, directory)
    except (KeyError, AttributeError, TypeError, OSError, ValueError) as exc:
        raise AirflowFailException(f"Invalid London job inputs: {exc}") from exc


def _add_tasks(command, execute_task_id, timeout, retries):
    inputs = PythonOperator(task_id="validate_inputs", python_callable=_validate,
                            op_kwargs={"command": command}, retries=0,
                            execution_timeout=timedelta(minutes=2))
    readiness = PythonOperator(task_id="check_inputs", python_callable=execute_job,
                               op_kwargs={"job": inputs.output, "check_only": True}, retries=1,
                               retry_delay=timedelta(minutes=2), execution_timeout=timeout)
    work = PythonOperator(task_id=execute_task_id, python_callable=execute_job,
                          op_kwargs={"job": inputs.output}, retries=retries,
                          retry_delay=timedelta(minutes=2), execution_timeout=timeout)
    inputs >> readiness >> work


with DAG(
    dag_id="electricity_training",
    description="Replay historical London model retraining every three months",
    schedule="0 0 2 2,5,8,11 *",
    start_date=datetime(2012, 11, 3, tzinfo=timezone.utc),
    end_date=datetime(2014, 2, 28, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["london", "training", "historical-replay"],
) as training_dag:
    _add_tasks("retrain-model", "retrain_model", timedelta(minutes=90), retries=0)


with DAG(
    dag_id="electricity_hourly_forecast",
    description="Generate one forecast origin from pinned London inputs",
    schedule="0 * * * *",
    start_date=datetime(2013, 12, 31, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["london", "forecast"],
) as forecast_dag:
    _add_tasks("forecast-generate", "generate_forecast", timedelta(minutes=15), retries=1)
