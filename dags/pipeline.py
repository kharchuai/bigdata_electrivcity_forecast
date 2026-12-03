"""Historical quarterly retraining schedule for the London demo data."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.python import PythonOperator


def _retrain_at_interval_end(**context):
    from electricity_forecast.cli import main

    run_id = Variable.get("LOW_CARBON_LONDON_RUN_ID")
    snapshot_text = Variable.get("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID")
    try:
        snapshot_id = int(snapshot_text)
    except ValueError as exc:
        raise AirflowException("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID must be a positive integer") from exc
    if snapshot_id <= 0:
        raise AirflowException("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID must be a positive integer")

    # The data uses a timezone-naive London source clock; the schedule date is its logical cutoff.
    cutoff = context["data_interval_end"].date().isoformat() + "T00:00:00"
    result = main([
        "retrain-model", "--run-id", run_id,
        "--hourly-snapshot-id", str(snapshot_id), "--cutoff", cutoff,
    ])
    if result != 0:
        raise AirflowException(f"Model retraining failed for cutoff {cutoff}")


with DAG(
    dag_id="electricity_training",
    description="Replay historical London model retraining every three months",
    schedule="0 0 2 2,5,8,11 *",
    start_date=datetime(2012, 11, 3, tzinfo=timezone.utc),
    end_date=datetime(2014, 2, 28, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 1},
    tags=["london", "training", "historical-replay"],
) as dag:
    PythonOperator(
        task_id="retrain_model",
        python_callable=_retrain_at_interval_end,
    )
