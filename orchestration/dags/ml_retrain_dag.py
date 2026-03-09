"""
DAG de retraining ML hebdomadaire
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

default_args = {"owner": "data-team", "retries": 1, "retry_delay": timedelta(minutes=10)}

with DAG(
    dag_id="ml_weekly_retrain",
    description="Retraining hebdomadaire des modèles de prévision",
    schedule_interval="0 2 * * 0",   # Dimanche à 2h
    start_date=datetime(2024, 1, 1),
    default_args=default_args,
    catchup=False,
    tags=["ml", "retrain"],
) as dag:

    start = EmptyOperator(task_id="start")

    rebuild_features = BashOperator(
        task_id="rebuild_features",
        bash_command="python /opt/ml/features/build_features.py",
        env={"POSTGRES_URL": "postgresql://admin:admin@postgres:5432/supply_chain"},
    )

    retrain = BashOperator(
        task_id="retrain_models",
        bash_command="python /opt/ml/train/train_model.py",
        env={
            "POSTGRES_URL":        "postgresql://admin:admin@postgres:5432/supply_chain",
            "MLFLOW_TRACKING_URI": "http://mlflow:5000",
        },
    )

    end = EmptyOperator(task_id="end")

    start >> rebuild_features >> retrain >> end
