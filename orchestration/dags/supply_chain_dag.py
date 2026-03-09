"""
DAG Airflow principal — Pipeline Supply Chain complet
Orchestration: Bronze -> Silver -> Gold -> ML -> Alertes
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner":           "data-team",
    "retries":         2,
    "retry_delay":     timedelta(minutes=5),
    "email_on_failure":False,
}

with DAG(
    dag_id="supply_chain_pipeline",
    description="Pipeline complet: ingestion -> transformation -> ML -> alertes",
    schedule_interval="0 6 * * *",   # Tous les jours à 6h
    start_date=datetime(2024, 1, 1),
    default_args=default_args,
    catchup=False,
    tags=["supply-chain", "production"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ── COUCHE BRONZE ──────────────────────────────────────────
    dbt_bronze = BashOperator(
        task_id="dbt_bronze",
        bash_command="cd /opt/dbt && dbt run --select bronze --profiles-dir .",
    )

    test_bronze = BashOperator(
        task_id="test_bronze",
        bash_command="cd /opt/dbt && dbt test --select bronze --profiles-dir .",
    )

    # ── COUCHE SILVER ──────────────────────────────────────────
    dbt_silver = BashOperator(
        task_id="dbt_silver",
        bash_command="cd /opt/dbt && dbt run --select silver --profiles-dir .",
    )

    test_silver = BashOperator(
        task_id="test_silver",
        bash_command="cd /opt/dbt && dbt test --select silver --profiles-dir .",
    )

    # ── COUCHE GOLD ────────────────────────────────────────────
    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command="cd /opt/dbt && dbt run --select gold --profiles-dir .",
    )

    # ── FEATURE ENGINEERING ────────────────────────────────────
    build_features = BashOperator(
        task_id="build_features",
        bash_command="cd /opt/ml && python features/build_features.py",
        env={"POSTGRES_URL": "postgresql://admin:admin@postgres:5432/supply_chain"},
    )

    # ── ENTRAÎNEMENT ML ────────────────────────────────────────
    train_model = BashOperator(
        task_id="train_model",
        bash_command="cd /opt/ml && python train/train_model.py",
        env={
            "POSTGRES_URL":          "postgresql://admin:admin@postgres:5432/supply_chain",
            "MLFLOW_TRACKING_URI":   "http://mlflow:5000",
        },
    )

    # ── RAPPORT FINAL ──────────────────────────────────────────
    def generate_daily_report(**context):
        """Génère un résumé du pipeline dans les logs Airflow."""
        from sqlalchemy import create_engine, text
        engine = create_engine("postgresql://admin:admin@postgres:5432/supply_chain")
        with engine.connect() as conn:
            kpis = conn.execute(text("""
                SELECT total_orders, delayed_orders, otd_rate, low_stock_skus, rupture_skus
                FROM gold.mart_kpi_daily
                ORDER BY kpi_date DESC
                LIMIT 1
            """)).fetchone()

            alerts = conn.execute(text("""
                SELECT alert_level, COUNT(*) as cnt
                FROM gold.mart_stock_alerts
                GROUP BY alert_level
                ORDER BY cnt DESC
            """)).fetchall()

        if kpis:
            print(f"\n{'='*50}")
            print(f"RAPPORT JOURNALIER - {context['ds']}")
            print(f"{'='*50}")
            print(f"Total commandes  : {kpis[0]}")
            print(f"Commandes retard : {kpis[1]}")
            print(f"OTD Rate         : {kpis[2]}%")
            print(f"SKUs stock faible: {kpis[3]}")
            print(f"SKUs en rupture  : {kpis[4]}")
            print(f"\nAlertes stock:")
            for row in alerts:
                print(f"  {row[0]:10s}: {row[1]} SKUs")

    daily_report = PythonOperator(
        task_id="generate_daily_report",
        python_callable=generate_daily_report,
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)

    # ── DÉPENDANCES ────────────────────────────────────────────
    start >> dbt_bronze >> test_bronze >> dbt_silver >> test_silver >> dbt_gold
    dbt_gold >> build_features >> train_model >> daily_report >> end
