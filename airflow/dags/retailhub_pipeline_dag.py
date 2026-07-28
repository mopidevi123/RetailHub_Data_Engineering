from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/opt/airflow/retailhub"   

default_args = {
    "owner": "pravallika",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False
    
}

with DAG(
    dag_id="retailhub_pipeline",
    description="S3 -> Bronze (Databricks Serverless) -> Silver (CDC merge) -> Gold (dbt: SCD1/SCD2/OBT/tests)",
    default_args=default_args,
    schedule="0 3 * * *",           # daily at 03:00, after the source export lands in S3
    start_date=datetime(2026, 7, 28),
    catchup=False,
    tags=["retailhub", "medallion", "databricks", "serverless", "dbt"],
) as dag:

    
    bronze = DatabricksRunNowOperator(
        task_id="bronze_ingest",
        databricks_conn_id="databricks_default",
        job_id = 111879384931496,
    )

    silver = DatabricksRunNowOperator(
        task_id="silver_transform",
        databricks_conn_id="databricks_default",
        job_id = 494894705885120,
    )

    
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot --profiles-dir {DBT_PROJECT_DIR}",
    )

    
    dbt_build = BashOperator(
        task_id="dbt_build_gold",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt build --profiles-dir {DBT_PROJECT_DIR}",
    )

    bronze >> silver >> dbt_snapshot >> dbt_build
