from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import timedelta
from datetime import datetime

PROJECT_ID = "msba405-26w-paarthkatole"
REGION = "us-west1"
CLUSTER_NAME = "msba405-26w-team2"
BUCKET_NAME = "msba405-team2-raw-west1"

SNOWFLAKE_CONN_ID = "snowflake_fourth_down"

default_args = {
    "start_date": datetime(2026, 3, 1),
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def make_job(file_name: str) -> dict:
    return {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {"main_python_file_uri": f"gs://{BUCKET_NAME}/spark_job/{file_name}"},
    }

with DAG(
    dag_id="dataproc_to_snowflake_to_tableau",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=True,
    max_active_runs=1,
) as dag:

    pipeline_clean = DataprocSubmitJobOperator(
        task_id="pipeline_clean",
        job=make_job("pipeline_clean.py"),
        project_id=PROJECT_ID,
        region=REGION,
    )

    pipeline_join = DataprocSubmitJobOperator(
        task_id="pipeline_join",
        job=make_job("pipeline_join.py"),
        project_id=PROJECT_ID,
        region=REGION,
    )

    pipeline_features = DataprocSubmitJobOperator(
        task_id="pipeline_features",
        job=make_job("pipeline_features.py"),
        project_id=PROJECT_ID,
        region=REGION,
    )

    snowflake_copy_into_staging = SQLExecuteQueryOperator(
        task_id="snowflake_copy_into_staging",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="sql/10_copy_into_staging.sql",
        autocommit=True,
    )

    snowflake_build_dims_facts = SQLExecuteQueryOperator(
        task_id="snowflake_build_dims_facts",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="sql/20_build_dims_facts.sql",
        autocommit=True,
    )

    pipeline_clean >> pipeline_join >> pipeline_features >> snowflake_copy_into_staging >> snowflake_build_dims_facts