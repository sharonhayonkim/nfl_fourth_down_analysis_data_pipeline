from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.dates import days_ago
from datetime import timedelta, datetime
from google.cloud import storage
import logging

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
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BUCKET_NAME}/spark_job/{file_name}"
        },
    }

def rollback_snowflake_drop():
  
    
    import os
    import snowflake.connector

    # Replace these with your actual target tables
    tables = [
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME_WEATHER",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_PLAYER",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_SEASON",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_SITUATION",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_TEAM",
    "FOURTH_DOWN_DM.DIMENSIONS.DIM_WEATHER",
    "FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN",
    "FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN_PLAYER",
    "FOURTH_DOWN_DM.FACTS.FACT_LEAGUE_BASELINE"
]


    conn = None
    cur = None

    try:
        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            schema=os.environ["SNOWFLAKE_SCHEMA"],
            role=os.environ["SNOWFLAKE_ROLE"]
        )
        cur = conn.cursor()

        for table in tables:
            sql = f"DROP TABLE IF EXISTS {table}"
            print(f"Executing: {sql}")
            cur.execute(sql)

        print("Snowflake rollback completed successfully.")

    except Exception as e:
        print(f"Snowflake rollback failed: {e}")

    finally:
        if cur:
            cur.close()
        if conn:
            conn.close()




def rollback_gcs_outputs_fn():
    """
    Delete generated silver/gold outputs if upstream tasks fail.
    Update prefixes below to match your actual output paths.
    """
    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)

    prefixes = [
        "silver/",
        "gold/",
        # add more if needed
        # "staging/",
    ]

    for prefix in prefixes:
        blobs = list(client.list_blobs(BUCKET_NAME, prefix=prefix))
        if not blobs:
            logging.info(f"No blobs found for prefix: {prefix}")
            continue

        for blob in blobs:
            logging.info(f"Deleting gs://{BUCKET_NAME}/{blob.name}")
            blob.delete()

    logging.info("GCS rollback completed.")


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

    rollback_gcs_outputs = PythonOperator(
        task_id="rollback_gcs_outputs",
        python_callable=rollback_gcs_outputs_fn,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    rollback_snowflake = PythonOperator(
        task_id="rollback_snowflake",
        python_callable = rollback_snowflake_drop,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    pipeline_clean >> pipeline_join >> pipeline_features >> snowflake_copy_into_staging >> snowflake_build_dims_facts

    [
        pipeline_clean,
        pipeline_join,
        pipeline_features,
        snowflake_copy_into_staging,
        snowflake_build_dims_facts,
    ] >> rollback_gcs_outputs

    [
        snowflake_copy_into_staging,
        snowflake_build_dims_facts,
    ] >> rollback_snowflake