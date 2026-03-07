from airflow import DAG
from airflow.utils.dates import days_ago
# from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateClusterOperator, DataprocSubmitJobOperator, DataprocDeleteClusterOperator
from datetime import timedelta


PROJECT_ID = "msba405-26w-paarthkatole"
REGION = "us-west1"
CLUSTER_NAME = "tempcluster"
BUCKET_NAME = "msba405-team2-raw-west1"


default_args = {
    "start_date": days_ago(1),
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}




CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "n1-standard-2",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 512},
    },
    "worker_config": {
        "num_instances": 2,
        "machine_type_uri": "n1-standard-2",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 512},
    }
}

# Define Dataproc Jobs
def create_job(job_name, file_url):
    return {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {"main_python_file_uri": f"gs://{BUCKET_NAME}/spark_job/{file_url}"},
    }

t1 = create_job("pipeline_clean", "pipeline_clean.py")
t2 = create_job("pipeline_join", "pipeline_join.py")
t3 = create_job("pipeline_features", "pipeline_features.py")



with DAG(
    "dataproc_airflow_pipeline",
    default_args=default_args,
    schedule_interval=None,
    description="Pipeline with ephemeral cluster for Dataproc jobs",
    catchup=False,
) as dag:

    # create the ephemeral cluster
    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        project_id=PROJECT_ID,
        cluster_config=CLUSTER_CONFIG,
        region=REGION,
        cluster_name=CLUSTER_NAME,
    )

    # Define Tasks
    pipeline_clean = DataprocSubmitJobOperator(
        task_id="pipeline_clean",
        job=t1,
        project_id=PROJECT_ID,
        region=REGION
    )

    pipeline_join = DataprocSubmitJobOperator(
        task_id="pipeline_join",
        job=t2,
        project_id=PROJECT_ID,
        region=REGION
    )

    pipeline_features = DataprocSubmitJobOperator(
        task_id="pipeline_features",
        job=t3,
        project_id=PROJECT_ID,
        region=REGION
    )

    

    

    # Define Dependencies (Parallelize independent jobs)
    create_cluster >> pipeline_clean >> pipeline_join >> pipeline_features
   
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        trigger_rule="all_done"
    )

    pipeline_features >> delete_cluster
    