# MSBA 405 Final Project — NFL x Weather Analytics Pipeline

This repository contains Team 2’s **NFL x Weather Analytics Pipeline** project. The goal of this project is to analyze how **NFL teams (including players) behave in fourth-down situations** under different game and weather conditions.

The pipeline processes raw input data from the bronze layer, transforms it using PySpark, loads curated datasets into Snowflake, and supports final visualization using business-level aggregates,  in Tableau.

Our final Tableau Dashboard : [Tableau](https://public.tableau.com/app/profile/paarth.katole7366/viz/NFL_17729330843170/Dashboard1)

---

## Project Overview

This project combines **NFL play-by-play data** with **weather data** to study strategic behavior in fourth-down situations.

Using this pipeline, we:
- clean and transform raw datasets
- engineer derived features
- join NFL and weather data
- load data into Snowflake
- build fact and dimension tables in Snowflake
- create business-level KPI datasets using Tableau for data visualization

The final output is a **Tableau visualization layer** built on top of Snowflake tables.

---

## Data Pipeline Architecture

The project follows this structured layered architecture:

**GCS(Bronze → Silver → Gold) → Snowflake → Tableau**
-   **Google Composer sits at the top of the architecture to facilitate orchestration using Airflow**

### Pipeline Flow

1. **Bronze Layer**
   - Raw input data is stored in the `bronze/` folder.

2. **Silver Layer**
   - PySpark jobs clean and transform the raw datasets.
   - This includes column removal, type conversions, transformations, joins, and derived columns.

3. **Gold Layer**
   - Aggregated business-ready datasets are generated.
   - Main gold outputs:
     - `gold_4th_down_features`
     - `gold_pbp_weather_4th_down`

4. **Snowflake**
   - `run_snowflake_sql.py` connects to Snowflake using credentials from `.env`
   - Authentication is done using a **Programming Access Token (PAT)**
   - SQL scripts are executed to load staging data and build the dimensional model

5. **Tableau**
   - Final Snowflake fact and dimension tables are used for dashboard creation and visualization

---

# Alternative 1 (Using Composer Airflow on GCS) Pipeline Setup

This repository contains an end-to-end data pipeline that processes **NFL and Weather data using Spark on Dataproc**, orchestrated with **Airflow (GCP Composer)**, stored in **Snowflake**, and visualized in **Tableau**.

Follow the steps below to reproduce the pipeline on your own system.

---

## 1. Clone the Repository

```bash
git clone <your-repository-url>
cd team2
```


---

## 2. Download Input Dataset (Bronze Layer)

Download the bronze input dataset from the following Google Drive link:

[Input Dataset (bronze)](https://drive.google.com/drive/folders/1LIvGGakadSXzA0yxhmH698Tgx-u_PhNO)

Download the entire **bronze folder**.

---

## 3. Upload Bronze Data to GCS

Create a bucket in **Google Cloud Storage (GCS)** and upload the downloaded bronze dataset.

Example structure:

```
gs://your-bucket-name/
    bronze/
        nfl_data.parquet
        weather_data.parquet
```

This bucket will act as the **Bronze Layer** for the pipeline.

---

## 4. Upload Spark Jobs to Dataproc Bucket

The repository contains a folder named:

```
spark_jobs/
```

Upload this folder to the **Dataproc cluster bucket**.

These Spark jobs perform:

* Data cleaning
* Feature engineering
* Dataset joins
* Transformations from **Bronze → Silver → Gold**

---

## 5. Create a Service Account

Navigate to:

```
GCP Console → IAM & Admin → Service Accounts
```

Steps:

1. Click **Create Service Account**
2. Assign appropriate roles such as

   * Dataproc Admin
   * Storage Admin
   * Composer Worker
3. Save the service account

This service account will be used when creating the Composer environment.

---

## 6. Create a Composer Environment (Airflow)

Navigate to:

```
GCP Console → Composer → Create Environment
```

Configuration:

* Composer Version: **Composer 2**
* Region: same region as your Dataproc cluster
* Service Account: use the service account created earlier

Wait until the Composer environment is fully created.

---

## 7. Upload DAG Files to Composer

Once Composer is ready:

1. Open the **DAGs folder** of the Composer environment
2. Upload the **dag folder from this repository**

Repository structure:

```
dag/
    dag.py
    sql/
        snowflake_sql_files.sql
```

The SQL folder contains queries executed in Snowflake during pipeline execution.

---

## 8. Install Required PyPI Package

In the Composer environment go to:

```
Composer → Environment → PyPI Packages
```

Add the following package:

```
apache-airflow-providers-snowflake
```

Wait for Composer to update the environment.

---

## 9. Configure Snowflake Connection in Airflow

Open **Airflow UI** and navigate to:

```
Admin → Connections → Add Connection
```

Fill in the details below.

**Connection Id**

```
snowflake_fourth_down
```

**Connection Type**

```
Snowflake
```

**Schema**

```
STAGING
```

**Login**

```
<YOUR_SNOWFLAKE_USERNAME>
```

**Password**

```
<YOUR_PASSWORD_OR_PAT_TOKEN>
```
To generate a Snowflake Programming Access Token (PAT), follow these steps:

1. Go to your **Snowflake profile**
2. Open **Settings**
3. Navigate to **Authentication**
4. Select **Programming Access Tokens**
5. Click **Generate Token**

Use this token while configuring your Snowflake connection in Airflow. Paste the PAT in the **Password** field of the Snowflake connection.

**Extra**

```json
{
  "account": "<your account identifier in snowflake>",
  "schema": "STAGING",
  "role": "ACCOUNTADMIN",
  "insecure_mode": false,
  "warehouse": "FOURTH_DOWN_WH",
  "database": "FOURTH_DOWN_DM"
}
```

---

## 10. Update Bronze Path in Spark Jobs

If you are running the pipeline on your own GCS bucket, update the **bronze data path** inside the Spark job files and the **gold data path** inside the SQL files.

Example:

```
# here you should add your bucket address where you stored bronze
BUCKET_NAME = "msba405-btp-raw-west1" 
```

Ensure all Spark scripts reference your correct bucket path.

---

## 11. Run the following code on your Snowflake

Run the following code on your snowflake workspace once that will allow the Snowflake to interact with GCS.

```bash
-- =========================================================
-- ONE-TIME BOOTSTRAP SETUP
-- Run this manually once as ACCOUNTADMIN
-- =========================================================

USE ROLE ACCOUNTADMIN;

-- 1) Warehouse / database / schema
CREATE WAREHOUSE IF NOT EXISTS FOURTH_DOWN_WH
WITH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS FOURTH_DOWN_DM;
CREATE SCHEMA IF NOT EXISTS FOURTH_DOWN_DM.STAGING;

-- 2) Storage integration
CREATE OR REPLACE STORAGE INTEGRATION GCS_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = GCS
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = (
    'gcs://msba405-btp-curated/gold/'
  ); -- Paste the location of your gold bucket here

-- 3) Check integration details
DESC STORAGE INTEGRATION GCS_INT;

-- 4) Validate integration after GCP bucket access is granted
SELECT SYSTEM$VALIDATE_STORAGE_INTEGRATION(
  'GCS_INT',
  'gcs://msba405-btp-curated/gold/',   -- Paste the location of your gold bucket here
  'dummy.txt',
  'list'
);

-- 5) Optional: grant runtime role access if Airflow is NOT using ACCOUNTADMIN
-- Replace AIRFLOW_ROLE with your actual Airflow Snowflake role
-- GRANT USAGE ON WAREHOUSE FOURTH_DOWN_WH TO ROLE AIRFLOW_ROLE;
-- GRANT USAGE ON DATABASE FOURTH_DOWN_DM TO ROLE AIRFLOW_ROLE;
-- GRANT USAGE ON SCHEMA FOURTH_DOWN_DM.STAGING TO ROLE AIRFLOW_ROLE;
-- GRANT CREATE STAGE ON SCHEMA FOURTH_DOWN_DM.STAGING TO ROLE AIRFLOW_ROLE;
-- GRANT CREATE FILE FORMAT ON SCHEMA FOURTH_DOWN_DM.STAGING TO ROLE AIRFLOW_ROLE;
-- GRANT CREATE TABLE ON SCHEMA FOURTH_DOWN_DM.STAGING TO ROLE AIRFLOW_ROLE;
-- GRANT USAGE ON INTEGRATION GCS_INT TO ROLE AIRFLOW_ROLE;
```

---

## 12. Connect Tableau to Snowflake

Open **Tableau** and create a new data source.

Steps:

1. Select **Snowflake Connector**
2. Enter your Snowflake credentials
3. Connect to database:

```
FOURTH_DOWN_DM
```

You can now visualize the **Gold Layer tables** generated by the pipeline.

---

## 13. Trigger the Airflow DAG

Open **Airflow UI** and locate the pipeline DAG.

Steps:

1. Turn **DAG toggle ON**
2. Click **Trigger DAG**

Airflow will now execute the pipeline:

```
Bronze (GCS)
      ↓
Spark Cleaning & Transformations (Dataproc)
      ↓
Silver Layer
      ↓
Gold Layer
      ↓
Snowflake
      ↓
Tableau Visualization
```

---

## Pipeline Architecture

```
Bronze Data (GCS)
        │
        ▼
Spark Jobs (Dataproc)
        │
        ▼
Airflow Orchestration (Composer)
        │
        ▼
Snowflake Data Warehouse
        │
        ▼
Tableau Dashboards
```

---
This is how our final pipeline on Airflow looks like. We implemented a rollback mechanism in the Airflow DAG to maintain data consistency in case of pipeline failures. If any task fails, automated rollback tasks are triggered to remove partially generated data from both GCS storage and Snowflake tables, preventing corrupted or incomplete datasets from propagating downstream. This ensures the pipeline remains reliable, and reproducible.

![pipeline](https://github.com/Prof-Rosario-UCLA/team2/blob/c5c3ba0a9c29c3d425b22d2582207c94d47ec4f8/Screenshot%202026-03-14%20102856.png)

---
## Notes

* Ensure your **Dataproc cluster is running** before triggering the DAG
* Composer and Dataproc should be deployed in the **same region**
* Snowflake credentials must have permissions to create and write tables in the target database

```
```

---
# Alternative 2 to run this spark jobs using bash script locally :
1. Clone the Git repo sitory using command : ```git clone https://github.com/Prof-Rosario-UCLA/team2```
2. Create a .env file under the team2 directory and add:
```
SNOWFLAKE_USER= <your username in snowflake>
SNOWFLAKE_PASSWORD= <your password/PAT>
SNOWFLAKE_ACCOUNT= <your account identifier>
SNOWFLAKE_WAREHOUSE=FOURTH_DOWN_WH
SNOWFLAKE_DATABASE=FOURTH_DOWN_DM
SNOWFLAKE_SCHEMA=STAGING
SNOWFLAKE_ROLE=ACCOUNTADMIN
```
3. Download the input data from here : [Input datasets (Bronze)](https://drive.google.com/drive/folders/1LIvGGakadSXzA0yxhmH698Tgx-u_PhNO?usp=sharing)
4. Unzip the data such that bronze folder appears inside team2 folder (For detailed view of folder structure see below)
5. Run ```bash run_scripts.py``` command inside team2 directory to run the entire pipeline.
6. Final Tableau Dashboard : [Tableau Dashboard link](https://public.tableau.com/app/profile/paarth.katole7366/viz/NFL_17729330843170/Dashboard1)
---



## Repository Structure for local run

```bash
team2/
│
├── bronze/                         # Raw input datasets (download manually)
├── silver/                         # Intermediate transformed datasets
├── gold/                           # Aggregated business-level datasets
│
├── spark_jobs/
│   ├── pipeline_clean.py
│   ├── pipeline_join.py
│   └── pipeline_features.py
│
├── dags/
│   ├── fourth_down_dag.py
│   └── sql/
│       ├── 10_copy_into_staging.sql
│       └── 20_build_dims_facts.sql
│
├── run_scripts.sh
│   
│
├── run_snowflake_sql.py
├── requirements.txt
├── .env
└── README.md
