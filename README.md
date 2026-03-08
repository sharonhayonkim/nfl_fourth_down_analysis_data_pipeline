# MSBA 405 Final Project — NFL x Weather Analytics Pipeline

This repository contains Team 2’s **NFL x Weather Analytics Pipeline** project. The goal of this project is to analyze how **NFL teams and players behave in fourth-down situations** under different game and weather conditions.

The pipeline processes raw input data from the bronze layer, transforms it using PySpark, builds business-level aggregates, loads curated datasets into Snowflake, and supports final visualization in Tableau.

---
## Instructions
1. Clone the Git repo sitory using command : ```git clone https://github.com/Prof-Rosario-UCLA/team2```
2. Rename ```.env.example``` to ```.env```
3. Download the input data from here : [Input datasets (Bronze)](https://drive.google.com/drive/folders/1LIvGGakadSXzA0yxhmH698Tgx-u_PhNO?usp=sharing)
4. Unzip the data such that bronze folder appears inside team2 folder (For detailed view of folder structure see below)
5. Run ```bash run_scripts.py``` command inside team2 directory to run the entire pipeline.
6. Final Tableau Dashboard : 
---

## Project Overview

This project combines **NFL play-by-play data** with **weather data** to study strategic behavior in fourth-down situations.

Using this pipeline, we:
- clean and transform raw datasets
- engineer derived features
- join NFL and weather data
- create business-level KPI datasets
- load data into Snowflake
- build fact and dimension tables for Tableau dashboards

The final output is a **Tableau visualization layer** built on top of Snowflake tables.

---

## Architecture

The project follows this layered architecture:

**Bronze → Silver → Gold → Snowflake → Tableau**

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

## Repository Structure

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
├── .env.example
└── README.md
