#!/bin/bash

# =========================
# Load environment variables
# =========================
if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
else
    echo ".env file not found."
    exit 1
fi

# =========================
# Config
# =========================
REQ_FILE="requirements.txt"

CLEAN_SCRIPT="spark_jobs/pipeline_clean.py"
JOIN_SCRIPT="spark_jobs/pipeline_join.py"
FEATURES_SCRIPT="spark_jobs/pipeline_features.py"
SNOWFLAKE_SCRIPT="run_snowflake_sql.py"

SILVER_DIR="silver"
GOLD_DIR="gold"

# Optional run id if you later want row-level rollback
export RUN_ID=$(date +"%Y%m%d_%H%M%S")

# =========================
# Helper functions
# =========================
message() {
    printf "%50s\n" | tr " " "-"
    printf "%s\n" "$1"
    printf "%50s\n" | tr " " "-"
}

rollback_files() {
    message "Rolling back local files..."
    rm -rf "$SILVER_DIR"
    rm -rf "$GOLD_DIR"
    message "Local rollback complete."
}

rollback_snowflake_drop() {
    message "Rolling back Snowflake tables..."

    python - <<'PY'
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
PY
}

rollback() {
    rollback_files
    rollback_snowflake_drop
}

check() {
    if [ $? -eq 0 ]; then
        message "$1"
    else
        message "$2"
        rollback
        exit 1
    fi
}

install_requirements() {
    echo "Installing Python requirements..."
    pip install -r "$REQ_FILE"
    check "Python requirements installed successfully." "Failed to install Python requirements."
}

run_clean() {
    echo "Running PySpark clean script..."
    python "$CLEAN_SCRIPT"
    check "pipeline_clean.py completed successfully." "pipeline_clean.py FAILED."
}

run_join() {
    echo "Running PySpark join script..."
    python "$JOIN_SCRIPT"
    check "pipeline_join.py completed successfully." "pipeline_join.py FAILED."
}

run_features() {
    echo "Running PySpark features script..."
    python "$FEATURES_SCRIPT"
    check "pipeline_features.py completed successfully." "pipeline_features.py FAILED."
}

run_snowflake() {
    echo "Running Snowflake SQL script..."
    python "$SNOWFLAKE_SCRIPT"
    if [ $? -eq 0 ]; then
        message "run_snowflake_sql.py completed successfully."
    else
        message "run_snowflake_sql.py FAILED."
        rollback
        exit 1
    fi
}

# =========================
# Main
# =========================
message "STARTING PIPELINE..."

install_requirements
run_clean
run_join
run_features
run_snowflake

message "All scripts have been executed successfully!"
echo "Exiting the script now..."