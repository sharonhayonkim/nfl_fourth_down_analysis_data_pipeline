echo "Running PySpark data manipulation script..."


python spark_jobs/pipeline_clean.py
python spark_jobs/pipeline_join.py
python spark_jobs/pipeline_features.py

echo "Running Snowflake code script for "

python run_snowflake_sql.py

echo "All scripts have been executed successfully!"
echo "Exiting the script now..."