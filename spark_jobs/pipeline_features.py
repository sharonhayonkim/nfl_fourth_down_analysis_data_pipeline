from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when


# ==============================================================================
# LOCAL PROJECT PATHS
# Assumes structure like:
# team2/
#   gold/
#     gold_fourthdown/
#   spark_jobs/
#     pipeline_clean.py
#     pipeline_join.py
#     pipeline_features.py
# ==============================================================================
PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_BASE = PROJECT_ROOT / "gold"

GOLD_BASE.mkdir(parents=True, exist_ok=True)


def spark_path(path_obj: Path) -> str:
    """Return absolute local path string for Spark on macOS/Linux."""
    return str(path_obj.resolve())


def assert_exists(path_obj: Path, label: str) -> None:
    if not path_obj.exists():
        raise FileNotFoundError(f"{label} not found: {path_obj}")


# ------------------------------------------------------------------------------
# Input from pipeline_join.py output
# ------------------------------------------------------------------------------
GOLD_INPUT_PATH = GOLD_BASE / "gold_fourthdown"

# ------------------------------------------------------------------------------
# Output feature table
# ------------------------------------------------------------------------------
FEATURE_PATH = GOLD_BASE / "gold_4th_down_features"

assert_exists(GOLD_INPUT_PATH, "gold_fourthdown output from pipeline_join.py")

print(f"PROJECT_ROOT:    {PROJECT_ROOT}")
print(f"GOLD_INPUT_PATH: {GOLD_INPUT_PATH}")
print(f"FEATURE_PATH:    {FEATURE_PATH}")

spark = (
    SparkSession.builder
    .appName("NFL_4th_Down_Feature_Engineering")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

gold_df = spark.read.parquet(spark_path(GOLD_INPUT_PATH))

features_df = gold_df

# ------------------------------------------------------------------------------
# Drop ETL/intermediate columns you do not want downstream
# ------------------------------------------------------------------------------
cols_to_drop = [
    "temp",
    "wind",
    "temp_num",
    "wind_num",
    "avg_temp",
    "avg_wind",
    "avg_precip",
    "w_stadium_id",
    "w_date",
    "sched_stadium_id"
]

existing_to_drop = [c for c in cols_to_drop if c in features_df.columns]
features_df = features_df.drop(*existing_to_drop)

print("Dropped columns:", existing_to_drop)
print("Feature DF columns after drop:", len(features_df.columns))

# ------------------------------------------------------------------------------
# Core decision flags
# ------------------------------------------------------------------------------
features_df = features_df.withColumn(
    "is_fg_attempt",
    when(
        (col("play_type") == "field_goal") | col("field_goal_result").isNotNull(),
        1
    ).otherwise(0)
)

features_df = features_df.withColumn(
    "is_punt",
    when(col("play_type") == "punt", 1).otherwise(0)
)

features_df = features_df.withColumn(
    "is_go_attempt",
    when((col("is_fg_attempt") == 0) & (col("is_punt") == 0), 1).otherwise(0)
)

features_df = features_df.withColumn(
    "is_conversion",
    when(
        (col("is_go_attempt") == 1) &
        (col("yards_gained") >= col("ydstogo")),
        1
    ).otherwise(0)
)

# ------------------------------------------------------------------------------
# Buckets
# ------------------------------------------------------------------------------
features_df = features_df.withColumn(
    "ydstogo_bucket",
    when(col("ydstogo") <= 2, "1-2")
    .when(col("ydstogo") <= 5, "3-5")
    .when(col("ydstogo") <= 9, "6-9")
    .otherwise("10+")
)

features_df = features_df.withColumn(
    "field_position_bucket",
    when(col("yardline_100") <= 20, "Red Zone (<=20)")
    .when(col("yardline_100") <= 40, "Fringe (21-40)")
    .when(col("yardline_100") <= 60, "Midfield (41-60)")
    .otherwise("Own Territory (>60)")
)

features_df = features_df.withColumn(
    "score_state_bucket",
    when(col("score_differential") <= -8, "Down 8+")
    .when(col("score_differential") <= -1, "Down 1-7")
    .when(col("score_differential") == 0, "Tied")
    .when(col("score_differential") <= 7, "Up 1-7")
    .otherwise("Up 8+")
)

features_df = features_df.withColumn(
    "game_phase_bucket",
    when(col("qtr") == 1, "Q1")
    .when(col("qtr") == 2, "Q2")
    .when(col("qtr") == 3, "Q3")
    .when((col("qtr") == 4) & (col("game_seconds_remaining") > 300), "Q4 Early")
    .when((col("qtr") == 4) & (col("game_seconds_remaining") <= 300), "Q4 Late")
    .otherwise("OT")
)

features_df = features_df.withColumn(
    "temp_bucket",
    when(col("final_temp") < 40, "Cold (<40F)")
    .when(col("final_temp") < 70, "Mild (40-69F)")
    .otherwise("Warm (70F+)")
)

features_df = features_df.withColumn(
    "wind_bucket",
    when(col("final_wind") < 5, "Calm (<5mph)")
    .when(col("final_wind") < 15, "Moderate (5-14mph)")
    .otherwise("Windy (15mph+)")
)

features_df = features_df.withColumn(
    "roof_bucket",
    when(col("roof_norm").isin("dome", "closed"), "indoor")
    .otherwise("outdoor")
)

features_df = features_df.withColumn(
    "precip_bucket",
    when(col("final_precip") == 0, "No Precip")
    .otherwise("Precip")
)

# ------------------------------------------------------------------------------
# Drop low-quality or unnecessary outcome columns if they exist
# ------------------------------------------------------------------------------
drop_if_exists = [
    "two_point_conv_result",
    "extra_point_result",
    "field_goal_result"
]
existing_bad_cols = [c for c in drop_if_exists if c in features_df.columns]
if existing_bad_cols:
    features_df = features_df.drop(*existing_bad_cols)

print("Dropped low-quality outcome columns:", existing_bad_cols)

# ------------------------------------------------------------------------------
# Write final feature table
# ------------------------------------------------------------------------------
features_df.write.mode("overwrite").parquet(spark_path(FEATURE_PATH))

print("Gold Feature table successfully written to:", FEATURE_PATH)

spark.stop()
print("pipeline_features.py completed successfully.")