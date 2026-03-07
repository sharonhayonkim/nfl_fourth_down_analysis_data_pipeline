from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

spark = SparkSession.builder \
    .appName("NFL_4th_Down_Feature_Engineering") \
    .getOrCreate()

GOLD_PATH = "gs://msba405-btp-curated/gold/gold_pbp_weather_4th_down"

gold_df = spark.read.parquet(GOLD_PATH)

# print("Gold row count:", gold_df.count())

features_df = gold_df

# Drop ETL / intermediate columns you don't want exposed downstream
cols_to_drop = [
    "temp", "wind",
    "temp_num", "wind_num",
    "avg_temp", "avg_wind", "avg_precip",
    "w_stadium_id", "w_date",
    "sched_stadium_id"
]

# Drop only columns that actually exist (safe against schema changes)
existing_to_drop = [c for c in cols_to_drop if c in features_df.columns]
features_df = features_df.drop(*existing_to_drop)

print("Dropped columns:", existing_to_drop)
print("Feature DF columns:", len(features_df.columns))

# Field Goal Attempt
features_df = features_df.withColumn(
    "is_fg_attempt",
    when(
        (col("play_type") == "field_goal") | col("field_goal_result").isNotNull(),
        1
    ).otherwise(0)
)

# Punt
features_df = features_df.withColumn(
    "is_punt",
    when(col("play_type") == "punt", 1).otherwise(0)
)

# Go Attempt (Definition: not punt and not FG)
features_df = features_df.withColumn(
    "is_go_attempt",
    when((col("is_fg_attempt") == 0) & (col("is_punt") == 0), 1).otherwise(0)
)

# Conversion (only for go attempts)
features_df = features_df.withColumn(
    "is_conversion",
    when(
        (col("is_go_attempt") == 1) &
        (col("yards_gained") >= col("ydstogo")),
        1
    ).otherwise(0)
)

from pyspark.sql.functions import col, when

# Yards to go bucket
features_df = features_df.withColumn(
    "ydstogo_bucket",
    when(col("ydstogo") <= 2, "1-2")
    .when(col("ydstogo") <= 5, "3-5")
    .when(col("ydstogo") <= 9, "6-9")
    .otherwise("10+")
)

# Field position bucket (yardline_100: distance to opponent endzone)
features_df = features_df.withColumn(
    "field_position_bucket",
    when(col("yardline_100") <= 20, "Red Zone (<=20)")
    .when(col("yardline_100") <= 40, "Fringe (21-40)")
    .when(col("yardline_100") <= 60, "Midfield (41-60)")
    .otherwise("Own Territory (>60)")
)

# Score state bucket
features_df = features_df.withColumn(
    "score_state_bucket",
    when(col("score_differential") <= -8, "Down 8+")
    .when(col("score_differential") <= -1, "Down 1-7")
    .when(col("score_differential") == 0, "Tied")
    .when(col("score_differential") <= 7, "Up 1-7")
    .otherwise("Up 8+")
)

# Game phase (Quarter) bucket
features_df = features_df.withColumn(
    "game_phase_bucket",
    when(col("qtr") == 1, "Q1")
    .when(col("qtr") == 2, "Q2")
    .when(col("qtr") == 3, "Q3")
    .when((col("qtr") == 4) & (col("game_seconds_remaining") > 300), "Q4 Early")
    .when((col("qtr") == 4) & (col("game_seconds_remaining") <= 300), "Q4 Late")
    .otherwise("OT")
)

# Temperature bucket
features_df = features_df.withColumn(
    "temp_bucket",
    when(col("final_temp") < 40, "Cold (<40F)")
    .when(col("final_temp") < 70, "Mild (40-69F)")
    .otherwise("Warm (70F+)")
)

# Wind bucket
features_df = features_df.withColumn(
    "wind_bucket",
    when(col("final_wind") < 5, "Calm (<5mph)")
    .when(col("final_wind") < 15, "Moderate (5-14mph)")
    .otherwise("Windy (15mph+)")
)

# Roof bucket
features_df = features_df.withColumn(
    "roof_bucket",
    when(col("roof_norm").isin("dome", "closed"), "indoor")
    .otherwise("outdoor")
)

# Precip bucket (clean dry vs wet signal)
features_df = features_df.withColumn(
    "precip_bucket",
    when(col("final_precip") == 0, "No Precip")
    .otherwise("Precip")
)

features_df = features_df.drop("two_point_conv_result","extra_point_result","field_goal_result")  # Dropping due to data quality issues


FEATURE_PATH = "gs://msba405-btp-curated/gold/gold_4th_down_features"

features_df.write.mode("overwrite").parquet(FEATURE_PATH)

print("Gold Feature table successfully written to:", FEATURE_PATH)

spark.stop()    

