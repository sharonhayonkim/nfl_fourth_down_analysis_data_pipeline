from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    lit,
    when,
    avg,
    to_date,
    lower,
    trim,
    count,
    sum as fsum,
)


# ==============================================================================
# LOCAL PROJECT PATHS
# Assumes structure like:
# team2/
#   silver/
#   gold/
#   spark_jobs/
#       pipeline_clean.py
#       pipeline_join.py
# ==============================================================================
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SILVER_BASE = PROJECT_ROOT / "silver"
GOLD_BASE = PROJECT_ROOT / "gold"

GOLD_BASE.mkdir(parents=True, exist_ok=True)


def spark_path(path_obj: Path) -> str:
    """Return absolute path string for Spark on macOS/Linux."""
    return str(path_obj.resolve())


def assert_exists(path_obj: Path, label: str) -> None:
    if not path_obj.exists():
        raise FileNotFoundError(f"{label} not found: {path_obj}")


def existing_cols(df, cols):
    """Keep only columns that actually exist in the dataframe."""
    return [c for c in cols if c in df.columns]


# ------------------------------------------------------------------------------
# Input Paths (Silver Layer - Parquet)
# These should match outputs from pipeline_clean.py
# ------------------------------------------------------------------------------
IN_TEAMS = SILVER_BASE / "cleaned_teams"
IN_SCHEDULES = SILVER_BASE / "cleaned_schedules"
IN_PBP = SILVER_BASE / "cleaned_pbp"
IN_WEATHER = SILVER_BASE / "cleaned_weather_master"
IN_WEATHER_BRIDGE_MAPPER = SILVER_BASE / "cleaned_weather_bridge_mapper"

# ------------------------------------------------------------------------------
# Output Path (Gold Layer)
# ------------------------------------------------------------------------------
GOLD_PATH = GOLD_BASE / "gold_fourthdown"


# ------------------------------------------------------------------------------
# Validate inputs
# ------------------------------------------------------------------------------
required_paths = [
    (IN_TEAMS, "cleaned_teams"),
    (IN_SCHEDULES, "cleaned_schedules"),
    (IN_PBP, "cleaned_pbp"),
    (IN_WEATHER, "cleaned_weather_master"),
    (IN_WEATHER_BRIDGE_MAPPER, "cleaned_weather_bridge_mapper"),
]

for path_obj, label in required_paths:
    assert_exists(path_obj, label)

print(f"PROJECT_ROOT: {PROJECT_ROOT}")
print(f"SILVER_BASE:  {SILVER_BASE}")
print(f"GOLD_PATH:    {GOLD_PATH}")

# ------------------------------------------------------------------------------
# Spark Session
# ------------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("NFL_Gold_Join_Pipeline")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

NON_US_STADIUM_IDS = ["LON00", "LON01", "LON02", "MEX00", "GER00", "FRA00", "SAO00"]

# ------------------------------------------------------------------------------
# 1. Load Weather and Bridge Mapper
# bridge_df expected cols like:
# [stadium_id, stadium, station_id, distance_km, method]
# weather_df expected cols like:
# [STATION, DATE, AWND, PRCP, TMAX, TMIN, station_id, ...]
# ------------------------------------------------------------------------------
bridge_df = spark.read.parquet(spark_path(IN_WEATHER_BRIDGE_MAPPER))
weather_df = spark.read.parquet(spark_path(IN_WEATHER))

bridge_df = bridge_df.filter(~col("stadium_id").isin(NON_US_STADIUM_IDS))

# Ensure expected weather columns exist before aggregation
weather_needed = ["station_id", "DATE", "TMAX", "AWND", "PRCP"]
missing_weather = [c for c in weather_needed if c not in weather_df.columns]
if missing_weather:
    raise ValueError(f"Missing expected weather columns: {missing_weather}")

bridge_needed = ["stadium_id", "station_id"]
missing_bridge = [c for c in bridge_needed if c not in bridge_df.columns]
if missing_bridge:
    raise ValueError(f"Missing expected bridge columns: {missing_bridge}")

# ------------------------------------------------------------------------------
# 2. Prepare Averaged Weather Data
# Join bridge to weather and average metrics for each stadium on each day
# ------------------------------------------------------------------------------
weather_avg_df = (
    bridge_df.join(weather_df, on="station_id", how="inner")
    .withColumn("w_date", to_date(col("DATE")))
    .groupBy("stadium_id", "w_date")
    .agg(
        avg(col("TMAX").cast("double")).alias("avg_temp"),
        avg(col("AWND").cast("double")).alias("avg_wind"),
        avg(col("PRCP").cast("double")).alias("avg_precip")
    )
)

# ------------------------------------------------------------------------------
# 3. Load and Filter Play-by-Play
# ------------------------------------------------------------------------------
pbp_cols = [
    "play_id", "game_id", "old_game_id", "home_team", "away_team", "season_type",
    "week", "posteam", "posteam_type", "defteam", "side_of_field", "yardline_100",
    "game_date", "quarter_seconds_remaining", "half_seconds_remaining",
    "game_seconds_remaining", "game_half", "quarter_end", "sp", "qtr", "down",
    "goal_to_go", "time", "yrdln", "ydstogo", "ydsnet", "desc", "play_type",
    "yards_gained", "shotgun", "no_huddle", "qb_dropback", "qb_kneel", "qb_spike",
    "qb_scramble", "field_goal_result", "kick_distance", "extra_point_result",
    "two_point_conv_result", "td_player_name", "td_player_id", "total_home_score",
    "total_away_score", "posteam_score", "defteam_score", "score_differential",
    "posteam_score_post", "defteam_score_post", "score_differential_post", "ep",
    "epa", "wp", "def_wp", "home_wp", "away_wp", "wpa", "home_wp_post",
    "away_wp_post", "vegas_wp", "vegas_home_wp", "safety", "penalty", "start_time",
    "time_of_day", "stadium", "play_deleted", "play_type_nfl", "away_score",
    "home_score", "location", "result", "div_game", "roof", "surface", "temp",
    "wind", "home_coach", "away_coach", "stadium_id", "game_stadium"
]

pbp_raw = spark.read.parquet(spark_path(IN_PBP))

pbp_df = (
    pbp_raw.filter(
        (col("down") == 4) &
        (coalesce(col("play_deleted"), lit(0)) != 1) &
        (coalesce(col("play_type"), lit("")) != "no_play") &
        (coalesce(col("qb_kneel"), lit(0)) != 1) &
        (coalesce(col("qb_spike"), lit(0)) != 1)
    )
    .select(*existing_cols(pbp_raw, pbp_cols))
)

# ------------------------------------------------------------------------------
# 4. Load Schedules
# ------------------------------------------------------------------------------
sch_cols = [
    "game_id", "season", "game_type", "gameday", "total", "overtime", "stadium_id",
    "gsis", "pfr", "away_qb_id", "home_qb_id", "away_qb_name", "home_qb_name"
]

schedules_raw = spark.read.parquet(spark_path(IN_SCHEDULES))

schedules_df = (
    schedules_raw.select(*existing_cols(schedules_raw, sch_cols))
    .filter(~col("stadium_id").isin(NON_US_STADIUM_IDS))
)

# ------------------------------------------------------------------------------
# 5. Load Teams
# ------------------------------------------------------------------------------
teams_cols = [
    "team_abbr", "team_name", "team_id", "team_conf", "team_division",
    "team_color", "team_color2", "team_logo_wikipedia"
]

teams_raw = spark.read.parquet(spark_path(IN_TEAMS))
teams_df = teams_raw.select(*existing_cols(teams_raw, teams_cols))

# ------------------------------------------------------------------------------
# 6. Join PBP to Schedules
# ------------------------------------------------------------------------------
schedules_df2 = schedules_df.withColumnRenamed("stadium_id", "sched_stadium_id")

gold_df = pbp_df.join(schedules_df2, on="game_id", how="inner")

# ------------------------------------------------------------------------------
# 7. Join Weather by stadium + gameday
# ------------------------------------------------------------------------------
gold_df = gold_df.withColumn("gameday_dt", to_date(col("gameday")))

weather_renamed = weather_avg_df.withColumnRenamed("stadium_id", "w_stadium_id")

gold_df = gold_df.join(
    weather_renamed,
    on=((col("sched_stadium_id") == col("w_stadium_id")) & (col("gameday_dt") == col("w_date"))),
    how="left"
)

# ------------------------------------------------------------------------------
# 8. Weather fallback + dome logic
# NOAA -> PBP -> neutral defaults
# ------------------------------------------------------------------------------
gold_df = (
    gold_df.withColumn("roof_norm", lower(trim(col("roof"))))
           .withColumn("temp_num", col("temp").cast("double"))
           .withColumn("wind_num", col("wind").cast("double"))
)

is_dome = col("roof_norm").rlike("dome|closed")

gold_df = (
    gold_df.withColumn(
        "final_temp",
        when(is_dome, lit(70.0))
        .otherwise(coalesce(col("avg_temp"), col("temp_num"), lit(70.0)))
    )
    .withColumn(
        "final_wind",
        when(is_dome, lit(0.0))
        .otherwise(coalesce(col("avg_wind"), col("wind_num"), lit(5.0)))
    )
    .withColumn(
        "final_precip",
        when(is_dome, lit(0.0))
        .otherwise(coalesce(col("avg_precip"), lit(0.0)))
    )
)

# ------------------------------------------------------------------------------
# 9. Team metadata join
# ------------------------------------------------------------------------------
teams_posteam = teams_df.withColumnRenamed("team_abbr", "posteam_abbr")

gold_df = gold_df.join(
    teams_posteam,
    gold_df.posteam == col("posteam_abbr"),
    how="left"
)

# ------------------------------------------------------------------------------
# 10. Coverage stats
# ------------------------------------------------------------------------------
cov = gold_df.agg(
    count("*").alias("rows"),
    fsum(when(col("avg_temp").isNotNull(), 1).otherwise(0)).alias("rows_with_noaa_temp"),
    fsum(when(col("avg_wind").isNotNull(), 1).otherwise(0)).alias("rows_with_noaa_wind"),
    fsum(when(col("avg_precip").isNotNull(), 1).otherwise(0)).alias("rows_with_noaa_precip"),
    fsum(when(col("final_temp").isNotNull(), 1).otherwise(0)).alias("rows_with_final_temp"),
    fsum(when(col("final_wind").isNotNull(), 1).otherwise(0)).alias("rows_with_final_wind"),
    fsum(when(col("final_precip").isNotNull(), 1).otherwise(0)).alias("rows_with_final_precip"),
).collect()[0]

print(cov)
if cov["rows"] and cov["rows"] > 0:
    print("NOAA temp coverage %:", cov["rows_with_noaa_temp"] / cov["rows"])
    print("Final temp coverage %:", cov["rows_with_final_temp"] / cov["rows"])

# ------------------------------------------------------------------------------
# 11. Save Gold
# ------------------------------------------------------------------------------
gold_df.write.mode("overwrite").parquet(spark_path(GOLD_PATH))

print(f"Gold table successfully built at: {GOLD_PATH}")

spark.stop()
print("pipeline_join.py completed successfully.")