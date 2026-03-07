from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, when, avg

# ==============================================================================
# CONFIGURATION: GCP BUCKET & FILE PATHS
# ==============================================================================
BUCKET_NAME = "msba405-btp-raw-west1"

# Input Paths (Silver Layer - Parquet)
SILVER_BASE       = f"gs://{BUCKET_NAME}/silver"
IN_TEAMS          = f"{SILVER_BASE}/cleaned_teams"
IN_SCHEDULES      = f"{SILVER_BASE}/cleaned_schedules"
IN_PBP            = f"{SILVER_BASE}/cleaned_pbp"
IN_WEATHER        = f"{SILVER_BASE}/cleaned_weather_master"
IN_WEATHER_MAPPER_SILVER   = f"{SILVER_BASE}/cleaned_weather_mapper"
IN_WEATHER_BRIDGE_MAPPER   = f"{SILVER_BASE}/cleaned_weather_bridge_mapper"


# Output Path (Gold Layer)
GOLD_PATH         = f"gs://{BUCKET_NAME}/gold/nfl_4th_down_weather_gold"

# ==============================================================================
# JOIN PROCESS
# ==============================================================================

spark = SparkSession.builder \
    .appName("NFL_Gold_Join_Pipeline") \
    .getOrCreate()


NON_US_STADIUM_IDS = ["LON00","LON01","LON02","MEX00","GER00","FRA00","SAO00"]

# 1. Load Weather and Bridge
# bridge_df: [stadium_id, stadium, station_id, distance_km, method]
# weather_df: [STATION, DATE, AWND, PRCP, TMAX, TMIN, state, station_id]
bridge_df = spark.read.parquet(IN_WEATHER_BRIDGE_MAPPER)
weather_df = spark.read.parquet(IN_WEATHER)

bridge_df = bridge_df.filter(~col("stadium_id").isin(NON_US_STADIUM_IDS))

# 2. Prepare Averaged Weather Data
# Join bridge to weather and average metrics for each stadium on each day
from pyspark.sql.functions import to_date

weather_avg_df = (
    bridge_df.join(weather_df, on="station_id", how="inner")
    .withColumn("w_date", to_date(col("DATE")))
    .groupBy("stadium_id", "w_date")
    .agg(
        avg("TMAX").alias("avg_temp"),
        avg("AWND").alias("avg_wind"),
        avg("PRCP").alias("avg_precip")
    )
)

# 1. Load and Filter Play-by-Play
pbp_cols = [
    'play_id', 'game_id', 'old_game_id', 'home_team', 'away_team', 'season_type', 
    'week', 'posteam', 'posteam_type', 'defteam', 'side_of_field', 'yardline_100', 
    'game_date', 'quarter_seconds_remaining', 'half_seconds_remaining', 
    'game_seconds_remaining', 'game_half', 'quarter_end', 'sp', 'qtr', 'down', 
    'goal_to_go', 'time', 'yrdln', 'ydstogo', 'ydsnet', 'desc', 'play_type', 
    'yards_gained', 'shotgun', 'no_huddle', 'qb_dropback', 'qb_kneel', 'qb_spike', 
    'qb_scramble', 'field_goal_result', 'kick_distance', 'extra_point_result', 
    'two_point_conv_result', 'td_player_name', 'td_player_id', 'total_home_score', 
    'total_away_score', 'posteam_score', 'defteam_score', 'score_differential', 
    'posteam_score_post', 'defteam_score_post', 'score_differential_post', 'ep', 
    'epa', 'wp', 'def_wp', 'home_wp', 'away_wp', 'wpa', 'home_wp_post', 
    'away_wp_post', 'vegas_wp', 'vegas_home_wp', 'safety', 'penalty', 'start_time', 
    'time_of_day', 'stadium', 'play_deleted', 'play_type_nfl', 'away_score', 
    'home_score', 'location', 'result', 'div_game', 'roof', 'surface', 'temp', 
    'wind', 'home_coach', 'away_coach', 'stadium_id', 'game_stadium'
]

pbp_df = spark.read.parquet(IN_PBP) \
    .filter(
        (col("down") == 4) & 
        (col("play_deleted") != 1) & 
        (col("play_type") != "no_play") & 
        (col("qb_kneel") != 1) & 
        (col("qb_spike") != 1)
    ).select(*pbp_cols)

# 2. Load Schedules
sch_cols = [
    'game_id', 'season', 'game_type', 'gameday', 'total', 'overtime', 'stadium_id',
    'gsis', 'pfr', 'away_qb_id', 
    'home_qb_id', 'away_qb_name', 'home_qb_name'
]
schedules_df = spark.read.parquet(IN_SCHEDULES).select(*sch_cols)
schedules_df = schedules_df.filter(~col("stadium_id").isin(NON_US_STADIUM_IDS))

# 3. Load Teams
teams_cols = [
    'team_abbr', 'team_name', 'team_id', 'team_conf', 'team_division', 
    'team_color', 'team_color2', 'team_logo_wikipedia'
]
teams_df = spark.read.parquet(IN_TEAMS).select(*teams_cols)


# --- Joins ---

# 1. Join PBP to Schedules
schedules_df2 = schedules_df.withColumnRenamed("stadium_id", "sched_stadium_id")

gold_df = pbp_df.join(schedules_df2, on="game_id", how="inner")

# 2. Join Weather on station_id and Gameday
gold_df = gold_df.withColumn("gameday_dt", to_date(col("gameday")))

weather_renamed = weather_avg_df.withColumnRenamed("stadium_id", "w_stadium_id")

gold_df = gold_df.join(
    weather_renamed,
    on=(col("sched_stadium_id") == col("w_stadium_id")) & (col("gameday_dt") == col("w_date")),
    how="left"
)

# 3. Final Fallback + Dome Logic
# If stadium is a dome, override weather to controlled settings
gold_df = gold_df.withColumn("final_temp", 
    when(col("roof").isin("dome", "closed"), 70.0)
    .otherwise(coalesce(col("avg_temp"), col("temp")))
)

gold_df = gold_df.withColumn("final_wind", 
    when(col("roof").isin("dome", "closed"), 0.0)
    .otherwise(coalesce(col("avg_wind"), col("wind")))
)

gold_df = gold_df.withColumn("final_precip", 
    when(col("roof").isin("dome", "closed"), 0.0)
    .otherwise(coalesce(col("avg_precip"), lit(0.0)))
)

# 4. Team Metadata Join
gold_df = gold_df.join(
    teams_df.withColumnRenamed("team_abbr", "posteam_abbr"), 
    gold_df.posteam == col("posteam_abbr"), 
    how="left"
)

# Save the final result
gold_df.write.mode("overwrite").parquet(GOLD_PATH)

print(f"Gold table successfully built with dome logic and weather fallback at: {GOLD_PATH}")

# games that exist in full schedules but not in your filtered schedules_df
schedules_all = spark.read.parquet(IN_SCHEDULES)  # or your original schedules read before filtering
sched_all_games = schedules_all.select("game_id").distinct()

# missing_due_to_filter = (sched_all_games
#     .join(schedules_df.select("game_id").distinct(), "game_id", "left_anti")
#     .join(unmatched_games, "game_id", "inner")
# )

# missing_due_to_filter.select("game_id").show(100, truncate=False)
# print("Unmatched games removed by filters:", missing_due_to_filter.count())

from pyspark.sql.functions import lit, lower, trim

# Normalize roof + dome flag
gold_df = gold_df.withColumn("roof_norm", lower(trim(col("roof"))))
is_dome = col("roof_norm").rlike("dome|closed")

# Cast PBP weather to numeric (often strings)
gold_df = gold_df.withColumn("temp_num", col("temp").cast("double")) \
                 .withColumn("wind_num", col("wind").cast("double"))

# Final weather: NOAA -> PBP -> neutral baseline defaults
gold_df = gold_df.withColumn(
    "final_temp",
    when(is_dome, lit(70.0)).otherwise(coalesce(col("avg_temp"), col("temp_num"), lit(70.0)))
).withColumn(
    "final_wind",
    when(is_dome, lit(0.0)).otherwise(coalesce(col("avg_wind"), col("wind_num"), lit(5.0)))
).withColumn(
    "final_precip",
    when(is_dome, lit(0.0)).otherwise(coalesce(col("avg_precip"), lit(0.0)))
)

from pyspark.sql.functions import count, sum as fsum, when, col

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
print("NOAA temp coverage %:", cov["rows_with_noaa_temp"] / cov["rows"])
print("Final temp coverage %:", cov["rows_with_final_temp"] / cov["rows"])

CURATED_BUCKET = "msba405-btp-curated"
GOLD_PATH = f"gs://{CURATED_BUCKET}/gold/gold_pbp_weather_4th_down"

gold_df.write.mode("overwrite").parquet(GOLD_PATH)

# spark.read.parquet(GOLD_PATH).printSchema()

spark.stop()

