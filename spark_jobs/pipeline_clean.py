from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, substring, concat_ws, last
from pyspark.sql.types import IntegerType, FloatType, BooleanType
from pyspark.sql.window import Window
from pyspark.sql.functions import col, expr

# ==============================================================================
# CONFIGURATION: GCP BUCKET & FILE PATHS
# Update your bucket name here to re-route the entire pipeline
# ==============================================================================
BUCKET_NAME = "msba405-btp-raw-west1"

# Input Paths (Bronze Layer)
BRONZE_BASE         = f"gs://{BUCKET_NAME}/bronze"
IN_OFFICIALS        = f"{BRONZE_BASE}/dimensions/officials.csv"
IN_TEAMS            = f"{BRONZE_BASE}/dimensions/teams.csv"
IN_ROSTERS          = f"{BRONZE_BASE}/dimensions/rosters.csv"
IN_PLAYERS          = f"{BRONZE_BASE}/dimensions/players.csv"

IN_DEPTH_CHARTS     = f"{BRONZE_BASE}/depth_charts"
IN_INJURIES         = f"{BRONZE_BASE}/injuries"
IN_NEXTGEN_STATS    = f"{BRONZE_BASE}/nextgen_stats"
IN_PARTICIPATION    = f"{BRONZE_BASE}/participation"
IN_PLAYER_STATS     = f"{BRONZE_BASE}/player_stats"
IN_ROSTERS_WEEKLY   = f"{BRONZE_BASE}/rosters_weekly"
IN_SCHEDULES        = f"{BRONZE_BASE}/schedules"
IN_SNAP_COUNTS      = f"{BRONZE_BASE}/snap_counts"
IN_TEAM_STATS       = f"{BRONZE_BASE}/team_stats"
IN_PLAY_BY_PLAY     = f"{BRONZE_BASE}/pbp"

# Output Paths (Silver Layer)
SILVER_BASE         = f"gs://{BUCKET_NAME}/silver"
OUT_OFFICIALS       = f"{SILVER_BASE}/cleaned_officials"
OUT_TEAMS           = f"{SILVER_BASE}/cleaned_teams"
OUT_ROSTERS         = f"{SILVER_BASE}/cleaned_rosters"
OUT_PLAYERS         = f"{SILVER_BASE}/cleaned_players"

OUT_DEPTH_CHARTS    = f"{SILVER_BASE}/cleaned_depth_charts"
OUT_INJURIES        = f"{SILVER_BASE}/cleaned_injuries"
OUT_NEXTGEN_STATS   = f"{SILVER_BASE}/cleaned_nextgen_stats"
OUT_PARTICIPATION   = f"{SILVER_BASE}/cleaned_participation"
OUT_PLAYER_STATS    = f"{SILVER_BASE}/cleaned_player_stats"
OUT_ROSTERS_WEEKLY  = f"{SILVER_BASE}/cleaned_rosters_weekly"
OUT_SCHEDULES       = f"{SILVER_BASE}/cleaned_schedules"
OUT_SNAP_COUNTS     = f"{SILVER_BASE}/cleaned_snap_counts"
OUT_TEAM_STATS      = f"{SILVER_BASE}/cleaned_team_stats"
OUT_PLAY_BY_PLAY    = f"{SILVER_BASE}/cleaned_pbp"


# 1. Initialize Spark Session with more memory for local processing
spark = SparkSession.builder \
    .appName("NFL_Bronze_to_Silver_Pipeline") \
    .config("spark.driver.memory", "8g") \
    .config("spark.executor.memory", "8g") \
    .getOrCreate()


print("--- CLEANING DIMENSION TABLES ---")

# 1. Officials Table
# Read the file
officials_df = spark.read.csv(IN_OFFICIALS, header=True, inferSchema=True)

# Cast the ID to a string BEFORE filling
officials_df = officials_df.withColumn("official_id", col("official_id").cast("string"))
officials_df = officials_df.na.fill({"official_id": "UNKNOWN"})
officials_df.write.mode("overwrite").parquet(OUT_OFFICIALS)

# 2. Teams Table
teams_df = spark.read.csv(IN_TEAMS, header=True, inferSchema=True)
teams_df = teams_df.na.fill({
    "team_color3": "#000000",
    "team_color4": "#000000"
})
teams_df.write.mode("overwrite").parquet(OUT_TEAMS)

# 3. Rosters Table
rosters_df = spark.read.csv(IN_ROSTERS, header=True, inferSchema=True)

# Cast columns to their proper types BEFORE filling
rosters_df = rosters_df.withColumn("jersey_number", col("jersey_number").cast("integer")) \
                       .withColumn("birth_date", col("birth_date").cast("string")) \
                       .withColumn("height", col("height").cast("string"))

# Fill null values
rosters_df = rosters_df.na.fill({"jersey_number": -1}) \
                       .na.fill({
                           "height": "UNKNOWN", 
                           "birth_date": "UNKNOWN", 
                           "college": "UNKNOWN",
                           "draft_club": "UNDRAFTED",
                           "draft_number": 0
                       })
rosters_df.write.mode("overwrite").parquet(OUT_ROSTERS)

# 4. Players Table
players_df = spark.read.csv(IN_PLAYERS, header=True, inferSchema=True)

# Cast all the ID columns to strings first
id_columns = ["nfl_id", "pfr_id", "pff_id", "otc_id", "espn_id"]
for c in id_columns:
    players_df = players_df.withColumn(c, col(c).cast("string"))

players_df = players_df.na.fill({
    "draft_team": "UNDRAFTED",
    "draft_year": 0,
    "draft_round": 0,
    "draft_pick": 0,
    "jersey_number": -1,
    "pff_status": "UNKNOWN",
    "ngs_status": "UNKNOWN",
    "nfl_id": "UNKNOWN",
    "pfr_id": "UNKNOWN",
    "pff_id": "UNKNOWN",
    "otc_id": "UNKNOWN",
    "espn_id": "UNKNOWN"
})
players_df.write.mode("overwrite").parquet(OUT_PLAYERS)


print("--- CLEANING CORE TABLES ---")

# 5. Depth Charts
depth_charts_df = spark.read.csv(IN_DEPTH_CHARTS, header=True, inferSchema=True)
depth_charts_df = depth_charts_df.dropDuplicates() \
    .na.fill({"week": 0, "jersey_number": -1, "elias_id": "UNKNOWN"}) \
    .withColumn("week", col("week").cast(IntegerType())) \
    .withColumn("jersey_number", col("jersey_number").cast(IntegerType()))

depth_charts_df = depth_charts_df.withColumn(
    "club_code",
    when(col("club_code") == "SD", "LAC")
    .when(col("club_code") == "STL", "LAR")
    .when(col("club_code") == "OAK", "LV")
    .otherwise(col("club_code"))
)
depth_charts_df.write.mode("overwrite").parquet(OUT_DEPTH_CHARTS)

# 9. Player Stats
player_stats_df = spark.read.csv(IN_PLAYER_STATS, header=True, inferSchema=True)
player_stats_df = player_stats_df.na.fill({
    "player_display_name": "UNKNOWN", "headshot_url": "UNKNOWN", 
    "position": "UNKNOWN", "position_group": "UNKNOWN",
    "fg_blocked_list": "NONE", "fg_missed_list": "NONE", "fg_made_list": "NONE"
})
ps_numeric = [f.name for f in player_stats_df.schema.fields if isinstance(f.dataType, (IntegerType, FloatType))]
player_stats_df = player_stats_df.na.fill({c: 0.0 for c in ps_numeric})
player_stats_df.write.mode("overwrite").parquet(OUT_PLAYER_STATS)

# 10. Rosters Weekly
rw_df = spark.read.csv(IN_ROSTERS_WEEKLY, header=True, inferSchema=True)

# List of all columns that get filled with "UNKNOWN" but might be inferred as dates or numbers
string_columns = [
    "height", "weight", "birth_date", "college",
    "yahoo_id", "fantasy_data_id", "sleeper_id", 
    "espn_id", "pff_id", "pfr_id", "sportradar_id", 
    "rotowire_id", "gsis_it_id", "gsis_id"
]

# Cast them all to strings first
for c in string_columns:
    if c in rw_df.columns:  # Quick check to ensure the column exists
        rw_df = rw_df.withColumn(c, col(c).cast("string"))

# Now it is safe to fill
rw_df = rw_df.na.fill({
    "draft_club": "UNDRAFTED", "draft_number": 0,
    "height": "UNKNOWN", "weight": "UNKNOWN", "college": "UNKNOWN", 
    "birth_date": "UNKNOWN", "headshot_url": "UNKNOWN", 
    "depth_chart_position": "UNKNOWN", "ngs_position": "UNKNOWN",
    "yahoo_id": "UNKNOWN", "fantasy_data_id": "UNKNOWN", "sleeper_id": "UNKNOWN", 
    "espn_id": "UNKNOWN", "pff_id": "UNKNOWN", "pfr_id": "UNKNOWN", 
    "sportradar_id": "UNKNOWN", "rotowire_id": "UNKNOWN", "gsis_it_id": "UNKNOWN", "gsis_id": "UNKNOWN"
})
rw_df.write.mode("overwrite").parquet(OUT_ROSTERS_WEEKLY)

# 13. Schedules
schedules_df = spark.read.csv(IN_SCHEDULES, header=True, inferSchema=True)

# Cast ID columns to strings before filling with "UNKNOWN"
schedules_df = schedules_df.withColumn("nfl_detail_id", col("nfl_detail_id").cast("string")) \
                           .withColumn("ftn", col("ftn").cast("string"))

schedules_df = schedules_df.na.fill({"nfl_detail_id": "UNKNOWN", "ftn": "UNKNOWN"})

# Handle betting odds types
odds_cols = ['away_moneyline', 'home_moneyline', 'away_spread_odds', 'home_spread_odds', 'under_odds', 'over_odds']
for c in odds_cols:
    if c in schedules_df.columns:
        if isinstance(schedules_df.schema[c].dataType, (IntegerType, FloatType)):
            schedules_df = schedules_df.na.fill({c: 0.0})
        else:
            schedules_df = schedules_df.na.fill({c: "N/A"})
schedules_df.write.mode("overwrite").parquet(OUT_SCHEDULES)

# 14. Play by Play
pbp_df = spark.read.csv(IN_PLAY_BY_PLAY, header=True, inferSchema=True)
pbp_df = pbp_df.na.fill({
    "down": 0, "ydstogo": 0, "pass_location": "N/A", 
    "run_location": "N/A", "run_gap": "N/A"
}).withColumn("down", col("down").cast(IntegerType())) \
  .withColumn("ydstogo", col("ydstogo").cast(IntegerType()))

# Score differential forward fill using a Window
window_spec = Window.partitionBy("game_id").orderBy("play_id").rowsBetween(Window.unboundedPreceding, 0)
pbp_df = pbp_df.withColumn("score_differential", last("score_differential", ignorenulls=True).over(window_spec))
pbp_df = pbp_df.na.fill({"score_differential": 0.0})

# Fill numerics and EPA/WPA probabilities with 0.0
pbp_numeric_cols = ['air_yards', 'yards_after_catch', 'kick_distance', 'yards_gained', 'pass_length']
pbp_epa_wpa = ['no_score_prob', 'opp_fg_prob', 'opp_safety_prob', 'opp_td_prob', 'fg_prob', 'safety_prob', 
'td_prob', 'extra_point_prob', 'two_point_conversion_prob', 'epa', 'total_home_epa', 'total_away_epa', 
'total_home_rush_epa', 'total_away_rush_epa', 'total_home_pass_epa', 'total_away_pass_epa', 'air_epa', 
'yac_epa', 'comp_air_epa', 'comp_yac_epa', 'total_home_comp_air_epa', 'total_away_comp_air_epa', 
'total_home_comp_yac_epa', 'total_away_comp_yac_epa', 'total_home_raw_air_epa', 'total_away_raw_air_epa',
 'total_home_raw_yac_epa', 'total_away_raw_yac_epa', 'wpa', 'vegas_wpa', 'vegas_home_wpa', 
 'total_home_rush_wpa', 'total_away_rush_wpa', 'total_home_pass_wpa', 'total_away_pass_wpa', 
 'air_wpa', 'yac_wpa', 'comp_air_wpa', 'comp_yac_wpa', 'total_home_comp_air_wpa', 
 'total_away_comp_air_wpa', 'total_home_comp_yac_wpa', 'total_away_comp_yac_wpa', 'total_home_raw_air_wpa', 
 'total_away_raw_air_wpa', 'total_home_raw_yac_wpa', 'total_away_raw_yac_wpa', 'qb_epa', 'xyac_epa']
pbp_fill_dict = {c: 0.0 for c in pbp_numeric_cols + pbp_epa_wpa}
pbp_df = pbp_df.na.fill(pbp_fill_dict)

pbp_df.write.mode("overwrite").parquet(OUT_PLAY_BY_PLAY)



print("--- CLEANING ADDTIONAL TABLES (Not have all year data) ---")

# 6. Injuries
injuries_df = spark.read.csv(IN_INJURIES, header=True, inferSchema=True)

# Use TRY_CAST to force garbage text to become NULL without crashing
injuries_df = injuries_df.withColumn("season", expr("TRY_CAST(season AS FLOAT)").cast("integer")) \
                         .withColumn("week", expr("TRY_CAST(week AS FLOAT)").cast("integer"))

# Now it is completely safe to fill the nulls
injuries_df = injuries_df.na.fill({
    "report_primary_injury": "Not Listed", 
    "report_status": "Not Listed",
    "report_secondary_injury": "NONE", 
    "practice_secondary_injury": "NONE",
    "season": 0, 
    "week": 0
})

# Dropping the date_modified column
injuries_df = injuries_df.drop("date_modified")

injuries_df.write.mode("overwrite").parquet(OUT_INJURIES)

# 7. Next Gen Stats
ngs_df = spark.read.csv(IN_NEXTGEN_STATS, header=True, inferSchema=True)
ngs_df = ngs_df.withColumn(
    "player_short_name",
    when(col("player_short_name").isNull(), concat_ws(".", substring(col("player_first_name"), 1, 1), col("player_last_name")))
    .otherwise(col("player_short_name"))
).na.fill({"team_abbr": "UNKNOWN"})
# Fill numeric gaps with 0.0
ngs_numeric = [f.name for f in ngs_df.schema.fields if isinstance(f.dataType, (IntegerType, FloatType))]
ngs_df = ngs_df.na.fill({c: 0.0 for c in ngs_numeric})
ngs_df.write.mode("overwrite").parquet(OUT_NEXTGEN_STATS)

# 8. Participation
participation_df = spark.read.csv(IN_PARTICIPATION, header=True, inferSchema=True)

participation_df = participation_df.na.fill({
    "possession_team": "UNKNOWN", 
    "offense_formation": "UNKNOWN", 
    "offense_personnel": "UNKNOWN", 
    "defense_personnel": "UNKNOWN", 
    "defense_man_zone_type": "UNKNOWN", 
    "defense_coverage_type": "UNKNOWN",
    "route": "RUN_OR_ST", 
    "defenders_in_box": 0, 
    "number_of_pass_rushers": 0,
    "ngs_air_yards": 0.0, 
    "time_to_throw": 0.0, 
    "was_pressure": False,
    # Replaced the missing columns with the actual columns present in the dataset:
    "offense_players": "NOT_TRACKED", 
    "defense_players": "NOT_TRACKED" 
})
participation_df.write.mode("overwrite").parquet(OUT_PARTICIPATION)

# 11. Snap Counts
# Spark automatically handles the empty file from 2012 by returning an empty result set for it!
snap_counts_df = spark.read.csv(IN_SNAP_COUNTS, header=True, inferSchema=True)
snap_counts_df.write.mode("overwrite").parquet(OUT_SNAP_COUNTS)

# 12. Team Stats
team_stats_df = spark.read.csv(IN_TEAM_STATS, header=True, inferSchema=True)
team_stats_df = team_stats_df.na.fill({"fg_blocked_list": "NONE", "fg_missed_list": "NONE", "fg_made_list": "NONE"})
ts_numeric = [f.name for f in team_stats_df.schema.fields if isinstance(f.dataType, (IntegerType, FloatType))]
team_stats_df = team_stats_df.na.fill({c: 0.0 for c in ts_numeric})
team_stats_df.write.mode("overwrite").parquet(OUT_TEAM_STATS)


# --- ADD THIS TO YOUR SILVER PIPELINE ---

print("--- CLEANING WEATHER DATA ---")

# 1. Define the input path for the nested state/station folders
# Spark is amazing here: it will recursively crawl all those folders for you
IN_WEATHER_RAW = f"gs://{BUCKET_NAME}/bronze/weather/"
OUT_WEATHER_SILVER = f"{SILVER_BASE}/cleaned_weather_master"

# 2. Read the raw weather CSVs
# We use inferSchema because weather data has specific floats and integers
weather_df = spark.read.csv(IN_WEATHER_RAW, header=True, inferSchema=True)

# 3. Apply Cleaning Logic
# PRCP (Precipitation): If it's null, it almost always means 0.0 (no rain/snow)
weather_df = weather_df.na.fill({"PRCP": 0.0})

# TMAX/TMIN: Do NOT fill these with 0. 
# We want to keep them as Null so they don't skew your averages later.
# We just need to ensure the DATE is in a consistent format
weather_df = weather_df.withColumn("DATE", col("DATE").cast("string"))

# 4. Save to Silver as Parquet
# This converts the messy CSV folders into one optimized, searchable format
weather_df.write.mode("overwrite").parquet(OUT_WEATHER_SILVER)

print("Weather Silver layer complete.")

weather_b = spark.read.option("header", True).csv(f"{BRONZE_BASE}/bridge_stadium_station.csv")

OUT_WEATHER_MAPPER_B_SILVER = 'gs://msba405-btp-raw-west1/silver/cleaned_weather_bridge_mapper'

spark_weather_mapper_bridge = weather_b

spark_weather_mapper_bridge.write.mode("overwrite").parquet(OUT_WEATHER_MAPPER_B_SILVER)
print("Weather Silver layer complete.")


spark.stop()