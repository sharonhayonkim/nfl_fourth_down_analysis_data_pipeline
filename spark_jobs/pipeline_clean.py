from pathlib import Path
import shutil

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, substring, concat_ws, last, expr
from pyspark.sql.types import IntegerType, FloatType
from pyspark.sql.window import Window


# ==============================================================================
# LOCAL PROJECT PATHS
# Expected structure:
# team2/
#   bronze/
#   silver/
#   spark_jobs/
#       pipeline_clean.py
# ==============================================================================
PROJECT_ROOT = Path(__file__).resolve().parents[1]
BRONZE_BASE = PROJECT_ROOT / "bronze"
SILVER_BASE = PROJECT_ROOT / "silver"

SILVER_BASE.mkdir(parents=True, exist_ok=True)


def local_str(path_obj: Path) -> str:
    """Normal local absolute path string."""
    return str(path_obj.resolve())


def spark_path(path_obj: Path) -> str:
    """
    Proper Spark path for local Windows.
    Converts C:\\... to file:///C:/...
    """
    return path_obj.resolve().as_uri()


def assert_exists(path_obj: Path, label: str) -> None:
    if not path_obj.exists():
        raise FileNotFoundError(f"{label} not found: {path_obj}")


def safe_delete_dir(path_obj: Path) -> None:
    """Delete parquet output directory before overwrite to avoid Windows issues."""
    if path_obj.exists():
        shutil.rmtree(path_obj, ignore_errors=True)


def write_parquet(df, out_path: Path) -> None:
    safe_delete_dir(out_path)
    df.write.mode("overwrite").parquet(spark_path(out_path))


# ------------------------------------------------------------------------------
# Input Paths (Bronze Layer)
# ------------------------------------------------------------------------------
IN_OFFICIALS = BRONZE_BASE / "dimensions" / "officials.csv"
IN_TEAMS = BRONZE_BASE / "dimensions" / "teams.csv"
IN_ROSTERS = BRONZE_BASE / "dimensions" / "rosters.csv"
IN_PLAYERS = BRONZE_BASE / "dimensions" / "players.csv"

IN_DEPTH_CHARTS = BRONZE_BASE / "depth_charts"
IN_INJURIES = BRONZE_BASE / "injuries"
IN_NEXTGEN_STATS = BRONZE_BASE / "nextgen_stats"
IN_PARTICIPATION = BRONZE_BASE / "participation"
IN_PLAYER_STATS = BRONZE_BASE / "player_stats"
IN_ROSTERS_WEEKLY = BRONZE_BASE / "rosters_weekly"
IN_SCHEDULES = BRONZE_BASE / "schedules"
IN_SNAP_COUNTS = BRONZE_BASE / "snap_counts"
IN_TEAM_STATS = BRONZE_BASE / "team_stats"
IN_PLAY_BY_PLAY = BRONZE_BASE / "pbp"

IN_WEATHER_RAW = BRONZE_BASE / "weather"
IN_WEATHER_BRIDGE = BRONZE_BASE / "bridge_stadium_station.csv"

# ------------------------------------------------------------------------------
# Output Paths (Silver Layer)
# ------------------------------------------------------------------------------
OUT_OFFICIALS = SILVER_BASE / "cleaned_officials"
OUT_TEAMS = SILVER_BASE / "cleaned_teams"
OUT_ROSTERS = SILVER_BASE / "cleaned_rosters"
OUT_PLAYERS = SILVER_BASE / "cleaned_players"

OUT_DEPTH_CHARTS = SILVER_BASE / "cleaned_depth_charts"
OUT_INJURIES = SILVER_BASE / "cleaned_injuries"
OUT_NEXTGEN_STATS = SILVER_BASE / "cleaned_nextgen_stats"
OUT_PARTICIPATION = SILVER_BASE / "cleaned_participation"
OUT_PLAYER_STATS = SILVER_BASE / "cleaned_player_stats"
OUT_ROSTERS_WEEKLY = SILVER_BASE / "cleaned_rosters_weekly"
OUT_SCHEDULES = SILVER_BASE / "cleaned_schedules"
OUT_SNAP_COUNTS = SILVER_BASE / "cleaned_snap_counts"
OUT_TEAM_STATS = SILVER_BASE / "cleaned_team_stats"
OUT_PLAY_BY_PLAY = SILVER_BASE / "cleaned_pbp"

OUT_WEATHER_SILVER = SILVER_BASE / "cleaned_weather_master"
OUT_WEATHER_MAPPER_B_SILVER = SILVER_BASE / "cleaned_weather_bridge_mapper"

# ------------------------------------------------------------------------------
# Validate required inputs
# ------------------------------------------------------------------------------
required_paths = [
    (IN_OFFICIALS, "officials.csv"),
    (IN_TEAMS, "teams.csv"),
    (IN_ROSTERS, "rosters.csv"),
    (IN_PLAYERS, "players.csv"),
    (IN_DEPTH_CHARTS, "depth_charts"),
    (IN_INJURIES, "injuries"),
    (IN_NEXTGEN_STATS, "nextgen_stats"),
    (IN_PARTICIPATION, "participation"),
    (IN_PLAYER_STATS, "player_stats"),
    (IN_ROSTERS_WEEKLY, "rosters_weekly"),
    (IN_SCHEDULES, "schedules"),
    (IN_SNAP_COUNTS, "snap_counts"),
    (IN_TEAM_STATS, "team_stats"),
    (IN_PLAY_BY_PLAY, "pbp"),
    (IN_WEATHER_RAW, "weather"),
    (IN_WEATHER_BRIDGE, "bridge_stadium_station.csv"),
]

for path_obj, label in required_paths:
    assert_exists(path_obj, label)

print(f"PROJECT_ROOT: {local_str(PROJECT_ROOT)}")
print(f"BRONZE_BASE:  {local_str(BRONZE_BASE)}")
print(f"SILVER_BASE:  {local_str(SILVER_BASE)}")

# ------------------------------------------------------------------------------
# Spark Session
# ------------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("NFL_Bronze_to_Silver_Pipeline")
    .config("spark.driver.memory", "8g")
    .config("spark.executor.memory", "8g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("--- CLEANING DIMENSION TABLES ---")

# 1. Officials
officials_df = spark.read.csv(spark_path(IN_OFFICIALS), header=True, inferSchema=True)
officials_df = officials_df.withColumn("official_id", col("official_id").cast("string"))
officials_df = officials_df.na.fill({"official_id": "UNKNOWN"})
write_parquet(officials_df, OUT_OFFICIALS)

# 2. Teams
teams_df = spark.read.csv(spark_path(IN_TEAMS), header=True, inferSchema=True)
teams_df = teams_df.na.fill({
    "team_color3": "#000000",
    "team_color4": "#000000"
})
write_parquet(teams_df, OUT_TEAMS)

# 3. Rosters
rosters_df = spark.read.csv(spark_path(IN_ROSTERS), header=True, inferSchema=True)
rosters_df = (
    rosters_df.withColumn("jersey_number", col("jersey_number").cast("integer"))
              .withColumn("birth_date", col("birth_date").cast("string"))
              .withColumn("height", col("height").cast("string"))
)
rosters_df = (
    rosters_df.na.fill({"jersey_number": -1})
              .na.fill({
                  "height": "UNKNOWN",
                  "birth_date": "UNKNOWN",
                  "college": "UNKNOWN",
                  "draft_club": "UNDRAFTED",
                  "draft_number": 0
              })
)
write_parquet(rosters_df, OUT_ROSTERS)

# 4. Players
players_df = spark.read.csv(spark_path(IN_PLAYERS), header=True, inferSchema=True)

id_columns = ["nfl_id", "pfr_id", "pff_id", "otc_id", "espn_id"]
for c in id_columns:
    if c in players_df.columns:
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
write_parquet(players_df, OUT_PLAYERS)

print("--- CLEANING CORE TABLES ---")

# 5. Depth Charts
depth_charts_df = spark.read.csv(spark_path(IN_DEPTH_CHARTS), header=True, inferSchema=True)
depth_charts_df = (
    depth_charts_df.dropDuplicates()
                   .na.fill({"week": 0, "jersey_number": -1, "elias_id": "UNKNOWN"})
                   .withColumn("week", col("week").cast(IntegerType()))
                   .withColumn("jersey_number", col("jersey_number").cast(IntegerType()))
)
depth_charts_df = depth_charts_df.withColumn(
    "club_code",
    when(col("club_code") == "SD", "LAC")
    .when(col("club_code") == "STL", "LAR")
    .when(col("club_code") == "OAK", "LV")
    .otherwise(col("club_code"))
)
write_parquet(depth_charts_df, OUT_DEPTH_CHARTS)

# 9. Player Stats
player_stats_df = spark.read.csv(spark_path(IN_PLAYER_STATS), header=True, inferSchema=True)
player_stats_df = player_stats_df.na.fill({
    "player_display_name": "UNKNOWN",
    "headshot_url": "UNKNOWN",
    "position": "UNKNOWN",
    "position_group": "UNKNOWN",
    "fg_blocked_list": "NONE",
    "fg_missed_list": "NONE",
    "fg_made_list": "NONE"
})
ps_numeric = [
    f.name for f in player_stats_df.schema.fields
    if isinstance(f.dataType, (IntegerType, FloatType))
]
player_stats_df = player_stats_df.na.fill({c: 0.0 for c in ps_numeric})
write_parquet(player_stats_df, OUT_PLAYER_STATS)

# 10. Rosters Weekly
rw_df = spark.read.csv(spark_path(IN_ROSTERS_WEEKLY), header=True, inferSchema=True)

string_columns = [
    "height", "weight", "birth_date", "college",
    "yahoo_id", "fantasy_data_id", "sleeper_id",
    "espn_id", "pff_id", "pfr_id", "sportradar_id",
    "rotowire_id", "gsis_it_id", "gsis_id"
]

for c in string_columns:
    if c in rw_df.columns:
        rw_df = rw_df.withColumn(c, col(c).cast("string"))

rw_df = rw_df.na.fill({
    "draft_club": "UNDRAFTED",
    "draft_number": 0,
    "height": "UNKNOWN",
    "weight": "UNKNOWN",
    "college": "UNKNOWN",
    "birth_date": "UNKNOWN",
    "headshot_url": "UNKNOWN",
    "depth_chart_position": "UNKNOWN",
    "ngs_position": "UNKNOWN",
    "yahoo_id": "UNKNOWN",
    "fantasy_data_id": "UNKNOWN",
    "sleeper_id": "UNKNOWN",
    "espn_id": "UNKNOWN",
    "pff_id": "UNKNOWN",
    "pfr_id": "UNKNOWN",
    "sportradar_id": "UNKNOWN",
    "rotowire_id": "UNKNOWN",
    "gsis_it_id": "UNKNOWN",
    "gsis_id": "UNKNOWN"
})
write_parquet(rw_df, OUT_ROSTERS_WEEKLY)

# 13. Schedules
schedules_df = spark.read.csv(spark_path(IN_SCHEDULES), header=True, inferSchema=True)

if "nfl_detail_id" in schedules_df.columns:
    schedules_df = schedules_df.withColumn("nfl_detail_id", col("nfl_detail_id").cast("string"))
if "ftn" in schedules_df.columns:
    schedules_df = schedules_df.withColumn("ftn", col("ftn").cast("string"))

fill_map = {}
if "nfl_detail_id" in schedules_df.columns:
    fill_map["nfl_detail_id"] = "UNKNOWN"
if "ftn" in schedules_df.columns:
    fill_map["ftn"] = "UNKNOWN"
if fill_map:
    schedules_df = schedules_df.na.fill(fill_map)

odds_cols = [
    "away_moneyline", "home_moneyline",
    "away_spread_odds", "home_spread_odds",
    "under_odds", "over_odds"
]
for c in odds_cols:
    if c in schedules_df.columns:
        try:
            dtype = schedules_df.schema[c].dataType
            if isinstance(dtype, (IntegerType, FloatType)):
                schedules_df = schedules_df.na.fill({c: 0.0})
            else:
                schedules_df = schedules_df.na.fill({c: "N/A"})
        except Exception:
            schedules_df = schedules_df.na.fill({c: "N/A"})

write_parquet(schedules_df, OUT_SCHEDULES)

# 14. Play by Play
pbp_df = spark.read.csv(spark_path(IN_PLAY_BY_PLAY), header=True, inferSchema=True)
pbp_df = (
    pbp_df.na.fill({
        "down": 0,
        "ydstogo": 0,
        "pass_location": "N/A",
        "run_location": "N/A",
        "run_gap": "N/A"
    })
    .withColumn("down", col("down").cast(IntegerType()))
    .withColumn("ydstogo", col("ydstogo").cast(IntegerType()))
)

window_spec = Window.partitionBy("game_id").orderBy("play_id").rowsBetween(Window.unboundedPreceding, 0)
pbp_df = pbp_df.withColumn(
    "score_differential",
    last("score_differential", ignorenulls=True).over(window_spec)
)
pbp_df = pbp_df.na.fill({"score_differential": 0.0})

pbp_numeric_cols = [
    "air_yards", "yards_after_catch", "kick_distance",
    "yards_gained", "pass_length"
]
pbp_epa_wpa = [
    "no_score_prob", "opp_fg_prob", "opp_safety_prob", "opp_td_prob", "fg_prob",
    "safety_prob", "td_prob", "extra_point_prob", "two_point_conversion_prob",
    "epa", "total_home_epa", "total_away_epa", "total_home_rush_epa",
    "total_away_rush_epa", "total_home_pass_epa", "total_away_pass_epa",
    "air_epa", "yac_epa", "comp_air_epa", "comp_yac_epa",
    "total_home_comp_air_epa", "total_away_comp_air_epa",
    "total_home_comp_yac_epa", "total_away_comp_yac_epa",
    "total_home_raw_air_epa", "total_away_raw_air_epa",
    "total_home_raw_yac_epa", "total_away_raw_yac_epa",
    "wpa", "vegas_wpa", "vegas_home_wpa", "total_home_rush_wpa",
    "total_away_rush_wpa", "total_home_pass_wpa", "total_away_pass_wpa",
    "air_wpa", "yac_wpa", "comp_air_wpa", "comp_yac_wpa",
    "total_home_comp_air_wpa", "total_away_comp_air_wpa",
    "total_home_comp_yac_wpa", "total_away_comp_yac_wpa",
    "total_home_raw_air_wpa", "total_away_raw_air_wpa",
    "total_home_raw_yac_wpa", "total_away_raw_yac_wpa",
    "qb_epa", "xyac_epa"
]
pbp_fill_dict = {c: 0.0 for c in pbp_numeric_cols + pbp_epa_wpa if c in pbp_df.columns}
pbp_df = pbp_df.na.fill(pbp_fill_dict)
write_parquet(pbp_df, OUT_PLAY_BY_PLAY)

print("--- CLEANING ADDITIONAL TABLES ---")

# 6. Injuries
injuries_df = spark.read.csv(spark_path(IN_INJURIES), header=True, inferSchema=True)

if "season" in injuries_df.columns:
    injuries_df = injuries_df.withColumn("season", expr("TRY_CAST(season AS FLOAT)").cast("integer"))
if "week" in injuries_df.columns:
    injuries_df = injuries_df.withColumn("week", expr("TRY_CAST(week AS FLOAT)").cast("integer"))

inj_fill = {
    "report_primary_injury": "Not Listed",
    "report_status": "Not Listed",
    "report_secondary_injury": "NONE",
    "practice_secondary_injury": "NONE",
    "season": 0,
    "week": 0
}
inj_fill = {k: v for k, v in inj_fill.items() if k in injuries_df.columns}
injuries_df = injuries_df.na.fill(inj_fill)

if "date_modified" in injuries_df.columns:
    injuries_df = injuries_df.drop("date_modified")

write_parquet(injuries_df, OUT_INJURIES)

# 7. Next Gen Stats
ngs_df = spark.read.csv(spark_path(IN_NEXTGEN_STATS), header=True, inferSchema=True)

if {"player_short_name", "player_first_name", "player_last_name"}.issubset(set(ngs_df.columns)):
    ngs_df = ngs_df.withColumn(
        "player_short_name",
        when(
            col("player_short_name").isNull(),
            concat_ws(".", substring(col("player_first_name"), 1, 1), col("player_last_name"))
        ).otherwise(col("player_short_name"))
    )

if "team_abbr" in ngs_df.columns:
    ngs_df = ngs_df.na.fill({"team_abbr": "UNKNOWN"})

ngs_numeric = [
    f.name for f in ngs_df.schema.fields
    if isinstance(f.dataType, (IntegerType, FloatType))
]
ngs_df = ngs_df.na.fill({c: 0.0 for c in ngs_numeric})
write_parquet(ngs_df, OUT_NEXTGEN_STATS)

# 8. Participation
participation_df = spark.read.csv(spark_path(IN_PARTICIPATION), header=True, inferSchema=True)

participation_fill = {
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
    "offense_players": "NOT_TRACKED",
    "defense_players": "NOT_TRACKED"
}
participation_fill = {k: v for k, v in participation_fill.items() if k in participation_df.columns}
participation_df = participation_df.na.fill(participation_fill)
write_parquet(participation_df, OUT_PARTICIPATION)

# 11. Snap Counts
snap_counts_df = spark.read.csv(spark_path(IN_SNAP_COUNTS), header=True, inferSchema=True)
write_parquet(snap_counts_df, OUT_SNAP_COUNTS)

# 12. Team Stats
team_stats_df = spark.read.csv(spark_path(IN_TEAM_STATS), header=True, inferSchema=True)

ts_fill = {
    "fg_blocked_list": "NONE",
    "fg_missed_list": "NONE",
    "fg_made_list": "NONE"
}
ts_fill = {k: v for k, v in ts_fill.items() if k in team_stats_df.columns}
team_stats_df = team_stats_df.na.fill(ts_fill)

ts_numeric = [
    f.name for f in team_stats_df.schema.fields
    if isinstance(f.dataType, (IntegerType, FloatType))
]
team_stats_df = team_stats_df.na.fill({c: 0.0 for c in ts_numeric})
write_parquet(team_stats_df, OUT_TEAM_STATS)

print("--- CLEANING WEATHER DATA ---")

weather_df = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .option("recursiveFileLookup", "true")
         .csv(spark_path(IN_WEATHER_RAW))
)

if "PRCP" in weather_df.columns:
    weather_df = weather_df.na.fill({"PRCP": 0.0})

if "DATE" in weather_df.columns:
    weather_df = weather_df.withColumn("DATE", col("DATE").cast("string"))

write_parquet(weather_df, OUT_WEATHER_SILVER)

weather_b = spark.read.option("header", True).csv(spark_path(IN_WEATHER_BRIDGE))
write_parquet(weather_b, OUT_WEATHER_MAPPER_B_SILVER)

spark.stop()
# print("Pipeline completed successfully.")