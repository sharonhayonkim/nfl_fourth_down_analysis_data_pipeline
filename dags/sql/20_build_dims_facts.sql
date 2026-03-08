-- ==========================================
-- 20_build_dims_facts.sql
-- FINAL VERSION
-- Keeps ALL 10 tables
-- Assumes Spark drops only:
--   two_point_conv_result, extra_point_result, field_goal_result
-- ==========================================

USE WAREHOUSE FOURTH_DOWN_WH;
USE DATABASE FOURTH_DOWN_DM;

CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS DIMENSIONS;
CREATE SCHEMA IF NOT EXISTS FACTS;

-- ---------------------------------------------------------
-- 0) NORMALIZE STAGING TABLE
--    Parquet-loaded Snowflake tables often have lowercase,
--    quoted, inconsistent types. This view standardizes them.
-- ---------------------------------------------------------
CREATE OR REPLACE VIEW FOURTH_DOWN_DM.STAGING.VW_FD_WIDE AS
SELECT
  -- season / game identifiers
  "season"::NUMBER(38,0)                           AS SEASON,
  "season_type"::STRING                            AS SEASON_TYPE,
  "game_id"::STRING                                AS GAME_ID,
  "play_id"::NUMBER(38,0)                          AS PLAY_ID,
  TO_DATE("game_date")                             AS GAME_DATE,
  "gameday"::STRING                                AS GAMEDAY,
  "week"::NUMBER(38,0)                             AS WEEK,
  "game_type"::STRING                              AS GAME_TYPE,

  -- teams / game metadata
  "home_team"::STRING                              AS HOME_TEAM,
  "away_team"::STRING                              AS AWAY_TEAM,
  "location"::STRING                               AS LOCATION,
  "stadium"::STRING                                AS STADIUM,
  "game_stadium"::STRING                           AS GAME_STADIUM,
  "stadium_id"::STRING                             AS STADIUM_ID,
  "surface"::STRING                                AS SURFACE,
  "roof_norm"::STRING                              AS ROOF_NORM,
  COALESCE("roof_bucket"::STRING, "roof_norm"::STRING, "roof"::STRING, 'UNKNOWN') AS ROOF_BUCKET,
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("div_game")), 0) >= 1, TRUE, FALSE)        AS DIV_GAME,

  -- team fields
  "team_id"::STRING                                AS TEAM_ID,
  "team_name"::STRING                              AS TEAM_NAME,
  "posteam_type"::STRING                           AS POSTEAM_TYPE,
  "posteam_abbr"::STRING                           AS POSTEAM_ABBR,
  "team_conf"::STRING                              AS TEAM_CONF,
  "team_division"::STRING                          AS TEAM_DIVISION,
  "team_color"::STRING                             AS TEAM_COLOR,
  "team_color2"::STRING                            AS TEAM_COLOR2,

  -- situation fields
  "down"::NUMBER(38,0)                             AS DOWN,
  "ydstogo"::NUMBER(38,0)                          AS YDSTOGO,
  "ydstogo_bucket"::STRING                         AS YDSTOGO_BUCKET,
  "yardline_100"::NUMBER(38,0)                     AS YARDLINE_100,
  "field_position_bucket"::STRING                  AS FIELD_POSITION_BUCKET,
  IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("goal_to_go")), 0) >= 1, TRUE, FALSE)      AS GOAL_TO_GO,
  "qtr"::NUMBER(38,0)                              AS QTR,
  "score_differential"::NUMBER(38,0)               AS SCORE_DIFFERENTIAL,
  "score_state_bucket"::STRING                     AS SCORE_STATE_BUCKET,
  "game_phase_bucket"::STRING                      AS GAME_PHASE_BUCKET,

  -- weather
  "final_temp"::FLOAT                              AS FINAL_TEMP,
  "final_wind"::FLOAT                              AS FINAL_WIND,
  "final_precip"::FLOAT                            AS FINAL_PRECIP,
  "temp_bucket"::STRING                            AS TEMP_BUCKET,
  "wind_bucket"::STRING                            AS WIND_BUCKET,
  "precip_bucket"::STRING                          AS PRECIP_BUCKET,

  -- player fields (KEPT)
  "td_player_id"::STRING                           AS TD_PLAYER_ID,
  "td_player_name"::STRING                         AS TD_PLAYER_NAME,

  -- play flags / measures
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("play_deleted")), 0) >= 1, TRUE, FALSE)    AS PLAY_DELETED,
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("is_punt")), 0) >= 1, TRUE, FALSE)         AS IS_PUNT,
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("is_fg_attempt")), 0) >= 1, TRUE, FALSE)   AS IS_FG_ATTEMPT,
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("is_go_attempt")), 0) >= 1, TRUE, FALSE)   AS IS_GO_ATTEMPT,
IFF(COALESCE(TRY_TO_NUMBER(TO_VARCHAR("is_conversion")), 0) >= 1, TRUE, FALSE)   AS IS_CONVERSION,
  "kick_distance"::NUMBER(38,0)                    AS KICK_DISTANCE,
  "yards_gained"::NUMBER(38,0)                     AS YARDS_GAINED,
  "epa"::FLOAT                                     AS EPA,
  "wp"::FLOAT                                      AS WP,
  "wpa"::FLOAT                                     AS WPA

FROM FOURTH_DOWN_DM.STAGING.FOURTH_DOWN_FEATURES_WIDE;

BEGIN;

-- ---------------------------------------------------------
-- 1) DIM_SEASON
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_SEASON AS
WITH s AS (
  SELECT DISTINCT
    SEASON,
    SEASON_TYPE
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE SEASON IS NOT NULL
)
SELECT
  ROW_NUMBER() OVER (ORDER BY SEASON, SEASON_TYPE) AS SEASON_KEY,
  SEASON,
  SEASON_TYPE
FROM s;

-- ---------------------------------------------------------
-- 2) DIM_TEAM
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_TEAM AS
WITH t AS (
  SELECT DISTINCT
    COALESCE(TEAM_ID, POSTEAM_ABBR) AS TEAM_NK,
    TEAM_ID,
    TEAM_NAME,
    POSTEAM_ABBR AS TEAM_ABBR,
    TEAM_CONF,
    TEAM_DIVISION,
    TEAM_COLOR,
    TEAM_COLOR2
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE COALESCE(TEAM_ID, POSTEAM_ABBR) IS NOT NULL
)
SELECT
  ROW_NUMBER() OVER (ORDER BY TEAM_NK) AS TEAM_KEY,
  TEAM_NK,
  TEAM_ID,
  TEAM_ABBR,
  TEAM_NAME,
  TEAM_CONF,
  TEAM_DIVISION,
  TEAM_COLOR,
  TEAM_COLOR2
FROM t;

-- ---------------------------------------------------------
-- 3) DIM_GAME
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME AS
WITH g AS (
  SELECT
    GAME_ID,
    MAX(GAME_DATE)     AS GAME_DATE,
    MAX(GAMEDAY)       AS GAMEDAY,
    MAX(SEASON)        AS SEASON,
    MAX(SEASON_TYPE)   AS SEASON_TYPE,
    MAX(WEEK)          AS WEEK,
    MAX(GAME_TYPE)     AS GAME_TYPE,
    MAX(HOME_TEAM)     AS HOME_TEAM,
    MAX(AWAY_TEAM)     AS AWAY_TEAM,
    MAX(LOCATION)      AS LOCATION,
    MAX(STADIUM)       AS STADIUM,
    MAX(GAME_STADIUM)  AS GAME_STADIUM,
    MAX(STADIUM_ID)    AS STADIUM_ID,
    MAX(SURFACE)       AS SURFACE,
    MAX(ROOF_NORM)     AS ROOF_NORM,
    MAX(ROOF_BUCKET)   AS ROOF_BUCKET,
    MAX(DIV_GAME)      AS DIV_GAME
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE GAME_ID IS NOT NULL
  GROUP BY GAME_ID
)
SELECT
  ROW_NUMBER() OVER (ORDER BY GAME_ID) AS GAME_KEY,
  GAME_ID,
  GAME_DATE,
  GAMEDAY,
  SEASON,
  SEASON_TYPE,
  WEEK,
  GAME_TYPE,
  HOME_TEAM,
  AWAY_TEAM,
  LOCATION,
  STADIUM,
  GAME_STADIUM,
  STADIUM_ID,
  SURFACE,
  ROOF_NORM,
  ROOF_BUCKET,
  DIV_GAME
FROM g;

-- ---------------------------------------------------------
-- 4) DIM_SITUATION
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_SITUATION AS
WITH s AS (
  SELECT DISTINCT
    DOWN,
    YDSTOGO,
    YDSTOGO_BUCKET,
    YARDLINE_100,
    FIELD_POSITION_BUCKET,
    GOAL_TO_GO,
    QTR,
    SCORE_DIFFERENTIAL,
    SCORE_STATE_BUCKET,
    GAME_PHASE_BUCKET
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE DOWN = 4
    AND COALESCE(PLAY_DELETED, FALSE) = FALSE
)
SELECT
  ROW_NUMBER() OVER (
    ORDER BY DOWN, YDSTOGO_BUCKET, FIELD_POSITION_BUCKET, QTR, SCORE_STATE_BUCKET, GAME_PHASE_BUCKET, GOAL_TO_GO
  ) AS SITUATION_KEY,
  DOWN,
  YDSTOGO,
  YDSTOGO_BUCKET,
  YARDLINE_100,
  FIELD_POSITION_BUCKET,
  GOAL_TO_GO,
  QTR,
  SCORE_DIFFERENTIAL,
  SCORE_STATE_BUCKET,
  GAME_PHASE_BUCKET
FROM s;

-- ---------------------------------------------------------
-- 5) DIM_WEATHER
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_WEATHER AS
WITH w AS (
  SELECT DISTINCT
    ROOF_BUCKET,
    FINAL_TEMP,
    FINAL_WIND,
    FINAL_PRECIP,
    TEMP_BUCKET,
    WIND_BUCKET,
    PRECIP_BUCKET
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE DOWN = 4
    AND COALESCE(PLAY_DELETED, FALSE) = FALSE
)
SELECT
  ROW_NUMBER() OVER (
    ORDER BY ROOF_BUCKET, TEMP_BUCKET, WIND_BUCKET, PRECIP_BUCKET
  ) AS WEATHER_KEY,
  ROOF_BUCKET,
  FINAL_TEMP,
  FINAL_WIND,
  FINAL_PRECIP,
  TEMP_BUCKET,
  WIND_BUCKET,
  PRECIP_BUCKET
FROM w;

-- ---------------------------------------------------------
-- 6) DIM_PLAYER
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_PLAYER AS
WITH p AS (
  SELECT DISTINCT
    TD_PLAYER_ID AS PLAYER_ID,
    TD_PLAYER_NAME AS PLAYER_NAME
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE TD_PLAYER_ID IS NOT NULL
)
SELECT
  ROW_NUMBER() OVER (ORDER BY PLAYER_ID) AS PLAYER_KEY,
  PLAYER_ID,
  PLAYER_NAME
FROM p;

-- ---------------------------------------------------------
-- 7) DIM_GAME_WEATHER
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME_WEATHER AS
WITH gw AS (
  SELECT
    GAME_ID,
    MAX(FINAL_TEMP)    AS FINAL_TEMP,
    MAX(FINAL_WIND)    AS FINAL_WIND,
    MAX(FINAL_PRECIP)  AS FINAL_PRECIP,
    MAX(TEMP_BUCKET)   AS TEMP_BUCKET,
    MAX(WIND_BUCKET)   AS WIND_BUCKET,
    MAX(PRECIP_BUCKET) AS PRECIP_BUCKET,
    MAX(ROOF_BUCKET)   AS ROOF_BUCKET
  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE GAME_ID IS NOT NULL
  GROUP BY GAME_ID
)
SELECT
  g.GAME_KEY,
  gw.GAME_ID,
  gw.FINAL_TEMP,
  gw.FINAL_WIND,
  gw.FINAL_PRECIP,
  gw.TEMP_BUCKET,
  gw.WIND_BUCKET,
  gw.PRECIP_BUCKET,
  gw.ROOF_BUCKET
FROM gw
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME g
  ON gw.GAME_ID = g.GAME_ID;

-- ---------------------------------------------------------
-- 8) FACT_FOURTH_DOWN
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN AS
WITH base AS (
  SELECT
    GAME_ID,
    PLAY_ID,
    SEASON,
    SEASON_TYPE,
    COALESCE(TEAM_ID, POSTEAM_ABBR) AS TEAM_NK,
    POSTEAM_ABBR,
    POSTEAM_TYPE,

    DOWN,
    YDSTOGO,
    YDSTOGO_BUCKET,
    YARDLINE_100,
    FIELD_POSITION_BUCKET,
    GOAL_TO_GO,
    QTR,
    SCORE_DIFFERENTIAL,
    SCORE_STATE_BUCKET,
    GAME_PHASE_BUCKET,

    ROOF_BUCKET,
    FINAL_TEMP,
    FINAL_WIND,
    FINAL_PRECIP,
    TEMP_BUCKET,
    WIND_BUCKET,
    PRECIP_BUCKET,

    IS_PUNT,
    IS_FG_ATTEMPT,
    IS_GO_ATTEMPT,
    IS_CONVERSION,
    KICK_DISTANCE,
    YARDS_GAINED,
    EPA,
    WP,
    WPA

  FROM FOURTH_DOWN_DM.STAGING.VW_FD_WIDE
  WHERE DOWN = 4
    AND COALESCE(PLAY_DELETED, FALSE) = FALSE
    AND GAME_ID IS NOT NULL
    AND PLAY_ID IS NOT NULL
)
SELECT
  ROW_NUMBER() OVER (ORDER BY b.GAME_ID, b.PLAY_ID) AS FOURTH_DOWN_KEY,

  g.GAME_KEY,
  t.TEAM_KEY,
  s.SEASON_KEY,
  si.SITUATION_KEY,
  we.WEATHER_KEY,
  b.POSTEAM_ABBR,
  b.POSTEAM_TYPE,

  b.GAME_ID,
  b.PLAY_ID,

  b.IS_GO_ATTEMPT,
  b.IS_PUNT,
  b.IS_FG_ATTEMPT,
  b.IS_CONVERSION,
  b.KICK_DISTANCE,
  b.YARDS_GAINED,
  b.EPA,
  b.WP,
  b.WPA
FROM base b
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_GAME g
  ON b.GAME_ID = g.GAME_ID
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_SEASON s
  ON b.SEASON = s.SEASON
 AND b.SEASON_TYPE = s.SEASON_TYPE
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_TEAM t
  ON b.TEAM_NK = t.TEAM_NK
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_SITUATION si
  ON b.DOWN = si.DOWN
 AND b.YDSTOGO = si.YDSTOGO
 AND b.YDSTOGO_BUCKET = si.YDSTOGO_BUCKET
 AND b.YARDLINE_100 = si.YARDLINE_100
 AND b.FIELD_POSITION_BUCKET = si.FIELD_POSITION_BUCKET
 AND b.GOAL_TO_GO = si.GOAL_TO_GO
 AND b.QTR = si.QTR
 AND b.SCORE_DIFFERENTIAL = si.SCORE_DIFFERENTIAL
 AND b.SCORE_STATE_BUCKET = si.SCORE_STATE_BUCKET
 AND b.GAME_PHASE_BUCKET = si.GAME_PHASE_BUCKET
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_WEATHER we
  ON COALESCE(b.ROOF_BUCKET,'')   = COALESCE(we.ROOF_BUCKET,'')
 AND COALESCE(b.TEMP_BUCKET,'')   = COALESCE(we.TEMP_BUCKET,'')
 AND COALESCE(b.WIND_BUCKET,'')   = COALESCE(we.WIND_BUCKET,'')
 AND COALESCE(b.PRECIP_BUCKET,'') = COALESCE(we.PRECIP_BUCKET,'');

-- ---------------------------------------------------------
-- 9) FACT_FOURTH_DOWN_PLAYER
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN_PLAYER AS
SELECT
  f.FOURTH_DOWN_KEY,
  p.PLAYER_KEY,
  'TD_SCORER' AS PLAYER_ROLE
FROM FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN f
JOIN FOURTH_DOWN_DM.STAGING.VW_FD_WIDE w
  ON f.GAME_ID = w.GAME_ID
 AND f.PLAY_ID = w.PLAY_ID
JOIN FOURTH_DOWN_DM.DIMENSIONS.DIM_PLAYER p
  ON w.TD_PLAYER_ID = p.PLAYER_ID
WHERE w.DOWN = 4
  AND COALESCE(w.PLAY_DELETED, FALSE) = FALSE
  AND w.TD_PLAYER_ID IS NOT NULL;

-- ---------------------------------------------------------
-- 10) FACT_LEAGUE_BASELINE
-- ---------------------------------------------------------
CREATE OR REPLACE TABLE FOURTH_DOWN_DM.FACTS.FACT_LEAGUE_BASELINE AS
SELECT
  SEASON_KEY,
  SITUATION_KEY,
  WEATHER_KEY,
  COUNT(*) AS PLAY_COUNT,
  AVG(IFF(IS_GO_ATTEMPT, 1, 0)) AS LEAGUE_GO_RATE,
  AVG(IFF(IS_GO_ATTEMPT AND IS_CONVERSION, 1, 0)) AS LEAGUE_CONV_RATE,
  AVG(EPA) AS LEAGUE_AVG_EPA,
  AVG(WPA) AS LEAGUE_AVG_WPA
FROM FOURTH_DOWN_DM.FACTS.FACT_FOURTH_DOWN
GROUP BY 1,2,3;

COMMIT;