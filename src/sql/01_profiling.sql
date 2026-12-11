.timer on
 
-- 0. Raw view of all the files, one row per match --------------------------------
CREATE OR REPLACE TEMP VIEW bronze_matches AS
SELECT
    regexp_extract(filename, 'league=([A-Z0-9]+)', 1) AS league,
    regexp_extract(filename, 'season=([0-9-]+)', 1)   AS season,
    *
FROM read_csv(
    getvariable('bronze') || '/*/*/*.csv',
    filename = true, union_by_name = true, all_varchar = true, header = true
);
 
-- 1. Files: size, number of columns, BOM, line endings ---------------------------
SELECT '1. files' AS check;
SELECT
    regexp_extract(filename, 'league=([A-Z0-9]+)', 1)                     AS league,
    regexp_extract(filename, 'season=([0-9-]+)', 1)                       AS season,
    size                                                                  AS bytes,
    len(string_split(string_split(content, chr(10))[1], ','))             AS n_columns,
    starts_with(content, chr(65279))                                      AS has_utf8_bom,
    contains(content, chr(13))                                            AS crlf_line_endings
FROM read_text(getvariable('bronze') || '/*/*/*.csv')
ORDER BY league, season;
 
-- 2. Rows per league and season (expected: 380, or 306 for the 18-team Bundesliga)
SELECT '2. rows per file' AS check;
SELECT league, season, count(*) AS matches,
       CASE WHEN count(*) IN (306, 380) THEN 'complete' ELSE 'INCOMPLETE' END AS status
FROM bronze_matches
GROUP BY ALL
ORDER BY league, season;
 
SELECT count(*) AS total_matches FROM bronze_matches;
 
-- 3. Schema drift: columns present in some seasons only --------------------------
SELECT '3. schema drift' AS check;
SELECT season,
       count(*)                       AS matches,
       count("Time")                  AS has_time,
       count("Referee")               AS has_referee,
       count("AvgH")                  AS has_market_avg_odds,
       count("BbAvH")                 AS has_betbrain_avg_odds
FROM bronze_matches
GROUP BY season
ORDER BY season;
 
-- 4. Date format -------------------------------------------------------------------
SELECT '4. date format' AS check;
SELECT CASE
         WHEN regexp_full_match("Date", '\d{2}/\d{2}/\d{4}') THEN 'dd/mm/yyyy'
         WHEN regexp_full_match("Date", '\d{2}/\d{2}/\d{2}')  THEN 'dd/mm/yy'
         ELSE 'other'
       END AS date_format,
       count(*) AS matches
FROM bronze_matches
GROUP BY ALL;
 
-- 5. Missing values in the columns needed by the analysis -------------------------
SELECT '5. missing values' AS check;
SELECT
    count(*) FILTER (WHERE "Date" IS NULL OR trim("Date") = '')         AS missing_date,
    count(*) FILTER (WHERE "HomeTeam" IS NULL OR trim("HomeTeam") = '') AS missing_home_team,
    count(*) FILTER (WHERE "AwayTeam" IS NULL OR trim("AwayTeam") = '') AS missing_away_team,
    count(*) FILTER (WHERE "FTHG" IS NULL OR "FTAG" IS NULL)            AS missing_full_time_goals,
    count(*) FILTER (WHERE "FTR" IS NULL)                               AS missing_full_time_result,
    count(*) FILTER (WHERE "B365H" IS NULL)                             AS missing_bet365_home_odds,
    count(*) FILTER (WHERE season <> '2018-2019' AND "AvgH" IS NULL)    AS missing_market_avg_odds_2019_plus
FROM bronze_matches;
 
-- 6. Consistency: result code and score ----------------------------------------
SELECT '6. consistency' AS check;
SELECT
    count(*) FILTER (WHERE "FTR" NOT IN ('H', 'D', 'A'))                         AS invalid_result_code,
    count(*) FILTER (WHERE NOT regexp_full_match("FTHG", '\d+')
                        OR NOT regexp_full_match("FTAG", '\d+'))                 AS non_numeric_goals,
    count(*) FILTER (WHERE "FTR" <> CASE
                                      WHEN "FTHG"::INT > "FTAG"::INT THEN 'H'
                                      WHEN "FTHG"::INT < "FTAG"::INT THEN 'A'
                                      ELSE 'D'
                                    END)                                         AS result_score_mismatch,
    count(*) FILTER (WHERE "HomeTeam" <> trim("HomeTeam")
                        OR "AwayTeam" <> trim("AwayTeam"))                       AS team_name_with_spaces,
    count(*) FILTER (WHERE "HomeTeam" = "AwayTeam")                              AS same_home_away_team
FROM bronze_matches;
 
-- 7. Duplicates on the natural key (league, date, home team, away team) -----------
SELECT '7. duplicates' AS check;
SELECT count(*) AS duplicated_keys
FROM (
    SELECT league, "Date", "HomeTeam", "AwayTeam"
    FROM bronze_matches
    GROUP BY ALL
    HAVING count(*) > 1
);
 
-- 8. Matches played during the COVID-19 period, per season ------------------------
-- Closed-doors period assumed from 2020-03-09 (first top-flight matches without fans)
-- to 2021-06-30 (end of season 2020/21). The season label alone is not enough:
-- part of season 2019/20 was played without fans.
SELECT '8. covid period' AS check;
SELECT season,
       count(*) FILTER (WHERE strptime("Date", '%d/%m/%Y') <  DATE '2020-03-09')   AS before_covid,
       count(*) FILTER (WHERE strptime("Date", '%d/%m/%Y') BETWEEN DATE '2020-03-09'
                                                          AND DATE '2021-06-30')  AS closed_doors,
       count(*) FILTER (WHERE strptime("Date", '%d/%m/%Y') >  DATE '2021-06-30')   AS fans_back
FROM bronze_matches
GROUP BY season
ORDER BY season;
 
-- 9. Preview of the research question: home-win rate per season (raw data) --------
SELECT '9. home-win rate preview' AS check;
SELECT season,
       count(*)                                                        AS matches,
       round(100.0 * count(*) FILTER (WHERE "FTR" = 'H') / count(*), 1) AS home_win_pct,
       round(avg("FTHG"::INT - "FTAG"::INT), 3)                        AS avg_goal_diff
FROM bronze_matches
GROUP BY season
ORDER BY season;