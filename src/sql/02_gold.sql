.timer on
 
CREATE OR REPLACE TEMP VIEW silver_matches AS
SELECT *
FROM read_parquet(getvariable('silver') || '/matches/*/*.parquet', hive_partitioning = true);
 
CREATE OR REPLACE TEMP VIEW match_indicators AS
SELECT
    league,
    season,
    period,
    with_fans,
    (result = 'H')::INT                                              AS home_win,
    (result = 'D')::INT                                              AS draw,
    (result = 'A')::INT                                              AS away_win,
    home_goals,
    away_goals,
    goal_diff,
    home_shots_on_target - away_shots_on_target                      AS shots_on_target_diff,
    home_yellow_cards - away_yellow_cards                            AS yellow_cards_diff,
    (1 / odds_avg_home)
      / (1 / odds_avg_home + 1 / odds_avg_draw + 1 / odds_avg_away) AS implied_home_win_prob
FROM silver_matches;
 
CREATE OR REPLACE TABLE home_advantage_by_period AS
SELECT
    league,
    period,
    count(*)                                         AS matches,
    round(100 * avg(home_win), 1)                    AS home_win_pct,
    round(100 * avg(draw), 1)                        AS draw_pct,
    round(100 * avg(away_win), 1)                    AS away_win_pct,
    round(avg(home_goals), 2)                        AS avg_home_goals,
    round(avg(away_goals), 2)                        AS avg_away_goals,
    round(avg(goal_diff), 3)                         AS avg_goal_diff,
    round(avg(shots_on_target_diff), 2)              AS avg_shots_on_target_diff,
    round(avg(yellow_cards_diff), 2)                 AS avg_yellow_cards_diff,
    round(100 * avg(implied_home_win_prob), 1)       AS bookmaker_home_win_pct
FROM match_indicators
GROUP BY ALL
 
UNION ALL
 
SELECT
    'ALL' AS league,
    period,
    count(*),
    round(100 * avg(home_win), 1),
    round(100 * avg(draw), 1),
    round(100 * avg(away_win), 1),
    round(avg(home_goals), 2),
    round(avg(away_goals), 2),
    round(avg(goal_diff), 3),
    round(avg(shots_on_target_diff), 2),
    round(avg(yellow_cards_diff), 2),
    round(100 * avg(implied_home_win_prob), 1)
FROM match_indicators
GROUP BY ALL;
 
CREATE OR REPLACE TABLE home_advantage_by_season AS
SELECT
    league,
    season,
    count(*)                                         AS matches,
    count(*) FILTER (WHERE NOT with_fans)            AS matches_without_fans,
    round(100 * avg(home_win), 1)                    AS home_win_pct,
    round(100 * avg(away_win), 1)                    AS away_win_pct,
    round(avg(goal_diff), 3)                         AS avg_goal_diff,
    round(100 * avg(implied_home_win_prob), 1)       AS bookmaker_home_win_pct
FROM match_indicators
GROUP BY ALL;
 
CREATE OR REPLACE TABLE closed_doors_effect AS
SELECT
    b.league,
    b.home_win_pct                                   AS home_win_pct_before,
    c.home_win_pct                                   AS home_win_pct_closed_doors,
    f.home_win_pct                                   AS home_win_pct_fans_back,
    round(c.home_win_pct - b.home_win_pct, 1)        AS closed_doors_change_pts,
    round(f.home_win_pct - c.home_win_pct, 1)        AS fans_back_change_pts,
    round(c.avg_goal_diff - b.avg_goal_diff, 3)      AS goal_diff_change,
    round(c.bookmaker_home_win_pct - b.bookmaker_home_win_pct, 1) AS bookmaker_change_pts
FROM home_advantage_by_period AS b
JOIN home_advantage_by_period AS c ON c.league = b.league AND c.period = 'closed_doors'
JOIN home_advantage_by_period AS f ON f.league = b.league AND f.period = 'fans_back'
WHERE b.period = 'before_covid';
 
SELECT 'validation' AS check,
       (SELECT count(*) FROM silver_matches)                                        AS silver_matches,
       (SELECT sum(matches) FROM home_advantage_by_period WHERE league <> 'ALL')     AS gold_by_period,
       (SELECT sum(matches) FROM home_advantage_by_period WHERE league = 'ALL')      AS gold_all_leagues,
       (SELECT sum(matches) FROM home_advantage_by_season)                           AS gold_by_season,
       CASE WHEN (SELECT count(*) FROM silver_matches)
                 = (SELECT sum(matches) FROM home_advantage_by_period WHERE league <> 'ALL')
             AND (SELECT count(*) FROM silver_matches)
                 = (SELECT sum(matches) FROM home_advantage_by_season)
            THEN 'OK' ELSE 'ERROR' END                                              AS status;
 
SELECT 'home advantage - all leagues' AS result;
SELECT period, matches, home_win_pct, draw_pct, away_win_pct, avg_goal_diff,
       avg_shots_on_target_diff, bookmaker_home_win_pct
FROM home_advantage_by_period
WHERE league = 'ALL'
ORDER BY CASE period WHEN 'before_covid' THEN 1 WHEN 'closed_doors' THEN 2 ELSE 3 END;
 
SELECT 'closed doors effect per league' AS result;
SELECT * FROM closed_doors_effect ORDER BY closed_doors_change_pts;
 
COPY home_advantage_by_period TO (getvariable('gold') || '/home_advantage_by_period.parquet') (FORMAT parquet);
COPY home_advantage_by_season TO (getvariable('gold') || '/home_advantage_by_season.parquet') (FORMAT parquet);
COPY closed_doors_effect      TO (getvariable('gold') || '/closed_doors_effect.parquet')      (FORMAT parquet);
 
SELECT 'gold tables written to ' || getvariable('gold') AS result;