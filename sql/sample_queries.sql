-- Register Gold tables once (Databricks SQL / Spark SQL on Delta):
--   CREATE SCHEMA IF NOT EXISTS ipl;
--   CREATE TABLE ipl.batting_leaderboard USING DELTA LOCATION 'abfss://gold@<account>.dfs.core.windows.net/batting_leaderboard';
--   (repeat for the other tables)

-- 1. Orange-cap race: top 5 run scorers per season
SELECT season, batsman, runs, strike_rate, rank_in_season
FROM ipl.batting_leaderboard
WHERE rank_in_season <= 5
ORDER BY season, rank_in_season;

-- 2. Best death-overs bowlers (min 60 legal balls) - uses the delivery-level silver table
-- SELECT bowler, ROUND(SUM(runs_conceded_bowler) / (SUM(CAST(is_legal AS INT)) / 6.0), 2) AS death_economy
-- FROM ipl.deliveries WHERE phase = 'death' GROUP BY bowler HAVING SUM(CAST(is_legal AS INT)) >= 60
-- ORDER BY death_economy LIMIT 10;

-- 3. Does batting first help at each ground?
SELECT venue, matches, avg_first_innings_score, chase_win_pct
FROM ipl.venue_stats
WHERE matches >= 5
ORDER BY chase_win_pct DESC;

-- 4. Is the toss worth winning, by decision?
SELECT toss_decision, SUM(matches) AS matches,
       ROUND(SUM(toss_winner_won) * 100.0 / SUM(matches), 2) AS toss_winner_won_pct
FROM ipl.toss_impact
GROUP BY toss_decision;

-- 5. Team win % per season
SELECT season, team, wins, matches, win_pct
FROM ipl.team_season_summary
ORDER BY season, win_pct DESC;
