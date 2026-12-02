"""Gold: analytics-ready marts. Each builder is a pure DataFrame -> DataFrame function."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

from ipl.io import read_table, write_table


def _i(col: str):
    return F.col(col).cast("int")


def _regular(deliveries: DataFrame) -> DataFrame:
    """Super overs are excluded from season statistics, as in official records."""
    return deliveries.filter(F.col("is_super_over") == 0)


def batting_leaderboard(deliveries: DataFrame) -> DataFrame:
    d = _regular(deliveries)
    base = d.groupBy("season", "batsman").agg(
        F.countDistinct("match_id").alias("matches"),
        F.sum("batsman_runs").alias("runs"),
        F.sum(_i("is_ball_faced")).alias("balls_faced"),
        F.sum(_i("is_four")).alias("fours"),
        F.sum(_i("is_six")).alias("sixes"),
    )
    outs = (
        d.filter(F.col("player_dismissed").isNotNull())
        .groupBy("season", F.col("player_dismissed").alias("batsman"))
        .agg(F.count(F.lit(1)).alias("dismissals"))
    )
    rank_window = Window.partitionBy("season").orderBy(F.desc("runs"))
    return (
        base.join(outs, ["season", "batsman"], "left")
        .withColumn("dismissals", F.coalesce(F.col("dismissals"), F.lit(0)))
        .withColumn(
            "strike_rate",
            F.when(F.col("balls_faced") > 0, F.round(F.col("runs") * 100.0 / F.col("balls_faced"), 2)),
        )
        .withColumn(
            "average",
            F.when(F.col("dismissals") > 0, F.round(F.col("runs") / F.col("dismissals"), 2)),
        )
        .withColumn("rank_in_season", F.dense_rank().over(rank_window))
    )


def bowling_leaderboard(deliveries: DataFrame) -> DataFrame:
    d = _regular(deliveries)
    base = d.groupBy("season", "bowler").agg(
        F.countDistinct("match_id").alias("matches"),
        F.sum(_i("is_legal")).alias("legal_balls"),
        F.sum("runs_conceded_bowler").alias("runs_conceded"),
        F.sum(_i("is_bowler_wicket")).alias("wickets"),
    )
    rank_window = Window.partitionBy("season").orderBy(
        F.desc("wickets"), F.asc_nulls_last("economy")
    )
    return (
        base.withColumn(
            "economy",
            F.when(
                F.col("legal_balls") > 0,
                F.round(F.col("runs_conceded") / (F.col("legal_balls") / 6.0), 2),
            ),
        )
        .withColumn(
            "bowling_average",
            F.when(F.col("wickets") > 0, F.round(F.col("runs_conceded") / F.col("wickets"), 2)),
        )
        .withColumn(
            "bowling_strike_rate",
            F.when(F.col("wickets") > 0, F.round(F.col("legal_balls") / F.col("wickets"), 2)),
        )
        .withColumn("rank_in_season", F.dense_rank().over(rank_window))
    )


def team_season_summary(matches: DataFrame) -> DataFrame:
    def side(team_col: str) -> DataFrame:
        return matches.select(
            "season", F.col("id").alias("match_id"), F.col(team_col).alias("team"),
            "toss_winner", "winner", "bat_first_team",
        )

    def flag(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    long = side("team1").unionByName(side("team2"))
    agg = long.groupBy("season", "team").agg(
        F.count(F.lit(1)).alias("matches"),
        flag(F.col("winner").isNull()).alias("no_results"),
        flag(F.col("winner") == F.col("team")).alias("wins"),
        flag(F.col("toss_winner") == F.col("team")).alias("toss_wins"),
        flag(F.col("bat_first_team") == F.col("team")).alias("bat_first_matches"),
        flag((F.col("bat_first_team") == F.col("team")) & (F.col("winner") == F.col("team"))).alias(
            "bat_first_wins"
        ),
    )
    completed = F.col("matches") - F.col("no_results")
    return agg.withColumn(
        "win_pct", F.when(completed > 0, F.round(F.col("wins") * 100.0 / completed, 2))
    )


def phase_run_rate(deliveries: DataFrame) -> DataFrame:
    d = _regular(deliveries)
    return (
        d.groupBy("season", F.col("batting_team").alias("team"), "phase")
        .agg(
            F.sum("total_runs").alias("runs"),
            F.sum(_i("is_legal")).alias("legal_balls"),
            F.sum(_i("is_dismissal")).alias("wickets_lost"),
        )
        .withColumn(
            "run_rate",
            F.when(
                F.col("legal_balls") > 0,
                F.round(F.col("runs") / (F.col("legal_balls") / 6.0), 2),
            ),
        )
    )


def toss_impact(matches: DataFrame) -> DataFrame:
    return (
        matches.filter(F.col("winner").isNotNull())
        .groupBy("season", "toss_decision")
        .agg(
            F.count(F.lit(1)).alias("matches"),
            F.sum(F.when(F.col("toss_winner") == F.col("winner"), 1).otherwise(0)).alias(
                "toss_winner_won"
            ),
        )
        .withColumn(
            "toss_winner_won_pct", F.round(F.col("toss_winner_won") * 100.0 / F.col("matches"), 2)
        )
    )


def venue_stats(deliveries: DataFrame, matches: DataFrame) -> DataFrame:
    first_innings = (
        deliveries.filter((F.col("inning") == 1) & (F.col("is_super_over") == 0))
        .groupBy("match_id", "venue")
        .agg(F.sum("total_runs").alias("first_innings_runs"))
    )
    scoring = first_innings.groupBy("venue").agg(
        F.count(F.lit(1)).alias("matches"),
        F.round(F.avg("first_innings_runs"), 2).alias("avg_first_innings_score"),
        F.max("first_innings_runs").alias("highest_first_innings_score"),
    )
    chase = (
        matches.filter(F.col("winner").isNotNull())
        .groupBy("venue")
        .agg(
            F.round(
                F.avg(F.when(F.col("batting_first_won"), 0.0).otherwise(1.0)) * 100, 2
            ).alias("chase_win_pct")
        )
    )
    return scoring.join(chase, "venue", "left")


def head_to_head(matches: DataFrame) -> DataFrame:
    m = (
        matches.filter(F.col("winner").isNotNull())
        .withColumn("team_a", F.least("team1", "team2"))
        .withColumn("team_b", F.greatest("team1", "team2"))
    )
    return m.groupBy("team_a", "team_b").agg(
        F.count(F.lit(1)).alias("matches"),
        F.sum(F.when(F.col("winner") == F.col("team_a"), 1).otherwise(0)).alias("team_a_wins"),
        F.sum(F.when(F.col("winner") == F.col("team_b"), 1).otherwise(0)).alias("team_b_wins"),
    )


def player_of_match_leaders(matches: DataFrame) -> DataFrame:
    return (
        matches.filter(F.col("player_of_match").isNotNull())
        .groupBy("player_of_match")
        .agg(F.count(F.lit(1)).alias("awards"))
        .orderBy(F.desc("awards"))
    )


def build_all(deliveries: DataFrame, matches: DataFrame) -> dict:
    return {
        "batting_leaderboard": batting_leaderboard(deliveries),
        "bowling_leaderboard": bowling_leaderboard(deliveries),
        "team_season_summary": team_season_summary(matches),
        "phase_run_rate": phase_run_rate(deliveries),
        "toss_impact": toss_impact(matches),
        "venue_stats": venue_stats(deliveries, matches),
        "head_to_head": head_to_head(matches),
        "player_of_match_leaders": player_of_match_leaders(matches),
    }


def run(spark, paths) -> None:
    deliveries = read_table(spark, f"{paths.silver}/deliveries").cache()
    matches = read_table(spark, f"{paths.silver}/matches").cache()
    for name, df in build_all(deliveries, matches).items():
        write_table(df, f"{paths.gold}/{name}")
