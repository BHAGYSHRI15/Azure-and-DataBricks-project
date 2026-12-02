"""Silver: cleaned, conformed, enriched. Bad delivery rows go to quarantine, not into analytics."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from ipl.io import read_table, write_table
from ipl.teams import canonical_team_col

# Dismissals credited to the bowler (run outs, retired etc. are not).
BOWLER_WICKET_KINDS = ["caught", "bowled", "lbw", "stumped", "caught and bowled", "hit wicket"]


def _blank_to_null(df: DataFrame, cols) -> DataFrame:
    for c in cols:
        trimmed = F.trim(F.col(c))
        df = df.withColumn(
            c, F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)
        )
    return df


def clean_matches(df: DataFrame) -> DataFrame:
    df = df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
    df = _blank_to_null(
        df,
        ["city", "venue", "team1", "team2", "toss_winner", "toss_decision",
         "result", "winner", "player_of_match", "umpire1", "umpire2"],
    )
    for c in ("team1", "team2", "toss_winner", "winner"):
        df = df.withColumn(c, canonical_team_col(F.col(c)))

    other_team = F.when(F.col("toss_winner") == F.col("team1"), F.col("team2")).otherwise(
        F.col("team1")
    )
    return (
        df.withColumn(
            "match_date",
            F.coalesce(
                F.to_date("date", "yyyy-MM-dd"),
                F.to_date("date", "dd-MM-yy"),
                F.to_date("date", "dd-MM-yyyy"),
            ),
        )
        .withColumn("season", F.substring("season", 1, 4).cast("int"))
        .withColumn("toss_decision", F.lower(F.col("toss_decision")))
        .withColumn(
            "bat_first_team",
            F.when(F.col("toss_decision") == "bat", F.col("toss_winner")).otherwise(other_team),
        )
        .withColumn("is_no_result", F.col("winner").isNull())
        .withColumn(
            "batting_first_won",
            F.when(F.col("winner").isNull(), F.lit(None).cast("boolean")).otherwise(
                F.col("winner") == F.col("bat_first_team")
            ),
        )
        .select(
            "id", "season", "match_date", "city", "venue", "team1", "team2",
            "toss_winner", "toss_decision", "result", "dl_applied", "winner",
            "win_by_runs", "win_by_wickets", "player_of_match", "bat_first_team",
            "batting_first_won", "is_no_result", "umpire1", "umpire2",
        )
    )


def clean_deliveries(deliveries: DataFrame, matches: DataFrame):
    """Returns (valid_enriched, quarantined)."""
    d = _blank_to_null(
        deliveries,
        ["batsman", "non_striker", "bowler", "player_dismissed", "dismissal_kind", "fielder"],
    )
    for c in ("batting_team", "bowling_team"):
        d = d.withColumn(c, canonical_team_col(F.col(c)))
    for c in ("wide_runs", "bye_runs", "legbye_runs", "noball_runs", "penalty_runs",
              "batsman_runs", "extra_runs", "total_runs", "is_super_over"):
        d = d.withColumn(c, F.coalesce(F.col(c), F.lit(0)))

    is_valid = F.coalesce(
        F.col("match_id").isNotNull()
        & F.col("inning").isNotNull()
        & F.col("over").between(1, 20)
        & F.col("ball").isNotNull()
        & F.col("batsman").isNotNull()
        & F.col("bowler").isNotNull()
        & (F.col("batsman_runs") >= 0)
        & (F.col("total_runs") >= 0),
        F.lit(False),
    )
    quarantined = d.filter(~is_valid)
    valid = d.filter(is_valid).dropDuplicates(
        ["match_id", "inning", "over", "ball", "is_super_over"]
    )

    valid = (
        valid.withColumn("is_legal", (F.col("wide_runs") == 0) & (F.col("noball_runs") == 0))
        .withColumn("is_ball_faced", F.col("wide_runs") == 0)
        .withColumn(
            "runs_conceded_bowler",
            F.col("total_runs") - F.col("bye_runs") - F.col("legbye_runs") - F.col("penalty_runs"),
        )
        .withColumn("is_dismissal", F.col("player_dismissed").isNotNull())
        .withColumn(
            "is_bowler_wicket",
            F.col("player_dismissed").isNotNull()
            & F.lower(F.col("dismissal_kind")).isin(*BOWLER_WICKET_KINDS),
        )
        .withColumn("is_four", F.col("batsman_runs") == 4)
        .withColumn("is_six", F.col("batsman_runs") == 6)
        .withColumn(
            "phase",
            F.when(F.col("is_super_over") == 1, "super_over")
            .when(F.col("over") <= 6, "powerplay")
            .when(F.col("over") <= 15, "middle")
            .otherwise("death"),
        )
    )

    match_dim = matches.select(
        F.col("id").alias("match_id"), "season", "match_date", "venue", "city"
    )
    enriched = valid.join(F.broadcast(match_dim), "match_id", "left")
    return enriched, quarantined


def run(spark, paths) -> None:
    matches = clean_matches(read_table(spark, f"{paths.bronze}/matches"))
    deliveries, quarantined = clean_deliveries(
        read_table(spark, f"{paths.bronze}/deliveries"), matches
    )
    write_table(matches, f"{paths.silver}/matches")
    write_table(deliveries, f"{paths.silver}/deliveries")
    write_table(quarantined, f"{paths.quarantine}/deliveries")
