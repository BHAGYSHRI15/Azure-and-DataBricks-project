"""Explicit raw schemas (Kaggle 'IPL complete dataset' layout: matches.csv + deliveries.csv)."""
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


_MATCH_FIELDS = [
    ("id", IntegerType()),
    ("season", StringType()),
    ("city", StringType()),
    ("date", StringType()),
    ("team1", StringType()),
    ("team2", StringType()),
    ("toss_winner", StringType()),
    ("toss_decision", StringType()),
    ("result", StringType()),
    ("dl_applied", IntegerType()),
    ("winner", StringType()),
    ("win_by_runs", IntegerType()),
    ("win_by_wickets", IntegerType()),
    ("player_of_match", StringType()),
    ("venue", StringType()),
    ("umpire1", StringType()),
    ("umpire2", StringType()),
]

_DELIVERY_FIELDS = [
    ("match_id", IntegerType()),
    ("inning", IntegerType()),
    ("batting_team", StringType()),
    ("bowling_team", StringType()),
    ("over", IntegerType()),
    ("ball", IntegerType()),
    ("batsman", StringType()),
    ("non_striker", StringType()),
    ("bowler", StringType()),
    ("is_super_over", IntegerType()),
    ("wide_runs", IntegerType()),
    ("bye_runs", IntegerType()),
    ("legbye_runs", IntegerType()),
    ("noball_runs", IntegerType()),
    ("penalty_runs", IntegerType()),
    ("batsman_runs", IntegerType()),
    ("extra_runs", IntegerType()),
    ("total_runs", IntegerType()),
    ("player_dismissed", StringType()),
    ("dismissal_kind", StringType()),
    ("fielder", StringType()),
]

MATCHES_SCHEMA = StructType([StructField(n, t, True) for n, t in _MATCH_FIELDS])
DELIVERIES_SCHEMA = StructType([StructField(n, t, True) for n, t in _DELIVERY_FIELDS])
