"""Spark transform tests. Skipped automatically when PySpark isn't installed."""
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from ipl.jobs import gold, silver  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("ipl-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_clean_matches_renames_and_bat_first(spark):
    rows = [
        (1, "2018", "Delhi", "2018-04-01", "Delhi Daredevils", "Kings XI Punjab",
         "Kings XI Punjab", "Field", "normal", 0, "Delhi Daredevils", 10, 0, "P1", " Arun Jaitley Stadium ", "u1", "u2"),
        (2, "2019", "Mohali", "2019-04-02", "Punjab Kings", "Delhi Capitals",
         "Delhi Capitals", "bat", "no result", 0, "", 0, 0, "", "PCA", "u1", "u2"),
    ]
    cols = ["id", "season", "city", "date", "team1", "team2", "toss_winner", "toss_decision", "result",
            "dl_applied", "winner", "win_by_runs", "win_by_wickets", "player_of_match", "venue", "umpire1", "umpire2"]
    out = {r["id"]: r for r in silver.clean_matches(spark.createDataFrame(rows, cols)).collect()}

    assert out[1]["team1"] == "Delhi Capitals" and out[1]["team2"] == "Punjab Kings"
    assert out[1]["bat_first_team"] == "Delhi Capitals"  # Punjab won toss and fielded
    assert out[1]["batting_first_won"] is True
    assert out[1]["venue"] == "Arun Jaitley Stadium"
    assert out[2]["is_no_result"] is True and out[2]["batting_first_won"] is None


def test_batting_leaderboard(spark):
    cols = ["season", "match_id", "batsman", "batsman_runs", "is_ball_faced", "is_four", "is_six",
            "player_dismissed", "is_super_over"]
    rows = [
        (2020, 1, "A", 4, True, True, False, None, 0),
        (2020, 1, "A", 6, True, False, True, None, 0),
        (2020, 1, "A", 0, False, False, False, None, 0),  # wide: no ball faced
        (2020, 1, "A", 0, True, False, False, "A", 0),
        (2020, 1, "A", 6, True, False, True, None, 1),  # super over ignored
        (2020, 1, "B", 1, True, False, False, None, 0),
    ]
    out = {r["batsman"]: r for r in gold.batting_leaderboard(spark.createDataFrame(rows, cols)).collect()}
    a = out["A"]
    assert (a["runs"], a["balls_faced"], a["fours"], a["sixes"], a["dismissals"]) == (10, 3, 1, 1, 1)
    assert a["strike_rate"] == 333.33 and a["average"] == 10.0
    assert a["rank_in_season"] == 1 and out["B"]["rank_in_season"] == 2
