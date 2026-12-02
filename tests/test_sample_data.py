import pytest

pd = pytest.importorskip("pandas")

from ipl.sample_data import DELIVERY_COLUMNS, MATCH_COLUMNS, generate  # noqa: E402


@pytest.fixture(scope="module")
def data():
    return generate(seed=7, seasons=(2018, 2019), matches_per_season=12)


def test_columns_and_sizes(data):
    matches, deliveries = data
    assert list(matches.columns) == MATCH_COLUMNS
    assert list(deliveries.columns) == DELIVERY_COLUMNS
    assert len(matches) == 24
    assert len(deliveries) > 24 * 150


def test_deterministic():
    a = generate(seed=1, seasons=(2018,), matches_per_season=3)[1]
    b = generate(seed=1, seasons=(2018,), matches_per_season=3)[1]
    assert a.equals(b)


def test_run_arithmetic_and_ball_limits(data):
    _, d = data
    assert (d["total_runs"] == d["batsman_runs"] + d["extra_runs"]).all()
    regular = d[d["is_super_over"] == 0]
    legal = regular[(regular["wide_runs"] == 0) & (regular["noball_runs"] == 0)]
    per_innings = legal.groupby(["match_id", "inning"]).size()
    assert per_innings.max() <= 120
    assert regular["over"].between(1, 20).all()


def test_ball_keys_unique(data):
    _, d = data
    assert not d.duplicated(["match_id", "inning", "over", "ball", "is_super_over"]).any()


def test_winner_consistent_with_scores(data):
    m, d = data
    totals = d[d["is_super_over"] == 0].groupby(["match_id", "inning"])["total_runs"].sum()
    for _, row in m[m["result"] == "normal"].iterrows():
        if row["win_by_runs"] > 0:
            assert totals[(row["id"], 1)] - totals[(row["id"], 2)] == row["win_by_runs"]
        else:
            assert totals[(row["id"], 2)] > totals[(row["id"], 1)]
            assert 1 <= row["win_by_wickets"] <= 10


def test_old_franchise_names_present(data):
    m, _ = data
    names = set(m["team1"]) | set(m["team2"])
    assert {"Kings XI Punjab", "Royal Challengers Bangalore"} & names
