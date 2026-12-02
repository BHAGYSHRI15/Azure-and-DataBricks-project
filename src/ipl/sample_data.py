"""Synthetic IPL-style data generator (same layout as the Kaggle matches.csv / deliveries.csv).

This is *fake* data for running the pipeline end to end without downloads. Replace
data/raw/*.csv with the real dataset for real analysis.

    python -m ipl.sample_data --out data/raw
"""
from __future__ import annotations

import argparse
import random
from datetime import date, timedelta
from pathlib import Path

TEAMS = [
    "Chennai Super Kings",
    "Mumbai Indians",
    "Kolkata Knight Riders",
    "Delhi Capitals",
    "Punjab Kings",
    "Royal Challengers Bengaluru",
    "Rajasthan Royals",
    "Sunrisers Hyderabad",
]
VENUES = [
    ("Wankhede Stadium", "Mumbai"),
    ("MA Chidambaram Stadium", "Chennai"),
    ("Eden Gardens", "Kolkata"),
    ("Arun Jaitley Stadium", "Delhi"),
    ("M Chinnaswamy Stadium", "Bengaluru"),
    ("Rajiv Gandhi International Stadium", "Hyderabad"),
    ("Sawai Mansingh Stadium", "Jaipur"),
    ("Punjab Cricket Association Stadium", "Mohali"),
]
RUN_VALUES = [0, 1, 2, 3, 4, 6]
RUN_WEIGHTS = {
    "powerplay": [36, 30, 7, 1, 17, 9],
    "middle": [38, 36, 9, 1, 11, 5],
    "death": [28, 32, 9, 1, 13, 17],
}
WICKET_PROB = {"powerplay": 0.040, "middle": 0.045, "death": 0.060}
DISMISSALS = ["caught", "bowled", "lbw", "run out", "stumped", "caught and bowled"]
DISMISSAL_WEIGHTS = [62, 14, 8, 8, 5, 3]

MATCH_COLUMNS = [
    "id", "season", "city", "date", "team1", "team2", "toss_winner", "toss_decision",
    "result", "dl_applied", "winner", "win_by_runs", "win_by_wickets",
    "player_of_match", "venue", "umpire1", "umpire2",
]
DELIVERY_COLUMNS = [
    "match_id", "inning", "batting_team", "bowling_team", "over", "ball", "batsman",
    "non_striker", "bowler", "is_super_over", "wide_runs", "bye_runs", "legbye_runs",
    "noball_runs", "penalty_runs", "batsman_runs", "extra_runs", "total_runs",
    "player_dismissed", "dismissal_kind", "fielder",
]


def display_name(team: str, season: int) -> str:
    """Names as they appeared in the data at the time (exercises the Silver rename mapping)."""
    if team == "Delhi Capitals" and season < 2019:
        return "Delhi Daredevils"
    if team == "Punjab Kings":
        return "Kings XI Punjab"
    if team == "Royal Challengers Bengaluru":
        return "Royal Challengers Bangalore"
    return team


def _phase(over: int) -> str:
    return "powerplay" if over <= 6 else "middle" if over <= 15 else "death"


def _roster() -> dict[str, list[str]]:
    rosters = {}
    for team in TEAMS:
        code = "".join(w[0] for w in team.split())
        rosters[team] = [f"{code} Player {i:02d}" for i in range(1, 12)]
    return rosters


def simulate_innings(rng, match_id, inning, batting, bowling, season, target, roster):
    bat, bowl = roster[batting], roster[bowling]
    bowlers = bowl[5:]
    striker, non_striker, nxt = 0, 1, 2
    runs = wickets = 0
    rows: list[dict] = []
    done = False

    for over in range(1, 21):
        bowler = rng.choice(bowlers)
        ball_no = 0
        legal = 0
        phase = _phase(over)
        while legal < 6:
            ball_no += 1
            row = dict.fromkeys(DELIVERY_COLUMNS, 0)
            row.update(
                match_id=match_id, inning=inning,
                batting_team=display_name(batting, season),
                bowling_team=display_name(bowling, season),
                over=over, ball=ball_no, batsman=bat[striker], non_striker=bat[non_striker],
                bowler=bowler, player_dismissed="", dismissal_kind="", fielder="",
            )
            roll = rng.random()
            is_legal = True
            wicket = False
            if roll < 0.025:  # wide
                is_legal = False
                row["wide_runs"] = 1
                row["extra_runs"] = 1
            elif roll < 0.035:  # no ball (+ runs off the bat)
                is_legal = False
                row["noball_runs"] = 1
                row["batsman_runs"] = rng.choices(RUN_VALUES, RUN_WEIGHTS[phase])[0]
                row["extra_runs"] = 1
            elif roll < 0.045:
                row["bye_runs"] = 1
                row["extra_runs"] = 1
            elif roll < 0.060:
                row["legbye_runs"] = 1
                row["extra_runs"] = 1
            elif rng.random() < WICKET_PROB[phase]:
                wicket = True
                kind = rng.choices(DISMISSALS, DISMISSAL_WEIGHTS)[0]
                out_non_striker = kind == "run out" and rng.random() < 0.2
                row["player_dismissed"] = bat[non_striker] if out_non_striker else bat[striker]
                row["dismissal_kind"] = kind
                if kind in ("caught", "run out", "stumped"):
                    row["fielder"] = rng.choice(bowl)
            else:
                row["batsman_runs"] = rng.choices(RUN_VALUES, RUN_WEIGHTS[phase])[0]

            row["total_runs"] = row["batsman_runs"] + row["extra_runs"]
            runs += row["total_runs"]
            rows.append(row)
            if is_legal:
                legal += 1

            if wicket:
                wickets += 1
                if wickets >= 10:
                    done = True
                else:
                    if row["player_dismissed"] == bat[striker]:
                        striker = nxt
                    else:
                        non_striker = nxt
                    nxt += 1
            elif (row["batsman_runs"] + row["bye_runs"] + row["legbye_runs"]) % 2 == 1:
                striker, non_striker = non_striker, striker

            if target is not None and runs > target:
                done = True
            if done:
                break
        if done:
            break
        striker, non_striker = non_striker, striker
    return rows, runs, wickets


def _super_over(rng, match_id, bat_first, bat_second, season, roster):
    rows, scores = [], []
    for inning, (batting, bowling) in zip((3, 4), ((bat_first, bat_second), (bat_second, bat_first))):
        total = 0
        for ball in range(1, 7):
            r = rng.choice([0, 1, 1, 2, 4, 6])
            row = dict.fromkeys(DELIVERY_COLUMNS, 0)
            row.update(
                match_id=match_id, inning=inning,
                batting_team=display_name(batting, season),
                bowling_team=display_name(bowling, season),
                over=1, ball=ball, batsman=roster[batting][0], non_striker=roster[batting][1],
                bowler=roster[bowling][10], is_super_over=1, batsman_runs=r, total_runs=r,
                player_dismissed="", dismissal_kind="", fielder="",
            )
            total += r
            rows.append(row)
        scores.append(total)
    return rows, scores


def generate(seed: int = 42, seasons=(2018, 2019, 2020), matches_per_season: int = 56):
    import pandas as pd

    rng = random.Random(seed)
    roster = _roster()
    matches, deliveries = [], []
    match_id = 0

    for season in seasons:
        start = date(season, 3, 25)
        for k in range(matches_per_season):
            match_id += 1
            t1, t2 = rng.sample(TEAMS, 2)
            toss_winner = rng.choice([t1, t2])
            decision = rng.choice(["bat", "field"])
            other = t2 if toss_winner == t1 else t1
            first = toss_winner if decision == "bat" else other
            second = other if first == toss_winner else toss_winner
            venue, city = rng.choice(VENUES)

            row = dict.fromkeys(MATCH_COLUMNS, "")
            row.update(
                id=match_id, season=season, city=city,
                date=(start + timedelta(days=k)).isoformat(),
                team1=display_name(t1, season), team2=display_name(t2, season),
                toss_winner=display_name(toss_winner, season), toss_decision=decision,
                result="normal", dl_applied=0, win_by_runs=0, win_by_wickets=0,
                venue=venue, umpire1=f"Umpire {rng.randint(1, 12)}", umpire2=f"Umpire {rng.randint(13, 24)}",
            )

            if rng.random() < 0.02:  # washed out
                row["result"] = "no result"
                matches.append(row)
                continue

            rows1, r1, _ = simulate_innings(rng, match_id, 1, first, second, season, None, roster)
            rows2, r2, w2 = simulate_innings(rng, match_id, 2, second, first, season, r1, roster)
            deliveries += rows1 + rows2

            if r1 > r2:
                winner = first
                row["win_by_runs"] = r1 - r2
            elif r2 > r1:
                winner = second
                row["win_by_wickets"] = 10 - w2
            else:
                so_rows, (s_second, s_first) = _super_over(rng, match_id, second, first, season, roster)
                deliveries += so_rows
                row["result"] = "tie"
                winner = second if s_second > s_first else first
            row["winner"] = display_name(winner, season)
            row["player_of_match"] = rng.choice(roster[winner])
            matches.append(row)

    return (
        pd.DataFrame(matches, columns=MATCH_COLUMNS),
        pd.DataFrame(deliveries, columns=DELIVERY_COLUMNS),
    )


def main(argv=None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    matches, deliveries = generate(seed=args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    matches.to_csv(out / "matches.csv", index=False)
    deliveries.to_csv(out / "deliveries.csv", index=False)
    print(f"Wrote {len(matches)} matches and {len(deliveries)} deliveries to {out}/")


if __name__ == "__main__":
    main()
