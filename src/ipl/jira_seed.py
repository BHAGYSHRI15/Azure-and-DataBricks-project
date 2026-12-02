"""Create the project backlog (epics + stories) in Jira.

Dry run by default:   python -m ipl.jira_seed
Create for real:      python -m ipl.jira_seed --apply
Needs JIRA_BASE_URL, JIRA_EMAIL, JIRA_API_TOKEN, JIRA_PROJECT_KEY.
"""
from __future__ import annotations

import argparse
import os

from ipl.jira_notify import JiraClient, build_issue_payload

BACKLOG = [
    {
        "epic": "Azure foundation and ingestion",
        "stories": [
            ("Provision ADLS Gen2, Databricks and Key Vault", "Run azure/provision.sh; containers raw, bronze, silver, gold, quarantine."),
            ("Land raw IPL CSVs in the raw container", "matches.csv and deliveries.csv uploaded (Kaggle IPL dataset or Cricsheet export)."),
            ("Bronze ingestion with explicit schemas", "Typed read with lineage columns _ingested_at and _source_file."),
        ],
    },
    {
        "epic": "Cleansing and modelling (Silver)",
        "stories": [
            ("Standardise franchise names across seasons", "Map renamed franchises, e.g. Delhi Daredevils to Delhi Capitals."),
            ("Quarantine invalid delivery rows", "Rows failing validation go to the quarantine container, not analytics."),
            ("Derive delivery features", "Legal ball, balls faced, bowler runs, wicket credit, phase, boundaries."),
            ("Derive match features", "Batting-first team, chase outcome, no-result flag."),
        ],
    },
    {
        "epic": "Analytics marts (Gold)",
        "stories": [
            ("Batting leaderboard per season", "Runs, strike rate, average, boundaries, rank."),
            ("Bowling leaderboard per season", "Wickets, economy, average, strike rate, rank."),
            ("Team season summary", "Wins, win %, toss wins, batting-first record."),
            ("Phase run rate by team", "Powerplay, middle and death overs."),
            ("Toss impact, venue stats and head-to-head", "Marts supporting the match-strategy questions."),
        ],
    },
    {
        "epic": "Quality, orchestration and observability",
        "stories": [
            ("Data-quality gate before Gold publish", "Uniqueness, referential integrity, ball-count and quarantine-ratio checks."),
            ("Schedule the Databricks job", "Daily job from azure/databricks_job.json."),
            ("Auto-create Jira bug on pipeline failure", "One open bug per failing stage; repeat failures add a comment."),
            ("CI: unit tests on every push", "GitHub Actions running pytest including Spark transform tests."),
        ],
    },
    {
        "epic": "Reporting",
        "stories": [
            ("Dashboard on Gold tables", "Power BI or Databricks SQL dashboard: leaders, team form, venues."),
        ],
    },
]


def build_plan(project_key: str) -> list[dict]:
    plan = []
    for block in BACKLOG:
        epic = build_issue_payload(
            project_key, block["epic"], f"Epic: {block['epic']}", "Epic", labels=["ipl-pipeline"]
        )
        stories = [
            build_issue_payload(project_key, title, desc, "Story", labels=["ipl-pipeline"])
            for title, desc in block["stories"]
        ]
        plan.append({"epic": epic, "stories": stories})
    return plan


def apply_plan(client: JiraClient, plan: list[dict]) -> dict[str, list[str]]:
    created: dict[str, list[str]] = {}
    for block in plan:
        epic_key = client.create_issue(block["epic"])
        created[epic_key] = []
        for story in block["stories"]:
            story["fields"]["parent"] = {"key": epic_key}
            created[epic_key].append(client.create_issue(story))
    return created


def main(argv=None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="actually create the issues")
    args = parser.parse_args(argv)

    project = os.getenv("JIRA_PROJECT_KEY", "IPL")
    plan = build_plan(project)

    if not args.apply:
        for block in plan:
            print(f"EPIC  {block['epic']['fields']['summary']}")
            for s in block["stories"]:
                print(f"  - {s['fields']['summary']}")
        print("\nDry run only. Re-run with --apply to create these in Jira.")
        return

    client = JiraClient.from_env()
    if client is None:
        raise SystemExit("Set JIRA_BASE_URL, JIRA_EMAIL, JIRA_API_TOKEN and JIRA_PROJECT_KEY")
    for epic, stories in apply_plan(client, plan).items():
        print(epic, "->", ", ".join(stories))


if __name__ == "__main__":
    main()
