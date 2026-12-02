# IPL Data Engineering: Spark + Azure + Jira

An end-to-end medallion pipeline for IPL ball-by-ball analysis.

```
 raw CSVs (matches, deliveries)
        │  Azure Data Lake Gen2  (containers: raw → bronze → silver → gold, + quarantine)
        ▼
  BRONZE  typed read, lineage columns                       ┐
  SILVER  clean, rename franchises, validate, enrich        │ PySpark on Azure Databricks
  DQ      uniqueness, referential, ball-count, quarantine % │ (Delta tables; Parquet locally)
  GOLD    8 analytics marts                                 ┘
        │                                    │
        ▼                                    ▼ on any stage failure
  Databricks SQL / Power BI              Jira bug (one open ticket per stage; repeats add a comment)
```

**Jira's role:** (1) `python -m ipl.jira_seed --apply` creates the project backlog (5 epics, 17 stories); (2) the pipeline opens or updates a Bug automatically when a stage fails.

## Gold marts

| Table | Answers |
|---|---|
| `batting_leaderboard` | Runs, strike rate, average, 4s/6s, rank per season |
| `bowling_leaderboard` | Wickets, economy, average, strike rate, rank per season |
| `team_season_summary` | Wins, win %, toss wins, batting-first record |
| `phase_run_rate` | Powerplay / middle / death run rate and wickets lost by team |
| `toss_impact` | Does winning the toss win the match, by decision |
| `venue_stats` | Average first-innings score, chase win % per ground |
| `head_to_head` | Team vs team record |
| `player_of_match_leaders` | Award counts |

Cricket rules encoded in Silver: balls faced exclude wides; legal balls exclude wides and no-balls; bowler runs exclude byes, leg byes and penalty runs; run outs, retired and similar dismissals aren't credited to the bowler; super overs are excluded from season stats.

## Run locally

```bash
pip install -e ".[dev]"            # needs Java 11/17 for Spark
python -m ipl.sample_data --out data/raw     # synthetic data; or drop in the real matches.csv / deliveries.csv
python -m ipl.run_pipeline --stage all       # bronze → silver → dq → gold  (outputs under data/)
pytest
```

`data/raw` expects the Kaggle "IPL complete dataset" layout (columns listed in `src/ipl/schemas.py`). The generator is **synthetic**, so don't read its statistics as real cricket.

## Deploy on Azure

1. `SA=<uniquename> KV=<uniquename> JIRA_API_TOKEN=... ./azure/provision.sh` creates the resource group, ADLS Gen2 with the five containers, a Databricks workspace, Key Vault and a service principal.
2. Create a Databricks secret scope `ipl` (keys `sp-client-id`, `sp-client-secret`, `jira-api-token`).
3. Upload the raw CSVs to the `raw` container.
4. `python -m build`, upload the wheel to DBFS, fill in the placeholders in `azure/databricks_job.json`, create the job (it starts paused; daily 02:00 IST schedule).

## Jira setup

```bash
export JIRA_BASE_URL=https://yourorg.atlassian.net JIRA_EMAIL=you@example.com \
       JIRA_API_TOKEN=... JIRA_PROJECT_KEY=IPL
python -m ipl.jira_seed            # dry run
python -m ipl.jira_seed --apply    # create epics + stories
```
Stories are linked to epics via the `parent` field; if your project uses the legacy "Epic Link" field, adjust `apply_plan`.

## Design notes and limits

- **Full refresh** each run (the dataset is small). To go incremental, switch `write_table` to a Delta `MERGE` on `(match_id, inning, over, ball)` and filter Bronze on `_ingested_at`.
- **DQ gate before Gold**: a failing check stops the run before marts are republished, so dashboards keep the last good data.
- **Unity Catalog**: `input_file_name()` in Bronze isn't supported there; swap for `_metadata.file_path`.
- **Runtime version** in `databricks_job.json` (`15.4.x-scala2.12`) may need bumping to a current LTS.

## Verification status

The synthetic-data generator, Jira payload/seeding/failure-reporting logic and team-name mapping have unit tests that pass. The Spark jobs (`bronze`, `silver`, `gold`, `dq`) and the Azure/Databricks files were written but **not executed** in the environment this was built in (no PySpark or Azure access). `tests/test_spark_transforms.py` and the CI smoke test exercise them the first time you run them with PySpark installed, so expect to fix small issues on first run.
