"""Entry point.  python -m ipl.run_pipeline --stage all"""
from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone

from ipl.config import get_paths
from ipl.jira_notify import report_failure

log = logging.getLogger("ipl")

# 'all' runs DQ between Silver and Gold so bad data never reaches published marts.
ORDER = ["bronze", "silver", "dq", "gold"]


def _stage_fn(name: str):
    if name == "bronze":
        from ipl.jobs import bronze as mod
    elif name == "silver":
        from ipl.jobs import silver as mod
    elif name == "dq":
        from ipl import dq as mod
    else:
        from ipl.jobs import gold as mod
    return mod.run


def main(argv=None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="IPL medallion pipeline")
    parser.add_argument("--stage", choices=["all", *ORDER], default="all")
    args = parser.parse_args(argv)

    run_id = os.getenv("IPL_RUN_ID") or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    stages = ORDER if args.stage == "all" else [args.stage]
    paths = get_paths()

    from ipl.spark_session import get_spark

    spark = get_spark()
    current = None
    try:
        for current in stages:
            log.info("Running stage %s (run %s)", current, run_id)
            _stage_fn(current)(spark, paths)
        log.info("Pipeline finished: %s", ", ".join(stages))
    except Exception as exc:
        ticket = report_failure(current, exc, run_id)
        log.error("Stage %s failed (Jira: %s)", current, ticket or "not reported")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
