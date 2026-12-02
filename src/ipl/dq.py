"""Data-quality gate that runs on Silver, before Gold is published."""
from __future__ import annotations

import logging
from dataclasses import dataclass

from pyspark.sql import functions as F

from ipl.io import read_table

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


def run_checks(matches, deliveries, quarantined_rows: int, raw_delivery_rows: int,
               max_quarantine_ratio: float = 0.01) -> list[CheckResult]:
    results: list[CheckResult] = []

    n_matches = matches.count()
    results.append(CheckResult("matches_not_empty", n_matches > 0, f"{n_matches} matches"))

    dup_ids = n_matches - matches.select("id").distinct().count()
    results.append(CheckResult("match_id_unique", dup_ids == 0, f"{dup_ids} duplicate ids"))

    undated = matches.filter(F.col("match_date").isNull()).count()
    results.append(CheckResult("match_date_parsed", undated == 0, f"{undated} unparsed dates"))

    orphans = deliveries.filter(F.col("season").isNull()).count()
    results.append(
        CheckResult("deliveries_have_match", orphans == 0, f"{orphans} deliveries without a match")
    )

    over_limit = (
        deliveries.filter(F.col("is_super_over") == 0)
        .groupBy("match_id", "inning")
        .agg(F.sum(F.col("is_legal").cast("int")).alias("legal"))
        .filter(F.col("legal") > 120)
        .count()
    )
    results.append(
        CheckResult("max_120_legal_balls_per_innings", over_limit == 0, f"{over_limit} innings over 120")
    )

    ratio = quarantined_rows / max(raw_delivery_rows, 1)
    results.append(
        CheckResult(
            "quarantine_ratio_below_threshold",
            ratio <= max_quarantine_ratio,
            f"{quarantined_rows}/{raw_delivery_rows} rows quarantined ({ratio:.2%})",
        )
    )
    return results


def run(spark, paths) -> None:
    matches = read_table(spark, f"{paths.silver}/matches")
    deliveries = read_table(spark, f"{paths.silver}/deliveries")
    quarantined = read_table(spark, f"{paths.quarantine}/deliveries").count()
    raw_rows = read_table(spark, f"{paths.bronze}/deliveries").count()

    results = run_checks(matches, deliveries, quarantined, raw_rows)
    for r in results:
        log.info("DQ %-40s %s  %s", r.name, "PASS" if r.passed else "FAIL", r.detail)
    failed = [r for r in results if not r.passed]
    if failed:
        raise DataQualityError("; ".join(f"{r.name}: {r.detail}" for r in failed))
