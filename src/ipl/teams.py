"""Franchise renames, so one team is one team across seasons."""
from __future__ import annotations

TEAM_ALIASES = {
    "Delhi Daredevils": "Delhi Capitals",
    "Kings XI Punjab": "Punjab Kings",
    "Royal Challengers Bangalore": "Royal Challengers Bengaluru",
    "Rising Pune Supergiant": "Rising Pune Supergiants",
    "Pune Warriors": "Pune Warriors India",
}


def canonical_team(name: str | None) -> str | None:
    """Pure-Python version (used in tests and the sample-data generator)."""
    if name is None:
        return None
    cleaned = " ".join(name.split())
    return TEAM_ALIASES.get(cleaned, cleaned)


def canonical_team_col(col):
    """Spark column version of canonical_team."""
    from pyspark.sql import functions as F

    mapping = F.create_map(
        *[F.lit(x) for pair in TEAM_ALIASES.items() for x in pair]
    )
    cleaned = F.trim(F.regexp_replace(col, r"\s+", " "))
    return F.coalesce(mapping[cleaned], cleaned)
