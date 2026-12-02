"""Where the lake lives. Local folders by default, ADLS Gen2 when IPL_ENV=azure."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    raw: str
    bronze: str
    silver: str
    gold: str
    quarantine: str


def get_paths() -> Paths:
    if os.getenv("IPL_ENV", "local") == "azure":
        account = os.environ["AZURE_STORAGE_ACCOUNT"]

        def container(name: str) -> str:
            return f"abfss://{name}@{account}.dfs.core.windows.net"

        return Paths(
            raw=container("raw"),
            bronze=container("bronze"),
            silver=container("silver"),
            gold=container("gold"),
            quarantine=container("quarantine"),
        )

    root = os.getenv("IPL_LOCAL_ROOT", "data")
    return Paths(
        raw=f"{root}/raw",
        bronze=f"{root}/bronze",
        silver=f"{root}/silver",
        gold=f"{root}/gold",
        quarantine=f"{root}/quarantine",
    )


def table_format() -> str:
    """Delta on Azure, plain Parquet locally (no extra jars needed)."""
    return os.getenv("IPL_TABLE_FORMAT") or (
        "delta" if os.getenv("IPL_ENV") == "azure" else "parquet"
    )
