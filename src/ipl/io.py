from __future__ import annotations

from ipl.config import table_format


def write_table(df, path: str) -> None:
    """Full-refresh write. Fine at IPL scale; see README for the incremental/MERGE upgrade."""
    fmt = table_format()
    writer = df.write.format(fmt).mode("overwrite")
    if fmt == "delta":
        writer = writer.option("overwriteSchema", "true")
    writer.save(path)


def read_table(spark, path: str):
    return spark.read.format(table_format()).load(path)
