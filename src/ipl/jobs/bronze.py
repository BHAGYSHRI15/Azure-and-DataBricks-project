"""Bronze: raw CSVs -> typed tables, untouched except for lineage columns."""
from __future__ import annotations

from pyspark.sql import functions as F

from ipl.io import write_table
from ipl.schemas import DELIVERIES_SCHEMA, MATCHES_SCHEMA


def run(spark, paths) -> None:
    for name, schema in (("matches", MATCHES_SCHEMA), ("deliveries", DELIVERIES_SCHEMA)):
        df = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .schema(schema)
            .csv(f"{paths.raw}/{name}.csv")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
        )
        write_table(df, f"{paths.bronze}/{name}")
