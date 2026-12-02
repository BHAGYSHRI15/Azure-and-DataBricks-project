from __future__ import annotations

import os

from ipl.config import table_format


def get_spark(app_name: str = "ipl-pipeline"):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.shuffle.partitions", os.getenv("IPL_SHUFFLE_PARTITIONS", "8"))
    )

    if os.getenv("IPL_ENV", "local") != "azure":
        builder = builder.master(os.getenv("IPL_SPARK_MASTER", "local[*]"))

    if table_format() == "delta":
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        try:  # only needed outside Databricks
            from delta import configure_spark_with_delta_pip

            return configure_spark_with_delta_pip(builder).getOrCreate()
        except ImportError:
            pass

    # Service-principal access to ADLS Gen2 when running outside Databricks.
    # (On Databricks, set these in the cluster's Spark config instead - see azure/databricks_job.json.)
    account = os.getenv("AZURE_STORAGE_ACCOUNT")
    if account and os.getenv("AZURE_CLIENT_ID"):
        host = f"{account}.dfs.core.windows.net"
        tenant = os.environ["AZURE_TENANT_ID"]
        builder = (
            builder.config(f"spark.hadoop.fs.azure.account.auth.type.{host}", "OAuth")
            .config(
                f"spark.hadoop.fs.azure.account.oauth.provider.type.{host}",
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
            )
            .config(
                f"spark.hadoop.fs.azure.account.oauth2.client.id.{host}",
                os.environ["AZURE_CLIENT_ID"],
            )
            .config(
                f"spark.hadoop.fs.azure.account.oauth2.client.secret.{host}",
                os.environ["AZURE_CLIENT_SECRET"],
            )
            .config(
                f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{host}",
                f"https://login.microsoftonline.com/{tenant}/oauth2/token",
            )
        )

    return builder.getOrCreate()
