# Databricks notebook source
# MAGIC %md
# MAGIC # IPL Pipeline: Bronze -> Silver -> Gold
# MAGIC Import this file into Databricks (Workspace > Import) and attach it to your cluster.
# MAGIC Based on the Kaggle IPL dataset (matches.csv, deliveries.csv).

# COMMAND ----------
# 1. CONFIG + STORAGE AUTH
# One-time setup (Databricks CLI or UI): create a secret scope "ipl" with key "storage-key"
# holding your storage account access key (Storage account > Access keys).
from pyspark.sql import functions as F

ACCOUNT = "iplstorage01"
spark.conf.set(
    f"fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net",
    dbutils.secrets.get(scope="ipl", key="storage-key"),
)

def path(container, name=""):
    return f"abfss://{container}@{ACCOUNT}.dfs.core.windows.net/{name}"

# COMMAND ----------
# 2. BRONZE: read raw CSVs
matches = spark.read.csv(path("bronze", "matches.csv"), header=True, inferSchema=True)
deliv   = spark.read.csv(path("bronze", "deliveries.csv"), header=True, inferSchema=True)

print("matches columns:", matches.columns)
print("deliveries columns:", deliv.columns)
print("matches rows:", matches.count(), "| deliveries rows:", deliv.count())

# COMMAND ----------
# 3. Handle column-name differences between Kaggle versions
if "batsman" in deliv.columns and "batter" not in deliv.columns:
    deliv = deliv.withColumnRenamed("batsman", "batter")

required = ["match_id", "batter", "batsman_runs"]
missing = [c for c in required if c not in deliv.columns]
assert not missing, f"deliveries.csv is missing columns: {missing}"

# COMMAND ----------
# 4. SILVER: clean + join
deliv_clean = (
    deliv.dropDuplicates()
         .na.drop(subset=["match_id", "batter", "batsman_runs"])
         .withColumn("batsman_runs", F.col("batsman_runs").cast("int"))
)

matches_clean = (
    matches.dropDuplicates(["id"])
           .withColumnRenamed("id", "match_id")
           .withColumn("match_date", F.to_date("date"))
           .withColumn("year", F.year("match_date"))
)

# Silver tables
deliv_clean.write.mode("overwrite").format("delta").save(path("silver", "deliveries"))
matches_clean.write.mode("overwrite").format("delta").save(path("silver", "matches"))

# Joined table (ticket IPL-4)
full = deliv_clean.join(
    matches_clean.select("match_id", "year", "venue", "winner"),
    on="match_id",
    how="inner",
)
full.write.mode("overwrite").format("delta").save(path("silver", "deliveries_matches"))

# COMMAND ----------
# 5. GOLD: analytics tables
# 5a. Top 10 run scorers
top_batters = (
    full.groupBy("batter")
        .agg(F.sum("batsman_runs").alias("runs"))
        .orderBy(F.col("runs").desc())
        .limit(10)
)
top_batters.write.mode("overwrite").format("delta").save(path("gold", "top_batters"))

# 5b. Matches per season
matches_per_season = (
    matches_clean.groupBy("year")
                 .agg(F.count("*").alias("matches"))
                 .orderBy("year")
)
matches_per_season.write.mode("overwrite").format("delta").save(path("gold", "matches_per_season"))

# 5c. Wins by team
wins_by_team = (
    matches_clean.where(F.col("winner").isNotNull())
                 .groupBy("winner")
                 .agg(F.count("*").alias("wins"))
                 .orderBy(F.col("wins").desc())
)
wins_by_team.write.mode("overwrite").format("delta").save(path("gold", "wins_by_team"))

# COMMAND ----------
# 6. Show results (take these screenshots for your portfolio)
display(top_batters)
display(matches_per_season)
display(wins_by_team)

# COMMAND ----------
# 7. OPTIONAL: CSV copies of gold tables so Power BI can read them easily
# (Power BI: Get Data > Azure Data Lake Storage Gen2 > gold/csv)
for name, df in [("top_batters", top_batters),
                 ("matches_per_season", matches_per_season),
                 ("wins_by_team", wins_by_team)]:
    (df.coalesce(1).write.mode("overwrite").option("header", True)
       .csv(path("gold", f"csv/{name}")))

print("Pipeline finished.")
