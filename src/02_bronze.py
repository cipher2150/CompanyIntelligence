# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: Volume JSON → `bronze_submissions`, `bronze_companyfacts`
# MAGIC Auto Loader (`availableNow`) with a checkpoint per table: every landed file is loaded exactly once,
# MAGIC so reruns never duplicate files. Raw JSON is kept as a string.

# COMMAND ----------

from pyspark.sql import functions as F

for k, v in {"catalog": "workspace", "schema": "edgar"}.items():
    dbutils.widgets.text(k, v)
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

for kind in ["submissions", "companyfacts"]:
    table = f"{CATALOG}.{SCHEMA}.bronze_{kind}"
    q = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "binaryFile")  # whole file per row, no JSON inference on huge docs
         .option("pathGlobFilter", "*.json")
         .load(f"{RAW}/{kind}")
         .select(F.regexp_extract("path", r"CIK(\d{10})", 1).alias("cik"),
                 F.col("content").cast("string").alias("raw"),
                 F.current_timestamp().alias("_ingested_at"),
                 F.col("path").alias("_source_path"))
         .writeStream
         .option("checkpointLocation", f"{RAW}/_checkpoints/bronze_{kind}")
         .trigger(availableNow=True)
         .toTable(table))
    q.awaitTermination()
    print(table, spark.table(table).count(), "rows")
