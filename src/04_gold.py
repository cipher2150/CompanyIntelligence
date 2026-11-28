# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: run `sql/gold_*.sql` in dependency order
# MAGIC Gold is small, so it is recomputed with `CREATE OR REPLACE TABLE` (keeps Delta history for time travel).

# COMMAND ----------

import os

for k, v in {"catalog": "workspace", "schema": "edgar"}.items():
    dbutils.widgets.text(k, v)
spark.sql(f"USE {dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}")

SQL_DIR = os.path.join(os.getcwd(), "..", "sql")
for name in ["gold_company_annual", "gold_sector_rankings", "gold_filing_activity"]:
    with open(os.path.join(SQL_DIR, f"{name}.sql")) as f:
        spark.sql(f.read().strip().rstrip(";"))
    print(name, spark.table(name).count())
