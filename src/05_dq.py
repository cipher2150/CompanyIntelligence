# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality → `dq_results`; fails the job on any critical check
# MAGIC Critical: empty tables, null keys, duplicate keys (bronze files, silver and gold), referential integrity.
# MAGIC Warning (source-data anomalies, logged not fatal): negative assets, revenue jumps > 10x YoY.

# COMMAND ----------

import datetime as dt

for k, v in {"catalog": "workspace", "schema": "edgar", "run_id": "manual"}.items():
    dbutils.widgets.text(k, v)
spark.sql(f"USE {dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}")
RUN_ID = dbutils.widgets.get("run_id")

KEYS = {
    "bronze_submissions": ["_source_path"],
    "bronze_companyfacts": ["_source_path"],
    "dim_company": ["cik", "effective_from"],
    "fct_filings": ["accession_number", "cik"],
    "fct_financial_facts": ["fact_id"],
    "gold_company_annual": ["cik", "fiscal_year"],
    "gold_sector_rankings": ["cik", "fiscal_year"],
    "gold_filing_activity": ["cik", "filing_month", "form"],
}

checks = []  # (check, table, severity, sql returning failed row count)
for t, keys in KEYS.items():
    k = ", ".join(keys)
    checks.append(("non_empty", t, "critical", f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {t}"))
    checks.append(("null_keys", t, "critical", f"SELECT count(*) FROM {t} WHERE {' OR '.join(c + ' IS NULL' for c in keys)}"))
    checks.append(("duplicate_keys", t, "critical",
                   f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT {k}, count(*) n FROM {t} GROUP BY {k} HAVING n > 1)"))

checks += [
    ("one_current_row_per_cik", "dim_company", "critical",
     "SELECT count(*) FROM (SELECT cik FROM dim_company WHERE is_current GROUP BY cik HAVING count(*) > 1)"),
    ("ref_integrity_cik", "fct_filings", "critical",
     "SELECT count(*) FROM fct_filings f LEFT ANTI JOIN dim_company d ON f.cik = d.cik"),
    ("ref_integrity_cik", "fct_financial_facts", "critical",
     "SELECT count(*) FROM fct_financial_facts f LEFT ANTI JOIN dim_company d ON f.cik = d.cik"),
    ("ref_integrity_cik", "gold_company_annual", "critical",
     "SELECT count(*) FROM gold_company_annual g LEFT ANTI JOIN dim_company d ON g.cik = d.cik AND d.is_current"),
    ("negative_assets", "fct_financial_facts", "warning",
     "SELECT count(*) FROM fct_financial_facts WHERE metric = 'assets' AND value < 0"),
    ("revenue_jump_gt_10x_yoy", "gold_company_annual", "warning",
     "SELECT count(*) FROM gold_company_annual WHERE revenue_yoy > 9"),
]

now = dt.datetime.now(dt.timezone.utc)
rows = []
for check, table, severity, sql in checks:
    failed = int(spark.sql(sql).first()[0])
    rows.append((RUN_ID, check, table, severity, failed == 0, failed, now))

spark.sql("""CREATE TABLE IF NOT EXISTS dq_results (run_id STRING, check STRING, `table` STRING, severity STRING,
             passed BOOLEAN, failed_rows BIGINT, checked_at TIMESTAMP)""")
(spark.createDataFrame(rows, "run_id string, check string, `table` string, severity string, passed boolean, "
                             "failed_rows bigint, checked_at timestamp")
 .write.mode("append").saveAsTable("dq_results"))

for r in rows:
    print(("PASS" if r[4] else "FAIL").ljust(5), r[3].ljust(8), r[1].ljust(26), r[2].ljust(22), r[5])
critical = [r for r in rows if not r[4] and r[3] == "critical"]
if critical:
    raise AssertionError(f"{len(critical)} critical DQ checks failed: {[(r[1], r[2], r[5]) for r in critical]}")
