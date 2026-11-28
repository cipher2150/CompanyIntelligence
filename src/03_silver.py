# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: incremental MERGEs on business keys
# MAGIC - Only bronze rows newer than the high-water mark in `_pipeline_state` are read (`full` ignores it).
# MAGIC - Latest snapshot per CIK wins.
# MAGIC - `dim_company` SCD2 on name / sic / state; `fct_filings` on (accession_number, cik);
# MAGIC   `fct_financial_facts` on `fact_id` with restatements resolved by latest `filed` (window function).

# COMMAND ----------

from helpers.edgar import concept_units_array_sql, facts_schema_ddl, sector_case_sql

for k, v in {"catalog": "workspace", "schema": "edgar", "mode": "incremental"}.items():
    dbutils.widgets.text(k, v)
CATALOG, SCHEMA, MODE = (dbutils.widgets.get(k) for k in ("catalog", "schema", "mode"))
spark.sql(f"USE {CATALOG}.{SCHEMA}")

spark.sql("CREATE TABLE IF NOT EXISTS _pipeline_state (source STRING, hwm TIMESTAMP, updated_at TIMESTAMP)")

def stage_latest(source):
    """Latest bronze snapshot per CIK above the high-water mark -> temp view `<source>_inc`. Returns new hwm."""
    hwm = None if MODE == "full" else spark.sql(
        f"SELECT max(hwm) h FROM _pipeline_state WHERE source = '{source}'").first().h
    where = f"WHERE _ingested_at > '{hwm}'" if hwm else ""
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW {source}_inc AS
        SELECT cik, raw, _ingested_at FROM (
          SELECT *, row_number() OVER (PARTITION BY cik ORDER BY _ingested_at DESC, _source_path DESC) rn
          FROM bronze_{source} {where}) WHERE rn = 1""")
    new = spark.sql(f"SELECT count(*) n, max(_ingested_at) h FROM {source}_inc").first()
    print(source, "staged companies:", new.n, "hwm:", hwm, "->", new.h)
    return new.h

def save_hwm(source, h):
    if h is not None:
        spark.sql(f"""MERGE INTO _pipeline_state t USING (SELECT '{source}' source, TIMESTAMP'{h}' hwm) s
                      ON t.source = s.source
                      WHEN MATCHED THEN UPDATE SET hwm = s.hwm, updated_at = current_timestamp()
                      WHEN NOT MATCHED THEN INSERT (source, hwm, updated_at) VALUES (s.source, s.hwm, current_timestamp())""")

# COMMAND ----------
# MAGIC %md ## dim_company (SCD2) and fct_filings

# COMMAND ----------

SUB_SCHEMA = """cik STRING, name STRING, sic STRING, sicDescription STRING, category STRING, fiscalYearEnd STRING,
  tickers ARRAY<STRING>, exchanges ARRAY<STRING>, addresses STRUCT<business: STRUCT<stateOrCountry: STRING>>,
  filings STRUCT<recent: STRUCT<accessionNumber: ARRAY<STRING>, filingDate: ARRAY<STRING>,
    reportDate: ARRAY<STRING>, form: ARRAY<STRING>, primaryDocument: ARRAY<STRING>>>"""

sub_hwm = stage_latest("submissions")
spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW sub_parsed AS
  SELECT cik, _ingested_at, from_json(raw, '{SUB_SCHEMA}') j FROM submissions_inc""")

spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW company_stage AS
  SELECT cik, j.name, j.tickers, j.exchanges, j.sic, j.sicDescription AS sic_description,
         {sector_case_sql("try_cast(j.sic AS INT)")} AS sector,
         j.addresses.business.stateOrCountry AS state, j.fiscalYearEnd AS fiscal_year_end,
         j.category AS filer_category,
         sha2(concat_ws('|', coalesce(j.name,''), coalesce(j.sic,''), coalesce(j.addresses.business.stateOrCountry,'')), 256) AS row_hash,
         _ingested_at
  FROM sub_parsed""")

spark.sql("""
  CREATE TABLE IF NOT EXISTS dim_company (
    cik STRING NOT NULL, name STRING, tickers ARRAY<STRING>, exchanges ARRAY<STRING>, sic STRING,
    sic_description STRING, sector STRING, state STRING, fiscal_year_end STRING, filer_category STRING,
    row_hash STRING, effective_from TIMESTAMP NOT NULL, effective_to TIMESTAMP, is_current BOOLEAN NOT NULL,
    updated_at TIMESTAMP)""")

# Classic SCD2 MERGE: changed rows appear twice in the source - once to close the current version
# (merge_key = cik) and once with merge_key NULL so they fall through to INSERT as the new version.
spark.sql("""
  MERGE INTO dim_company t
  USING (
    SELECT cik AS merge_key, s.* FROM company_stage s
    UNION ALL
    SELECT NULL AS merge_key, s.* FROM company_stage s
    JOIN dim_company d ON d.cik = s.cik AND d.is_current AND d.row_hash <> s.row_hash
  ) s
  ON t.cik = s.merge_key AND t.is_current
  WHEN MATCHED AND t.row_hash <> s.row_hash THEN
    UPDATE SET is_current = false, effective_to = s._ingested_at, updated_at = current_timestamp()
  WHEN MATCHED THEN UPDATE SET  -- type-1 attributes refresh in place
    tickers = s.tickers, exchanges = s.exchanges, sic_description = s.sic_description, sector = s.sector,
    fiscal_year_end = s.fiscal_year_end, filer_category = s.filer_category, updated_at = current_timestamp()
  WHEN NOT MATCHED THEN INSERT
    (cik, name, tickers, exchanges, sic, sic_description, sector, state, fiscal_year_end, filer_category,
     row_hash, effective_from, effective_to, is_current, updated_at)
  VALUES (s.cik, s.name, s.tickers, s.exchanges, s.sic, s.sic_description, s.sector, s.state, s.fiscal_year_end,
     s.filer_category, s.row_hash, s._ingested_at, NULL, true, current_timestamp())""")

spark.sql("""
  CREATE TABLE IF NOT EXISTS fct_filings (
    accession_number STRING NOT NULL, cik STRING NOT NULL, form STRING, filing_date DATE, report_date DATE,
    primary_document STRING, _ingested_at TIMESTAMP)""")

# Key is (accession_number, cik): co-registrant filings share one accession number across CIKs.
spark.sql("""
  MERGE INTO fct_filings t
  USING (
    SELECT accn AS accession_number, cik, r.form[i] AS form, to_date(r.filingDate[i]) AS filing_date,
           to_date(nullif(r.reportDate[i], '')) AS report_date, nullif(r.primaryDocument[i], '') AS primary_document,
           _ingested_at
    FROM (SELECT cik, _ingested_at, j.filings.recent r FROM sub_parsed)
    LATERAL VIEW posexplode(r.accessionNumber) x AS i, accn
  ) s
  ON t.accession_number = s.accession_number AND t.cik = s.cik
  WHEN MATCHED AND (t.form IS DISTINCT FROM s.form OR t.report_date IS DISTINCT FROM s.report_date
                    OR t.primary_document IS DISTINCT FROM s.primary_document) THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *""")
save_hwm("submissions", sub_hwm)

# COMMAND ----------
# MAGIC %md ## fct_financial_facts

# COMMAND ----------

cf_hwm = stage_latest("companyfacts")
spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW facts_stage AS
  WITH j AS (SELECT cik, _ingested_at, from_json(raw, '{facts_schema_ddl()}') j FROM companyfacts_inc),
  c AS (SELECT cik, _ingested_at, explode({concept_units_array_sql("j.facts")}) c FROM j),
  u AS (SELECT cik, _ingested_at, c.concept, c.metric, explode(c.units) AS (unit, arr) FROM c WHERE c.units IS NOT NULL),
  f AS (SELECT cik, _ingested_at, concept, metric, unit, explode(arr) f FROM u),
  t AS (
    SELECT cik, concept, metric, unit, to_date(f.start) period_start, to_date(f.`end`) period_end, f.fp,
           f.fy AS fy_reported, f.form, f.val AS value, f.accn AS accession_number, to_date(f.filed) AS filed_date,
           f.frame, _ingested_at
    FROM f),
  k AS (
    SELECT *, sha2(concat_ws('|', cik, concept, unit, coalesce(cast(period_start AS STRING), ''),
                             cast(period_end AS STRING), coalesce(fp, '')), 256) AS fact_id
    FROM t)
  -- restatements: the same period is re-reported in later filings; keep the latest filed value
  SELECT * EXCEPT (rn) FROM (
    SELECT *, row_number() OVER (PARTITION BY fact_id ORDER BY filed_date DESC, accession_number DESC) rn FROM k)
  WHERE rn = 1""")

spark.sql("""
  CREATE TABLE IF NOT EXISTS fct_financial_facts (
    fact_id STRING NOT NULL, cik STRING NOT NULL, concept STRING NOT NULL, metric STRING, unit STRING,
    period_start DATE, period_end DATE NOT NULL, fp STRING, fy_reported INT, form STRING, value DOUBLE,
    accession_number STRING, filed_date DATE, frame STRING, _ingested_at TIMESTAMP)
  CLUSTER BY (cik, concept)""")

spark.sql("""
  MERGE INTO fct_financial_facts t
  USING (SELECT fact_id, cik, concept, metric, unit, period_start, period_end, fp, fy_reported, form, value,
                accession_number, filed_date, frame, _ingested_at FROM facts_stage) s
  ON t.fact_id = s.fact_id
  WHEN MATCHED AND (s.filed_date > t.filed_date OR (s.filed_date = t.filed_date AND s.accession_number > t.accession_number))
    THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *""")
save_hwm("companyfacts", cf_hwm)

# Compacts the small files each MERGE leaves behind (OPTIMIZE is supported on Free Edition serverless).
for t in ["fct_filings", "fct_financial_facts"]:
    spark.sql(f"OPTIMIZE {t}")

for t in ["dim_company", "fct_filings", "fct_financial_facts"]:
    print(t, spark.table(t).count())
