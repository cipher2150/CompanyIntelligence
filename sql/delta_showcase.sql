-- Delta Lake showcase: history + time travel of gold before/after the latest run.
-- Run in the Databricks SQL editor (or any notebook) after at least two job runs.
USE workspace.edgar;

-- 1. Every job run is a new table version.
DESCRIBE HISTORY gold_company_annual;

-- 2. MERGE metrics on silver show how small incremental runs are.
SELECT version, timestamp, operation,
       operationMetrics.numTargetRowsInserted AS inserted,
       operationMetrics.numTargetRowsUpdated  AS updated
FROM (DESCRIBE HISTORY fct_financial_facts)
WHERE operation = 'MERGE'
ORDER BY version DESC;

-- 3. Time travel: gold as of the previous version vs now.
BEGIN
  DECLARE prev_version BIGINT;
  SET prev_version = (SELECT max(version) - 1 FROM (DESCRIBE HISTORY gold_company_annual));
  EXECUTE IMMEDIATE
  'WITH b AS (SELECT cik, fiscal_year, revenue, net_income FROM gold_company_annual VERSION AS OF ' || prev_version || '),
        a AS (SELECT cik, fiscal_year, revenue, net_income FROM gold_company_annual)
   SELECT ' || prev_version || ' AS version_before,
          (SELECT count(*) FROM b) AS rows_before,
          (SELECT count(*) FROM a) AS rows_after,
          (SELECT count(*) FROM a LEFT ANTI JOIN b USING (cik, fiscal_year)) AS rows_added,
          (SELECT count(*) FROM b LEFT ANTI JOIN a USING (cik, fiscal_year)) AS rows_removed,
          (SELECT count(*) FROM a JOIN b USING (cik, fiscal_year)
            WHERE a.revenue IS DISTINCT FROM b.revenue OR a.net_income IS DISTINCT FROM b.net_income) AS rows_changed';
END;

-- 4. File compaction (supported on Free Edition serverless; the silver task also runs it).
OPTIMIZE fct_financial_facts;
