-- Filings per company per form per month, with late-filer flags.
-- Deadlines (days after period end): 10-K 60/75/90, 10-Q 40/40/45 for large accelerated / accelerated / other.
-- +3 days grace because a deadline on a weekend or holiday rolls to the next business day.
-- Filer category is the company's *current* category (EDGAR does not publish its history).
-- NT 10-K / NT 10-Q are notices of late filing and always count as late.
CREATE OR REPLACE TABLE gold_filing_activity AS
WITH f AS (
  SELECT f.cik, f.form, CAST(date_trunc('MONTH', f.filing_date) AS DATE) AS filing_month,
         datediff(f.filing_date, f.report_date) AS days_to_file,
         CASE
           WHEN f.form IN ('10-K', '10-KT') THEN
             CASE WHEN d.filer_category LIKE 'Large accelerated%' THEN 60
                  WHEN d.filer_category LIKE 'Accelerated%' THEN 75 ELSE 90 END
           WHEN f.form = '10-Q' THEN
             CASE WHEN d.filer_category LIKE 'Large accelerated%' OR d.filer_category LIKE 'Accelerated%'
                  THEN 40 ELSE 45 END
         END AS deadline_days
  FROM fct_filings f
  LEFT JOIN dim_company d ON d.cik = f.cik AND d.is_current
  WHERE f.filing_date IS NOT NULL
)
SELECT cik, filing_month, form,
       count(*) AS n_filings,
       count_if(days_to_file > deadline_days + 3 OR form LIKE 'NT %') AS n_late,
       count_if(days_to_file > deadline_days + 3 OR form LIKE 'NT %') > 0 AS is_late_filer,
       max(days_to_file) AS max_days_to_file
FROM f
GROUP BY cik, filing_month, form;
