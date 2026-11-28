-- Five datasets for a Databricks AI/BI dashboard over workspace.edgar (prod).
-- "Latest year" = most recent fiscal year that at least 80% of the best-covered year's companies have reported,
-- so a half-filed current year doesn't dominate.

-- 1. top_growers_by_sector: top 5 revenue growers per sector in the latest year
WITH cov AS (SELECT fiscal_year, count(*) n FROM workspace.edgar.gold_company_annual WHERE revenue IS NOT NULL GROUP BY 1),
yr AS (SELECT max(fiscal_year) y FROM cov WHERE n >= 0.8 * (SELECT max(n) FROM cov))
SELECT r.sector, r.growth_rank, r.name, round(r.revenue / 1e9, 2) AS revenue_bn,
       round(100 * r.revenue_yoy, 1) AS revenue_yoy_pct, round(100 * r.growth_percentile) AS growth_pctile, r.fiscal_year
FROM workspace.edgar.gold_sector_rankings r JOIN yr ON r.fiscal_year = yr.y
WHERE r.growth_rank <= 5
ORDER BY r.sector, r.growth_rank;

-- 2. margin_distribution: net margin histogram (5-point buckets, clipped to [-50%, 60%]) by sector, latest year
WITH cov AS (SELECT fiscal_year, count(*) n FROM workspace.edgar.gold_company_annual WHERE revenue IS NOT NULL GROUP BY 1),
yr AS (SELECT max(fiscal_year) y FROM cov WHERE n >= 0.8 * (SELECT max(n) FROM cov))
SELECT sector,
       CAST(5 * floor(least(greatest(100 * net_margin, -50), 59.99) / 5) AS INT) AS net_margin_bucket_pct,
       count(*) AS companies
FROM workspace.edgar.gold_company_annual JOIN yr ON fiscal_year = yr.y
WHERE net_margin IS NOT NULL
GROUP BY ALL
ORDER BY sector, net_margin_bucket_pct;

-- 3. filing_activity: filings per month by form group over the last 36 months, with late filings
SELECT filing_month,
       CASE WHEN form IN ('10-K', '10-Q', '8-K', '4', 'S-8', 'DEF 14A') THEN form
            WHEN form LIKE 'NT %' THEN 'NT (late notice)' ELSE 'Other' END AS form_group,
       sum(n_filings) AS filings, sum(n_late) AS late_filings, count_if(is_late_filer) AS late_company_months
FROM workspace.edgar.gold_filing_activity
WHERE filing_month >= add_months(date_trunc('MONTH', current_date()), -36)
GROUP BY ALL
ORDER BY filing_month, form_group;

-- 4. dq_status: every check from the latest job run, plus pass rate across all runs
WITH latest AS (SELECT run_id FROM workspace.edgar.dq_results ORDER BY checked_at DESC LIMIT 1)
SELECT d.check, d.`table`, d.severity, d.passed, d.failed_rows, d.checked_at,
       round(100 * avg(CAST(h.passed AS INT)), 1) AS pass_rate_all_runs_pct, count(h.run_id) AS runs
FROM workspace.edgar.dq_results d
JOIN latest l ON d.run_id = l.run_id
JOIN workspace.edgar.dq_results h ON h.check = d.check AND h.`table` = d.`table`
GROUP BY d.check, d.`table`, d.severity, d.passed, d.failed_rows, d.checked_at
ORDER BY d.passed, d.severity, d.`table`, d.check;

-- 5. company_profile: every company's yearly history; the dashboard filters it by `ticker` (default AAPL)
SELECT c.tickers[0] AS ticker, c.name, array_join(c.tickers, ', ') AS tickers, c.sector, c.sic_description, c.state, c.filer_category,
       g.fiscal_year, round(g.revenue / 1e9, 2) AS revenue_bn, round(g.net_income / 1e9, 2) AS net_income_bn,
       round(100 * g.net_margin, 1) AS net_margin_pct, round(100 * g.operating_margin, 1) AS operating_margin_pct,
       round(100 * g.revenue_yoy, 1) AS revenue_yoy_pct, g.eps_diluted,
       r.revenue_rank AS sector_revenue_rank, r.companies_in_sector
FROM workspace.edgar.dim_company c
JOIN workspace.edgar.gold_company_annual g ON g.cik = c.cik
LEFT JOIN workspace.edgar.gold_sector_rankings r ON r.cik = g.cik AND r.fiscal_year = g.fiscal_year
WHERE c.is_current AND size(c.tickers) > 0
ORDER BY c.name, g.fiscal_year;
