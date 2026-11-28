-- Rank and percentile (cume_dist: share of peers at or below) within (sector, fiscal_year). Companies missing a metric are partitioned apart
-- so they get NULL rank/percentile instead of skewing everyone else's.
CREATE OR REPLACE TABLE gold_sector_rankings AS
SELECT sector, fiscal_year, cik, name, revenue, net_margin, revenue_yoy,
       count(*) OVER (PARTITION BY sector, fiscal_year) AS companies_in_sector,
       CASE WHEN revenue IS NOT NULL THEN
         rank() OVER (PARTITION BY sector, fiscal_year, revenue IS NULL ORDER BY revenue DESC) END AS revenue_rank,
       CASE WHEN revenue IS NOT NULL THEN
         cume_dist() OVER (PARTITION BY sector, fiscal_year, revenue IS NULL ORDER BY revenue) END AS revenue_percentile,
       CASE WHEN net_margin IS NOT NULL THEN
         rank() OVER (PARTITION BY sector, fiscal_year, net_margin IS NULL ORDER BY net_margin DESC) END AS net_margin_rank,
       CASE WHEN net_margin IS NOT NULL THEN
         cume_dist() OVER (PARTITION BY sector, fiscal_year, net_margin IS NULL ORDER BY net_margin) END AS net_margin_percentile,
       CASE WHEN revenue_yoy IS NOT NULL THEN
         rank() OVER (PARTITION BY sector, fiscal_year, revenue_yoy IS NULL ORDER BY revenue_yoy DESC) END AS growth_rank,
       CASE WHEN revenue_yoy IS NOT NULL THEN
         cume_dist() OVER (PARTITION BY sector, fiscal_year, revenue_yoy IS NULL ORDER BY revenue_yoy) END AS growth_percentile
FROM gold_company_annual
WHERE sector IS NOT NULL;
