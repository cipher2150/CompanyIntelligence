-- One row per company per fiscal year.
-- Annual facts = fp 'FY' facts (10-K, or an 8-K recast that restated them) where
--   duration metrics span ~1 year (350-380 days), and
--   balance-sheet (instant) metrics sit on a fiscal year-end date (an end date of some ~1-year duration fact).
-- Form is deliberately not filtered: the latest restatement of an annual figure is sometimes an 8-K.
-- fiscal_year = calendar year of (period_end - 14 days), so 52/53-week years ending in the first days of
-- January count toward the prior year. Only USD / USD-per-share units, for comparability.
CREATE OR REPLACE TABLE gold_company_annual AS
WITH facts AS (
  SELECT cik, metric, period_start, period_end, value, filed_date
  FROM fct_financial_facts
  WHERE fp = 'FY' AND unit IN ('USD', 'USD/shares')
),
year_ends AS (
  SELECT DISTINCT cik, period_end FROM facts WHERE datediff(period_end, period_start) BETWEEN 350 AND 380
),
annual AS (
  SELECT cik, metric, period_end, value, filed_date, year(date_sub(period_end, 14)) AS fiscal_year
  FROM (
    SELECT cik, metric, period_end, value, filed_date FROM facts
    WHERE datediff(period_end, period_start) BETWEEN 350 AND 380
    UNION ALL
    SELECT f.cik, f.metric, f.period_end, f.value, f.filed_date FROM facts f
    LEFT SEMI JOIN year_ends y ON y.cik = f.cik AND y.period_end = f.period_end
    WHERE f.period_start IS NULL)
),
-- one value per (company, metric, year): latest period end, then latest filing, then the larger of the
-- two revenue tags (when a company reports both, `Revenues` is the total).
picked AS (
  SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY cik, metric, fiscal_year
                                 ORDER BY period_end DESC, filed_date DESC, value DESC) AS rn
    FROM annual)
  WHERE rn = 1
),
wide AS (
  SELECT cik, fiscal_year, max(period_end) AS fiscal_period_end,
         max(CASE WHEN metric = 'revenue' THEN value END)             AS revenue,
         max(CASE WHEN metric = 'net_income' THEN value END)          AS net_income,
         max(CASE WHEN metric = 'operating_income' THEN value END)    AS operating_income,
         max(CASE WHEN metric = 'assets' THEN value END)              AS assets,
         max(CASE WHEN metric = 'liabilities' THEN value END)         AS liabilities,
         max(CASE WHEN metric = 'stockholders_equity' THEN value END) AS stockholders_equity,
         max(CASE WHEN metric = 'eps_diluted' THEN value END)         AS eps_diluted,
         max(CASE WHEN metric = 'cash' THEN value END)                AS cash
  FROM picked
  GROUP BY cik, fiscal_year
),
prev AS (
  SELECT *,
         lag(fiscal_year) OVER w AS prev_year,
         lag(revenue) OVER w     AS prev_revenue,
         lag(net_income) OVER w  AS prev_net_income
  FROM wide
  WINDOW w AS (PARTITION BY cik ORDER BY fiscal_year)
)
SELECT p.cik, d.name, d.sector, p.fiscal_year, p.fiscal_period_end,
       p.revenue, p.net_income, p.operating_income, p.assets, p.liabilities, p.stockholders_equity,
       p.eps_diluted, p.cash,
       p.net_income / nullif(p.revenue, 0)       AS net_margin,
       p.operating_income / nullif(p.revenue, 0) AS operating_margin,
       CASE WHEN p.prev_year = p.fiscal_year - 1 AND p.prev_revenue > 0
            THEN p.revenue / p.prev_revenue - 1 END AS revenue_yoy,
       CASE WHEN p.prev_year = p.fiscal_year - 1 AND p.prev_net_income <> 0
            THEN (p.net_income - p.prev_net_income) / abs(p.prev_net_income) END AS net_income_yoy
FROM prev p
LEFT JOIN dim_company d ON d.cik = p.cik AND d.is_current;
