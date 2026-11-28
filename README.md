# Company Intelligence Lakehouse

**Fundamentals and filing behaviour for the 300 largest US-listed companies, built straight from SEC EDGAR
into a Delta Lake medallion on Databricks Free Edition: incremental, data-quality gated, $0.**

One scheduled Databricks job pulls each company's filing history and XBRL financials from the SEC's public
APIs. It lands the raw JSON in a Unity Catalog Volume and refines it through bronze → silver → gold with
Auto Loader, SCD2 `MERGE`s and window functions. Each run ends with a data-quality gate that fails the job
on any critical check. The gold tables answer questions like "who grew fastest in their sector last year?",
"what does the margin distribution look like?" and "who files late?".

## Architecture

```mermaid
flowchart LR
  subgraph SEC["SEC EDGAR (public, ≤ 8 req/s, User-Agent)"]
    T[company_tickers.json]
    S[submissions/CIK.json]
    F[companyfacts/CIK.json]
  end
  subgraph DBX["Databricks Free Edition · serverless · Unity Catalog: workspace.edgar"]
    I[["01 ingest<br/>requests + rate limiter"]]
    V[("Volume raw<br/>/kind/ingest_date=YYYY-MM-DD/")]
    B1[(bronze_submissions)]
    B2[(bronze_companyfacts)]
    D[(dim_company<br/>SCD2)]
    FF[(fct_filings)]
    FA[(fct_financial_facts)]
    G1[(gold_company_annual)]
    G2[(gold_sector_rankings)]
    G3[(gold_filing_activity)]
    Q[(dq_results)]
    DASH{{AI/BI dashboard}}
  end
  T & S & F --> I --> V
  V -- "Auto Loader<br/>availableNow" --> B1 & B2
  B1 -- "MERGE (hwm)" --> D & FF
  B2 -- "MERGE + restatement window" --> FA
  D & FA --> G1 --> G2
  D & FF --> G3
  D & FF & FA & G1 & G2 & G3 --> Q
  G1 & G2 & G3 & Q --> DASH
```

Job `edgar_lakehouse`: `ingest → bronze → silver → gold → dq`, with job parameters `n_companies`
and `mode` (`full` | `incremental`, default `incremental`), plus `catalog` and `schema`.

## Table catalog

Schema `workspace.edgar` (prod) / `workspace.edgar_dev` (dev). Row counts are from the prod run on 2026-11-28 (300 companies).

| Layer | Object | Grain / key | Load | Rows |
|---|---|---|---|---|
| landing | Volume `raw` | `/{submissions,companyfacts}/ingest_date=YYYY-MM-DD/CIK##########_<run ts>.json` | ingest writes files | 587 files, 979 MB of companyfacts |
| bronze | `bronze_submissions` | one row per landed file (`_source_path`) · `cik, raw, _ingested_at, _source_path` | Auto Loader `binaryFile`, availableNow, checkpointed | 300 |
| bronze | `bronze_companyfacts` | same | same | 287 |
| silver | `dim_company` | `(cik, effective_from)`, one `is_current` row per cik · name, tickers, exchanges, sic, sic_description, sector, state, fiscal_year_end, filer_category | SCD2 `MERGE` (name / sic / state tracked; the rest type-1) | 300 |
| silver | `fct_filings` | `(accession_number, cik)` · form, filing_date, report_date, primary_document | `MERGE` | 376,371 |
| silver | `fct_financial_facts` | `fact_id` = hash(cik, concept, unit, period_start, period_end, fp) | `MERGE`, latest `filed` wins | 194,777 |
| gold | `gold_company_annual` | `(cik, fiscal_year)` · revenue, net income, operating income, assets, liabilities, equity, diluted EPS, cash, net and operating margin, revenue and net income YoY | `CREATE OR REPLACE` from `sql/` | 3,876 |
| gold | `gold_sector_rankings` | `(cik, fiscal_year)` · rank and percentile (cume_dist) of revenue, net margin and growth within sector-year | same | 3,876 |
| gold | `gold_filing_activity` | `(cik, filing_month, form)` · n_filings, n_late, is_late_filer, max_days_to_file | same | 93,212 |
| ops | `dq_results` | `run_id, check, table, severity, passed, failed_rows, checked_at` | append per run | 30 checks per run |
| ops | `_pipeline_state` | high-water mark of `_ingested_at` per bronze source | `MERGE` | 2 |

**Concepts** (`src/helpers/edgar.py: CONCEPT_TO_METRIC`), all `us-gaap`:
`Revenues` + `RevenueFromContractWithCustomerExcludingAssessedTax` → `revenue`; `NetIncomeLoss`;
`OperatingIncomeLoss`; `Assets`; `Liabilities`; `StockholdersEquity`; `EarningsPerShareDiluted`;
`CashAndCashEquivalentsAtCarryingValue`.

**Design decisions**
- **Incremental ingest.** `incremental` mode downloads every company's submissions file (one request each).
  It lands files only for companies whose newest accession number is not yet in `fct_filings`, so companyfacts
  is fetched only for new filers or companies with new filings. On a day with no new filings, 300 companies
  cost 301 requests and land 0 files.
- **Idempotent bronze.** The Auto Loader checkpoint guarantees each landed file is loaded exactly once.
  Re-landing the same company on another run is a new snapshot (new file name), not a duplicate.
- **Incremental silver.** Silver reads only bronze rows newer than the high-water mark, takes the latest
  snapshot per CIK and `MERGE`s. `full` mode ignores the high-water mark and reprocesses everything; that is
  still safe because every write is a `MERGE` on business keys.
- **Restatements.** The same period is re-reported in later 10-Ks, 10-Qs and 8-K recasts.
  `row_number() OVER (PARTITION BY fact_id ORDER BY filed DESC, accn DESC)` keeps the latest value, and the
  `MERGE` only overwrites when the incoming value was filed later. The key adds `unit` and `period_start` to
  the brief's (cik, concept, period_end, fp): without `period_start`, a 10-Q's 3-month and year-to-date values
  (same end date, same fp) would collapse into one.
- **`fct_filings` key is `(accession_number, cik)`, not accession alone.** In the prod data, 1,052 accession
  numbers are shared by several CIKs (co-registrant filings, such as a parent and its subsidiary). A key on
  accession alone would silently drop those filings.
- **Annual figures.** `fp = 'FY'` facts whose duration is about a year, plus balance-sheet values dated on
  those fiscal year-ends. The form type is deliberately not filtered, because the latest restatement of an
  annual number is sometimes an 8-K (Apple's FY2010 figures were last restated that way in 2013).
  `fiscal_year = year(period_end - 14 days)`, which handles 52/53-week years that end in early January.
- **Sector** comes from the SEC SIC division ranges (`SIC_DIVISIONS`). It is compiled to a SQL `CASE` by
  `sector_case_sql`, so there's no Python UDF on serverless.
- **Late filers.** A filing is late if `filing_date - report_date` is more than 3 days past the 10-K deadline
  (60/75/90 days) or the 10-Q deadline (40/40/45 days) for the company's filer category. The 3-day grace
  covers deadlines that fall on weekends and holidays. `NT 10-K` / `NT 10-Q` notices always count as late.
- **Data quality** (`src/05_dq.py`). Checks marked critical fail the job: non-empty tables, null keys,
  duplicate keys (bronze, silver and gold), one current dim row per CIK, and referential integrity of facts,
  filings and gold to `dim_company`. Negative assets and revenue jumps above 10x year over year are anomalies
  in the source data, not pipeline bugs, so they are logged as warnings.

## Deploy (5 commands)

Prerequisites: a Databricks Free Edition workspace, and the CLI installed with
`brew tap databricks/tap && brew trust databricks/tap && brew install databricks`.

```bash
databricks configure --host https://<your-workspace>.cloud.databricks.com        # paste a PAT
databricks secrets create-scope edgar
databricks secrets put-secret edgar sec_user_agent --string-value "Full Name you@example.com"
databricks bundle deploy -t dev                                                   # or -t prod
databricks bundle run -t dev edgar_lakehouse --params mode=full                    # later runs: incremental
```

Targets: `dev` → schema `edgar_dev`, 20 companies, and its schedule always paused (development mode).
`prod` → schema `edgar`, 300 companies. The ingest task creates the schema and volume on first run. Override
anything per run, for example `--params n_companies=50,mode=incremental`.

**Local tests** use pure Python, with no Spark or Java: `python3 -m venv .venv && .venv/bin/pip install pytest requests && .venv/bin/pytest`.

### Schedule (paused by default)
The job runs daily at 06:00 UTC, but the schedule is deployed **PAUSED** to save Free Edition quota.
To unpause it, use either:
- **UI:** Jobs & Pipelines → `edgar_lakehouse` (the prod one, without the `[dev …]` prefix) → right panel
  **Schedules & Triggers** → **Resume**.
- **Code:** set `pause_status: UNPAUSED` in `resources/edgar_job.yml`, then run `databricks bundle deploy -t prod`.

## Step 0 probe results: the path this project uses

| Probe | Result | Decision |
|---|---|---|
| `databricks bundle validate/deploy/run/destroy` with a throwaway bundle | All worked | **Databricks Asset Bundles** (`databricks.yml` + `resources/`), not the `workspace import` fallback |
| Default catalog (`databricks settings default-namespace get`) | `workspace` | `catalog` variable defaults to `workspace` |
| Serverless job opening TLS to `www.sec.gov`, `data.sec.gov` | Connected, with SEC's own certificates; `requests` 2.32.5 present | **Ingestion runs inside Databricks** (serverless notebook task). No local download script; the laptop only runs the CLI |
| `databricks secrets create-scope` | Works on Free Edition | User-Agent kept in secret `edgar/sec_user_agent`, never in git or job config |
| `OPTIMIZE` on a managed table | Works | Silver runs `OPTIMIZE` on `fct_filings` and `fct_financial_facts` after each MERGE |

## Free Edition limits encountered

- **Serverless only.** No classic clusters, init scripts, RDDs or DBFS root. All code is DataFrame / Spark SQL;
  files live in a UC Volume, and Auto Loader checkpoints live in the same Volume (`raw/_checkpoints/`).
- **Fixed cost per run.** Each job run spends roughly 60–90 s on serverless startup and per-task scheduling, so
  an incremental run with nothing new still takes about 2 minutes (133 s for 300 companies). Running all five
  steps as one notebook would be faster, but would lose per-task retry and visibility.
- **Daily compute quota.** Not hit. Building this project took 9 job runs (5 dev, 3 prod, 1 probe) on 2026-11-28, including a full prod
  load of 300 companies, without throttling, so prod did not have to be scaled down. The schedule is still
  paused because quota is shared with everything else in the workspace.
- **One small SQL warehouse** (Serverless Starter Warehouse) for the dashboard and ad-hoc SQL. It is enough
  for these table sizes.
- Newer Homebrew versions refuse untrusted taps: run `brew trust databricks/tap` before installing the CLI.

## Known data limitations

- Before ASC 606 (about 2018), many companies tagged revenue as `SalesRevenueNet` or other concepts outside
  the agreed concept list. Those years have net income and balance-sheet values but `revenue IS NULL`
  (3,058 of 3,876 company-years have revenue).
- Foreign private issuers that report in IFRS (`ifrs-full` taxonomy) have filings but no `us-gaap` facts:
  229 of 300 companies have annual financials, and 13 have no companyfacts at all.
- EPS is only split-adjusted where a later filing re-reported it. Older years keep the as-filed value.
- `fct_filings` covers `filings.recent` (the latest ~1,000 filings or one year per company). Older paginated
  history files are not loaded.
- Filer category (which sets the late-filing deadline) is the company's current category; EDGAR publishes no
  history of it.

## Delta showcase

`sql/delta_showcase.sql` (run it in the SQL editor) shows:
- `DESCRIBE HISTORY` on gold.
- MERGE insert/update metrics per silver version.
- A time-travel comparison of `gold_company_annual VERSION AS OF <previous>` against the current table.
- `OPTIMIZE`.

Real outputs from this build:
- dev, after an incremental run that added 5 companies to the original 20: 333 → 412 rows,
  **79 added, 0 changed**. The `fct_financial_facts` MERGE inserted 4,047 rows and updated 0.
- prod, after fixing the annual-figure logic: **15 rows added, 193 removed, 94 changed**.

## Dashboard (AI/BI)

The **Company Intelligence** dashboard is code: `dashboards/build_dashboard.py` turns the five datasets in
`dashboards/queries.sql` into `dashboards/company_intelligence.lvdash.json`, and `databricks bundle deploy`
creates and publishes it (`resources/dashboard.yml`). Dev gets its own copy, `[dev <user>] Company Intelligence`,
reading `edgar_dev`.

Open it from the sidebar: **Dashboards** → **Company Intelligence**. It has one page:
- **DQ counters:** checks in the latest run, checks not passing, critical failures.
- **Top 5 revenue growers per sector** (bar) and **net margin distribution by sector** (stacked bar), for the latest fiscal year.
- **Filings per month by form** (line) and **late filings per month** (bar), for the last 36 months.
- **Company (ticker)** filter (default AAPL), driving a revenue and net income trend line and a profile table.
- **Data quality table** for the latest run, with pass rates across all runs.

To change it, edit `queries.sql` or the layout in `build_dashboard.py`, then run
`python3 dashboards/build_dashboard.py && databricks bundle deploy -t prod`. Edits made in the UI are overwritten
on the next deploy unless you copy them back. To capture UI edits, run
`databricks bundle generate dashboard --resource company_intelligence --force`.

### Building it by hand instead (click by click)

1. In the left sidebar, click **Dashboards** → **Create dashboard**.
2. Open the **Data** tab → **Create from SQL**. Paste query 1 from `dashboards/queries.sql` (from its `-- 1.`
   comment down to the `;`) and click **Run**. Rename the dataset `top_growers_by_sector`.
3. Repeat step 2 for queries 2–5 (`margin_distribution`, `filing_activity`, `dq_status`, `company_profile`).
4. Open the **Canvas** tab and click **Add a visualization** for each of these:
   - *Top growers*: `top_growers_by_sector` → **Bar**. Y = `name`, X = `SUM(revenue_yoy_pct)`, Color = `sector`.
   - *Margin distribution*: `margin_distribution` → **Bar**. X = `net_margin_bucket_pct`, Y = `SUM(companies)`, Color = `sector`.
   - *Filing activity*: `filing_activity` → **Line**. X = `filing_month`, Y = `SUM(filings)`, Color = `form_group`.
     Add a second **Bar** with Y = `SUM(late_filings)`.
   - *DQ status*: `dq_status` → **Table**, plus a **Counter** with Value = `COUNT_IF(NOT passed)`.
   - *Company profile*: `company_profile` → **Line**. X = `fiscal_year`, Y = `SUM(revenue_bn)` and
     `SUM(net_income_bn)`. Add a **Table** with margins and ranks.
5. Click **Add a filter** → **Single value** → field `ticker` (dataset `company_profile`), and set the default to `AAPL`.
6. Click **Publish**. Don't add a refresh schedule; refresh by hand after job runs, to save quota.

## Repository layout

```
databricks.yml               bundle: variables, dev/prod targets
resources/edgar_job.yml      the job: 5 tasks, parameters, paused daily schedule
resources/dashboard.yml      the AI/BI dashboard resource (dataset schema per target)
src/01_ingest.py             SEC → Volume (rate-limited, backoff, incremental change detection)
src/02_bronze.py             Auto Loader → bronze
src/03_silver.py             SCD2 dim + MERGE facts, restatement window, OPTIMIZE
src/04_gold.py               runs sql/gold_*.sql
src/05_dq.py                 DQ checks → dq_results, fails on critical
src/helpers/edgar.py         pure Python: CIK padding, URLs, SIC→sector, concept map, rate limiter, backoff
sql/                         gold models + delta_showcase.sql
dashboards/queries.sql       5 dashboard datasets (source of truth)
dashboards/build_dashboard.py generates company_intelligence.lvdash.json from queries.sql
tests/                       pytest for helpers (no Spark)
```

## Resume bullets

- Built a medallion lakehouse on Databricks (Delta Lake, Unity Catalog, serverless) that ingests SEC EDGAR
  filings and XBRL financials for **300 companies**: **376K filings, 195K deduplicated financial facts and
  3.9K company-year fundamentals**, from ~1 GB of raw JSON, in a **3.8-minute** full run.
- Built incremental processing that reuses unchanged data, using Auto Loader exactly-once file ingestion,
  high-water-mark staging, SCD2 and fact `MERGE`s, and window-function restatement handling. A no-change
  daily run lands **0 files** and finishes in **2.2 minutes**, with **0 duplicate keys** across 8 tables.
- Added a data-quality gate of **30 checks per run** (nulls, duplicates, referential integrity, anomaly
  warnings) that fails the job on critical errors. Used Delta time travel to measure a fix for 8-K
  restatements: **94 company-years corrected and 193 spurious rows removed**.
