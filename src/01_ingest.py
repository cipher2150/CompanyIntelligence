# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest: SEC EDGAR → Volume `raw` (landing JSON, partitioned by ingest date)
# MAGIC - `full`: download submissions + companyfacts for the top N companies.
# MAGIC - `incremental`: download submissions for the top N, then land files only for companies whose
# MAGIC   newest accession number is not yet in `fct_filings` (new filers or new filings).
# MAGIC SEC fair access: ≤ 8 req/s (shared limiter across threads), User-Agent on every request, backoff on 429/5xx.

# COMMAND ----------

import json, os, datetime as dt
from concurrent.futures import ThreadPoolExecutor
import requests
from helpers.edgar import (TICKERS_URL, RateLimiter, companyfacts_url, get_with_backoff,
                           submissions_url, top_n_companies, validate_user_agent)

for k, v in {"catalog": "workspace", "schema": "edgar", "n_companies": "20", "mode": "incremental"}.items():
    dbutils.widgets.text(k, v)
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
N, MODE = int(dbutils.widgets.get("n_companies")), dbutils.widgets.get("mode")
assert MODE in ("full", "incremental"), MODE
UA = validate_user_agent(dbutils.secrets.get("edgar", "sec_user_agent"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
now = dt.datetime.now(dt.timezone.utc)
INGEST_DATE, RUN_TS = now.strftime("%Y-%m-%d"), now.strftime("%Y%m%dT%H%M%SZ")

session = requests.Session()
limiter = RateLimiter(8)

def get(url):
    return get_with_backoff(session, url, UA, limiter)

companies = top_n_companies(get(TICKERS_URL).json(), N)
print(f"universe: {len(companies)} companies, mode={MODE}")

# COMMAND ----------

def land(kind, cik, body: bytes):
    d = f"{RAW}/{kind}/ingest_date={INGEST_DATE}"
    os.makedirs(d, exist_ok=True)
    path = f"{d}/CIK{cik}_{RUN_TS}.json"
    with open(path, "wb") as f:
        f.write(body)
    return path

def fetch_submissions(c):
    try:
        body = get(submissions_url(c["cik"])).content
        accns = json.loads(body)["filings"]["recent"]["accessionNumber"]
        return c["cik"], body, (accns[0] if accns else None), None
    except Exception as e:  # one bad company must not kill the run; counted below
        return c["cik"], None, None, repr(e)

with ThreadPoolExecutor(4) as pool:
    subs = list(pool.map(fetch_submissions, companies))

errors = {cik: err for cik, _, _, err in subs if err}
ok = [(cik, body, accn) for cik, body, accn, err in subs if not err]

known = set()
if MODE == "incremental" and spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.fct_filings"):
    latest = [(cik, accn) for cik, _, accn in ok if accn]
    if latest:
        known = {r.cik for r in spark.createDataFrame(latest, "cik string, accession_number string")
                 .join(spark.table(f"{CATALOG}.{SCHEMA}.fct_filings"), ["cik", "accession_number"])
                 .select("cik").collect()}
todo = [(cik, body) for cik, body, _ in ok if cik not in known]
print(f"submissions fetched={len(ok)} unchanged={len(known)} to_land={len(todo)} errors={len(errors)}")

# COMMAND ----------

def fetch_facts(item):
    cik, sub_body = item
    land("submissions", cik, sub_body)
    try:
        land("companyfacts", cik, get(companyfacts_url(cik)).content)
        return cik, None
    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            return cik, "no companyfacts (404)"  # e.g. filers with no XBRL financials; not an error
        return cik, repr(e)
    except Exception as e:
        return cik, repr(e)

with ThreadPoolExecutor(4) as pool:
    facts = list(pool.map(fetch_facts, todo))

no_facts = [cik for cik, err in facts if err and "404" in err]
errors.update({cik: err for cik, err in facts if err and "404" not in err})
summary = {"mode": MODE, "universe": len(companies), "landed": len(todo), "unchanged": len(known),
           "no_companyfacts": len(no_facts), "errors": len(errors), "ingest_date": INGEST_DATE, "run_ts": RUN_TS}
print(json.dumps(summary), errors)
# More than 10% failures means something systemic (blocked UA, outage): fail loudly.
if len(errors) > max(1, 0.1 * len(companies)):
    raise RuntimeError(f"too many ingest errors: {errors}")
dbutils.notebook.exit(json.dumps(summary))
