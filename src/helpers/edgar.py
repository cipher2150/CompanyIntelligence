"""Pure-Python EDGAR helpers. No Spark imports: used by pytest locally and by the Databricks notebooks."""
import re
import threading
import time

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
COMPANYFACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"

# ---------------------------------------------------------------- CIK + URLs

def pad_cik(cik) -> str:
    """320193 / '320193' / 'CIK0000320193' -> '0000320193'."""
    s = str(cik).strip()
    if s.upper().startswith("CIK"):
        s = s[3:]
    if not s.isdigit() or len(s) > 10:
        raise ValueError(f"invalid CIK: {cik!r}")
    return s.zfill(10)


def submissions_url(cik) -> str:
    return SUBMISSIONS_URL.format(cik=pad_cik(cik))


def companyfacts_url(cik) -> str:
    return COMPANYFACTS_URL.format(cik=pad_cik(cik))


def top_n_companies(tickers_json: dict, n: int) -> list:
    """company_tickers.json is {"0": {"cik_str", "ticker", "title"}, ...}, keys in SEC's rank order.
    One CIK can have several tickers (share classes); keep the first, return N unique companies."""
    if n < 1:
        raise ValueError("n must be >= 1")
    seen, out = set(), []
    for _, row in sorted(tickers_json.items(), key=lambda kv: int(kv[0])):
        cik = pad_cik(row["cik_str"])
        if cik not in seen:
            seen.add(cik)
            out.append({"cik": cik, "ticker": row["ticker"], "title": row["title"]})
            if len(out) == n:
                break
    return out


_UA_RE = re.compile(r"^\S.*\s+[^@\s]+@[^@\s]+\.[^@\s]+$")


def validate_user_agent(ua: str) -> str:
    """SEC requires 'Full Name email@domain'. Refuse anything else rather than get IP-blocked."""
    ua = (ua or "").strip()
    if not _UA_RE.match(ua):
        raise ValueError("SEC_USER_AGENT must look like 'Full Name email@domain.com'")
    return ua

# ---------------------------------------------------------------- SIC -> sector

# SEC / OSHA SIC division ranges (inclusive).
SIC_DIVISIONS = [
    (100, 999, "Agriculture, Forestry & Fishing"),
    (1000, 1499, "Mining"),
    (1500, 1799, "Construction"),
    (2000, 3999, "Manufacturing"),
    (4000, 4999, "Transportation, Communications & Utilities"),
    (5000, 5199, "Wholesale Trade"),
    (5200, 5999, "Retail Trade"),
    (6000, 6799, "Finance, Insurance & Real Estate"),
    (7000, 8999, "Services"),
    (9100, 9729, "Public Administration"),
    (9900, 9999, "Nonclassifiable"),
]
UNKNOWN_SECTOR = "Unknown"


def sic_to_sector(sic) -> str:
    try:
        code = int(str(sic).strip())
    except (TypeError, ValueError):
        return UNKNOWN_SECTOR
    for lo, hi, name in SIC_DIVISIONS:
        if lo <= code <= hi:
            return name
    return UNKNOWN_SECTOR


def sector_case_sql(col: str) -> str:
    """Same mapping as sic_to_sector, as a Spark SQL expression (no Python UDF needed on serverless)."""
    whens = " ".join(f"WHEN {col} BETWEEN {lo} AND {hi} THEN '{name}'" for lo, hi, name in SIC_DIVISIONS)
    return f"CASE {whens} ELSE '{UNKNOWN_SECTOR}' END"

# ---------------------------------------------------------------- XBRL concepts

# us-gaap concept -> metric. Two revenue tags map to one `revenue` metric
# (companies switched to the ASC 606 tag around 2018).
CONCEPT_TO_METRIC = {
    "Revenues": "revenue",
    "RevenueFromContractWithCustomerExcludingAssessedTax": "revenue",
    "NetIncomeLoss": "net_income",
    "OperatingIncomeLoss": "operating_income",
    "Assets": "assets",
    "Liabilities": "liabilities",
    "StockholdersEquity": "stockholders_equity",
    "EarningsPerShareDiluted": "eps_diluted",
    "CashAndCashEquivalentsAtCarryingValue": "cash",
}

_FACT = ("ARRAY<STRUCT<start: STRING, `end`: STRING, val: DOUBLE, accn: STRING, fy: INT, "
         "fp: STRING, form: STRING, filed: STRING, frame: STRING>>")


def metric_for(concept: str):
    return CONCEPT_TO_METRIC.get(concept)


def facts_schema_ddl() -> str:
    """from_json schema that keeps only our concepts, so Spark never materialises the other ~500 tags."""
    concepts = ", ".join(f"`{c}`: STRUCT<units: MAP<STRING, {_FACT}>>" for c in CONCEPT_TO_METRIC)
    return f"cik BIGINT, entityName STRING, facts STRUCT<`us-gaap`: STRUCT<{concepts}>>"


def concept_units_array_sql(facts_col: str = "j.facts") -> str:
    """array(named_struct(concept, metric, units), ...) to explode one row per concept."""
    items = ", ".join(
        f"named_struct('concept', '{c}', 'metric', '{m}', 'units', {facts_col}.`us-gaap`.`{c}`.units)"
        for c, m in CONCEPT_TO_METRIC.items()
    )
    return f"array({items})"

# ---------------------------------------------------------------- polite HTTP

class RateLimiter:
    """Thread-safe: at most `rate` acquisitions per second across all threads."""

    def __init__(self, rate: float, clock=time.monotonic, sleep=time.sleep):
        self.interval, self.clock, self.sleep = 1.0 / rate, clock, sleep
        self._next, self._lock = 0.0, threading.Lock()

    def acquire(self):
        with self._lock:
            now = self.clock()
            wait = self._next - now
            self._next = max(now, self._next) + self.interval
        if wait > 0:
            self.sleep(wait)


RETRY_STATUS = {429, 500, 502, 503, 504}


def get_with_backoff(session, url, user_agent, limiter, max_retries=5, base_delay=1.0, sleep=time.sleep):
    """GET with SEC User-Agent, rate limit and exponential backoff on 429/5xx. Returns the response."""
    headers = {"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"}
    for attempt in range(max_retries + 1):
        limiter.acquire()
        resp = session.get(url, headers=headers, timeout=60, stream=True)
        if resp.status_code not in RETRY_STATUS:
            resp.raise_for_status()
            return resp
        resp.close()
        if attempt == max_retries:
            resp.raise_for_status()
        retry_after = resp.headers.get("Retry-After", "")
        sleep(float(retry_after) if retry_after.isdigit() else base_delay * 2 ** attempt)
