import pytest

from helpers.edgar import (
    CONCEPT_TO_METRIC, RateLimiter, companyfacts_url, concept_units_array_sql, facts_schema_ddl,
    get_with_backoff, metric_for, pad_cik, sector_case_sql, sic_to_sector, submissions_url,
    top_n_companies, validate_user_agent,
)


@pytest.mark.parametrize("raw", [320193, "320193", " 320193 ", "CIK0000320193", "0000320193"])
def test_pad_cik(raw):
    assert pad_cik(raw) == "0000320193"


@pytest.mark.parametrize("bad", ["", "abc", "12345678901", None, "-5"])
def test_pad_cik_rejects(bad):
    with pytest.raises(ValueError):
        pad_cik(bad)


def test_urls():
    assert submissions_url(320193) == "https://data.sec.gov/submissions/CIK0000320193.json"
    assert companyfacts_url("789019") == "https://data.sec.gov/api/xbrl/companyfacts/CIK0000789019.json"


def test_top_n_dedupes_share_classes_and_keeps_rank_order():
    tickers = {
        "10": {"cik_str": 3, "ticker": "C", "title": "C"},
        "0": {"cik_str": 1, "ticker": "A", "title": "A"},
        "1": {"cik_str": 2, "ticker": "GOOGL", "title": "G"},
        "2": {"cik_str": 2, "ticker": "GOOG", "title": "G"},
    }
    got = top_n_companies(tickers, 3)
    assert [c["cik"] for c in got] == ["0000000001", "0000000002", "0000000003"]
    assert got[1]["ticker"] == "GOOGL"
    assert len(top_n_companies(tickers, 1)) == 1
    with pytest.raises(ValueError):
        top_n_companies(tickers, 0)


def test_user_agent():
    assert validate_user_agent(" Jane Doe jane@example.com ") == "Jane Doe jane@example.com"
    for bad in ["", "Jane Doe", "jane@example.com", "Jane jane@example"]:
        with pytest.raises(ValueError):
            validate_user_agent(bad)


@pytest.mark.parametrize("sic,sector", [
    (3571, "Manufacturing"), ("7372", "Services"), (6021, "Finance, Insurance & Real Estate"),
    (1311, "Mining"), (4911, "Transportation, Communications & Utilities"), (5331, "Retail Trade"),
    (5000, "Wholesale Trade"), (100, "Agriculture, Forestry & Fishing"), (9999, "Nonclassifiable"),
    (1999, "Unknown"), (None, "Unknown"), ("", "Unknown"), (99, "Unknown"),
])
def test_sic_to_sector(sic, sector):
    assert sic_to_sector(sic) == sector


def test_sector_case_sql_matches_python_mapping():
    sql = sector_case_sql("sic")
    assert sql.startswith("CASE WHEN sic BETWEEN 100 AND 999") and sql.endswith("ELSE 'Unknown' END")
    assert "WHEN sic BETWEEN 2000 AND 3999 THEN 'Manufacturing'" in sql


def test_concepts():
    assert metric_for("Revenues") == metric_for("RevenueFromContractWithCustomerExcludingAssessedTax") == "revenue"
    assert metric_for("Goodwill") is None
    assert len(CONCEPT_TO_METRIC) == 9
    ddl = facts_schema_ddl()
    assert all(f"`{c}`: STRUCT<units" in ddl for c in CONCEPT_TO_METRIC)
    arr = concept_units_array_sql("j.facts")
    assert arr.count("named_struct(") == 9 and "j.facts.`us-gaap`.`NetIncomeLoss`.units" in arr


def test_rate_limiter_spaces_calls():
    t = [0.0]
    slept = []
    lim = RateLimiter(8, clock=lambda: t[0], sleep=slept.append)
    for _ in range(4):
        lim.acquire()
    assert slept == pytest.approx([0.125, 0.25, 0.375])


class FakeResp:
    def __init__(self, status, headers=None):
        self.status_code, self.headers = status, headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def close(self):
        pass


class FakeSession:
    def __init__(self, statuses):
        self.statuses, self.calls = list(statuses), []

    def get(self, url, headers, timeout, stream):
        self.calls.append(headers["User-Agent"])
        status = self.statuses.pop(0)
        return FakeResp(status, {"Retry-After": "7"} if status == 429 else {})


class NoLimit:
    def acquire(self):
        pass


def test_backoff_retries_then_succeeds():
    slept = []
    s = FakeSession([429, 503, 200])
    r = get_with_backoff(s, "u", "Jane Doe j@x.com", NoLimit(), sleep=slept.append)
    assert r.status_code == 200
    assert slept == [7.0, 2.0]  # Retry-After honoured, then exponential
    assert s.calls == ["Jane Doe j@x.com"] * 3


def test_backoff_gives_up_and_404_is_not_retried():
    with pytest.raises(RuntimeError):
        get_with_backoff(FakeSession([503] * 3), "u", "ua", NoLimit(), max_retries=2, sleep=lambda _: None)
    s = FakeSession([404])
    with pytest.raises(RuntimeError):
        get_with_backoff(s, "u", "ua", NoLimit(), sleep=lambda _: None)
    assert len(s.calls) == 1
