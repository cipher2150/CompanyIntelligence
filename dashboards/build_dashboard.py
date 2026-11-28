"""Generate company_intelligence.lvdash.json (AI/BI dashboard) from queries.sql, so the SQL lives in one place.
Tables are left unqualified with dataset catalog/schema set, so the bundle can point dev at edgar_dev.
Run: python3 dashboards/build_dashboard.py"""
import json
import pathlib
import re

HERE = pathlib.Path(__file__).parent


def datasets():
    sql = (HERE / "queries.sql").read_text()
    out = []
    for m in re.finditer(r"^-- \d\. (\w+): (.*?)\n(.*?);\s*$", sql, re.S | re.M):
        name, body = m.group(1), m.group(3).replace("workspace.edgar.", "")
        out.append({"name": name, "displayName": name.replace("_", " ").title(),
                    "queryLines": [line + "\n" for line in body.strip().splitlines()],
                    "catalog": "workspace", "schema": "edgar"})
    assert [d["name"] for d in out] == ["top_growers_by_sector", "margin_distribution", "filing_activity",
                                         "dq_status", "company_profile"], [d["name"] for d in out]
    return out


def field(name, expr=None):
    return {"name": name, "expression": expr or f"`{name}`"}


def chart(name, ds, wtype, fields, encodings, title, x, y, w, h, disaggregated=False):
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {"datasetName": ds, "fields": fields,
                                                                    "disaggregated": disaggregated}}],
                       "spec": {"version": 3 if wtype in ("bar", "line") else 2, "widgetType": wtype,
                                "encodings": encodings, "frame": {"showTitle": True, "title": title}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def counter(name, expr, title, x, y):
    return chart(name, "dq_status", "counter", [field("v", expr)], {"value": {"fieldName": "v", "displayName": title}},
                 title, x, y, 4, 2)


def table(name, ds, cols, title, x, y, w, h):
    columns = [{"fieldName": c, "displayName": c, "title": c, "type": t, "displayAs": t, "visible": True,
                "order": i} for i, (c, t) in enumerate(cols)]
    wdg = chart(name, ds, "table", [field(c) for c, _ in cols], {"columns": columns}, title, x, y, w, h, True)
    wdg["widget"]["spec"].update(version=1, itemsPerPage=25, condensed=True, withRowNumber=False)
    return wdg


def text(name, md, x, y, w, h):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [md]}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


q, n, c = {"type": "quantitative"}, {"type": "categorical"}, {"type": "temporal"}
layout = [
    text("header", "# Company Intelligence Lakehouse\nSEC EDGAR fundamentals and filing activity for the "
         "largest US-listed companies · medallion on Delta Lake · refreshed by job `edgar_lakehouse`", 0, 0, 12, 2),
    counter("dq_checks", "COUNT(`check`)", "DQ checks (latest run)", 0, 2),
    counter("dq_failed", "COUNT_IF(NOT `passed`)", "Checks not passing", 4, 2),
    counter("dq_critical", "COUNT_IF(NOT `passed` AND `severity` = 'critical')", "Critical failures", 8, 2),
    chart("top_growers", "top_growers_by_sector", "bar",
          [field("name"), field("sector"), field("revenue_yoy_pct", "SUM(`revenue_yoy_pct`)")],
          {"x": {"fieldName": "revenue_yoy_pct", "scale": q, "displayName": "Revenue growth YoY (%)"},
           "y": {"fieldName": "name", "scale": {**n, "sort": {"by": "x-reversed"}}, "displayName": "Company"},
           "color": {"fieldName": "sector", "scale": n, "displayName": "Sector"}},
          "Top 5 revenue growers per sector (latest fiscal year)", 0, 4, 6, 10),
    chart("margins", "margin_distribution", "bar",
          [field("net_margin_bucket_pct"), field("sector"), field("companies", "SUM(`companies`)")],
          {"x": {"fieldName": "net_margin_bucket_pct", "scale": n, "displayName": "Net margin bucket (%)"},
           "y": {"fieldName": "companies", "scale": q, "displayName": "Companies"},
           "color": {"fieldName": "sector", "scale": n, "displayName": "Sector"}},
          "Net margin distribution by sector (latest fiscal year)", 6, 4, 6, 10),
    chart("filings", "filing_activity", "line",
          [field("filing_month"), field("form_group"), field("filings", "SUM(`filings`)")],
          {"x": {"fieldName": "filing_month", "scale": c, "displayName": "Month"},
           "y": {"fieldName": "filings", "scale": q, "displayName": "Filings"},
           "color": {"fieldName": "form_group", "scale": n, "displayName": "Form"}},
          "Filings per month by form (last 36 months)", 0, 14, 8, 8),
    chart("late", "filing_activity", "bar",
          [field("filing_month"), field("late_filings", "SUM(`late_filings`)")],
          {"x": {"fieldName": "filing_month", "scale": c, "displayName": "Month"},
           "y": {"fieldName": "late_filings", "scale": q, "displayName": "Late filings"}},
          "Late filings per month", 8, 14, 4, 8),
    {"widget": {"name": "ticker_filter",
                "queries": [{"name": "company_profile_ticker",
                             "query": {"datasetName": "company_profile", "fields": [field("ticker")],
                                       "disaggregated": False}}],
                "spec": {"version": 2, "widgetType": "filter-single-select", "disallowAll": True,
                         "selection": {"defaultSelection": {"values": {"dataType": "STRING", "values": [{"value": "AAPL"}]}}},
                         "encodings": {"fields": [{"fieldName": "ticker", "queryName": "company_profile_ticker"}]},
                         "frame": {"showTitle": True, "title": "Company (ticker)"}}},
     "position": {"x": 0, "y": 22, "width": 3, "height": 2}},
    chart("profile_trend", "company_profile", "line",
          [field("fiscal_year"), field("revenue_bn", "SUM(`revenue_bn`)"), field("net_income_bn", "SUM(`net_income_bn`)")],
          {"x": {"fieldName": "fiscal_year", "scale": n, "displayName": "Fiscal year"},
           "y": {"scale": q, "fields": [{"fieldName": "revenue_bn", "displayName": "Revenue ($bn)"},
                                         {"fieldName": "net_income_bn", "displayName": "Net income ($bn)"}]}},
          "Revenue and net income ($bn)", 0, 24, 6, 8),
    table("profile_table", "company_profile",
          [("fiscal_year", "integer"), ("name", "string"), ("sector", "string"), ("revenue_bn", "float"),
           ("net_margin_pct", "float"), ("operating_margin_pct", "float"), ("revenue_yoy_pct", "float"),
           ("eps_diluted", "float"), ("sector_revenue_rank", "integer"), ("companies_in_sector", "integer")],
          "Company profile by fiscal year", 6, 24, 6, 8),
    table("dq_table", "dq_status",
          [("check", "string"), ("table", "string"), ("severity", "string"), ("passed", "boolean"),
           ("failed_rows", "integer"), ("pass_rate_all_runs_pct", "float"), ("runs", "integer"),
           ("checked_at", "datetime")],
          "Data quality: latest run", 0, 32, 12, 8),
]

dash = {"datasets": datasets(),
        "pages": [{"name": "overview", "displayName": "Overview", "pageType": "PAGE_TYPE_CANVAS", "layout": layout}]}
(HERE / "company_intelligence.lvdash.json").write_text(json.dumps(dash, indent=2) + "\n")
print("wrote", HERE / "company_intelligence.lvdash.json", len(dash["datasets"]), "datasets", len(layout), "widgets")
