#!/usr/bin/env python
"""
verify_old_new_hana.py  -  prove, on the REAL SAP HANA, that the optimized queries
  (a) return the SAME numbers as the previous code and
  (b) are really FASTER (or at least not slower, and no memory error).

HOW IT WORKS
  * OLD code  = the last committed version  (git HEAD)  exported to a separate folder.
  * NEW code  = your working tree (the optimized files).
  * Every dashboard section is executed against HANA once with the OLD code and once with the NEW
    code, each in its OWN python process (so a HANA memory error in one query can't hurt the others,
    and no cache is shared).  Wall-clock time and the result are stored, then compared.

ONE-TIME SETUP (PowerShell, from the repo root  DAgent_JK_BE):
      git archive HEAD -o C:\\temp\\old_src.zip
      Expand-Archive C:\\temp\\old_src.zip C:\\temp\\old_src         # OLD code = last commit
  (only valid while the optimized files are still UNCOMMITTED - commit AFTER you verified)

RUN (examples):
      python scripts\\verify_old_new_hana.py --old-root C:\\temp\\old_src --new-root . ^
             --host HANA_HOST --port 30015 --user USER --password PWD --schema SAP_S4

      # only some sections, one at a time (recommended first: the cheap ones)
      python scripts\\verify_old_new_hana.py ... --sections sheet4,sales_revenue,dealer_churn

      # also write every executed statement, with comments, to .sql files you can paste in HANA Studio
      python scripts\\verify_old_new_hana.py ... --dump-sql C:\\temp\\sql_out

SECTIONS (name -> what it is, scheduler step):
  corekpi        Executive Analysis: all 44 Core KPIs              (scheduler step 2)
  keymetrics     Key Metrics bulk sync: 5 big scans                (scheduler step 1)
  sheet1         Domestic Sales Value Achievement (1 month)        (step 3)
  sheet2         Sales Numbers (1 month)                           (step 4)
  sheet3         Sales Report by Values (1 month)                  (step 5)
  sheet4         Sales Summary in Nos & Values (1 month)           (step 6)
  zonewise       Zone-wise Sales Achievement (1 month)             (step 6b)
  sales_revenue  Sales Revenue Plan vs Sale: zone/region/territory (step 7)
  yearwise       Year-wise sales bulk                              (step 8)
  salesbyzone    Sales by Zone bulk                                (step 9)
  tyre           Top 10 Tyre Types bulk                            (step 10)
  topbottom      Top 10 / Bottom 10 (all dimensions, 30 days)      (step 11)
  account_cat    Sales by Account Category                         (step 12)
  category       Category Sales (year)                             (step 13)
  dealer_churn   Dealer churn                                      (extra)
NOTE: sheet1-4/zonewise are one month per run in the scheduler (12 months x 2 years): multiply by 12.
"""
import argparse
import datetime as _dt
import decimal
import json
import os
import re
import subprocess
import sys
import tempfile
import textwrap
import time

ALL_SECTIONS = ["corekpi", "keymetrics", "sheet1", "sheet2", "sheet3", "sheet4", "zonewise",
                "sales_revenue", "yearwise", "salesbyzone", "tyre", "topbottom",
                "account_cat", "category", "dealer_churn"]

SECTION_TITLES = {
    "corekpi": "Executive Analysis - 44 Core KPIs",
    "keymetrics": "Key Metrics bulk sync (revenue / top tyre / leading region / billing scope / attrition)",
    "sheet1": "Sheet 1 - Domestic Sales Value Achievement (one month)",
    "sheet2": "Sheet 2 - Sales Numbers (one month)",
    "sheet3": "Sheet 3 - Sales Report by Values (one month)",
    "sheet4": "Sheet 4 - Sales Summary in Nos & Values (one month)",
    "zonewise": "Zone-wise Sales Achievement (one month)",
    "sales_revenue": "Sales Revenue Plan vs Sale (zone, region, territory)",
    "yearwise": "Year-wise sales bulk query",
    "salesbyzone": "Sales by Zone bulk query",
    "tyre": "Top 10 Tyre Types bulk query",
    "topbottom": "Top 10 / Bottom 10 performance (all dimensions)",
    "account_cat": "Sales by Account Category",
    "category": "Category Sales (year)",
    "dealer_churn": "Dealer churn analysis",
}


# =====================================================================================================
#  helpers shared by the parent and the child
# =====================================================================================================
def norm(v):
    """Make any result JSON-able and comparable (Decimal/date -> float/str, rounded to 2 decimals)."""
    if v is None or isinstance(v, (bool, str)):
        return v
    if isinstance(v, (int,)):
        return v
    if isinstance(v, (float, decimal.Decimal)):
        return round(float(v), 2)
    if isinstance(v, (_dt.date, _dt.datetime)):
        return str(v)[:10]
    if isinstance(v, dict):
        return {str(k): norm(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [norm(x) for x in v]
    if isinstance(v, set):
        return sorted(norm(x) for x in v)
    return str(v)


def _is_num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def deep_diff(a, b, path="", out=None, tol=0.05):
    """Collect differences between two normalised structures (numbers equal within `tol`)."""
    if out is None:
        out = []
    if len(out) >= 8:
        return out
    if _is_num(a) and _is_num(b):
        if abs(a - b) > max(tol, 1e-7 * max(abs(a), abs(b))):
            out.append(f"{path}: old={a} new={b}")
    elif isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a:
                out.append(f"{path}/{k}: only in NEW ({b[k]})")
            elif k not in b:
                out.append(f"{path}/{k}: only in OLD ({a[k]})")
            else:
                deep_diff(a[k], b[k], f"{path}/{k}", out, tol)
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append(f"{path}: row count old={len(a)} new={len(b)}")
        # order-insensitive when the ordered compare fails (ties may be ordered differently)
        if not (len(a) == len(b) and all(not deep_diff(x, y, "", [], tol) for x, y in zip(a, b))):
            ka = sorted(json.dumps(x, sort_keys=True) for x in a)
            kb = sorted(json.dumps(x, sort_keys=True) for x in b)
            if ka != kb:
                for x, y in zip(a, b):
                    d = deep_diff(x, y, f"{path}[]", [], tol)
                    if d:
                        out.extend(d[:2])
                        break
    elif a != b:
        out.append(f"{path}: old={a!r} new={b!r}")
    return out


def group_rows(rows):
    """Aggregate row dicts: key = every non TOTAL_* column, value = sum of the TOTAL_* columns."""
    agg = {}
    for r in rows:
        r = {str(k).upper(): v for k, v in r.items()}
        key = json.dumps({k: norm(v) for k, v in r.items() if not k.startswith("TOTAL_")}, sort_keys=True)
        cur = agg.setdefault(key, {})
        for k, v in r.items():
            if k.startswith("TOTAL_"):
                cur[k] = round(cur.get(k, 0.0) + float(v or 0), 2)
    return agg


# =====================================================================================================
#  CHILD: runs ONE section with ONE code tree (old or new) against HANA
# =====================================================================================================
class RecCursor(object):
    """Pass-through cursor that records every statement and its execution time (for --dump-sql)."""

    def __init__(self, raw, rec):
        self._c = raw
        self._rec = rec

    def execute(self, sql, params=None):
        t0 = time.time()
        try:
            return self._c.execute(sql) if params is None else self._c.execute(sql, params)
        finally:
            self._rec.append({"sql": sql, "params": params, "secs": round(time.time() - t0, 2)})

    def __getattr__(self, name):
        return getattr(self._c, name)


class RecConn(object):
    def __init__(self, raw, rec):
        self._raw, self._rec = raw, rec

    def cursor(self):
        return RecCursor(self._raw.cursor(), self._rec)

    def __getattr__(self, name):
        return getattr(self._raw, name)


def rows_as_dicts(cur):
    cols = [str(d[0]).upper() for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def run_child(a):
    sys.path.insert(0, a.root)
    os.chdir(a.root)
    from hdbcli import dbapi
    raw = dbapi.connect(address=a.host, port=a.port, user=a.user, password=a.password,
                        encrypt=bool(a.encrypt), sslValidateCertificate=False)
    rec = []
    conn = RecConn(raw, rec)
    cur = conn.cursor()
    schema = a.schema
    sec = a.section
    result, extra = None, {}

    if sec == "corekpi":
        # ---- 44 KPI queries; the function prints "[CoreKPI-HANA] [label] done in Xs" for each ----------
        import builtins
        timings = {}
        _p = builtins.print

        def _cap(*args, **kw):
            m = re.match(r"\[CoreKPI-HANA\] \[(\w+)\] done in ([\d.]+)s", " ".join(str(x) for x in args))
            if m:
                timings[m.group(1)] = float(m.group(2))
            _p(*args, **kw)
        builtins.print = _cap
        c2 = raw.cursor()
        c2.execute("SELECT VIEW_NAME FROM SYS.VIEWS WHERE SCHEMA_NAME = ?", (schema,))
        views = [r[0] for r in c2.fetchall()]
        import controllers.session_analysis_controller as m
        result = m._compute_core_kpis_hana(conn, schema, views)
        builtins.print = _p
        extra["per_query_secs"] = timings

    elif sec == "keymetrics":
        import controllers.dashboard_visuals as m
        if a.tag == "new":
            # ---- NEW: chunked (one statement per reporting month / financial year) ----------------------
            result = m._bulk_key_metrics_hana_chunked(cur, schema)
        else:
            # ---- OLD: the five 4-year full-history scans, extracted from the committed source ----------
            src = open(os.path.join(a.root, "controllers", "dashboard_visuals.py"), encoding="utf-8").read()
            src = src[src.index("def bulk_sync_key_metrics_permutations"):]
            cur.execute(f"""SELECT COALESCE(MIN("invoice_date"), '9999-12-31') FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR"
                            WHERE CAST("distribution_channel" AS NVARCHAR(10)) IN ('10', '50') AND "SPART" IN ('10', '20')
                              AND COALESCE("indicator_cancel", '') NOT IN ('X', 'Y', '1')""")
            mcd = str(cur.fetchone()[0])[:10]
            q = {}
            for name in ("rev_q", "tyre_q", "reg_q", "bscope_q", "att_q"):
                body = re.search(r'\b%s = f"""(.*?)"""' % name, src, re.S).group(1)
                q[name] = eval('f"""' + body + '"""', {"user_db": schema, "min_curr_date": mcd})
            out = {k: {} for k in ("monthly_rev", "fin_year_rev", "monthly_top_tyre", "fin_year_top_tyre",
                                   "monthly_lead_reg", "fin_year_lead_reg", "fin_year_bscope", "qtr_bscope",
                                   "monthly_bscope", "fin_year_attrition")}
            cur.execute(q["rev_q"])
            for r in cur.fetchall():
                y, mo, fy, v = r[0], r[1], r[2], float(r[3] or 0)
                if y and mo:
                    out["monthly_rev"][(int(y), int(mo))] = round(out["monthly_rev"].get((int(y), int(mo)), 0.0) + v, 2)
                if fy:
                    out["fin_year_rev"][int(fy)] = round(out["fin_year_rev"].get(int(fy), 0.0) + v, 2)
            for qn, mk, fk in (("tyre_q", "monthly_top_tyre", "fin_year_top_tyre"),
                               ("reg_q", "monthly_lead_reg", "fin_year_lead_reg")):
                cur.execute(q[qn])
                tot = {}
                for r in cur.fetchall():
                    y, mo, fy = r[0], r[1], r[2]
                    name = str(r[3]).strip() if r[3] else "N/A"
                    if qn == "reg_q":
                        name = name.upper()
                    v = float(r[4] or 0)
                    if y and mo and (int(y), int(mo)) not in out[mk]:
                        out[mk][(int(y), int(mo))] = name
                    if fy:
                        tot.setdefault(int(fy), {})[name] = tot.get(int(fy), {}).get(name, 0.0) + v
                for fy, mp in tot.items():
                    if mp:
                        out[fk][fy] = max(mp.items(), key=lambda kv: kv[1])[0]
            cur.execute(q["bscope_q"])
            for r in cur.fetchall():
                fy_k, q_k, yr_k, mo_k, cnt = r[0], r[1], r[2], r[3], int(r[4] or 0)
                if fy_k is not None and q_k is None and yr_k is None:
                    out["fin_year_bscope"][int(fy_k)] = cnt
                elif fy_k is not None and q_k is not None and yr_k is None:
                    out["qtr_bscope"][(int(fy_k), int(q_k))] = cnt
                elif yr_k is not None and mo_k is not None and fy_k is None:
                    out["monthly_bscope"][(int(yr_k), int(mo_k))] = cnt
            cur.execute(q["att_q"])
            for r in cur.fetchall():
                if r[0] is not None:
                    out["fin_year_attrition"][int(r[0])] = int(r[1] or 0)
            result = out
        # tuple keys -> strings so the result is comparable
        result = {k: {str(kk): vv for kk, vv in v.items()} for k, v in result.items()}

    elif sec in ("tyre", "yearwise", "salesbyzone"):
        mod_name = {"tyre": "tyre_sales_dashboard_controller", "yearwise": "year_wise_dashboard_controller",
                    "salesbyzone": "sales_by_zone_dashboard_controller"}[sec]
        import importlib
        m = importlib.import_module("controllers." + mod_name)
        if a.tag == "new":
            fn = {"tyre": "_tyre_sales_hana_chunked", "yearwise": "_year_wise_hana_chunked",
                  "salesbyzone": "_sales_by_zone_hana_chunked"}[sec]
            rows = getattr(m, fn)(cur, schema)
            if rows is None:
                raise RuntimeError("chunked function returned None (a chunk failed)")
        else:
            # ---- OLD: take the original big query text out of the committed source ----------------------
            from helper.sales_filter_helper import (get_common_sales_where_clause, get_common_customer_filter,
                                                    get_rep_year_bounds)
            from helper.sap_connection import get_rolling_sales_boundary
            src = open(os.path.join(a.root, "controllers", mod_name + ".py"), encoding="utf-8").read()
            s24 = get_rep_year_bounds(cur, schema, 2024)[0] or "2024-01-01"
            ns = {"get_common_sales_where_clause": get_common_sales_where_clause,
                  "get_common_customer_filter": get_common_customer_filter,
                  "sap_schema": schema, "start_2024": s24}
            rows = []
            if sec == "yearwise":
                i = src.index("bulk_sales_filter = get_common_sales_where_clause")
                j = src.index("cursor.execute(bulk_sql)")
                exec(textwrap.dedent(" " * 12 + src[i:j]), ns)
                cur.execute(ns["bulk_sql"])
                rows = rows_as_dicts(cur)
            else:
                i = src.index('base_query_template = """')
                j = src.index('get_common_customer_filter("cm"))', i) + len('get_common_customer_filter("cm"))')
                exec(textwrap.dedent(" " * 12 + src[i:j]), ns)
                tpl = ns["base_query_template"]
                if sec == "tyre":
                    parts = [("ZPVF_SD_CurrentSales_01_TR", f"AND s.\"invoice_date\" >= TO_DATE('{s24}', 'YYYY-MM-DD')"),
                             ("ZPVF_SD_SalesHistory_01_TR", f"AND s.\"invoice_date\" >= TO_DATE('{s24}', 'YYYY-MM-DD')")]
                else:
                    b = get_rolling_sales_boundary(cur, schema)
                    parts = [("ZPVF_SD_CurrentSales_01_TR", f"AND s.\"invoice_date\" >= '{b}'"),
                             ("ZPVF_SD_SalesHistory_01_TR",
                              f"AND s.\"invoice_date\" >= '2024-01-01' AND s.\"invoice_date\" < '{b}'")]
                for tbl, extra_f in parts:
                    cur.execute(tpl.format(schema=schema, table_name=tbl, extra_filter=extra_f))
                    rows.extend(rows_as_dicts(cur))
        result = group_rows(rows)

    elif sec == "topbottom":
        import controllers.top_bottom_performance_controller as m
        result = {}
        for dim in ("Customers", "Dealers", "Territories", "Regions", "Categories", "Materials"):
            t0 = time.time()
            top, bot = m._compute_top_bottom_slice_hana(cur, schema, dim, 30)
            extra.setdefault("per_query_secs", {})[dim] = round(time.time() - t0, 2)
            result[dim] = {"top": top, "bottom": bot}

    elif sec in ("sheet1", "sheet2", "sheet3", "sheet4", "zonewise"):
        mod_name, fn = {
            "sheet1": ("domestic_sales_value_achievement_controller", "query_domestic_sales_value_achievement_hana"),
            "sheet2": ("sales_numbers_report_controller", "query_sales_numbers_hana"),
            "sheet3": ("sales_report_by_values_controller", "query_sales_report_by_values_hana"),
            "sheet4": ("sales_summary_no_values_controller", "query_sales_summary_no_values_hana"),
            "zonewise": ("zone_wise_sales_achievement_controller", "query_zone_wise_sales_achievement_hana"),
        }[sec]
        import importlib
        m = importlib.import_module("controllers." + mod_name)
        result = getattr(m, fn)(cur, schema, a.ym, a.date)

    elif sec == "sales_revenue":
        import controllers.sales_revenue_dashboard_controller as m
        result = {}
        for lvl in ("zone", "region", "territory"):
            t0 = time.time()
            result[lvl] = m.calculate_sales_revenue_hana(cur, schema, level=lvl)
            extra.setdefault("per_query_secs", {})[lvl] = round(time.time() - t0, 2)

    elif sec == "account_cat":
        import controllers.account_category_sales_dashboard_controller as m
        result = m.calculate_account_category_sales_hana(cur, schema)

    elif sec == "category":
        import controllers.category_sales_dashboard_controller as m
        result = m.calculate_category_sales_hana(cur, schema, year=str(a.year))

    elif sec == "dealer_churn":
        import controllers.dealer_churn_controller as m
        result = m._compute_dealer_churn_hana(cur, schema)
        if isinstance(result, dict):
            result = {k: v for k, v in result.items() if k != "sql_query"}
    else:
        raise SystemExit("unknown section " + sec)

    return {"result": norm(result), "statements": [{"secs": r["secs"], "sql": r["sql"], "params": r["params"]} for r in rec],
            **extra}


def child_main(a):
    t0 = time.time()
    payload = {"ok": True}
    try:
        payload.update(run_child(a))
    except Exception as e:  # memory errors etc. are a legitimate outcome for the OLD code
        payload = {"ok": False, "error": f"{type(e).__name__}: {str(e)[:600]}"}
        try:
            payload["statements"] = []
        except Exception:
            pass
    payload["seconds"] = round(time.time() - t0, 2)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, default=str)


# =====================================================================================================
#  PARENT: runs each section for OLD then NEW, compares, prints a table
# =====================================================================================================
def inline_params(sql, params):
    """Replace ? placeholders by literals so the statement can be pasted into HANA Studio as-is."""
    if not params:
        return sql
    vals = list(params)

    def _lit(_m):
        v = vals.pop(0)
        return "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"
    return re.sub(r"\?", _lit, sql)


def dump_sql(folder, sec, tag, payload):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{sec}.{tag}.sql")
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"-- ==========================================================================\n")
        f.write(f"-- SECTION : {sec} - {SECTION_TITLES.get(sec, '')}\n")
        f.write(f"-- VERSION : {tag.upper()}  ({'last committed code' if tag == 'old' else 'optimized working tree'})\n")
        f.write(f"-- Run each statement in HANA Studio / Database Explorer and compare the execution time\n")
        f.write(f"-- with the same-numbered statement of the other version.\n")
        f.write(f"-- ==========================================================================\n\n")
        for n, st in enumerate(payload.get("statements", []), 1):
            f.write(f"-- [{n}] measured on the script run: {st['secs']} s\n")
            f.write(inline_params(st["sql"].strip(), st.get("params")).rstrip().rstrip(";") + ";\n\n")
    return path


def run_side(a, sec, tag, root):
    out = os.path.join(tempfile.gettempdir(), f"verify_{sec}_{tag}.json")
    if os.path.exists(out):
        os.remove(out)
    cmd = [sys.executable, os.path.abspath(__file__), "--child", "--root", root, "--tag", tag, "--section", sec,
           "--host", a.host, "--port", str(a.port), "--user", a.user, "--password", a.password,
           "--schema", a.schema, "--ym", a.ym, "--date", a.date, "--year", str(a.year), "--out", out]
    if a.encrypt:
        cmd.append("--encrypt")
    try:
        subprocess.run(cmd, timeout=a.timeout, check=False)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": f"TIMEOUT after {a.timeout}s", "seconds": a.timeout}
    if not os.path.exists(out):
        return {"ok": False, "error": "child crashed before writing a result", "seconds": 0}
    return json.load(open(out, encoding="utf-8"))


def parent_main(a):
    sections = ALL_SECTIONS if a.sections == "all" else [s.strip() for s in a.sections.split(",")]
    rows, report = [], {}
    for sec in sections:
        print(f"\n=== {sec}: {SECTION_TITLES.get(sec, '')}")
        res = {}
        for tag, root in (("old", a.old_root), ("new", a.new_root)):
            print(f"    running {tag.upper()} ...", flush=True)
            res[tag] = run_side(a, sec, tag, root)
            r = res[tag]
            print(f"    {tag.upper()}: {'OK' if r.get('ok') else 'FAILED'}  {r.get('seconds')} s"
                  + ("" if r.get("ok") else f"   {r.get('error')}"), flush=True)
            if a.dump_sql and r.get("ok"):
                dump_sql(a.dump_sql, sec, tag, r)
        o, n = res["old"], res["new"]
        if o.get("ok") and n.get("ok"):
            diffs = deep_diff(o["result"], n["result"])
            verdict = "SAME NUMBERS" if not diffs else "DIFFERENT"
        elif not o.get("ok") and n.get("ok"):
            diffs, verdict = [], "OLD FAILED, NEW OK"
        elif o.get("ok") and not n.get("ok"):
            diffs, verdict = [], "NEW FAILED !!"
        else:
            diffs, verdict = [], "BOTH FAILED"
        sp = ""
        if o.get("ok") and n.get("ok") and n["seconds"] > 0:
            sp = f"{o['seconds'] / n['seconds']:.1f}x"
        rows.append((sec, o.get("seconds"), n.get("seconds"), sp, verdict))
        report[sec] = {"old_seconds": o.get("seconds"), "new_seconds": n.get("seconds"), "verdict": verdict,
                       "differences": diffs, "old_error": o.get("error"), "new_error": n.get("error"),
                       "old_per_query": o.get("per_query_secs"), "new_per_query": n.get("per_query_secs")}
        for d in diffs:
            print("      diff:", d)
        if o.get("per_query_secs") and n.get("per_query_secs"):
            worst = sorted(n["per_query_secs"].items(), key=lambda kv: -kv[1])[:5]
            print("      slowest NEW queries:", ", ".join(f"{k} {v}s" for k, v in worst))
    print("\n" + "=" * 92)
    print(f"{'section':<14}{'OLD (s)':>10}{'NEW (s)':>10}{'speed-up':>10}   result")
    print("-" * 92)
    for sec, o, n, sp, v in rows:
        print(f"{sec:<14}{str(o):>10}{str(n):>10}{sp:>10}   {v}")
    print("=" * 92)
    rp = os.path.join(os.getcwd(), "verify_old_new_report.json")
    json.dump(report, open(rp, "w", encoding="utf-8"), indent=2, default=str)
    print("detailed report:", rp)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--old-root", help="folder with the OLD (git HEAD) code")
    p.add_argument("--new-root", default=".", help="folder with the NEW (optimized) code")
    p.add_argument("--host", required=True)
    p.add_argument("--port", type=int, default=30015)
    p.add_argument("--user", required=True)
    p.add_argument("--password", required=True)
    p.add_argument("--schema", default="SAP_S4")
    p.add_argument("--encrypt", action="store_true", help="use TLS (needed for HANA Cloud)")
    p.add_argument("--sections", default="all", help="comma list, see the top of this file")
    p.add_argument("--ym", default=_dt.date.today().strftime("%Y%m"), help="year-month used by sheet1-4 (YYYYMM)")
    p.add_argument("--date", default=_dt.date.today().isoformat(), help="selected date used by sheet1-4")
    p.add_argument("--year", type=int, default=_dt.date.today().year, help="year for the Category Sales check")
    p.add_argument("--timeout", type=int, default=3600, help="max seconds per section and version")
    p.add_argument("--dump-sql", help="folder: write every executed statement (with comments) as .sql files")
    # internal (child) switches
    p.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--root", help=argparse.SUPPRESS)
    p.add_argument("--tag", help=argparse.SUPPRESS)
    p.add_argument("--section", help=argparse.SUPPRESS)
    p.add_argument("--out", help=argparse.SUPPRESS)
    a = p.parse_args()
    if a.child:
        child_main(a)
    else:
        if not a.old_root:
            p.error("--old-root is required (see the setup steps at the top of this file)")
        a.new_root = os.path.abspath(a.new_root)
        a.old_root = os.path.abspath(a.old_root)
        parent_main(a)


if __name__ == "__main__":
    main()
