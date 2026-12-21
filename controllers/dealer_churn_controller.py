"""
dealer_churn_controller.py
─────────────────────────────────────────────────────────────────────────────
Module 1: Historical Sales - Dealer Behaviour, Churn & Last 3 Months Trend.

Identifies 5 actionable dealer patterns using SAP HANA SalesHistory + CurrentSales
with shared Replacement/Domestic filters (`sales_filter_helper.py`):
  1. Churned / Lost       (Active previously / last year, 0 in last 3 months)
  2. At-Risk (Dropping)   (>= 25% drop vs previous 3 months or same 3M last year)
  3. Reactivated (On-Off) (0 in previous 3 months after prior activity, active in last 3M)
  4. Gradually Declining  (5% - 25% drop with negative 6-month trend slope)
  5. Growing / Improving  (> 10% growth vs previous 3 months)
  (+ Stable / Healthy)

Pre-calculates & caches into MySQL (`dashboard_dealer_churn_cache`) and powers
both Dashboard APIs and `CRITICAL INSIGHTS` / Chat queries.
─────────────────────────────────────────────────────────────────────────────
"""

import json
import time
from datetime import datetime, timezone, timedelta
from flask import request, jsonify
import numpy as np
import pandas as pd
from database.config import MYSQL_CONFIG
from utils.logger_service import log_system_error

DEALER_CHURN_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `dashboard_dealer_churn_cache` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
    `session_id` VARCHAR(100) NOT NULL,
    `zone_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `payload_json` LONGTEXT NOT NULL,
    `last_synced_at` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    `created_at` DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY `uq_dc_session_zr` (`session_id`, `zone_code`, `region_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

_dc_table_initialized = False


def _use_main_db(conn):
    try:
        main_db = MYSQL_CONFIG.get("database", "dagent_v2")
        cur = conn.cursor()
        cur.execute(f"USE `{main_db}`")
        cur.close()
    except Exception:
        pass


def ensure_dealer_churn_table(conn):
    global _dc_table_initialized
    if _dc_table_initialized or not conn:
        return
    try:
        _use_main_db(conn)
        cur = conn.cursor()
        cur.execute(DEALER_CHURN_TABLE_SQL)
        conn.commit()
        cur.close()
        _dc_table_initialized = True
    except Exception as e:
        print(f"[Dealer Churn Table] init note: {e}", flush=True)


def _resolve_session(conn, session_id):
    if session_id and str(session_id).strip() not in ("", "null", "None"):
        return str(session_id).strip()
    try:
        cur = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()
        cur.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
        row = cur.fetchone()
        cur.fetchall()
        cur.close()
        if row and isinstance(row, dict) and row.get("session_id"):
            return row["session_id"]
    except Exception:
        pass
    return "42d4f4e5-e66d-4c2a-9ad4-ea637e90fc91"


def _norm_filter(val):
    if not val or str(val).strip().lower() in ("all", "null", "none", ""):
        return "ALL"
    return str(val).strip()


def _compute_dealer_churn_hana(cursor, schema: str, zone=None, region=None, status_callback=None):
    from helper.sap_connection import sanitize_and_execute_hana, get_rolling_sales_boundary
    from helper.sales_filter_helper import get_common_sales_where_clause, get_common_customer_filter

    boundary_date = get_rolling_sales_boundary(cursor, schema)
    sales_where = get_common_sales_where_clause("s", include_land1=True)
    cust_where = get_common_customer_filter("cm")

    z_val = None if _norm_filter(zone) == "ALL" else str(zone).strip()
    r_val = None if _norm_filter(region) == "ALL" else str(region).strip()

    zone_join = ""
    zone_filter = ""
    params = []
    if z_val or r_val:
        zone_join = f"""
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(cm."BZIRK") = TRIM(tm."BZIRK")
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON TRIM(tm."REGIO") = TRIM(rm."region_code")
            LEFT JOIN "{schema}"."ZIVF_ZoneMaster_01_TR" zm ON zm."P_ZONE" = COALESCE(NULLIF(TRIM(rm."zone_code"), ''), NULLIF(TRIM(tm."P_ZONE"), ''))
        """
        if z_val:
            zone_filter += ' AND (UPPER(TRIM(zm."NAME")) = UPPER(TRIM(?)) OR UPPER(TRIM(zm."P_ZONE")) = UPPER(TRIM(?)))'
            params.extend([z_val, z_val])
        if r_val:
            zone_filter += ' AND (UPPER(TRIM(rm."region_name")) = UPPER(TRIM(?)) OR UPPER(TRIM(rm."region_code")) = UPPER(TRIM(?)) OR UPPER(TRIM(tm."REGIO")) = UPPER(TRIM(?)))'
            params.extend([r_val, r_val, r_val])

    # Memory-safe shape (same filters, same numbers): the anchor date (MAX invoice_date of the qualifying
    # rows) is found first with two cheap MAX() scans; the 16-month window is then applied INSIDE each fact
    # branch (it used to be applied after the whole 31M-row history had been materialised) and each branch
    # is pre-aggregated per (day, dealer, country) - the final query only sums these, so totals are identical.
    sanitize_and_execute_hana(cursor, schema, f"""
        SELECT MAX(d) FROM (
            SELECT MAX(s."invoice_date") AS d
            FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" < '{boundary_date}'
              AND {sales_where}
            UNION ALL
            SELECT MAX(s."invoice_date") AS d
            FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" >= '{boundary_date}'
              AND {sales_where}
        )
    """)
    _mx_row = cursor.fetchone()
    if not _mx_row or not _mx_row[0]:
        return None
    window_start = f"ADD_MONTHS(TO_DATE('{str(_mx_row[0])[:10]}', 'YYYY-MM-DD'), -16)"

    sql = f"""
        WITH COMBINED_SALES AS (
            SELECT
                s."invoice_date",
                s."dealer_code",
                COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') AS country,
                SUM(COALESCE(s."ndp_value", 0)) AS ndp_value
            FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" < '{boundary_date}'
              AND s."invoice_date" >= {window_start}
              AND {sales_where}
            GROUP BY s."invoice_date", s."dealer_code", COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN')

            UNION ALL

            SELECT
                s."invoice_date",
                s."dealer_code",
                COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') AS country,
                SUM(COALESCE(s."ndp_value", 0)) AS ndp_value
            FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" >= '{boundary_date}'
              AND s."invoice_date" >= {window_start}
              AND {sales_where}
            GROUP BY s."invoice_date", s."dealer_code", COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN')
        ),
        MAX_DT AS (
            SELECT MAX("invoice_date") AS max_dt FROM COMBINED_SALES
        ),
        DAY_ATTR AS (
            SELECT
                "Date_",
                TRIM(TO_VARCHAR(MAX("REP_MONTH"))) AS rep_month,
                TRIM(TO_VARCHAR(MAX("FIN_YEAR"))) AS fin_year
            FROM "{schema}"."ZITR_DayAttribute_01_TR"
            GROUP BY "Date_"
        )
        SELECT
            LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0') AS dealer_code,
            COALESCE(NULLIF(TRIM(cm."NAME1"), ''), NULLIF(TRIM(cm."BNAME"), ''), TRIM(TO_VARCHAR(cs."dealer_code"))) AS dealer_name,
            cs.country,
            SUBSTR(da.rep_month, 1, 4) || '-' || SUBSTR(da.rep_month, 5, 2) AS ym,
            SUM(cs.ndp_value) AS sales_val,
            MAX(md.max_dt) AS max_dt,
            MAX(da_max.rep_month) AS max_rep_month
        FROM COMBINED_SALES cs
        CROSS JOIN MAX_DT md
        INNER JOIN DAY_ATTR da
            ON cs."invoice_date" = da."Date_"
        LEFT JOIN DAY_ATTR da_max
            ON md.max_dt = da_max."Date_"
        INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cm
            ON LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0') = LTRIM(TRIM(cm."KUNNR"), '0')
        {zone_join}
        WHERE cs."invoice_date" >= ADD_MONTHS(md.max_dt, -16)
          AND da.rep_month IS NOT NULL
          AND LENGTH(TRIM(da.rep_month)) = 6
          AND {cust_where}
          {zone_filter}
        GROUP BY
            LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0'),
            COALESCE(NULLIF(TRIM(cm."NAME1"), ''), NULLIF(TRIM(cm."BNAME"), ''), TRIM(TO_VARCHAR(cs."dealer_code"))),
            cs.country,
            SUBSTR(da.rep_month, 1, 4) || '-' || SUBSTR(da.rep_month, 5, 2)
    """

    if status_callback:
        try:
            status_callback("retrieving", intent="customer_churn")
        except Exception:
            pass
    print(f"[Dealer Churn SQL] {sql}", flush=True)
    sanitize_and_execute_hana(cursor, schema, sql, tuple(params) if params else None)
    rows = cursor.fetchall()
    if not rows:
        return None
    if status_callback:
        try:
            status_callback("computing", intent="customer_churn", row_count=len(rows))
        except Exception:
            pass
    cols = [str(d[0]).lower() for d in cursor.description]
    df = pd.DataFrame([dict(zip(cols, r)) for r in rows])
    df["sales_val"] = pd.to_numeric(df["sales_val"], errors="coerce").fillna(0.0)
    max_dt = pd.to_datetime(df["max_dt"].iloc[0])
    max_rep_month = str(df["max_rep_month"].iloc[0] or "").strip()

    if len(max_rep_month) == 6 and max_rep_month.isdigit():
        end_period = pd.Period(f"{max_rep_month[:4]}-{max_rep_month[4:]}", freq="M")
    else:
        end_period = max_dt.to_period("M")
    months = [(end_period - i).strftime("%Y-%m") for i in range(14, -1, -1)]
    last_3m = months[-3:]
    prev_3m = months[-6:-3]
    last_yr_3m = months[-15:-12]

    piv = df.pivot_table(
        index=["dealer_code", "dealer_name", "country"],
        columns="ym",
        values="sales_val",
        aggfunc="sum",
        fill_value=0.0,
    )
    for m in months:
        if m not in piv.columns:
            piv[m] = 0.0
    piv = piv[months]

    l3 = piv[last_3m].sum(axis=1)
    p3 = piv[prev_3m].sum(axis=1)
    ly3 = piv[last_yr_3m].sum(axis=1)
    active_prior = (piv[months[:-3]] > 0).sum(axis=1)

    last6_vals = piv[months[-6:]].values
    x = np.arange(6, dtype=float)
    x_c = x - x.mean()
    slopes = (last6_vals @ x_c) / np.sum(x_c ** 2)

    records = []
    for idx, (d_code, d_name, country) in enumerate(piv.index):
        v_l3 = float(l3.iloc[idx])
        v_p3 = float(p3.iloc[idx])
        v_ly3 = float(ly3.iloc[idx])
        prior_m = int(active_prior.iloc[idx])
        slope = float(slopes[idx])

        baseline = max(v_p3, v_ly3)
        if baseline <= 0 and v_l3 <= 0:
            continue

        pct_vs_p3 = ((v_l3 - v_p3) / v_p3 * 100.0) if v_p3 > 0 else (100.0 if v_l3 > 0 else 0.0)
        pct_vs_ly3 = ((v_l3 - v_ly3) / v_ly3 * 100.0) if v_ly3 > 0 else (100.0 if v_l3 > 0 else 0.0)

        if v_l3 <= 0 and (v_p3 > 0 or v_ly3 > 0 or prior_m >= 2):
            status = "Churned / Lost"
            action = "Win-back Outreach"
            impact = -baseline
        elif v_p3 <= 0 and v_l3 > 0 and prior_m >= 1:
            status = "Reactivated (On-Off)"
            action = "Nurture & Stabilize"
            impact = v_l3
        elif (v_p3 > 0 and pct_vs_p3 <= -25.0) or (v_ly3 > 0 and pct_vs_ly3 <= -25.0 and v_l3 < v_p3):
            status = "At-Risk (Dropping)"
            action = "Urgent Take Care"
            impact = v_l3 - baseline
        elif v_p3 > 0 and -25.0 < pct_vs_p3 < -5.0 and slope < 0:
            status = "Gradually Declining"
            action = "Review & Retention"
            impact = v_l3 - v_p3
        elif v_l3 > v_p3 * 1.10 or (v_p3 == 0 and v_l3 > 0):
            status = "Growing / Improving"
            action = "Upsell / Expand"
            impact = v_l3 - v_p3
        else:
            status = "Stable / Healthy"
            action = "Maintain"
            impact = v_l3 - v_p3

        trend_series = [
            {"month": m, "sales": round(float(piv.iloc[idx][m]), 2)}
            for m in months
        ]

        records.append({
            "dealer_code": str(d_code),
            "dealer_name": str(d_name),
            "country": str(country),
            "status": status,
            "ly_3m": round(v_ly3, 2),
            "prev_3m": round(v_p3, 2),
            "last_3m": round(v_l3, 2),
            "pct_vs_p3": round(pct_vs_p3, 1),
            "pct_vs_ly3": round(pct_vs_ly3, 1),
            "impact": round(impact, 2),
            "action": action,
            "monthly_trend": trend_series,
        })

    if not records:
        return None

    res_df = pd.DataFrame(records)
    seg_order = [
        "At-Risk (Dropping)",
        "Churned / Lost",
        "Gradually Declining",
        "Reactivated (On-Off)",
        "Growing / Improving",
        "Stable / Healthy",
    ]
    segments = []
    for s_name in seg_order:
        sub = res_df[res_df["status"] == s_name]
        segments.append({
            "status": s_name,
            "dealers_count": int(len(sub)),
            "ly_3m_total": round(float(sub["ly_3m"].sum()), 2),
            "prev_3m_total": round(float(sub["prev_3m"].sum()), 2),
            "last_3m_total": round(float(sub["last_3m"].sum()), 2),
            "net_impact": round(float(sub["impact"].sum()), 2),
        })

    def _seg_val(s_name, col):
        row = next((s for s in segments if s["status"] == s_name), None)
        return row[col] if row else 0

    summary = {
        "anchor_date": max_dt.strftime("%Y-%m-%d"),
        "windows": {
            "last_3m": f"{last_3m[0]} to {last_3m[-1]}",
            "prev_3m": f"{prev_3m[0]} to {prev_3m[-1]}",
            "ly_3m": f"{last_yr_3m[0]} to {last_yr_3m[-1]}",
        },
        "total_dealers": int(len(res_df)),
        "at_risk_count": _seg_val("At-Risk (Dropping)", "dealers_count"),
        "at_risk_loss": abs(_seg_val("At-Risk (Dropping)", "net_impact")),
        "churned_count": _seg_val("Churned / Lost", "dealers_count"),
        "churned_loss": abs(_seg_val("Churned / Lost", "net_impact")),
        "declining_count": _seg_val("Gradually Declining", "dealers_count"),
        "reactivated_count": _seg_val("Reactivated (On-Off)", "dealers_count"),
        "reactivated_gain": _seg_val("Reactivated (On-Off)", "net_impact"),
        "growing_count": _seg_val("Growing / Improving", "dealers_count"),
        "growing_gain": _seg_val("Growing / Improving", "net_impact"),
        "stable_count": _seg_val("Stable / Healthy", "dealers_count"),
        "countries": sorted(res_df["country"].unique().tolist()),
    }

    priority_list = []
    for s_name in seg_order:
        sub = res_df[res_df["status"] == s_name].copy()
        asc = s_name in ("At-Risk (Dropping)", "Churned / Lost", "Gradually Declining")
        sub = sub.sort_values("impact", ascending=asc).head(40)
        priority_list.extend(sub.to_dict(orient="records"))

    if priority_list:
        try:
            _dcodes = list({str(d.get("dealer_code") or "").strip().lstrip("0") for d in priority_list if d.get("dealer_code")})
            _geo_map = {}
            for _i in range(0, len(_dcodes), 500):
                _batch = [c for c in _dcodes[_i:_i + 500] if c]
                if not _batch:
                    continue
                _in_c = ", ".join(f"'{c.replace(chr(39), '')}'" for c in _batch)
                _gsql = (
                    f'SELECT LTRIM(TRIM(cm."KUNNR"), \'0\') AS k, '
                    f'COALESCE(NULLIF(TRIM(MAX(tm."NAME")), \'\'), \'Unknown\') AS t, '
                    f'COALESCE(NULLIF(TRIM(MAX(rm."region_name")), \'\'), \'Unknown\') AS r '
                    f'FROM "{schema}"."ZIVF_CustomerMaster_01_MD" cm '
                    f'LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(cm."BZIRK") = TRIM(tm."BZIRK") '
                    f'LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON LTRIM(TRIM(tm."REGIO"), \'0\') = LTRIM(TRIM(rm."region_code"), \'0\') '
                    f'WHERE LTRIM(TRIM(cm."KUNNR"), \'0\') IN ({_in_c}) '
                    f'GROUP BY LTRIM(TRIM(cm."KUNNR"), \'0\')'
                )
                cursor.execute(_gsql)
                for _gr in cursor.fetchall():
                    _geo_map[str(_gr[0]).strip()] = (str(_gr[1] or "Unknown"), str(_gr[2] or "Unknown"))
            for _d in priority_list:
                _k = str(_d.get("dealer_code") or "").strip().lstrip("0")
                _t, _r = _geo_map.get(_k, ("Unknown", "Unknown"))
                _d["territory_name"] = _t
                _d["region_name"] = _r
        except Exception as _ge:
            print(f"[Dealer Churn] Priority geo enrichment note: {_ge}", flush=True)

    last_3m_ym = [m.replace("-", "") for m in last_3m]
    prev_3m_ym = [m.replace("-", "") for m in prev_3m]
    ly_3m_ym = [m.replace("-", "") for m in last_yr_3m]

    def _in_list(vals):
        return ", ".join(f"'{v}'" for v in vals)

    export_sql = f"""
        WITH COMBINED_SALES AS (
            SELECT
                s."invoice_date",
                s."dealer_code",
                COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') AS country,
                COALESCE(s."ndp_value", 0) AS ndp_value
            FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" >= ADD_MONTHS(CURRENT_DATE, -17)
              AND s."invoice_date" < '{boundary_date}'
              AND {sales_where}
            UNION ALL
            SELECT
                s."invoice_date",
                s."dealer_code",
                COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') AS country,
                COALESCE(s."ndp_value", 0) AS ndp_value
            FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" s
            WHERE s."invoice_date" IS NOT NULL
              AND s."invoice_date" >= ADD_MONTHS(CURRENT_DATE, -17)
              AND s."invoice_date" >= '{boundary_date}'
              AND {sales_where}
        ),
        MAX_DT AS (SELECT MAX("invoice_date") AS max_dt FROM COMBINED_SALES),
        DAY_ATTR AS (
            SELECT "Date_", TRIM(TO_VARCHAR(MAX("REP_MONTH"))) AS rep_month
            FROM "{schema}"."ZITR_DayAttribute_01_TR"
            GROUP BY "Date_"
        ),
        DEALER_AGG AS (
            SELECT
                LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0') AS dealer_code,
                COALESCE(NULLIF(TRIM(cm."NAME1"), ''), NULLIF(TRIM(cm."BNAME"), ''), TRIM(TO_VARCHAR(cs."dealer_code"))) AS dealer_name,
                cs.country,
                SUM(CASE WHEN da.rep_month IN ({_in_list(last_3m_ym)}) THEN cs.ndp_value ELSE 0 END) AS last_3m,
                SUM(CASE WHEN da.rep_month IN ({_in_list(prev_3m_ym)}) THEN cs.ndp_value ELSE 0 END) AS prev_3m,
                SUM(CASE WHEN da.rep_month IN ({_in_list(ly_3m_ym)}) THEN cs.ndp_value ELSE 0 END) AS ly_3m,
                COUNT(DISTINCT CASE WHEN da.rep_month < '{last_3m_ym[0]}' AND cs.ndp_value > 0 THEN da.rep_month END) AS prior_active_months
            FROM COMBINED_SALES cs
            CROSS JOIN MAX_DT md
            INNER JOIN DAY_ATTR da ON cs."invoice_date" = da."Date_"
            INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cm
                ON LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0') = LTRIM(TRIM(cm."KUNNR"), '0')
            WHERE cs."invoice_date" >= ADD_MONTHS(md.max_dt, -16)
              AND {cust_where}
            GROUP BY
                LTRIM(TRIM(TO_VARCHAR(cs."dealer_code")), '0'),
                COALESCE(NULLIF(TRIM(cm."NAME1"), ''), NULLIF(TRIM(cm."BNAME"), ''), TRIM(TO_VARCHAR(cs."dealer_code"))),
                cs.country
        ),
        DEALER_GEO AS (
            SELECT
                da.*,
                COALESCE(NULLIF(TRIM(tm."NAME"), ''), 'Unknown') AS territory_name,
                COALESCE(NULLIF(TRIM(rm."region_name"), ''), 'Unknown') AS region_name
            FROM DEALER_AGG da
            LEFT JOIN (
                SELECT LTRIM(TRIM("KUNNR"), '0') AS kl, MAX(TRIM("BZIRK")) AS bzirk
                FROM "{schema}"."ZIVF_CustomerMaster_01_MD"
                GROUP BY LTRIM(TRIM("KUNNR"), '0')
            ) cmg ON da.dealer_code = cmg.kl
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON cmg.bzirk = TRIM(tm."BZIRK")
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON LTRIM(TRIM(tm."REGIO"), '0') = LTRIM(TRIM(rm."region_code"), '0')
        )
        SELECT
            dealer_code AS "Dealer Code",
            dealer_name AS "Dealer Name",
            territory_name AS "Territory Name",
            region_name AS "Region Name",
            country AS "Country",
            CASE
                WHEN last_3m <= 0 AND (prev_3m > 0 OR ly_3m > 0 OR prior_active_months >= 2) THEN 'Churned / Lost'
                WHEN prev_3m <= 0 AND last_3m > 0 AND prior_active_months >= 1 THEN 'Reactivated (On-Off)'
                WHEN (prev_3m > 0 AND ((last_3m - prev_3m) / NULLIF(prev_3m, 0)) <= -0.25)
                  OR (ly_3m > 0 AND ((last_3m - ly_3m) / NULLIF(ly_3m, 0)) <= -0.25 AND last_3m < prev_3m) THEN 'At-Risk (Dropping)'
                WHEN prev_3m > 0 AND ((last_3m - prev_3m) / NULLIF(prev_3m, 0)) < -0.05 AND ((last_3m - prev_3m) / NULLIF(prev_3m, 0)) > -0.25 THEN 'Gradually Declining'
                WHEN (prev_3m > 0 AND last_3m > prev_3m * 1.10) OR (prev_3m = 0 AND last_3m > 0) THEN 'Growing / Improving'
                ELSE 'Stable / Healthy'
            END AS "Behaviour Status",
            ROUND(ly_3m, 2) AS "Last Yr 3M (INR)",
            ROUND(prev_3m, 2) AS "Prev 3M (INR)",
            ROUND(last_3m, 2) AS "Last 3M (INR)",
            CASE WHEN prev_3m > 0 THEN ROUND((last_3m - prev_3m) / NULLIF(prev_3m, 0) * 100, 1) ELSE (CASE WHEN last_3m > 0 THEN 100.0 ELSE 0.0 END) END AS "Change %",
            ROUND(last_3m - GREATEST(prev_3m, ly_3m), 2) AS "Loss / Gain (INR)"
        FROM DEALER_GEO
        WHERE GREATEST(prev_3m, ly_3m) > 0 OR last_3m > 0
        ORDER BY "Loss / Gain (INR)" ASC
    """.strip()

    return {
        "summary": summary,
        "segments": segments,
        "dealers": priority_list,
        "sql_query": export_sql,
    }


def _save_cache(mysql_conn, session_id: str, zone_code: str, region_code: str, payload: dict):
    try:
        _use_main_db(mysql_conn)
        ensure_dealer_churn_table(mysql_conn)
        ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d %H:%M:%S")
        cur = mysql_conn.cursor()
        cur.execute("""
            INSERT INTO `dashboard_dealer_churn_cache`
                (`session_id`, `zone_code`, `region_code`, `payload_json`, `last_synced_at`, `created_at`)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                `payload_json` = VALUES(`payload_json`),
                `last_synced_at` = VALUES(`last_synced_at`)
        """, (session_id, zone_code, region_code, json.dumps(payload), ist_now, ist_now))
        mysql_conn.commit()
        cur.close()
        return True
    except Exception as e:
        print(f"[Dealer Churn] Cache save error: {e}", flush=True)
        return False


def _filter_payload(payload: dict, segment: str, country: str, search: str, limit: int):
    dealers = payload.get("dealers", [])
    if segment and segment.lower() not in ("all", ""):
        dealers = [d for d in dealers if d.get("status") == segment]
    if country and country.upper() not in ("ALL", ""):
        dealers = [d for d in dealers if str(d.get("country", "")).upper() == country.upper()]
    if search and search.strip():
        q = search.strip().lower()
        dealers = [
            d for d in dealers
            if q in str(d.get("dealer_name", "")).lower() or q in str(d.get("dealer_code", "")).lower()
        ]
    return {
        "summary": payload.get("summary", {}),
        "segments": payload.get("segments", []),
        "dealers": dealers[:max(1, min(limit, 200))],
        "total_matched": len(dealers),
    }


def bulk_sync_dealer_churn(mysql_conn, session_id: str, user_id=None):
    if not mysql_conn or not session_id:
        return False
    ensure_dealer_churn_table(mysql_conn)
    effective_session = _resolve_session(mysql_conn, session_id)

    from helper.sap_connection import get_sap_connection_for_session
    hana_conn = None
    tunnel = None
    cursor = None
    try:
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, effective_session, user_id=user_id)
        if not hana_conn:
            return False
        sap_schema = schema or "SAP_S4"
        cursor = hana_conn.cursor()
        t0 = time.time()
        payload = _compute_dealer_churn_hana(cursor, sap_schema)
        if payload:
            _save_cache(mysql_conn, effective_session, "ALL", "ALL", payload)
            print(f"[Bulk Sync Dealer Churn] ✅ Synced {len(payload.get('dealers', []))} priority dealers in {round(time.time() - t0, 2)}s", flush=True)
            return True
    except Exception as e:
        print(f"[Bulk Sync Dealer Churn] Error: {e}", flush=True)
        try:
            log_system_error(session_id=effective_session, module_name="dealer_churn", error_msg=str(e))
        except Exception:
            pass
    finally:
        try:
            if cursor:
                cursor.close()
            if hana_conn:
                hana_conn.close()
            if tunnel:
                tunnel.stop()
        except Exception:
            pass
    return False


def get_dealer_churn_controller(get_db_connection):
    body = request.get_json(silent=True) or {}
    session_id = body.get("session_id")
    user_id = body.get("user_id")
    zone = body.get("zone")
    region = body.get("region")
    segment = body.get("segment") or "All"
    country = body.get("country") or "ALL"
    search = body.get("search") or ""
    limit = int(body.get("limit") or 50)
    force_refresh = bool(body.get("force_refresh", False))

    mysql_conn = get_db_connection()
    if not mysql_conn:
        return jsonify({"status": "error", "message": "Database connection failed"}), 500

    ensure_dealer_churn_table(mysql_conn)
    effective_session = _resolve_session(mysql_conn, session_id)
    z_code = _norm_filter(zone)
    r_code = _norm_filter(region)

    try:
        from helper.sap_connection import get_sap_connection_for_session
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, effective_session, user_id=user_id)
        if not hana_conn:
            return jsonify({"status": "error", "message": "SAP HANA connection unavailable"}), 503

        cursor = hana_conn.cursor()
        try:
            payload = _compute_dealer_churn_hana(cursor, schema or "SAP_S4", zone=zone, region=region)
        finally:
            try:
                cursor.close()
                hana_conn.close()
                if tunnel:
                    tunnel.stop()
            except Exception:
                pass

        if not payload:
            return jsonify({"status": "success", "summary": {}, "segments": [], "dealers": [], "total_matched": 0}), 200

        filtered = _filter_payload(payload, segment, country, search, limit)
        return jsonify({
            "status": "success",
            "source": "live",
            **filtered,
        }), 200

    except Exception as e:
        print(f"[Dealer Churn API] Error: {e}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        try:
            mysql_conn.close()
        except Exception:
            pass


def is_customer_churn_question(question: str) -> bool:
    if not question:
        return False
    q = question.lower()
    keywords = (
        "customer churn",
        "dealer churn",
        "dealer behaviour",
        "dealer behavior",
        "at-risk dealer",
        "at risk dealer",
        "reactivated dealer",
        "reactivated (on-off)",
        "on-off dealer",
        "resumed buying",
        "churned dealer",
        "lost dealer",
        "declining dealer",
        "growing dealer",
        "stable dealer",
        "stable / healthy",
        "last 3 months dealer",
    )
    return any(k in q for k in keywords) or ("reactivated" in q and "dealer" in q)


def _fmt_inr(val: float) -> str:
    abs_v = abs(float(val or 0))
    sign = "-" if val < 0 else ""
    if abs_v >= 1e7:
        return f"{sign}₹{abs_v / 1e7:,.2f} Cr"
    if abs_v >= 1e5:
        return f"{sign}₹{abs_v / 1e5:,.2f} L"
    return f"{sign}₹{abs_v:,.0f}"


def answer_customer_churn_chat(get_db_connection, session_id: str, user_id=None, question: str = "", status_callback=None):
    """
    Returns (answer_markdown, follow_up_questions, sql_query, visualizations) for Customer Churn & Dealer Behaviour
    chat / CRITICAL INSIGHTS queries directly live from SAP HANA.
    """
    mysql_conn = get_db_connection()
    if not mysql_conn:
        return "Database connection failed while analyzing customer churn.", [], "", []

    effective_session = _resolve_session(mysql_conn, session_id)
    payload = None
    hana_conn = None
    tunnel = None
    cursor = None

    try:
        from helper.sap_connection import get_sap_connection_for_session
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, effective_session, user_id=user_id)
        if hana_conn:
            cursor = hana_conn.cursor()
            payload = _compute_dealer_churn_hana(cursor, schema or "SAP_S4", status_callback=status_callback)
    except Exception as e:
        print(f"[Dealer Churn Chat] Live HANA query note: {e}", flush=True)
    finally:
        try:
            if cursor:
                cursor.close()
            if hana_conn:
                hana_conn.close()
            if tunnel:
                tunnel.stop()
            mysql_conn.close()
        except Exception:
            pass

    if not payload or not payload.get("dealers"):
        return (
            "No historical dealer sales data was found for customer churn analysis in this session.",
            [],
            "",
            [],
        )

    if status_callback:
        try:
            status_callback("finalizing")
        except Exception:
            pass

    summary = payload.get("summary", {})
    windows = summary.get("windows", {})
    dealers = payload.get("dealers", [])

    ql = (question or "").lower()
    target_segment = None
    if "at-risk" in ql or "at risk" in ql or "dropped" in ql:
        target_segment = "At-Risk (Dropping)"
    elif "churned" in ql or "lost" in ql or "stopped" in ql:
        target_segment = "Churned / Lost"
    elif "reactivated" in ql or "on-off" in ql or "resumed" in ql:
        target_segment = "Reactivated (On-Off)"
    elif "declining" in ql and "growing" not in ql:
        target_segment = "Gradually Declining"
    elif "growing" in ql and "declining" not in ql:
        target_segment = "Growing / Improving"

    if target_segment:
        filtered = [d for d in dealers if d.get("status") == target_segment][:12]
        heading = f"### {target_segment} Dealers — Last 3 Months Behaviour"
        total_for_csv = next(
            (s.get("dealers_count", len(filtered)) for s in payload.get("segments", []) if s.get("status") == target_segment),
            len(filtered),
        )
    else:
        # Mix Top 3 from each key dealer behaviour segment so all patterns are visible in the preview table
        filtered = []
        for seg_name in ("At-Risk (Dropping)", "Churned / Lost", "Reactivated (On-Off)", "Growing / Improving"):
            filtered.extend([d for d in dealers if d.get("status") == seg_name][:3])
        heading = "### Historical Sales & Customer Churn Analysis (Last 3 Months Trend)"
        total_for_csv = summary.get("total_dealers", len(dealers))

    segment_bullets = {
        "At-Risk (Dropping)": f"- **At-Risk (Dropping):** {summary.get('at_risk_count', 0)} dealers ({_fmt_inr(summary.get('at_risk_loss', 0))} drop — urgent follow-up needed)",
        "Churned / Lost": f"- **Churned / Lost:** {summary.get('churned_count', 0)} dealers ({_fmt_inr(summary.get('churned_loss', 0))} baseline at risk — win-back outreach)",
        "Gradually Declining": f"- **Gradually Declining:** {summary.get('declining_count', 0)} dealers",
        "Reactivated (On-Off)": f"- **Reactivated (On-Off):** {summary.get('reactivated_count', 0)} dealers (+{_fmt_inr(summary.get('reactivated_gain', 0))} recovered)",
        "Growing / Improving": f"- **Growing / Improving:** {summary.get('growing_count', 0)} dealers (+{_fmt_inr(summary.get('growing_gain', 0))} gain)",
        "Stable / Healthy": f"- **Stable / Healthy:** {summary.get('stable_count', 0)} dealers (maintaining steady orders)",
    }

    lines = [
        heading,
        f"- **Comparison Windows:** Last 3M (`{windows.get('last_3m', '-')}`) vs Prev 3M (`{windows.get('prev_3m', '-')}`) & Same 3M Last Year (`{windows.get('ly_3m', '-')}`)",
    ]
    if target_segment and target_segment in segment_bullets:
        lines.append(segment_bullets[target_segment])
    else:
        lines.extend(segment_bullets.values())

    lines.extend([
        "",
        "| Dealer | Territory Name | Region Name | Country | Behaviour Status | Last Yr 3M | Prev 3M | Last 3M | Chg % | Loss / Gain | Action |",
        "| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | ---: | ---: | :--- |",
    ])

    for d in filtered:
        pct = d.get("pct_vs_p3", 0)
        pct_str = f"+{pct}%" if pct > 0 else f"{pct}%"
        lines.append(
            f"| {d.get('dealer_name', '')} | {d.get('territory_name', 'Unknown')} | {d.get('region_name', 'Unknown')} | {d.get('country', '')} | {d.get('status', '')} | "
            f"{_fmt_inr(d.get('ly_3m', 0))} | {_fmt_inr(d.get('prev_3m', 0))} | {_fmt_inr(d.get('last_3m', 0))} | "
            f"{pct_str} | {_fmt_inr(d.get('impact', 0))} | {d.get('action', '')} |"
        )

    lines.append("")
    lines.append(f"*Showing top {len(filtered)} priority dealers above. Download the complete list of **{total_for_csv:,} dealers** as CSV below.*")

    follow_ups = [
        "Show At-Risk dealers who dropped in the last 3 months and need urgent follow-up",
        "Show Churned / Lost dealers who performed well last year but stopped buying",
        "Show Gradually Declining dealers whose sales are slowly decreasing",
        "Show Reactivated (On-Off) dealers who resumed buying in the last 3 months",
        "Show Growing dealers with improvement & upsell opportunities",
    ]

    base_sql = payload.get("sql_query", "")
    if target_segment and base_sql:
        export_sql = f'SELECT * FROM ({base_sql}) t WHERE t."Behaviour Status" = \'{target_segment}\''
        csv_filename = f"customer_churn_{target_segment.lower().replace(' ', '_').replace('/', '').replace('(', '').replace(')', '').replace('__', '_')}.csv"
    else:
        export_sql = base_sql
        csv_filename = "customer_churn_dealer_behaviour.csv"

    csv_vis = {
        "type": "csv_export",
        "title": f"{target_segment or 'Customer Churn & Dealer Behaviour'} ({total_for_csv:,} dealers)",
        "filename": csv_filename,
        "total_records": total_for_csv,
        "threshold": 30,
        "sql_query": export_sql,
        "session_id": effective_session,
    }

    return "\n".join(lines), follow_ups, export_sql, [csv_vis]
