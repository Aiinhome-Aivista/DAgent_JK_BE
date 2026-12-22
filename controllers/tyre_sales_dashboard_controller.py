"""
tyre_sales_dashboard_controller.py
─────────────────────────────────────────────────────────────────────────────
Dedicated controller for Top 10 Tyre Types by Sales (Horizontal Bar Chart).
Handles:
1. Dynamic filter extraction:
   - Year: 2026, 2025, 2024 (exact same query as Year-wise Sales)
   - Zone: Distinct zones from ZIVF_ZoneMaster_01_TR
   - Region: Distinct regions from ZIVF_RegionMaster_MD_01
   - Customer Category: Distinct CH_TYPE from ZIVF_CustomerMaster_01_MD
   - Construction Type: Distinct CONSTUCTION from ZIVR_SKUMaster_01_TR (user's exact SQL)
2. Permutation Pre-calculation and Bulk Sync into MySQL table `dashboard_tyre_sales_top_10`:
   - Runs fast bulk aggregation from HANA (with memory-safe split queries).
   - Generates and rolls up all dimensional permutations in Python memory.
   - Saves Top 10 tyre types per slice with instant < 5ms retrieval.
3. Fast API endpoint for `/tyre-sales-data` and `/available-years`.
─────────────────────────────────────────────────────────────────────────────
"""

import time
import collections
from datetime import datetime, timezone, timedelta
from flask import request, jsonify

_filters_cache = {}
_CACHE_TTL = 300


def _get_cache(key):
    if key in _filters_cache:
        data, ts = _filters_cache[key]
        if time.time() - ts < _CACHE_TTL:
            return data
    return None


def _set_cache(key, data):
    _filters_cache[key] = (data, time.time())


def fetchall_dict(cursor):
    """Safely fetch all rows from cursor as dicts."""
    try:
        rows = cursor.fetchall()
        if not rows:
            return []
        if isinstance(rows[0], dict):
            return rows
        if hasattr(cursor, 'description') and cursor.description:
            colnames = [d[0] for d in cursor.description]
            return [dict(zip(colnames, r)) for r in rows]
        return rows
    except Exception as e:
        print(f"[Tyre Sales] fetchall_dict error: {e}", flush=True)
        return []


def _val(r, *keys, default=None):
    """Helper to get value from dict row with case-insensitive key lookup."""
    if not isinstance(r, dict):
        return default
    for k in keys:
        if k in r and r[k] is not None:
            return r[k]
        for rk, rv in r.items():
            if rk.lower() == k.lower() and rv is not None:
                return rv
    return default


def _resolve_session(conn, session_id):
    """Auto-resolves first available session_id from workspaces if missing."""
    if session_id and str(session_id).strip() not in ("", "null", "None"):
        return str(session_id).strip()
    try:
        cur = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()
        cur.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
        row = cur.fetchone()
        cur.close()
        if row and isinstance(row, dict) and row.get("session_id"):
            return row["session_id"]
    except Exception:
        pass
    return "42d4f4e5-e66d-4c2a-9ad4-ea637e90fc91"


def _get_connection_context(get_db_connection, session_id_arg=None, user_id_arg=None):
    """Establishes MySQL & SAP HANA connections."""
    mysql_conn = get_db_connection()
    if not mysql_conn:
        return None, None, None, False, None, None, None

    effective_session = _resolve_session(mysql_conn, session_id_arg)
    from helper.sap_connection import get_sap_connection_for_session

    hana_conn = None
    tunnel = None
    is_hana = False
    sap_schema = "SAP_S4"
    user_db = None

    try:
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, effective_session, user_id=user_id_arg)
        if hana_conn:
            is_hana = True
            sap_schema = schema or "SAP_S4"
    except Exception as e:
        print(f"[Tyre Sales] HANA connection note: {e}", flush=True)
        is_hana = False

    if not is_hana:
        try:
            m_cur = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
            m_cur.execute("""
                SELECT new_user_db FROM external_db_sync_log
                WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''
                ORDER BY id DESC LIMIT 1
            """, (effective_session,))
            s_row = m_cur.fetchone()
            if not s_row:
                m_cur.execute("SELECT workspace_db FROM workspaces WHERE session_id=%s LIMIT 1", (effective_session,))
                s_row = m_cur.fetchone()
            if s_row and isinstance(s_row, dict):
                user_db = s_row.get("new_user_db") or s_row.get("workspace_db")
            m_cur.close()
        except Exception:
            pass
        if not user_db:
            user_db = "jk_sales_workspace_db"

    return mysql_conn, hana_conn, tunnel, is_hana, sap_schema, user_db, effective_session


def _close_connections(mysql_conn, hana_conn, tunnel, cursor=None):
    """Safely closes all database connections."""
    if cursor:
        try: cursor.close()
        except Exception: pass
    if hana_conn:
        try: hana_conn.close()
        except Exception: pass
    if tunnel:
        try: tunnel.stop()
        except Exception: pass
    if mysql_conn:
        try: mysql_conn.close()
        except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 1. Master Filter Fetching Functions (No Hardcoding)
# ─────────────────────────────────────────────────────────────────────────────

def fetch_master_years(cursor, is_hana, schema, user_db):
    """Last 3 active years from Sales History & Current Sales."""
    from controllers.year_wise_dashboard_controller import fetch_master_years as ym_years
    return ym_years(cursor, is_hana, schema, user_db)


def fetch_master_zones(cursor, is_hana, schema, user_db):
    """Master zones from ZIVF_ZoneMaster_01_TR."""
    from controllers.year_wise_dashboard_controller import fetch_zones as ym_zones
    return ym_zones(cursor, is_hana, schema, user_db)


def fetch_master_regions(cursor, is_hana, schema, user_db):
    """Master regions from RegionMaster."""
    from controllers.year_wise_dashboard_controller import fetch_regions as ym_regions
    return ym_regions(cursor, is_hana, schema, user_db)


def fetch_master_customer_categories(cursor, is_hana, schema, user_db):
    """Customer types/categories from CustomerMaster CH_TYPE."""
    from controllers.year_wise_dashboard_controller import fetch_customer_types as ym_cust
    return ym_cust(cursor, is_hana, schema, user_db)


def fetch_master_construction_types(cursor, is_hana, schema, user_db):
    """User's exact query for Distinct CONSTUCTION from ZIVR_SKUMaster_01_TR."""
    from controllers.sales_by_zone_dashboard_controller import fetch_master_construction_types as sbz_const
    return sbz_const(cursor, is_hana, schema, user_db)


def fetch_master_quarters(cursor, is_hana, schema, user_db):
    """Fetch Financial Year Quarters dynamically from ZITR_DayAttribute_01_TR (REP_QTR & REP_MONTH)."""
    if not is_hana:
        return []
    try:
        sql = f"""
            SELECT DISTINCT
                CAST("REP_QTR" AS INT) AS qtr_no,
                CAST(SUBSTRING(TRIM(TO_VARCHAR("REP_MONTH")), 5, 2) AS INT) AS month_no,
                UPPER(TRIM("REP_MN_NM")) AS month_name
            FROM "{schema}"."ZITR_DayAttribute_01_TR"
            WHERE "REP_QTR" IS NOT NULL
              AND "REP_MONTH" IS NOT NULL
              AND LENGTH(TRIM(TO_VARCHAR("REP_MONTH"))) = 6
            ORDER BY qtr_no ASC, month_no ASC
        """
        cursor.execute(sql)
        rows = cursor.fetchall()
        import calendar
        q_map = {}
        for r in rows:
            q_no = int(r[0])
            m_no = int(r[1])
            m_nm = calendar.month_abbr[m_no] if 1 <= m_no <= 12 else str(r[2] or "").strip().title()
            if q_no not in q_map:
                q_map[q_no] = []
            if not any(x["m"] == m_no for x in q_map[q_no]):
                q_map[q_no].append({"m": m_no, "name": m_nm})

        quarters = []
        for q_no in sorted(q_map.keys()):
            items = q_map[q_no]
            # Order months in FY sequence (Apr..Dec then Jan..Mar)
            items.sort(key=lambda x: (0 if x["m"] >= 4 else 1, x["m"]))
            months_list = sorted([x["m"] for x in items])
            first_nm = items[0]["name"] if items else ""
            last_nm = items[-1]["name"] if items else ""
            quarters.append({
                "name": f"Q{q_no}",
                "label": f"Q{q_no} ({first_nm}-{last_nm})" if first_nm and last_nm else f"Q{q_no}",
                "months": months_list,
            })
        return quarters
    except Exception as e:
        print(f"[Available Years Filters] fetch_master_quarters note: {e}", flush=True)
        return []


def get_available_years_filters_controller(get_db_connection):
    """
    Controller for GET /available-years.
    Powers the 5 dropdowns in TyreSalesChartDynamic.tsx.
    """
    session_id = request.args.get("session_id", "").strip()
    user_id = request.args.get("user_id")

    cache_key = f"avail_years_filters_{session_id}"
    cached = _get_cache(cache_key)
    if cached:
        return jsonify(cached), 200

    mysql_conn, hana_conn, tunnel, is_hana, schema, user_db, effective_session = \
        _get_connection_context(get_db_connection, session_id, user_id)

    if not mysql_conn:
        return jsonify({"status": "error", "message": "Failed to connect to database"}), 500

    try:
        cursor = hana_conn.cursor() if is_hana else mysql_conn.cursor()

        years = fetch_master_years(cursor, is_hana, schema, user_db)
        zones = fetch_master_zones(cursor, is_hana, schema, user_db)
        regions = fetch_master_regions(cursor, is_hana, schema, user_db)
        customer_types = fetch_master_customer_categories(cursor, is_hana, schema, user_db)
        construction_types = fetch_master_construction_types(cursor, is_hana, schema, user_db)

        from controllers.sales_by_zone_dashboard_controller import fetch_master_months
        months = fetch_master_months(cursor, is_hana, schema, user_db)
        quarters = fetch_master_quarters(cursor, is_hana, schema, user_db)

        resp_data = {
            "status": "success",
            "years": years,
            "zones": zones,
            "regions": regions,
            "months": months,
            "quarters": quarters,
            "customer_types": customer_types,
            "construction_types": construction_types
        }

        _set_cache(cache_key, resp_data)
        return jsonify(resp_data), 200

    except Exception as e:
        print(f"[Available Years Filters] Error: {e}", flush=True)
        return jsonify({
            "status": "error",
            "message": str(e),
            "years": [{"label": "ALL", "value": "ALL"}, {"label": "2026", "value": 2026}, {"label": "2025", "value": 2025}, {"label": "2024", "value": 2024}],
            "zones": [{"label": "ALL", "value": "ALL"}],
            "regions": [{"label": "ALL", "value": "ALL"}],
            "months": [{"label": "ALL", "value": "ALL"}],
            "customer_types": [{"label": "ALL", "value": "ALL"}],
            "construction_types": [{"label": "ALL", "value": "ALL"}]
        }), 200
    finally:
        _close_connections(mysql_conn, hana_conn, tunnel, cursor if 'cursor' in locals() else None)


# ─────────────────────────────────────────────────────────────────────────────
# 2. Table Schema Initialization
# ─────────────────────────────────────────────────────────────────────────────

TYRE_SALES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `dashboard_tyre_sales_top_10` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
    `session_id` VARCHAR(100) NOT NULL,
    `year_val` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `zone_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `customer_category` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `construction_type` VARCHAR(100) NOT NULL DEFAULT 'ALL',
    `rank_no` INT NOT NULL DEFAULT 1,
    `tyre_type` VARCHAR(100) NOT NULL,
    `sales_value` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `last_synced_at` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    `created_at` DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX `idx_tyre_lookup` (`session_id`, `year_val`, `zone_code`, `region_code`, `customer_category`, `construction_type`),
    INDEX `idx_tyre_type` (`tyre_type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

_tyre_table_initialized = False

def ensure_tyre_sales_table(conn):
    """Ensures `dashboard_tyre_sales_top_10` exists with all permutation columns."""
    global _tyre_table_initialized
    if _tyre_table_initialized or not conn:
        return
    try:
        cur = conn.cursor()
        cur.execute(TYRE_SALES_TABLE_SQL)
        # Check / add missing columns for upgrades
        for col_def in [
            ("year_val", "VARCHAR(20) NOT NULL DEFAULT 'ALL'"),
            ("zone_code", "VARCHAR(50) NOT NULL DEFAULT 'ALL'"),
            ("region_code", "VARCHAR(50) NOT NULL DEFAULT 'ALL'"),
            ("customer_category", "VARCHAR(50) NOT NULL DEFAULT 'ALL'"),
            ("construction_type", "VARCHAR(100) NOT NULL DEFAULT 'ALL'"),
            ("rank_no", "INT NOT NULL DEFAULT 1"),
            ("tyre_type", "VARCHAR(100) NOT NULL"),
            ("sales_value", "DECIMAL(18, 2) NOT NULL DEFAULT 0.00")
        ]:
            try:
                cur.execute(f"ALTER TABLE `dashboard_tyre_sales_top_10` ADD COLUMN `{col_def[0]}` {col_def[1]}")
            except Exception:
                pass

        try:
            cur.execute("ALTER TABLE `dashboard_tyre_sales_top_10` ADD INDEX `idx_tyre_lookup` (`session_id`, `year_val`, `zone_code`, `region_code`, `customer_category`, `construction_type`)")
        except Exception:
            pass

        conn.commit()
        cur.close()
        _tyre_table_initialized = True
    except Exception as e:
        print(f"[Tyre Sales Table] init: {e}", flush=True)


# ─────────────────────────────────────────────────────────────────────────────
# 3. Bulk Sync Permutations (For Scheduler & Sync Now Button)
# ─────────────────────────────────────────────────────────────────────────────

def _tyre_sales_hana_chunked(cursor, schema):
    """
    Memory-safe extraction for the Top-10 tyre rollups.
    One HANA statement per reporting month (never the whole history):
      1. fact rows of that month are filtered (standard common filter) + active-dealer semi-join
         INSIDE the fact branches and aggregated to (dealer, SKU) first;
      2. only then joined to the (deduplicated) customer / SKU / category / territory / region / zone
         dimensions on single-equality keys.
    Business rules identical to the original: both fact views, tyre filter on the joined category code.
    Returns the same row dicts the old 2-query extraction produced, or None if ANY chunk failed
    (a partial result would silently understate sales).
    """
    from datetime import date, timedelta
    from helper.sap_connection import get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        prime_cancel_columns, build_sales_source, active_dealer_cond, list_fin_years, get_rep_year_bounds,
        customer_dim_sql, sku_dim_sql, get_tyre_sku_filter, run_chunked, CALENDAR_VIEW
    )

    prime_cancel_columns(cursor, schema)
    boundary = get_rolling_sales_boundary(cursor, schema)
    rep_2024_s, _ = get_rep_year_bounds(cursor, schema, 2024)
    start_2024 = rep_2024_s or "2024-01-01"
    win_to = (date.today() + timedelta(days=2)).isoformat()
    fys = list_fin_years(cursor, schema, start_2024, win_to)
    print(f"[Bulk Sync Tyre Sales] year-wise chunked: {len(fys)} financial years from {start_2024} (boundary {boundary})", flush=True)

    cat_dedup = (f'SELECT TRIM("CAT_CODE") AS "CAT_CODE", MAX("REP_CAT") AS "REP_CAT" '
                 f'FROM "{schema}"."ZIVF_CategoryMaster_01_TR" GROUP BY TRIM("CAT_CODE")')
    construction_case = """CASE TRIM(sd."CONSTUCTION")
                            WHEN '1' THEN 'Bias' WHEN '2' THEN 'Radial' WHEN '3' THEN 'Bias'
                            WHEN '4' THEN 'Bias' WHEN '5' THEN 'Radial' WHEN '6' THEN 'Bias'
                            ELSE 'Others' END"""

    max_fy = max(int(x[0]) for x in fys) if fys else 0

    def _chunk(ch):
        import json, os, tempfile
        fy, d_from, d_to = ch
        cache_dir = os.path.join(tempfile.gettempdir(), "dagent_fy_cache")
        cache_file = os.path.join(cache_dir, f"tyre_sales_v2_{schema}_{fy}.json")
        if int(fy) < max_fy and os.path.exists(cache_file):
            try:
                with open(cache_file, "r", encoding="utf-8") as cf:
                    return json.load(cf)
            except Exception:
                pass
        in_fy = (f's."invoice_date" IN (SELECT "Date_" FROM "{schema}"."{CALENDAR_VIEW}" '
                 f'WHERE "FIN_YEAR" = \'{fy}\') AND ' + active_dealer_cond(schema, "s"))
        src = build_sales_source(
            schema, d_from, d_to, ["dealer_code", "SKU", "invoice_date", "ndp_value"],
            boundary=boundary, alias="s", extra_where=in_fy
        )
        sql = f"""
            SELECT
                COALESCE(NULLIF(TRIM(zm."P_ZONE"), ''), NULLIF(TRIM(tm."P_ZONE"), ''), NULLIF(TRIM(rm."zone_code"), ''), 'UNKNOWN') AS ZONE_CODE,
                COALESCE(NULLIF(TRIM(rm."region_code"), ''), NULLIF(TRIM(tm."REGIO"), ''), NULLIF(cmd."BZIRK", ''), 'UNKNOWN') AS REGION_CODE,
                COALESCE(NULLIF(TRIM(rm."region_name"), ''), '') AS REGION_NAME,
                COALESCE(NULLIF(cmd."CH_TYPE", ''), 'UNKNOWN') AS CUSTOMER_CATEGORY,
                COALESCE({construction_case}, 'UNKNOWN') AS CONSTRUCTION_TYPE,
                COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), NULLIF(TRIM(sd."TYRE_TYPE"), ''), 'UNKNOWN') AS TYRE_TYPE,
                CAST(da."FIN_YEAR" AS INTEGER) AS SALES_YEAR,
                ROUND(SUM(a.V), 2) AS TOTAL_SALES
            FROM (
                SELECT LTRIM(TRIM(x."dealer_code"), '0') AS DLR, TRIM(x."SKU") AS SKU_T,
                       x."invoice_date" AS DT,
                       SUM(COALESCE(x."ndp_value", 0)) AS V
                FROM ({src}) x
                GROUP BY LTRIM(TRIM(x."dealer_code"), '0'), TRIM(x."SKU"), x."invoice_date"
            ) a
            INNER JOIN "{schema}"."{CALENDAR_VIEW}" da ON a.DT = da."Date_" AND da."FIN_YEAR" = '{fy}'
            INNER JOIN ({customer_dim_sql(schema, extra_columns=("BZIRK", "CH_TYPE"))}) cmd ON cmd.KUNNR_N = a.DLR
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON cmd."BZIRK" = TRIM(tm."BZIRK")
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON TRIM(tm."REGIO") = TRIM(rm."region_code")
            LEFT JOIN "{schema}"."ZIVF_ZoneMaster_01_TR" zm ON COALESCE(tm."P_ZONE", rm."zone_code") = zm."P_ZONE"
            LEFT JOIN ({sku_dim_sql(schema, extra_columns=("TYRE_TYPE", "CONSTUCTION"))}) sd ON sd.MATNR_T = a.SKU_T
            LEFT JOIN ({cat_dedup}) cat ON cat."CAT_CODE" = sd."CAT_CODE"
            WHERE {get_tyre_sku_filter("sd")}
              AND (cat."CAT_CODE" IS NULL OR cat."CAT_CODE" NOT IN ('TR', 'NT', 'AL'))
              AND cat."REP_CAT" IS NOT NULL
              AND TRIM(cat."REP_CAT") <> ''
              AND TRIM(cat."REP_CAT") <> '0'
            GROUP BY
                COALESCE(NULLIF(TRIM(zm."P_ZONE"), ''), NULLIF(TRIM(tm."P_ZONE"), ''), NULLIF(TRIM(rm."zone_code"), ''), 'UNKNOWN'),
                COALESCE(NULLIF(TRIM(rm."region_code"), ''), NULLIF(TRIM(tm."REGIO"), ''), NULLIF(cmd."BZIRK", ''), 'UNKNOWN'),
                COALESCE(NULLIF(TRIM(rm."region_name"), ''), ''),
                COALESCE(NULLIF(cmd."CH_TYPE", ''), 'UNKNOWN'),
                COALESCE({construction_case}, 'UNKNOWN'),
                COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), NULLIF(TRIM(sd."TYRE_TYPE"), ''), 'UNKNOWN'),
                CAST(da."FIN_YEAR" AS INTEGER)
        """
        cursor.execute(sql)
        cols = [d[0] for d in cursor.description]
        res = [dict(zip(cols, r)) for r in cursor.fetchall()]
        if int(fy) < max_fy and res:
            try:
                os.makedirs(cache_dir, exist_ok=True)
                with open(cache_file, "w", encoding="utf-8") as cf:
                    json.dump(res, cf, default=str)
            except Exception:
                pass
        return res

    rows, failed = [], []
    for ch, res in run_chunked("Bulk Sync Tyre Sales:fy", fys, _chunk):
        if res is None:
            failed.append(ch[0])
        else:
            rows.extend(res)
    if failed:
        print(f"[Bulk Sync Tyre Sales] chunk failures for reporting months {failed}", flush=True)
        return None
    return rows


def bulk_sync_tyre_sales_permutations(mysql_conn, session_id: str, user_id=None):
    """
    Pre-calculates all Top 10 Tyre Types slices across
    (Year, Zone, Region, Customer Category, Construction Type)
    and stores them cleanly in MySQL table `dashboard_tyre_sales_top_10`.
    Uses memory-safe split queries to avoid HANA memory limits, and in-memory aggregation.
    """
    if not mysql_conn or not session_id:
        return False

    from helper.dashboard_cache_service import get_now_ist
    ist_now = get_now_ist()
    ensure_tyre_sales_table(mysql_conn)

    effective_session = session_id
    cached_years = set()
    try:
        hc_cur = mysql_conn.cursor()
        hc_cur.execute(
            "SELECT DISTINCT year_val FROM `dashboard_tyre_sales_top_10` WHERE session_id = %s AND year_val <> 'ALL'",
            (str(effective_session).strip(),)
        )
        cached_years = {str(r[0]).strip() for r in hc_cur.fetchall() if r and r[0]}
        hc_cur.close()
    except Exception:
        cached_years = set()
    from helper.sap_connection import get_sap_connection_for_session
    hana_conn = None
    tunnel = None
    is_hana = False
    sap_schema = "SAP_S4"
    user_db = None

    try:
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, session_id, user_id=user_id)
        if hana_conn:
            is_hana = True
            sap_schema = schema or "SAP_S4"
    except Exception as e:
        print(f"[Bulk Sync Tyre Sales] HANA note: {e}", flush=True)
        is_hana = False

    if not is_hana:
        try:
            m_cur = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
            m_cur.execute("""
                SELECT new_user_db FROM external_db_sync_log
                WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''
                ORDER BY id DESC LIMIT 1
            """, (session_id,))
            s_row = m_cur.fetchone()
            if not s_row:
                m_cur.execute("SELECT workspace_db FROM workspaces WHERE session_id=%s LIMIT 1", (session_id,))
                s_row = m_cur.fetchone()
            if s_row and isinstance(s_row, dict):
                user_db = s_row.get("new_user_db") or s_row.get("workspace_db")
            m_cur.close()
        except Exception:
            pass
        if not user_db:
            user_db = "jk_sales_workspace_db"

    cursor = None
    raw_rows = []

    try:
        if is_hana:
            cursor = hana_conn.cursor()
            raw_rows = _tyre_sales_hana_chunked(cursor, sap_schema)
            if raw_rows is None:
                print("[Bulk Sync Tyre Sales] HANA extraction incomplete -> aborting, existing cached rows kept.", flush=True)
                return False

        else:
            cursor = mysql_conn.cursor()
            mysql_sql = f"""
                SELECT
                    COALESCE(NULLIF(TRIM(rm.zone), ''), 'UNKNOWN') AS ZONE_CODE,
                    COALESCE(NULLIF(TRIM(rm.region), ''), NULLIF(TRIM(cm.sales_office), ''), 'UNKNOWN') AS REGION_CODE,
                    COALESCE(NULLIF(TRIM(rm.region_name), ''), '') AS REGION_NAME,
                    COALESCE(NULLIF(TRIM(cm.ch_type), ''), 'UNKNOWN') AS CUSTOMER_CATEGORY,
                    COALESCE(
                        CASE TRIM(s.constuction)
                            WHEN '1' THEN 'Bias'
                            WHEN '2' THEN 'Radial'
                            WHEN '3' THEN 'Bias'
                            WHEN '4' THEN 'Bias'
                            WHEN '5' THEN 'Radial'
                            WHEN '6' THEN 'Bias'
                            ELSE 'Others'
                        END,
                        'UNKNOWN'
                    ) AS CONSTRUCTION_TYPE,
                    COALESCE(NULLIF(TRIM(s.tyre_type), ''), 'UNKNOWN') AS TYRE_TYPE,
                    YEAR(s.billing__doc_date) AS SALES_YEAR,
                    ROUND(SUM(COALESCE(s.net__value, 0)), 2) AS TOTAL_SALES
                FROM `{user_db}`.`sales_data` s
                JOIN `{user_db}`.`customer_master` cm ON (s.customer = cm.kunnr)
                LEFT JOIN `{user_db}`.`region_master` rm ON (rm.region = cm.sales_office)
                WHERE (s.distribution__channel = '10' OR s.distribution__channel = 10)
                  AND s.billing__doc_date IS NOT NULL
                  AND s.billing__doc_date >= '2024-01-01'
                  AND IFNULL(cm.klabc, '') <> 'X'
                GROUP BY
                    COALESCE(NULLIF(TRIM(rm.zone), ''), 'UNKNOWN'),
                    COALESCE(NULLIF(TRIM(rm.region), ''), NULLIF(TRIM(cm.sales_office), ''), 'UNKNOWN'),
                    COALESCE(NULLIF(TRIM(rm.region_name), ''), ''),
                    COALESCE(NULLIF(TRIM(cm.ch_type), ''), 'UNKNOWN'),
                    COALESCE(
                        CASE TRIM(s.constuction)
                            WHEN '1' THEN 'Bias'
                            WHEN '2' THEN 'Radial'
                            WHEN '3' THEN 'Bias'
                            WHEN '4' THEN 'Bias'
                            WHEN '5' THEN 'Radial'
                            WHEN '6' THEN 'Bias'
                            ELSE 'Others'
                        END,
                        'UNKNOWN'
                    ),
                    COALESCE(NULLIF(TRIM(s.tyre_type), ''), 'UNKNOWN'),
                    YEAR(s.billing__doc_date)
            """
            cursor.execute(mysql_sql)
            raw_rows = fetchall_dict(cursor)

    except Exception as e:
        print(f"[Bulk Sync Tyre Sales] Extraction error: {e}", flush=True)
        return False
    finally:
        if is_hana:
            if cursor:
                try: cursor.close()
                except Exception: pass
            if hana_conn:
                try: hana_conn.close()
                except Exception: pass
            if tunnel:
                try: tunnel.stop()
                except Exception: pass

    if not raw_rows:
        print("[Bulk Sync Tyre Sales] No raw sales records found to sync.", flush=True)
        return False

    print(f"[Bulk Sync Tyre Sales] Fetched {len(raw_rows)} base aggregates. Computing Top 10 rollups in memory...", flush=True)

    # In-memory aggregation:
    # slice_key = (year_val, zone_code, region_code, customer_category, construction_type)
    # slice_tyres[slice_key][tyre_type] = float (total sales)
    slice_tyres = collections.defaultdict(lambda: collections.defaultdict(float))

    for r in raw_rows:
        zc = _val(r, "zone_code", default="UNKNOWN")
        rc = _val(r, "region_code", default="UNKNOWN")
        rn = _val(r, "region_name", default="")
        cc = _val(r, "customer_category", default="UNKNOWN")
        ct = _val(r, "construction_type", default="UNKNOWN")
        tt = _val(r, "tyre_type", default="UNKNOWN")
        sy = _val(r, "sales_year")

        sales = float(_val(r, "total_sales", default=0.0) or 0.0)

        zc_str = str(zc).strip().upper() if zc else "UNKNOWN"
        rc_str = str(rc).strip().upper() if rc else "UNKNOWN"
        rn_str = str(rn).strip().upper() if rn else ""
        cc_str = str(cc).strip().upper() if cc else "UNKNOWN"
        ct_str = str(ct).strip().upper() if ct else "UNKNOWN"
        tt_str = str(tt).strip().upper() if tt else "UNKNOWN"
        sy_str = str(sy).strip() if sy else "UNKNOWN"

        # Generate permutations:
        # Year: specific year, ALL
        # Zone: specific zone, ALL
        # Region: specific code, specific name (if distinct), ALL
        # Customer Category: specific category, ALL
        # Construction Type: specific construction, ALL
        reg_options = [rc_str, "ALL"]
        if rn_str and rn_str != rc_str and rn_str != "UNKNOWN":
            reg_options.insert(1, rn_str)

        for y_dim in (sy_str, "ALL"):
            for z_dim in (zc_str, "ALL"):
                for r_dim in reg_options:
                    for c_dim in (cc_str, "ALL"):
                        for const_dim in (ct_str, "ALL"):
                            k = (y_dim, z_dim, r_dim, c_dim, const_dim)
                            slice_tyres[k][tt_str] += sales

    # Sort each slice and pick Top 10
    batch_rows = []
    for (y_val, z_val, r_val, c_val, const_val), tyre_dict in slice_tyres.items():
        # Sort descending by sales value
        sorted_tyres = sorted(tyre_dict.items(), key=lambda x: x[1], reverse=True)[:10]
        for rank_idx, (tyre_name, tyre_sales) in enumerate(sorted_tyres, start=1):
            batch_rows.append((
                effective_session,
                y_val,
                z_val,
                r_val,
                c_val,
                const_val,
                rank_idx,
                tyre_name,
                round(tyre_sales, 2),
                ist_now,
                ist_now
            ))

    print(f"[Bulk Sync Tyre Sales] Generated {len(batch_rows)} Top 10 permutation rows. Writing to MySQL...", flush=True)

    # Fresh clean write: DELETE existing rows for session, then INSERT
    m_cur = None
    try:
        m_cur = mysql_conn.cursor()
        all_years_present = sorted({y_val for (y_val, *_rest) in slice_tyres.keys() if y_val != "ALL"})
        max_yr_str = all_years_present[-1] if all_years_present else None
        if max_yr_str and len(cached_years) >= 2 and all(y in cached_years for y in all_years_present[:-1]):
            m_cur.execute(
                "DELETE FROM `dashboard_tyre_sales_top_10` WHERE session_id = %s AND year_val IN (%s, 'ALL')",
                (effective_session, max_yr_str)
            )
            batch_rows = [r for r in batch_rows if r[1] in (max_yr_str, "ALL")]
        else:
            m_cur.execute("DELETE FROM `dashboard_tyre_sales_top_10` WHERE session_id = %s", (effective_session,))

        insert_sql = """
            INSERT INTO `dashboard_tyre_sales_top_10`
                (`session_id`, `year_val`, `zone_code`, `region_code`, `customer_category`, `construction_type`,
                 `rank_no`, `tyre_type`, `sales_value`, `last_synced_at`, `created_at`)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        chunk_size = 5000
        for i in range(0, len(batch_rows), chunk_size):
            chunk = batch_rows[i:i + chunk_size]
            m_cur.executemany(insert_sql, chunk)

        mysql_conn.commit()
        print(f"[Bulk Sync Tyre Sales] ✅ Successfully committed {len(batch_rows)} rows to `dashboard_tyre_sales_top_10`.", flush=True)
        return True

    except Exception as e:
        print(f"[Bulk Sync Tyre Sales] MySQL insert error: {e}", flush=True)
        try: mysql_conn.rollback()
        except Exception: pass
        return False
    finally:
        if m_cur:
            try: m_cur.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 4. Data Retrieval Controller for /tyre-sales-data
# ─────────────────────────────────────────────────────────────────────────────

def normalize_filter_val(val):
    if val is None:
        return "ALL"
    if isinstance(val, list):
        if not val or len(val) == 0:
            return "ALL"
        val = val[0]
    s = str(val).strip()
    if not s or s.lower() in ("all", "none", "null"):
        return "ALL"
    return s


def get_tyre_sales_data_controller(get_db_connection):
    """
    Main controller for POST /tyre-sales-data.
    Reads pre-calculated Top 10 from `dashboard_tyre_sales_top_10` in < 5ms.
    """
    data = request.json or {}
    session_id = data.get("session_id")
    user_id = data.get("user_id")

    # Extract 5 filter dimensions
    year_raw = data.get("year") or data.get("years") or data.get("selected_years")
    zone_raw = data.get("zone") or data.get("zones") or data.get("selected_zones")
    region_raw = data.get("region") or data.get("regions") or data.get("selected_regions")
    cust_raw = data.get("customer_category") or data.get("customer_categories") or data.get("selected_customer_categories") or data.get("customer_type") or data.get("customer_types")
    const_raw = data.get("construction_type") or data.get("constructions") or data.get("selected_constructions")

    selected_year = normalize_filter_val(year_raw)
    selected_zone = normalize_filter_val(zone_raw).upper()
    selected_region = normalize_filter_val(region_raw).upper()
    selected_cust = normalize_filter_val(cust_raw).upper()
    selected_const = normalize_filter_val(const_raw).upper()

    const_candidates = [selected_const]
    if selected_const == 'RADIAL':
        const_candidates.extend(['2', '5'])
    elif selected_const == 'BIAS':
        const_candidates.extend(['1', '3', '4', '6'])
    const_ph = ", ".join(["%s"] * len(const_candidates))

    conn = get_db_connection()
    if not conn:
        return jsonify({"error": "Failed to connect to database."}), 500

    # User hierarchy access check
    if user_id:
        try:
            m_cur = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()
            m_cur.execute("""
                SELECT rank_id, zone_code, region_code, territory_code
                FROM user_hierarchy_access
                WHERE user_id = %s
                LIMIT 1
            """, (user_id,))
            h_row = m_cur.fetchone()
            m_cur.close()
            if h_row:
                rank_id = h_row.get("rank_id")
                h_zone = h_row.get("zone_code")
                h_reg = h_row.get("region_code")
                is_national = (rank_id == 1) or not h_zone or str(h_zone).strip().upper() == "ALL"
                if not is_national and h_zone:
                    selected_zone = str(h_zone).strip().upper()
                    if h_reg and str(h_reg).strip().upper() != "ALL":
                        selected_region = str(h_reg).strip().upper()
        except Exception as e:
            print(f"[Tyre Sales] User hierarchy enforcement error: {e}", flush=True)

    effective_session = _resolve_session(conn, session_id)
    ensure_tyre_sales_table(conn)

    try:
        cur = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()

        # Direct indexed lookup from pre-calculated MySQL table
        query_sql = f"""
            SELECT
                rank_no,
                tyre_type,
                sales_value,
                last_synced_at
            FROM `dashboard_tyre_sales_top_10`
            WHERE session_id = %s
              AND year_val = %s
              AND zone_code = %s
              AND region_code = %s
              AND customer_category = %s
              AND construction_type IN ({const_ph})
            ORDER BY sales_value DESC
            LIMIT 10
        """
        params_exact = [effective_session, selected_year, selected_zone, selected_region, selected_cust] + const_candidates
        cur.execute(query_sql, tuple(params_exact))
        rows = cur.fetchall()

        if not rows:
            # Fallback if region was stored as name or code
            query_sql_fuzzy = f"""
                SELECT
                    rank_no,
                    tyre_type,
                    sales_value,
                    last_synced_at
                FROM `dashboard_tyre_sales_top_10`
                WHERE session_id = %s
                  AND year_val = %s
                  AND (zone_code = %s OR UPPER(TRIM(zone_code)) = %s)
                  AND (region_code = %s OR UPPER(TRIM(region_code)) = %s)
                  AND (customer_category = %s OR UPPER(TRIM(customer_category)) = %s)
                  AND (construction_type IN ({const_ph}) OR UPPER(TRIM(construction_type)) IN ({const_ph}))
                ORDER BY sales_value DESC
                LIMIT 10
            """
            params_fuzzy = [
                effective_session, selected_year,
                selected_zone, selected_zone,
                selected_region, selected_region,
                selected_cust, selected_cust
            ] + const_candidates + const_candidates
            cur.execute(query_sql_fuzzy, tuple(params_fuzzy))
            rows = cur.fetchall()

        cur.close()

        if rows:
            last_synced = None
            chart_data = []

            for r in rows:
                tt = _val(r, "tyre_type", default="")
                if not tt or str(tt).strip().upper() in ("UNKNOWN", "UNKNOWN TYRE", "NULL", "NONE"):
                    continue
                tt = str(tt).strip()
                sv = float(_val(r, "sales_value", default=0.0) or 0.0)
                sync_dt = _val(r, "last_synced_at")
                if sync_dt and not last_synced:
                    last_synced = str(sync_dt)

                plot_val = sv / 10000000.0 if sv >= 100000 else sv

                chart_data.append({
                    "vehicle_type": tt,
                    "tyre_type": tt,
                    "category": tt,
                    "name": tt,
                    "sales_value": sv,
                    "value": round(plot_val, 2)
                })

            return jsonify({
                "status": "success",
                "source": "dashboard_tyre_sales_top_10",
                "visualizations": [{
                    "data": chart_data,
                    "seriesKey": "",
                    "title": "Top 10 Categories by Sales",
                    "type": "horizontal_bar_chart",
                    "xKey": "sales_value",
                    "yKey": "category"
                }],
                "data": chart_data,
                "message": "Data retrieved successfully.",
                "sql_error": "",
                "_cached": True,
                "_last_synced_at": last_synced
            }), 200

        # Fallback to legacy on-demand calculation if pre-calculated cache not yet populated
        from controllers.dashboard_visuals import tyre_sales_data_controller as legacy_tyre_sales
        return legacy_tyre_sales(get_db_connection)

    except Exception as e:
        print(f"[Tyre Sales Controller] Error: {e}", flush=True)
        return jsonify({
            "status": "error",
            "message": str(e),
            "visualizations": [],
            "data": []
        }), 500
    finally:
        if conn:
            try: conn.close()
            except Exception: pass

# add filter