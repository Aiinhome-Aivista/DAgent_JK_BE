"""
sales_by_zone_dashboard_controller.py
─────────────────────────────────────────────────────────────────────────────
Dedicated controller for Sales by Zone (Pie Chart).
Handles:
1. Dynamic filter extraction:
   - Year: 2026, 2025, 2024 (exact same query as Year-wise Sales)
   - Month: 1-12 / JAN-DEC (exact same query from ZITR_DayAttribute_01_TR)
   - Tyre Type: Distinct TYRE_TYPE from ZIVR_SKUMaster_01_TR (user's exact SQL)
   - Construction Type: Distinct CONSTUCTION from ZIVR_SKUMaster_01_TR (user's exact SQL)
2. Permutation Pre-calculation and Bulk Sync into MySQL table `dashboard_sales_by_zone`:
   - Runs fast bulk aggregation from HANA (with memory-safe split queries).
   - Generates and rolls up all dimensional permutations in Python memory.
   - Saves to `dashboard_sales_by_zone` with instant < 5ms retrieval.
3. Fast API endpoint for `/sales-by-zone`:
   - Instant response from MySQL pre-computed table.
   - Dynamic on-demand fallback if slice not yet cached.
─────────────────────────────────────────────────────────────────────────────
"""

import time
import calendar
import collections
from datetime import datetime, timezone, timedelta
from flask import request, jsonify

# In-memory fast cache for filters (5 minutes TTL)
_filters_cache = {}
_CACHE_TTL = 300

MONTH_MAP_NUM_TO_LABEL = {
    1: 'JAN', 2: 'FEB', 3: 'MAR', 4: 'APR', 5: 'MAY', 6: 'JUN',
    7: 'JUL', 8: 'AUG', 9: 'SEP', 10: 'OCT', 11: 'NOV', 12: 'DEC'
}

MONTH_MAP_LABEL_TO_NUM = {
    'JAN': 1, 'FEB': 2, 'MAR': 3, 'APR': 4, 'MAY': 5, 'JUN': 6,
    'JUL': 7, 'AUG': 8, 'SEP': 9, 'OCT': 10, 'NOV': 11, 'DEC': 12,
    'JANUARY': 1, 'FEBRUARY': 2, 'MARCH': 3, 'APRIL': 4, 'MAY': 5, 'JUNE': 6,
    'JULY': 7, 'AUGUST': 8, 'SEPTEMBER': 9, 'OCTOBER': 10, 'NOVEMBER': 11, 'DECEMBER': 12
}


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
        print(f"[Sales by Zone] fetchall_dict error: {e}", flush=True)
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
        print(f"[Sales by Zone] HANA connection note: {e}", flush=True)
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
        try:
            cursor.close()
        except Exception:
            pass
    if hana_conn:
        try:
            hana_conn.close()
        except Exception:
            pass
    if tunnel:
        try:
            tunnel.stop()
        except Exception:
            pass
    if mysql_conn:
        try:
            mysql_conn.close()
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────────────────────
# 1. Fetch Master Filter Options (Years, Months, Construction, Tyre Types)
# ─────────────────────────────────────────────────────────────────────────────

def fetch_master_months(cursor, is_hana, schema, user_db):
    """Exact same query as Year-wise Sales Comparison."""
    months = []
    if is_hana:
        sql = f"""
            SELECT DISTINCT
                MONTH("Date_") AS MONTH_NO,
                CASE MONTH("Date_")
                    WHEN 1  THEN 'JAN'
                    WHEN 2  THEN 'FEB'
                    WHEN 3  THEN 'MAR'
                    WHEN 4  THEN 'APR'
                    WHEN 5  THEN 'MAY'
                    WHEN 6  THEN 'JUN'
                    WHEN 7  THEN 'JUL'
                    WHEN 8  THEN 'AUG'
                    WHEN 9  THEN 'SEP'
                    WHEN 10 THEN 'OCT'
                    WHEN 11 THEN 'NOV'
                    WHEN 12 THEN 'DEC'
                END AS MONTH_NAME
            FROM "{schema}"."ZITR_DayAttribute_01_TR"
            WHERE "Date_" IS NOT NULL
            ORDER BY MONTH_NO ASC
        """
        cursor.execute(sql)
        for r in fetchall_dict(cursor):
            m_no = _val(r, "month_no")
            m_name = _val(r, "month_name")
            if m_no:
                months.append({"label": str(m_name).strip(), "value": int(m_no)})
    else:
        sql = f"""
            SELECT DISTINCT
                MONTH(billing__doc_date) AS MONTH_NO,
                CASE MONTH(billing__doc_date)
                    WHEN 1  THEN 'JAN'
                    WHEN 2  THEN 'FEB'
                    WHEN 3  THEN 'MAR'
                    WHEN 4  THEN 'APR'
                    WHEN 5  THEN 'MAY'
                    WHEN 6  THEN 'JUN'
                    WHEN 7  THEN 'JUL'
                    WHEN 8  THEN 'AUG'
                    WHEN 9  THEN 'SEP'
                    WHEN 10 THEN 'OCT'
                    WHEN 11 THEN 'NOV'
                    WHEN 12 THEN 'DEC'
                END AS MONTH_NAME
            FROM `{user_db}`.`sales_data`
            WHERE billing__doc_date IS NOT NULL
            ORDER BY MONTH_NO ASC
        """
        cursor.execute(sql)
        for r in fetchall_dict(cursor):
            m_no = _val(r, "month_no")
            m_name = _val(r, "month_name")
            if m_no:
                months.append({"label": str(m_name).upper().strip(), "value": int(m_no)})

    if not months:
        for i in range(1, 13):
            months.append({"label": MONTH_MAP_NUM_TO_LABEL[i], "value": i})

    return [{"label": "ALL", "value": "ALL"}] + months


def fetch_master_years(cursor, is_hana, schema, user_db):
    """Exact same query as Year-wise Sales Comparison (last 3 active years)."""
    years = []
    if is_hana:
        sql = f"""
            SELECT DISTINCT
                YEAR("invoice_date") AS SALES_YEAR
            FROM (
                SELECT "invoice_date"
                FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR"
                UNION ALL
                SELECT "invoice_date"
                FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR"
            ) S
            WHERE "invoice_date" >= ADD_YEARS(CURRENT_DATE, -2)
              AND "invoice_date" <= CURRENT_DATE
            ORDER BY SALES_YEAR DESC
        """
        cursor.execute(sql)
        for r in fetchall_dict(cursor):
            y = _val(r, "sales_year", "year")
            if y:
                years.append({"label": str(y).strip(), "value": int(y)})
    else:
        sql = f"""
            SELECT DISTINCT YEAR(billing__doc_date) AS SALES_YEAR
            FROM `{user_db}`.`sales_data`
            WHERE billing__doc_date IS NOT NULL
            ORDER BY SALES_YEAR DESC
            LIMIT 3
        """
        cursor.execute(sql)
        for r in fetchall_dict(cursor):
            y = _val(r, "sales_year", "year")
            if y:
                years.append({"label": str(y).strip(), "value": int(y)})

    if not years:
        years = [{"label": "2026", "value": 2026}, {"label": "2025", "value": 2025}, {"label": "2024", "value": 2024}]

    return [{"label": "ALL", "value": "ALL"}] + years


def fetch_master_tyre_types(cursor, is_hana, schema, user_db):
    """Category master descriptions with code as value."""
    tyre_types = []
    if is_hana:
        sql = f"""
            SELECT DISTINCT
                TRIM(cat."CAT_CODE") AS CAT_CODE,
                TRIM(cat."REP_CAT") AS CAT_DESC,
                cat."SEQ_NO"
            FROM "{schema}"."ZIVF_CategoryMaster_01_TR" cat
            WHERE cat."REP_CAT" IS NOT NULL
              AND TRIM(cat."REP_CAT") <> ''
              AND cat."CAT_CODE" NOT IN ('TR', 'NT', 'AL')
            ORDER BY cat."SEQ_NO" ASC, CAT_DESC ASC
        """
        cursor.execute(sql)
        for r in fetchall_dict(cursor):
            cd = _val(r, "cat_desc")
            cc = _val(r, "cat_code")
            if cd and cc:
                tyre_types.append({"label": str(cd).strip(), "value": str(cc).strip()})
    else:
        try:
            sql = f"""
                SELECT DISTINCT TRIM(tyre_type) as tyre_type
                FROM `{user_db}`.`sales_data`
                WHERE tyre_type IS NOT NULL AND tyre_type <> ''
                ORDER BY tyre_type
            """
            cursor.execute(sql)
            for r in fetchall_dict(cursor):
                tt = _val(r, "tyre_type")
                if tt and str(tt).strip():
                    val_str = str(tt).strip()
                    tyre_types.append({"label": val_str, "value": val_str})
        except Exception:
            pass

    return [{"label": "ALL", "value": "ALL"}] + tyre_types


def fetch_master_construction_types(cursor, is_hana, schema, user_db):
    """User's exact query for Construction Types from ZIVR_SKUMaster_01_TR with sort order."""
    constructions = []
    if is_hana:
        sql = f"""
            SELECT 'All' AS "label", 'ALL' AS "value", 1 AS "sort_order"
            FROM DUMMY

            UNION ALL

            SELECT DISTINCT
                CASE TRIM("CONSTUCTION")
                    WHEN '1' THEN 'Bias'
                    WHEN '2' THEN 'Radial'
                    WHEN '3' THEN 'Bias'
                    WHEN '4' THEN 'Bias'
                    WHEN '5' THEN 'Radial'
                    WHEN '6' THEN 'Bias'
                    ELSE 'Others'
                END AS "label",
                
                CASE TRIM("CONSTUCTION")
                    WHEN '1' THEN 'Bias'
                    WHEN '2' THEN 'Radial'
                    WHEN '3' THEN 'Bias'
                    WHEN '4' THEN 'Bias'
                    WHEN '5' THEN 'Radial'
                    WHEN '6' THEN 'Bias'
                    ELSE 'Others'
                END AS "value",
                
                CASE 
                    WHEN TRIM("CONSTUCTION") IN ('2', '5')           THEN 2  
                    WHEN TRIM("CONSTUCTION") IN ('1', '3', '4', '6') THEN 3  
                    ELSE 4                                                  
                END AS "sort_order"

            FROM "{schema}"."ZIVR_SKUMaster_01_TR"
            WHERE "CONSTUCTION" IS NOT NULL 
              AND TRIM("CONSTUCTION") <> ''

            ORDER BY "sort_order"
        """
        try:
            cursor.execute(sql)
            for r in fetchall_dict(cursor):
                lbl = _val(r, "label")
                val = _val(r, "value")
                if lbl and val:
                    constructions.append({"label": str(lbl).strip(), "value": str(val).strip()})
        except Exception as e:
            print(f"[Sales by Zone Filters] Error fetching HANA construction types: {e}", flush=True)
    else:
        try:
            sql = f"""
                SELECT 'All' AS `label`, 'ALL' AS `value`, 1 AS `sort_order`
                UNION ALL
                SELECT DISTINCT
                    CASE TRIM(constuction)
                        WHEN '1' THEN 'Bias'
                        WHEN '2' THEN 'Radial'
                        WHEN '3' THEN 'Bias'
                        WHEN '4' THEN 'Bias'
                        WHEN '5' THEN 'Radial'
                        WHEN '6' THEN 'Bias'
                        ELSE 'Others'
                    END AS `label`,
                    CASE TRIM(constuction)
                        WHEN '1' THEN 'Bias'
                        WHEN '2' THEN 'Radial'
                        WHEN '3' THEN 'Bias'
                        WHEN '4' THEN 'Bias'
                        WHEN '5' THEN 'Radial'
                        WHEN '6' THEN 'Bias'
                        ELSE 'Others'
                    END AS `value`,
                    CASE 
                        WHEN TRIM(constuction) IN ('2', '5')           THEN 2  
                        WHEN TRIM(constuction) IN ('1', '3', '4', '6') THEN 3  
                        ELSE 4                                                  
                    END AS `sort_order`
                FROM `{user_db}`.`sales_data`
                WHERE constuction IS NOT NULL AND TRIM(constuction) <> ''
                ORDER BY `sort_order`
            """
            cursor.execute(sql)
            for r in fetchall_dict(cursor):
                lbl = _val(r, "label")
                val = _val(r, "value")
                if lbl and val:
                    constructions.append({"label": str(lbl).strip(), "value": str(val).strip()})
        except Exception:
            pass

    # Ensure "All" is first and preserve order without duplicate values
    seen = set()
    deduped = []
    for c in constructions:
        v = c.get("value")
        if v and v not in seen:
            seen.add(v)
            deduped.append(c)

    if not deduped:
        deduped = [
            {"label": "All", "value": "ALL"},
            {"label": "Radial", "value": "Radial"},
            {"label": "Bias", "value": "Bias"},
            {"label": "Others", "value": "Others"}
        ]
    elif not any(str(c.get("value")).upper() == "ALL" for c in deduped):
        deduped.insert(0, {"label": "All", "value": "ALL"})

    return deduped


def get_sales_by_zone_filters_controller(get_db_connection):
    """
    Returns dynamic filters for Sales by Zone (and dashboard-filters endpoint).
    Returns: { status, categories, constructions, tyreTypes, years, months }
    """
    session_id = request.args.get("session_id", "").strip()
    user_id = request.args.get("user_id")

    cache_key = f"sbz_filters_{session_id}"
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
        months = fetch_master_months(cursor, is_hana, schema, user_db)
        tyre_types = fetch_master_tyre_types(cursor, is_hana, schema, user_db)
        constructions = fetch_master_construction_types(cursor, is_hana, schema, user_db)

        # Categories for general dashboard compatibility
        categories = [{"label": "ALL", "value": "ALL"}]

        resp_data = {
            "status": "success",
            "categories": categories,
            "constructions": constructions,
            "tyreTypes": tyre_types,
            "years": years,
            "months": months
        }

        _set_cache(cache_key, resp_data)
        return jsonify(resp_data), 200

    except Exception as e:
        print(f"[Sales by Zone Filters] Error: {e}", flush=True)
        return jsonify({
            "status": "error",
            "message": str(e),
            "years": [{"label": "ALL", "value": "ALL"}, {"label": "2026", "value": 2026}, {"label": "2025", "value": 2025}, {"label": "2024", "value": 2024}],
            "months": [{"label": "ALL", "value": "ALL"}],
            "constructions": [{"label": "ALL", "value": "ALL"}],
            "tyreTypes": [{"label": "ALL", "value": "ALL"}]
        }), 200
    finally:
        _close_connections(mysql_conn, hana_conn, tunnel, cursor if 'cursor' in locals() else None)


# ─────────────────────────────────────────────────────────────────────────────
# 2. Table Schema Initialization
# ─────────────────────────────────────────────────────────────────────────────

SALES_BY_ZONE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `dashboard_sales_by_zone` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
    `session_id` VARCHAR(100) NOT NULL,
    `year_val` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `month_val` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `construction_type` VARCHAR(100) NOT NULL DEFAULT 'ALL',
    `tyre_type` VARCHAR(100) NOT NULL DEFAULT 'ALL',
    `zone_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `zone_name` VARCHAR(100) NOT NULL,
    `sales_value` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `percentage` DECIMAL(7, 4) NOT NULL DEFAULT 0.0000,
    `quantity` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `last_synced_at` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    `created_at` DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX `idx_sbz_lookup` (`session_id`, `year_val`, `month_val`, `construction_type`, `tyre_type`),
    INDEX `idx_sbz_zone` (`zone_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

_table_initialized = False

def ensure_sales_by_zone_table(conn):
    """Ensures `dashboard_sales_by_zone` table exists with all required permutation columns."""
    global _table_initialized
    if _table_initialized or not conn:
        return
    try:
        cur = conn.cursor()
        cur.execute(SALES_BY_ZONE_TABLE_SQL)
        # Verify / alter columns if upgrading older table version
        for col_def in [
            ("year_val", "VARCHAR(20) NOT NULL DEFAULT 'ALL'"),
            ("month_val", "VARCHAR(20) NOT NULL DEFAULT 'ALL'"),
            ("construction_type", "VARCHAR(100) NOT NULL DEFAULT 'ALL'"),
            ("tyre_type", "VARCHAR(100) NOT NULL DEFAULT 'ALL'"),
            ("zone_code", "VARCHAR(50) NOT NULL DEFAULT 'ALL'"),
            ("zone_name", "VARCHAR(100) NOT NULL DEFAULT ''"),
            ("sales_value", "DECIMAL(18, 2) NOT NULL DEFAULT 0.00"),
            ("percentage", "DECIMAL(7, 4) NOT NULL DEFAULT 0.0000"),
            ("quantity", "DECIMAL(18, 2) NOT NULL DEFAULT 0.00")
        ]:
            try:
                cur.execute(f"ALTER TABLE `dashboard_sales_by_zone` ADD COLUMN `{col_def[0]}` {col_def[1]}")
            except Exception:
                pass

        try:
            cur.execute("ALTER TABLE `dashboard_sales_by_zone` ADD INDEX `idx_sbz_lookup` (`session_id`, `year_val`, `month_val`, `construction_type`, `tyre_type`)")
        except Exception:
            pass

        conn.commit()
        cur.close()
        try:
            cur.execute("DELETE FROM `dashboard_sales_by_zone` WHERE zone_code = 'UNKNOWN' OR zone_name = 'UNKNOWN'")
            conn.commit()
        except Exception:
            pass
        _table_initialized = True
    except Exception as e:
        print(f"[Sales by Zone Table] init: {e}", flush=True)


# ─────────────────────────────────────────────────────────────────────────────
# 3. Bulk Sync Permutations (For Scheduler & Sync Now Button)
# ─────────────────────────────────────────────────────────────────────────────

def _get_inc_rep_months_sbz(cursor, schema):
    from datetime import date
    from helper.sales_filter_helper import CALENDAR_VIEW
    cursor.execute(f'SELECT MAX("REP_MONTH") FROM "{schema}"."{CALENDAR_VIEW}" WHERE "Date_" = CURRENT_DATE')
    row = cursor.fetchone()
    if not row or not row[0]:
        return []
    curr_rm = str(row[0]).strip()
    target_rms = [curr_rm]
    if date.today().day <= 3:
        cursor.execute(f'SELECT MAX("REP_MONTH") FROM "{schema}"."{CALENDAR_VIEW}" WHERE "REP_MONTH" < ?', (curr_rm,))
        prow = cursor.fetchone()
        if prow and prow[0]:
            target_rms.insert(0, str(prow[0]).strip())
    placeholders = ", ".join(["?"] * len(target_rms))
    cursor.execute(
        f'SELECT CAST("REP_MONTH" AS VARCHAR), MAX(CAST("FIN_YEAR" AS INT)), MIN("Date_"), MAX("Date_") '
        f'FROM "{schema}"."{CALENDAR_VIEW}" WHERE "REP_MONTH" IN ({placeholders}) '
        f'GROUP BY "REP_MONTH" ORDER BY "REP_MONTH" ASC',
        tuple(target_rms)
    )
    out = []
    for r in cursor.fetchall():
        if r and r[0]:
            rm = str(r[0]).strip()
            fy = int(r[1]) if r[1] is not None else int(rm[:4])
            mo = int(rm[4:6]) if len(rm) >= 6 and rm[4:6].isdigit() else 1
            out.append((rm, fy, mo, str(r[2])[:10], str(r[3])[:10]))
    return out


def _sales_by_zone_hana_chunked(cursor, schema, rep_months_only=None):
    """
    Memory-safe extraction for Sales by Zone: one HANA statement per reporting month (from 2024-01-01).
    Standard common filter + active-dealer semi-join are applied INSIDE the fact scan,
    which is aggregated to (dealer, SKU) before joining the deduplicated dimensions on single-equality keys.
    No tyre filter (same as the original query); History/Current routed by the rolling boundary as before.
    Returns row dicts (ZONE_CODE, ZONE_NAME, SALES_YEAR, MONTH_NO, CONSTRUCTION_TYPE, TYRE_TYPE, TYRE_DESC,
    TOTAL_SALES, TOTAL_QUANTITY) or None if any chunk failed.
    """
    from datetime import date, timedelta
    from helper.sap_connection import get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        prime_cancel_columns, build_sales_source, active_dealer_cond, list_fin_years,
        customer_dim_sql, sku_dim_sql, get_tyre_sku_filter, run_chunked, CALENDAR_VIEW
    )

    prime_cancel_columns(cursor, schema)
    boundary = get_rolling_sales_boundary(cursor, schema)
    if rep_months_only:
        fys = [(rm, d_from, d_to) for (rm, _fy, _mo, d_from, d_to) in rep_months_only]
        is_rm_mode = True
        print(f"[Bulk Sync Sales by Zone] incremental mode: {len(fys)} reporting month(s) {[x[0] for x in fys]} (boundary {boundary})", flush=True)
    else:
        win_to = (date.today() + timedelta(days=2)).isoformat()
        fys = list_fin_years(cursor, schema, "2024-01-01", win_to)
        is_rm_mode = False
        print(f"[Bulk Sync Sales by Zone] year-wise chunked: {len(fys)} financial years (boundary {boundary})", flush=True)

    cat_dedup = (f'SELECT TRIM("CAT_CODE") AS "CAT_CODE", MAX("REP_CAT") AS "REP_CAT" '
                 f'FROM "{schema}"."ZIVF_CategoryMaster_01_TR" GROUP BY TRIM("CAT_CODE")')
    construction_case = """CASE TRIM(sd."CONSTUCTION")
                            WHEN '1' THEN 'Bias' WHEN '2' THEN 'Radial' WHEN '3' THEN 'Bias'
                            WHEN '4' THEN 'Bias' WHEN '5' THEN 'Radial' WHEN '6' THEN 'Bias'
                            ELSE 'Others' END"""

    max_fy = max(int(x[0]) for x in fys) if (not is_rm_mode and fys) else 0

    def _chunk(ch):
        import json, os, tempfile
        key_val, d_from, d_to = ch
        cache_dir = os.path.join(tempfile.gettempdir(), "dagent_fy_cache")
        cache_file = os.path.join(cache_dir, f"sales_by_zone_v2_{schema}_{key_val}.json")
        if not is_rm_mode and int(key_val) < max_fy and os.path.exists(cache_file):
            try:
                with open(cache_file, "r", encoding="utf-8") as cf:
                    return json.load(cf)
            except Exception:
                pass
        cal_filter = f'"REP_MONTH" = \'{key_val}\'' if is_rm_mode else f'"FIN_YEAR" = \'{key_val}\''
        in_fy = (f's."invoice_date" IN (SELECT "Date_" FROM "{schema}"."{CALENDAR_VIEW}" '
                 f'WHERE {cal_filter}) AND ' + active_dealer_cond(schema, "s"))
        src = build_sales_source(
            schema, d_from, d_to, ["dealer_code", "SKU", "invoice_date", "ndp_value", "Tyre_Quantity"],
            boundary=boundary, alias="s", extra_where=in_fy
        )
        sql = f"""
            SELECT
                zm."P_ZONE" AS ZONE_CODE,
                COALESCE(NULLIF(TRIM(zm."NAME"), ''), zm."P_ZONE") AS ZONE_NAME,
                CAST(da."FIN_YEAR" AS INTEGER) AS SALES_YEAR,
                CAST(SUBSTRING(da."REP_MONTH", 5, 2) AS INTEGER) AS MONTH_NO,
                COALESCE({construction_case}, 'UNKNOWN') AS CONSTRUCTION_TYPE,
                COALESCE(NULLIF(TRIM(cat."CAT_CODE"), ''), NULLIF(TRIM(sd."TYRE_TYPE"), ''), 'UNKNOWN') AS TYRE_TYPE,
                COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), 'UNKNOWN') AS TYRE_DESC,
                ROUND(SUM(a.V), 2) AS TOTAL_SALES,
                ROUND(SUM(a.Q), 2) AS TOTAL_QUANTITY
            FROM (
                SELECT LTRIM(TRIM(x."dealer_code"), '0') AS DLR, TRIM(x."SKU") AS SKU_T,
                       x."invoice_date" AS DT,
                       SUM(COALESCE(x."ndp_value", 0)) AS V, SUM(COALESCE(x."Tyre_Quantity", 0)) AS Q
                FROM ({src}) x
                GROUP BY LTRIM(TRIM(x."dealer_code"), '0'), TRIM(x."SKU"), x."invoice_date"
            ) a
            INNER JOIN "{schema}"."{CALENDAR_VIEW}" da ON a.DT = da."Date_" AND da.{cal_filter}
            INNER JOIN ({customer_dim_sql(schema, extra_columns=("BZIRK",))}) cmd ON cmd.KUNNR_N = a.DLR
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON cmd."BZIRK" = TRIM(tm."BZIRK")
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON TRIM(tm."REGIO") = TRIM(rm."region_code")
            INNER JOIN "{schema}"."ZIVF_ZoneMaster_01_TR" zm
                ON zm."P_ZONE" = COALESCE(NULLIF(TRIM(rm."zone_code"), ''), NULLIF(TRIM(tm."P_ZONE"), ''))
            LEFT JOIN ({sku_dim_sql(schema, extra_columns=("TYRE_TYPE", "CONSTUCTION"))}) sd ON sd.MATNR_T = a.SKU_T
            LEFT JOIN ({cat_dedup}) cat ON cat."CAT_CODE" = sd."CAT_CODE"
            WHERE zm."NAME" IS NOT NULL AND TRIM(zm."NAME") <> '' AND UPPER(TRIM(zm."NAME")) NOT LIKE '%UNKNOWN%'
              AND {get_tyre_sku_filter("sd")}
            GROUP BY
                zm."P_ZONE",
                COALESCE(NULLIF(TRIM(zm."NAME"), ''), zm."P_ZONE"),
                CAST(da."FIN_YEAR" AS INTEGER),
                CAST(SUBSTRING(da."REP_MONTH", 5, 2) AS INTEGER),
                COALESCE({construction_case}, 'UNKNOWN'),
                COALESCE(NULLIF(TRIM(cat."CAT_CODE"), ''), NULLIF(TRIM(sd."TYRE_TYPE"), ''), 'UNKNOWN'),
                COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), 'UNKNOWN')
        """
        cursor.execute(sql)
        cols = [d[0] for d in cursor.description]
        res = [dict(zip(cols, r)) for r in cursor.fetchall()]
        if not is_rm_mode and int(key_val) < max_fy and res:
            try:
                os.makedirs(cache_dir, exist_ok=True)
                with open(cache_file, "w", encoding="utf-8") as cf:
                    json.dump(res, cf, default=str)
            except Exception:
                pass
        return res

    rows, failed = [], []
    for ch, res in run_chunked("Bulk Sync Sales by Zone:fy", fys, _chunk):
        if res is None:
            failed.append(ch[0])
        else:
            rows.extend(res)
    if failed:
        print(f"[Bulk Sync Sales by Zone] chunk failures for reporting months {failed}", flush=True)
        return None
    return rows


def bulk_sync_sales_by_zone_permutations(mysql_conn, session_id: str, user_id=None):
    """
    Pre-calculates all Sales by Zone slices across (Year, Month, Construction, Tyre Type)
    and stores them cleanly in MySQL table `dashboard_sales_by_zone`.
    Uses memory-safe split queries to avoid HANA memory limits, and in-memory aggregation.
    """
    if not mysql_conn or not session_id:
        return False

    from helper.dashboard_cache_service import get_now_ist
    ist_now = get_now_ist()
    ensure_sales_by_zone_table(mysql_conn)

    effective_session = session_id
    has_history = False
    try:
        hc_cur = mysql_conn.cursor()
        hc_cur.execute(
            "SELECT COUNT(DISTINCT year_val) FROM `dashboard_sales_by_zone` WHERE session_id = %s AND year_val <> 'ALL'",
            (str(effective_session).strip(),)
        )
        hc_row = hc_cur.fetchone()
        hc_cur.close()
        if hc_row and int(hc_row[0] or 0) >= 2:
            has_history = True
    except Exception:
        has_history = False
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
        print(f"[Bulk Sync Sales by Zone] HANA note: {e}", flush=True)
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
    inc_ym_pairs = []

    try:
        if is_hana:
            cursor = hana_conn.cursor()
            inc_months = _get_inc_rep_months_sbz(cursor, sap_schema) if has_history else None
            if inc_months:
                inc_ym_pairs = [(str(fy), str(mo)) for (_rm, fy, mo, _s, _e) in inc_months]
                raw_rows = _sales_by_zone_hana_chunked(cursor, sap_schema, rep_months_only=inc_months)
            else:
                raw_rows = _sales_by_zone_hana_chunked(cursor, sap_schema)
            if raw_rows is None:
                print("[Bulk Sync Sales by Zone] HANA extraction incomplete -> aborting, existing cached rows kept.", flush=True)
                return False

        else:
            cursor = mysql_conn.cursor()
            mysql_sql = f"""
                SELECT
                    COALESCE(NULLIF(TRIM(rm.zone), ''), 'UNKNOWN') AS ZONE_CODE,
                    COALESCE(NULLIF(TRIM(rm.zone), ''), 'UNKNOWN') AS ZONE_NAME,
                    YEAR(s.billing__doc_date) AS SALES_YEAR,
                    MONTH(s.billing__doc_date) AS MONTH_NO,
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
                    ROUND(SUM(COALESCE(s.net__value, 0)), 2) AS TOTAL_SALES,
                    ROUND(SUM(COALESCE(s.billing_qty_in_sku, 0)), 2) AS TOTAL_QUANTITY
                FROM `{user_db}`.`sales_data` s
                JOIN `{user_db}`.`customer_master` cm ON (s.customer = cm.kunnr)
                LEFT JOIN `{user_db}`.`region_master` rm ON (rm.region = cm.sales_office)
                WHERE (s.distribution__channel = '10' OR s.distribution__channel = 10)
                  AND s.billing__doc_date IS NOT NULL
                  AND s.billing__doc_date >= '2024-01-01'
                  AND IFNULL(cm.klabc, '') <> 'X'
                GROUP BY
                    COALESCE(NULLIF(TRIM(rm.zone), ''), 'UNKNOWN'),
                    YEAR(s.billing__doc_date),
                    MONTH(s.billing__doc_date),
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
                    COALESCE(NULLIF(TRIM(s.tyre_type), ''), 'UNKNOWN')
            """
            cursor.execute(mysql_sql)
            raw_rows = fetchall_dict(cursor)

    except Exception as e:
        print(f"[Bulk Sync Sales by Zone] Extraction error: {e}", flush=True)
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
        print("[Bulk Sync Sales by Zone] No raw sales records found to sync.", flush=True)
        return False

    print(f"[Bulk Sync Sales by Zone] Fetched {len(raw_rows)} base aggregates. Computing dimensional rollups in memory...", flush=True)

    # In-memory aggregation:
    # slice_key = (year_val, month_val, construction_type, tyre_type)
    # slice_zones[slice_key][(zone_code, zone_name)] = {'sales': float, 'qty': float}
    # slice_totals[slice_key] = float (total sales for slice to calculate percentage)
    slice_zones = collections.defaultdict(lambda: collections.defaultdict(lambda: {'sales': 0.0, 'qty': 0.0}))
    slice_totals = collections.defaultdict(float)

    for r in raw_rows:
        zc = _val(r, "zone_code")
        if not zc or str(zc).strip().upper() == "UNKNOWN":
            continue
        zn = _val(r, "zone_name", default=zc)
        zc = str(zc).strip().upper() if zc else "UNKNOWN"
        zn = str(zn).strip() if zn else zc

        s_yr = _val(r, "sales_year")
        m_no = _val(r, "month_no")
        c_tp = _val(r, "construction_type", default="UNKNOWN")
        t_tp = _val(r, "tyre_type", default="UNKNOWN")
        t_desc = _val(r, "tyre_desc", default=t_tp)
        t_desc_str = str(t_desc).strip().upper() if t_desc else "UNKNOWN"

        sales = float(_val(r, "total_sales", default=0.0) or 0.0)
        qty = float(_val(r, "total_quantity", default=0.0) or 0.0)

        y_str = str(s_yr).strip() if s_yr else "UNKNOWN"
        m_str = str(m_no).strip() if m_no else "UNKNOWN"
        c_str = str(c_tp).strip().upper() if c_tp else "UNKNOWN"
        t_str = str(t_tp).strip().upper() if t_tp else "UNKNOWN"

        # Expand permutations across 4 dimensions:
        # Year: specific year, ALL
        # Month: specific month number, ALL
        # Construction: specific construction, ALL
        # Tyre Type: specific tyre type, ALL
        y_dims = (y_str,) if inc_ym_pairs else (y_str, "ALL")
        m_dims = (m_str,) if inc_ym_pairs else (m_str, "ALL")
        for y_dim in y_dims:
            for m_dim in m_dims:
                for c_dim in (c_str, "ALL"):
                    for t_dim in set((t_str, t_desc_str, "ALL")):
                        k = (y_dim, m_dim, c_dim, t_dim)
                        slice_zones[k][(zc, zn)]['sales'] += sales
                        slice_zones[k][(zc, zn)]['qty'] += qty
                        slice_totals[k] += sales

    # Build bulk insert batch
    batch_rows = []
    for (y_val, m_val, c_val, t_val), zones_dict in slice_zones.items():
        total_s = slice_totals[(y_val, m_val, c_val, t_val)]
        for (zc, zn), vals in zones_dict.items():
            sv = round(vals['sales'], 2)
            qty = round(vals['qty'], 2)
            pct = round((sv / total_s) * 100, 4) if total_s > 0 else 0.0000

            batch_rows.append((
                effective_session,
                y_val,
                m_val,
                c_val,
                t_val,
                zc,
                zn,
                sv,
                pct,
                qty,
                ist_now,
                ist_now
            ))

    print(f"[Bulk Sync Sales by Zone] Generated {len(batch_rows)} permutation rows. Writing to MySQL...", flush=True)

    # Fresh clean write: DELETE existing rows for session, then INSERT
    m_cur = None
    try:
        m_cur = mysql_conn.cursor()
        insert_sql = """
            INSERT INTO `dashboard_sales_by_zone`
                (`session_id`, `year_val`, `month_val`, `construction_type`, `tyre_type`,
                 `zone_code`, `zone_name`, `sales_value`, `percentage`, `quantity`,
                 `last_synced_at`, `created_at`)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        chunk_size = 5000

        if inc_ym_pairs:
            for (y_k, m_k) in inc_ym_pairs:
                m_cur.execute(
                    "DELETE FROM `dashboard_sales_by_zone` WHERE session_id = %s AND year_val = %s AND month_val = %s",
                    (effective_session, y_k, m_k)
                )
            for i in range(0, len(batch_rows), chunk_size):
                m_cur.executemany(insert_sql, batch_rows[i:i + chunk_size])

            affected_fys = sorted(set(y_k for (y_k, _m_k) in inc_ym_pairs))
            for fy_k in affected_fys:
                m_cur.execute(
                    "DELETE FROM `dashboard_sales_by_zone` WHERE session_id = %s AND year_val = %s AND month_val = 'ALL'",
                    (effective_session, fy_k)
                )
                m_cur.execute(
                    "SELECT construction_type, tyre_type, zone_code, zone_name, SUM(sales_value), SUM(quantity) "
                    "FROM `dashboard_sales_by_zone` "
                    "WHERE session_id = %s AND year_val = %s AND month_val <> 'ALL' "
                    "GROUP BY construction_type, tyre_type, zone_code, zone_name",
                    (effective_session, fy_k)
                )
                fy_groups = collections.defaultdict(list)
                fy_totals = collections.defaultdict(float)
                for c_v, t_v, z_c, z_n, s_v, q_v in m_cur.fetchall():
                    sf = round(float(s_v or 0.0), 2)
                    qf = round(float(q_v or 0.0), 2)
                    fy_groups[(c_v, t_v)].append((z_c, z_n, sf, qf))
                    fy_totals[(c_v, t_v)] += sf
                fy_all_batch = []
                for (c_v, t_v), z_items in fy_groups.items():
                    tot = fy_totals[(c_v, t_v)]
                    for z_c, z_n, sf, qf in z_items:
                        pct = round((sf / tot) * 100, 4) if tot > 0 else 0.0
                        fy_all_batch.append((effective_session, fy_k, "ALL", c_v, t_v, z_c, z_n, sf, pct, qf, ist_now, ist_now))
                for i in range(0, len(fy_all_batch), chunk_size):
                    m_cur.executemany(insert_sql, fy_all_batch[i:i + chunk_size])

            m_cur.execute("DELETE FROM `dashboard_sales_by_zone` WHERE session_id = %s AND year_val = 'ALL'", (effective_session,))
            m_cur.execute(
                "SELECT month_val, construction_type, tyre_type, zone_code, zone_name, SUM(sales_value), SUM(quantity) "
                "FROM `dashboard_sales_by_zone` "
                "WHERE session_id = %s AND year_val <> 'ALL' "
                "GROUP BY month_val, construction_type, tyre_type, zone_code, zone_name",
                (effective_session,)
            )
            yr_groups = collections.defaultdict(list)
            yr_totals = collections.defaultdict(float)
            for m_v, c_v, t_v, z_c, z_n, s_v, q_v in m_cur.fetchall():
                sf = round(float(s_v or 0.0), 2)
                qf = round(float(q_v or 0.0), 2)
                yr_groups[(m_v, c_v, t_v)].append((z_c, z_n, sf, qf))
                yr_totals[(m_v, c_v, t_v)] += sf
            yr_all_batch = []
            for (m_v, c_v, t_v), z_items in yr_groups.items():
                tot = yr_totals[(m_v, c_v, t_v)]
                for z_c, z_n, sf, qf in z_items:
                    pct = round((sf / tot) * 100, 4) if tot > 0 else 0.0
                    yr_all_batch.append((effective_session, "ALL", m_v, c_v, t_v, z_c, z_n, sf, pct, qf, ist_now, ist_now))
            for i in range(0, len(yr_all_batch), chunk_size):
                m_cur.executemany(insert_sql, yr_all_batch[i:i + chunk_size])
        else:
            m_cur.execute("DELETE FROM `dashboard_sales_by_zone` WHERE session_id = %s", (effective_session,))
            for i in range(0, len(batch_rows), chunk_size):
                m_cur.executemany(insert_sql, batch_rows[i:i + chunk_size])

        mysql_conn.commit()
        print(f"[Bulk Sync Sales by Zone] ✅ Successfully committed rows to `dashboard_sales_by_zone` (incremental={bool(inc_ym_pairs)}).", flush=True)
        return True

    except Exception as e:
        print(f"[Bulk Sync Sales by Zone] MySQL insert error: {e}", flush=True)
        try:
            mysql_conn.rollback()
        except Exception:
            pass
        return False
    finally:
        if m_cur:
            try: m_cur.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 4. Data Retrieval Controller for /sales-by-zone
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


def normalize_month_val(val):
    raw = normalize_filter_val(val)
    if raw == "ALL":
        return "ALL"
    if raw.isdigit():
        return str(int(raw))
    up = raw.upper()
    if up in MONTH_MAP_LABEL_TO_NUM:
        return str(MONTH_MAP_LABEL_TO_NUM[up])
    return "ALL"


def get_sales_by_zone_data_controller(get_db_connection):
    """
    Main controller for POST /sales-by-zone.
    Reads pre-calculated slice from `dashboard_sales_by_zone` in < 5ms.
    """
    data = request.json or {}
    session_id = data.get("session_id")
    user_id = data.get("user_id")

    # Extract 4 filter dimensions
    year_raw = data.get("years") or data.get("year") or data.get("selected_years")
    month_raw = data.get("months") or data.get("month") or data.get("selected_months")
    const_raw = data.get("construction_type") or data.get("construction")
    tyre_raw = data.get("tyre_type") or data.get("vehicle_type") or data.get("tyreType") or data.get("tyre_types")

    selected_year = normalize_filter_val(year_raw)
    selected_month = normalize_month_val(month_raw)
    selected_const = normalize_filter_val(const_raw).upper()
    selected_tyre = normalize_filter_val(tyre_raw).upper()

    const_candidates = [selected_const]
    if selected_const == 'RADIAL':
        const_candidates.extend(['2', '5'])
    elif selected_const == 'BIAS':
        const_candidates.extend(['1', '3', '4', '6'])
    const_ph = ", ".join(["%s"] * len(const_candidates))

    # Zone filter (optional single zone)
    raw_zones = data.get("selected_zones") or data.get("zones") or data.get("zone")
    zone_filter = normalize_filter_val(raw_zones)

    conn = get_db_connection()
    if not conn:
        return jsonify({"error": "Failed to connect to database."}), 500

    effective_session = _resolve_session(conn, session_id)
    ensure_sales_by_zone_table(conn)

    try:
        cur = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()

        # Direct indexed lookup from pre-calculated MySQL table
        query_sql = f"""
            SELECT
                zone_code,
                zone_name,
                sales_value,
                percentage,
                quantity,
                last_synced_at
            FROM `dashboard_sales_by_zone`
            WHERE session_id = %s
              AND year_val = %s
              AND month_val = %s
              AND construction_type IN ({const_ph})
              AND tyre_type = %s
              AND zone_code != 'UNKNOWN'
            ORDER BY sales_value DESC
        """
        params_exact = [effective_session, selected_year, selected_month] + const_candidates + [selected_tyre]
        cur.execute(query_sql, tuple(params_exact))
        rows = cur.fetchall()

        if not rows:
            # Fallback if specific construction/tyre had different casing or space
            query_sql_fuzzy = f"""
                SELECT
                    zone_code,
                    zone_name,
                    sales_value,
                    percentage,
                    quantity,
                    last_synced_at
                FROM `dashboard_sales_by_zone`
                WHERE session_id = %s
                  AND year_val = %s
                  AND month_val = %s
                  AND UPPER(TRIM(construction_type)) IN ({const_ph})
                  AND UPPER(TRIM(tyre_type)) = %s
                ORDER BY sales_value DESC
            """
            cur.execute(query_sql_fuzzy, tuple(params_exact))
            rows = cur.fetchall()

        cur.close()

        if rows:
            last_synced = None
            chart_data = []

            for r in rows:
                zc = _val(r, "zone_code")
                if not zc or str(zc).strip().upper() == "UNKNOWN":
                    continue
                zn = _val(r, "zone_name", default=zc)
                sv = float(_val(r, "sales_value", default=0.0) or 0.0)
                pct = float(_val(r, "percentage", default=0.0) or 0.0)
                qty = float(_val(r, "quantity", default=0.0) or 0.0)
                sync_dt = _val(r, "last_synced_at")
                if sync_dt and not last_synced:
                    last_synced = str(sync_dt)

                zn_clean = zn if zn else str(zc)

                # If a specific zone was selected, filter by it
                if zone_filter != "ALL":
                    if str(zc).upper() != zone_filter.upper() and str(zn).upper() != zone_filter.upper():
                        continue

                chart_data.append({
                    "zone": zc,
                    "name": zn_clean,
                    "sales_value": sv,
                    "value": sv,
                    "percentage": round(pct, 1),
                    "quantity": qty
                })

            # If specific zone filter reduced items, recalculate percentage
            if zone_filter != "ALL" and chart_data:
                filtered_total = sum(d["value"] for d in chart_data)
                for d in chart_data:
                    d["percentage"] = round((d["value"] / filtered_total) * 100, 1) if filtered_total > 0 else 0.0

            # Filter to positive values for clean pie chart display
            display_data = [d for d in chart_data if d["value"] > 0] or chart_data

            return jsonify({
                "status": "success",
                "source": "dashboard_sales_by_zone",
                "visualizations": [{
                    "data": display_data,
                    "seriesKey": "",
                    "title": "Sales by Zone",
                    "type": "pie_chart",
                    "xKey": "name",
                    "yKey": "value"
                }],
                "data": display_data,
                "message": "Data retrieved successfully.",
                "sql_error": "",
                "_cached": True,
                "_last_synced_at": last_synced
            }), 200

        # If no rows found in MySQL (e.g. before initial scheduler sync has run):
        # Trigger an on-demand slice calculation or fallback to dashboard_visuals
        from controllers.dashboard_visuals import sales_by_zone_data_controller as legacy_sales_by_zone
        return legacy_sales_by_zone(get_db_connection)

    except Exception as e:
        print(f"[Sales by Zone Controller] Error: {e}", flush=True)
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

