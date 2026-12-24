"""
category_sales_dashboard_controller.py
─────────────────────────────────────────────────────────────────────────────
Dedicated controller for Category Sales.
Reads from and synchronizes MySQL table `dashboard_category_sales`.

Category description is directly bound to CAT_CODE from:
"SAP_S4"."ZIVF_CategoryMaster_01_TR" (joined with ZIVR_SKUMaster_01_TR on CAT_CODE)
Self-contained query functions without external service fallback.
─────────────────────────────────────────────────────────────────────────────
"""

from datetime import datetime, timezone, timedelta
from flask import request, jsonify
from database.config import MYSQL_CONFIG

CATEGORY_SALES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `dashboard_category_sales` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
    `session_id` VARCHAR(100) NOT NULL,
    `zone_code` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `year_val` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `category_name` VARCHAR(100) NOT NULL,
    `total_sales_cr` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `total_tyre_quantity` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `last_synced_at` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    `created_at` DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX `idx_session_zone` (`session_id`, `zone_code`),
    INDEX `idx_session_zone_reg` (`session_id`, `zone_code`, `region_code`),
    INDEX `idx_session_zone_reg_yr` (`session_id`, `zone_code`, `region_code`, `year_val`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

_cat_table_initialized = False


def _use_main_db(conn):
    try:
        main_db = MYSQL_CONFIG.get("database", "dagent_v2")
        cur = conn.cursor()
        cur.execute(f"USE `{main_db}`")
        cur.close()
    except Exception:
        pass


def ensure_category_sales_table(conn):
    global _cat_table_initialized
    if _cat_table_initialized or not conn:
        return
    try:
        _use_main_db(conn)
        cur = conn.cursor()
        cur.execute(CATEGORY_SALES_TABLE_SQL)
        # Check if region_code column exists, if not add it
        try:
            cur.execute("SELECT region_code FROM `dashboard_category_sales` LIMIT 1")
            cur.fetchall()
        except Exception:
            try:
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD COLUMN `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL' AFTER `zone_code`")
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD INDEX `idx_session_zone_reg` (`session_id`, `zone_code`, `region_code`)")
            except Exception:
                pass
        # Check if total_tyre_quantity column exists, if not add it
        try:
            cur.execute("SELECT total_tyre_quantity FROM `dashboard_category_sales` LIMIT 1")
            cur.fetchall()
        except Exception:
            try:
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD COLUMN `total_tyre_quantity` DECIMAL(18, 2) NOT NULL DEFAULT 0.00 AFTER `total_sales_cr`")
            except Exception:
                pass
        for _col in ("val_ach_pct", "qty_ach_pct"):
            try:
                cur.execute(f"SELECT {_col} FROM `dashboard_category_sales` LIMIT 1")
                cur.fetchall()
            except Exception:
                try:
                    cur.execute(f"ALTER TABLE `dashboard_category_sales` ADD COLUMN `{_col}` DECIMAL(10, 2) NOT NULL DEFAULT 0.00")
                except Exception:
                    pass
        # Check if year_val column exists, if not add it
        try:
            cur.execute("SELECT year_val FROM `dashboard_category_sales` LIMIT 1")
            cur.fetchall()
        except Exception:
            try:
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD COLUMN `year_val` VARCHAR(20) NOT NULL DEFAULT 'ALL' AFTER `region_code`")
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD INDEX `idx_session_zone_reg_yr` (`session_id`, `zone_code`, `region_code`, `year_val`)")
            except Exception:
                pass
        # Check if month_val column exists, if not add it
        try:
            cur.execute("SELECT month_val FROM `dashboard_category_sales` LIMIT 1")
            cur.fetchall()
        except Exception:
            try:
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD COLUMN `month_val` VARCHAR(10) NOT NULL DEFAULT 'ALL' AFTER `year_val`")
                cur.execute("ALTER TABLE `dashboard_category_sales` ADD INDEX `idx_session_zone_reg_yr_mo` (`session_id`, `zone_code`, `region_code`, `year_val`, `month_val`)")
            except Exception:
                pass
        # Purge any previously cached invalid records (e.g. '0', '', 'Z')
        try:
            cur.execute("DELETE FROM `dashboard_category_sales` WHERE category_name IN ('0', '', 'Z') OR category_name IS NULL")
        except Exception:
            pass
        conn.commit()
        cur.close()
        _cat_table_initialized = True
    except Exception as e:
        print(f"[Category Sales Table] init note: {e}", flush=True)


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


def _get_connection_context(get_db_connection, session_id_arg=None, user_id_arg=None):
    mysql_conn = get_db_connection()
    if not mysql_conn:
        return None, None, None, False, None, None

    effective_session = _resolve_session(mysql_conn, session_id_arg)
    from helper.sap_connection import get_sap_connection_for_session

    hana_conn = None
    tunnel = None
    is_hana = False
    sap_schema = "SAP_S4"

    try:
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, effective_session, user_id=user_id_arg)
        if hana_conn:
            is_hana = True
            sap_schema = schema or "SAP_S4"
    except Exception as e:
        print(f"[Category Sales] HANA connection note: {e}", flush=True)
        is_hana = False

    return mysql_conn, hana_conn, tunnel, is_hana, sap_schema, effective_session


def _close_connections(mysql_conn, hana_conn, tunnel, cursor=None):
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


def get_cached_category_sales(mysql_conn, session_id, zone=None, region=None, year=None, month=None):
    _use_main_db(mysql_conn)
    ensure_category_sales_table(mysql_conn)
    z_code = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else "ALL"
    r_code = str(region).strip() if region and str(region).strip().lower() not in ("all", "null", "none", "") else "ALL"
    y_code = str(year).strip() if year and str(year).strip().lower() not in ("all", "null", "none", "") else str(datetime.now().year)
    m_code = str(month).strip() if month and str(month).strip().lower() not in ("all", "null", "none", "") else "ALL"
    try:
        cur = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
        cur.execute("""
            SELECT category_name, total_sales_cr, total_tyre_quantity, val_ach_pct, qty_ach_pct, last_synced_at
            FROM `dashboard_category_sales`
            WHERE session_id = %s AND zone_code = %s AND region_code = %s AND year_val = %s AND month_val = %s
              AND category_name NOT IN ('0', '', 'Z')
              AND (total_sales_cr > 0 OR total_tyre_quantity > 0)
            ORDER BY total_sales_cr DESC
        """, (str(session_id).strip(), z_code, r_code, y_code, m_code))
        rows = cur.fetchall()
        cur.close()
        if not rows:
            return None

        last_sync = rows[0].get("last_synced_at") if isinstance(rows[0], dict) else None
        res_list = []
        for r in rows:
            if isinstance(r, dict):
                cname = r.get("category_name")
                cr = float(r.get("total_sales_cr") or 0.0)
                qty = float(r.get("total_tyre_quantity") or 0.0)
                v_ach = float(r.get("val_ach_pct") or 0.0)
            else:
                cname = r[0]
                cr = float(r[1] or 0.0)
                qty = float(r[2] or 0.0)
                v_ach = float(r[3] or 0.0) if len(r) > 3 else 0.0
            if cname and str(cname).strip() not in ('0', '', 'Z'):
                res_list.append({
                    "category": str(cname).strip(),
                    "total_sales_cr": cr,
                    "total_tyre_quantity": qty,
                    "val_ach_pct": v_ach
                })
        return {"data": res_list, "_last_synced_at": str(last_sync) if last_sync else None}
    except Exception as e:
        print(f"[Category Sales] Cache read error: {e}", flush=True)
        return None


def save_category_sales_to_table(mysql_conn, session_id, zone, data_list, region=None, year=None, month=None):
    if not mysql_conn or not session_id or not data_list:
        return False
    try:
        _use_main_db(mysql_conn)
        ensure_category_sales_table(mysql_conn)
        ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime('%Y-%m-%d %H:%M:%S')
        z_code = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else "ALL"
        r_code = str(region).strip() if region and str(region).strip().lower() not in ("all", "null", "none", "") else "ALL"
        y_code = str(year).strip() if year and str(year).strip().lower() not in ("all", "null", "none", "") else str(datetime.now().year)
        m_code = str(month).strip() if month and str(month).strip().lower() not in ("all", "null", "none", "") else "ALL"
        cur = mysql_conn.cursor()
        cur.execute(
            "DELETE FROM `dashboard_category_sales` WHERE session_id = %s AND zone_code = %s AND region_code = %s AND year_val = %s AND month_val = %s",
            (str(session_id).strip(), z_code, r_code, y_code, m_code)
        )
        sql = """
            INSERT INTO `dashboard_category_sales`
                (`session_id`, `zone_code`, `region_code`, `year_val`, `month_val`, `category_name`, `total_sales_cr`, `total_tyre_quantity`, `val_ach_pct`, `last_synced_at`, `created_at`)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        batch = []
        for item in data_list:
            if isinstance(item, dict):
                cname = str(item.get("category") or item.get("category_name") or item.get("name") or "").strip()[:100]
                cr = float(item.get("total_sales_cr") or item.get("valCr") or item.get("sales_value") or 0.0)
                qty = float(item.get("total_tyre_quantity") or item.get("tyre_quantity") or 0.0)
                v_ach = float(item.get("val_ach_pct") or 0.0)
                if cr <= 0 and qty <= 0:
                    continue
                if cname and cname not in ('0', '', 'Z'):
                    batch.append((str(session_id).strip(), z_code, r_code, y_code, m_code, cname, cr, qty, v_ach, ist_now, ist_now))
        if batch:
            cur.executemany(sql, batch)
            mysql_conn.commit()
        cur.close()
        return True
    except Exception as e:
        print(f"[Category Sales] Save error: {e}", flush=True)
        return False


def _resolve_fy_rep_month(yr_int: int, m_int: int) -> str:
    cal_yr = yr_int if m_int >= 4 else yr_int + 1
    return f"{cal_yr}{m_int:02d}"


def calculate_category_sales_hana(cursor, schema, zone=None, year=None, region=None, month=None):
    from helper.sap_connection import sanitize_and_execute_hana, get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        get_rep_year_bounds,
        get_common_sales_where_clause,
        get_common_customer_filter,
    )
    from helper.period_filter_helper import get_rep_month_bounds
    boundary_date = get_rolling_sales_boundary(cursor, schema)

    # Year & optional Month filter support via REP_MONTH / FIN_YEAR (ZITR_DayAttribute_01_TR)
    year_condition = ""
    yr_int = int(str(year).strip()) if (year and str(year).strip().lower() != "all" and str(year).strip().isdigit()) else datetime.now().year
    m_int = int(str(month).strip()) if (month and str(month).strip().lower() != "all" and str(month).strip().isdigit()) else None

    if m_int and 1 <= m_int <= 12:
        rep_m = _resolve_fy_rep_month(yr_int, m_int)
        rep_s, rep_e = get_rep_month_bounds(cursor, schema, rep_m)
        if rep_s and rep_e:
            year_condition = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD') AND s.\"invoice_date\" <= TO_DATE('{rep_e}', 'YYYY-MM-DD')"
        elif rep_s:
            year_condition = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD')"
    elif year and str(year).strip().lower() != "all" and str(year).strip().isdigit():
        rep_s, rep_e = get_rep_year_bounds(cursor, schema, yr_int)
        if rep_s and rep_e:
            year_condition = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD') AND s.\"invoice_date\" <= TO_DATE('{rep_e}', 'YYYY-MM-DD')"
        elif rep_s:
            year_condition = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD')"
        else:
            year_condition = f"AND YEAR(s.\"invoice_date\") = {yr_int}"

    sales_filter = get_common_sales_where_clause("s", include_land1=True)
    cust_filter = get_common_customer_filter("cust")

    hana_sql = f"""
    SELECT
        cat."REP_CAT" AS "category",
        ROUND(SUM(COALESCE(cs."NDP_VALUE", 0)) / 10000000, 2) AS "total_sales_cr",
        SUM(COALESCE(cs."TYRE_QTY", 0)) AS "total_tyre_quantity"
    FROM (
        SELECT s."DEALER_CODE", s."SKU", SUM(COALESCE(s."NDP_VALUE", 0)) AS "NDP_VALUE", SUM(COALESCE(s."Tyre_Quantity", 0)) AS "TYRE_QTY"
        FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
        WHERE {sales_filter}
          AND s."invoice_date" < '{boundary_date}'
          {year_condition}
        GROUP BY s."DEALER_CODE", s."SKU"
        UNION ALL
        SELECT s."DEALER_CODE", s."SKU", SUM(COALESCE(s."NDP_VALUE", 0)) AS "NDP_VALUE", SUM(COALESCE(s."Tyre_Quantity", 0)) AS "TYRE_QTY"
        FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" s
        WHERE {sales_filter}
          AND s."invoice_date" >= '{boundary_date}'
          {year_condition}
        GROUP BY s."DEALER_CODE", s."SKU"
    ) cs
    INNER JOIN (
        SELECT TRIM("MATNR") AS "MATNR", MAX(TRIM("CAT_CODE")) AS "CAT_CODE"
        FROM "{schema}"."ZIVR_SKUMaster_01_TR"
        GROUP BY TRIM("MATNR")
    ) sku
        ON (TRIM(cs."SKU") = sku."MATNR")
    INNER JOIN "{schema}"."ZIVF_CategoryMaster_01_TR" cat
        ON (sku."CAT_CODE" = TRIM(cat."CAT_CODE"))
    INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cust
        ON (LTRIM(TRIM(cs."DEALER_CODE"), '0') = LTRIM(TRIM(cust."KUNNR"), '0'))
    LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm
        ON (TRIM(cust."BZIRK") = TRIM(tm."BZIRK"))
    LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm
        ON (TRIM(tm."REGIO") = TRIM(rm."region_code"))
    LEFT JOIN "{schema}"."ZIVF_ZoneMaster_01_TR" zm
        ON (zm."P_ZONE" = COALESCE(NULLIF(TRIM(rm."zone_code"), ''), NULLIF(TRIM(tm."P_ZONE"), '')))
    WHERE {cust_filter}
      AND cat."REP_CAT" IS NOT NULL
      AND TRIM(cat."REP_CAT") <> ''
      AND TRIM(cat."REP_CAT") <> '0'
      AND cat."CAT_CODE" NOT IN ('TR', 'NT', 'AL')
      AND (? IS NULL OR ? = '' OR ? = 'null' OR ? = 'All'
           OR zm."NAME" = ? OR zm."P_ZONE" = ?
           OR UPPER(TRIM(zm."NAME")) = UPPER(TRIM(?)) OR UPPER(TRIM(zm."P_ZONE")) = UPPER(TRIM(?)))
      AND (? IS NULL OR ? = '' OR ? = 'null' OR ? = 'All'
           OR rm."region_name" = ? OR rm."region_code" = ?
           OR UPPER(TRIM(rm."region_name")) = UPPER(TRIM(?)) OR UPPER(TRIM(rm."region_code")) = UPPER(TRIM(?))
           OR tm."REGIO" = ? OR UPPER(TRIM(tm."REGIO")) = UPPER(TRIM(?)))
    GROUP BY cat."REP_CAT"
    HAVING SUM(COALESCE(cs."NDP_VALUE", 0)) > 0
    ORDER BY "total_sales_cr" DESC
    """
    params = (
        zone, zone, zone, zone, zone, zone, zone, zone,
        region, region, region, region, region, region, region, region, region, region
    )
    sanitize_and_execute_hana(cursor, schema, hana_sql, params)
    cols = [d[0] for d in cursor.description]
    return [dict(zip(cols, r)) for r in cursor.fetchall()]


def calculate_category_sales_mysql(cursor, session_id, zone=None, region=None):
    """Direct self-contained MySQL query function."""
    try:
        from helper.sap_connection import _prepare_mysql_workspace
        _prepare_mysql_workspace(cursor, session_id)

        if region and str(region).strip().lower() not in ("all", "null", "none", ""):
            reg_val = str(region).strip()
            z_val = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else None
            sql = """
                SELECT
                    cm.category_name AS category,
                    ROUND(SUM(sd.Invoice_Value_INR) / 10000000, 2) AS total_sales_cr
                FROM sales_data sd
                JOIN material_master sku ON sd.material = sku.matnr
                JOIN category_master cm ON sku.category = cm.category_code
                JOIN customer_master cust ON sd.customer = cust.KUNNR
                LEFT JOIN territory_master tm ON cust.territory = tm.territory_code
                LEFT JOIN region_master rm ON tm.region_code = rm.region
                WHERE (%s IS NULL OR rm.zone = %s)
                  AND (rm.region = %s OR rm.region_name = %s OR UPPER(TRIM(rm.region_name)) = UPPER(TRIM(%s)))
                GROUP BY cm.category_name
                HAVING total_sales_cr > 0
                ORDER BY total_sales_cr DESC;
            """
            cursor.execute(sql, (z_val, z_val, reg_val, reg_val, reg_val))
            if hasattr(cursor, 'fetchall'):
                return cursor.fetchall()
            return []

        args = (zone,) if zone and str(zone).strip().lower() != "all" else (None,)
        cursor.callproc('sp_get_category_sales', args)
        rows = []
        if hasattr(cursor, 'stored_results'):
            for res in cursor.stored_results():
                rows = res.fetchall()
                break
        if not rows and hasattr(cursor, 'fetchall') and cursor.description:
            rows = cursor.fetchall()
        return rows
    except Exception as e:
        print(f"[Category Sales] MySQL calculation note: {e}", flush=True)
        return []
    finally:
        try:
            main_db = MYSQL_CONFIG.get("database", "dagent_v2")
            cursor.execute(f"USE `{main_db}`")
        except Exception:
            pass


def get_category_sales_controller(get_db_connection):
    session_id = request.args.get("session_id")
    zone = request.args.get("zone")
    region = request.args.get("region")
    year = request.args.get("year") or request.args.get("years")
    month = request.args.get("month") or request.args.get("months")
    force_refresh = request.args.get("force_refresh", "").lower() in ("true", "1")

    if request.is_json and request.get_json():
        body = request.get_json()
        session_id = session_id or body.get("session_id")
        zone = zone or body.get("zone")
        region = region or body.get("region")
        year = year or body.get("year") or body.get("years")
        month = month or body.get("month") or body.get("months")
        if not force_refresh:
            force_refresh = str(body.get("force_refresh", "")).lower() in ("true", "1")

    mysql_conn, hana_conn, tunnel, is_hana, schema, effective_session = \
        _get_connection_context(get_db_connection, session_id)

    if not mysql_conn:
        return jsonify({"status": "error", "message": "Database connection failed"}), 500

    try:
        # 1. Check MySQL table `dashboard_category_sales` first if not force_refresh
        from helper.sales_filter_helper import get_current_fy_label
        _req_yr_s = str(year or "").strip()
        _cur_fy_num = datetime.now().year if datetime.now().month >= 4 else datetime.now().year - 1
        def _fmt_fy_label(base_label: str) -> str:
            if _req_yr_s.isdigit() and int(_req_yr_s) < _cur_fy_num:
                _y = int(_req_yr_s)
                return f"FY {_y}-{str(_y + 1)[-2:]}"
            return base_label

        if not force_refresh:
            cached = get_cached_category_sales(mysql_conn, effective_session, zone=zone, region=region, year=year, month=month)
            if cached and cached.get("data"):
                return jsonify({
                    "status": "success",
                    "source": "dashboard_category_sales",
                    "fy_label": _fmt_fy_label(get_current_fy_label()),
                    "data": cached["data"],
                    "_cached": True,
                    "_last_synced_at": cached.get("_last_synced_at")
                }), 200

        # 2. Compute dynamically using self-contained query function
        fy_label = _fmt_fy_label(get_current_fy_label())
        if is_hana:
            cursor = hana_conn.cursor()
            fy_label = _fmt_fy_label(get_current_fy_label(cursor, schema))
            results = calculate_category_sales_hana(cursor, schema, zone=zone, year=year, region=region, month=month)
            if results:
                try:
                    _tgt_yr = str(year or "").strip() or str(datetime.now().year)
                    if _tgt_yr.lower() == "all" or not _tgt_yr.isdigit():
                        _tgt_yr = str(datetime.now().year)
                    _m_str = str(month or "").strip()
                    if _m_str.isdigit() and 1 <= int(_m_str) <= 12:
                        _rep_m = _resolve_fy_rep_month(int(_tgt_yr), int(_m_str))
                        _tgt_where = f'WHERE LEFT(CAST(t."YMONTH" AS NVARCHAR(20)), 6) = \'{_rep_m}\' '
                    else:
                        _tgt_where = f'WHERE LEFT(CAST(t."YMONTH" AS NVARCHAR(20)), 6) IN (SELECT DISTINCT "REP_MONTH" FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "FIN_YEAR" = \'{_tgt_yr}\') '
                    _tgt_sql = (
                        f'SELECT cat."REP_CAT", '
                        f'ROUND(SUM(COALESCE(t."PLAN_VALUE", 0)) / 10000000.0, 2) AS target_cr '
                        f'FROM "{schema}"."ZIVF_SD_Sales_Plan_Target_01_TR" t '
                        f'INNER JOIN (SELECT TRIM("MATNR") AS "MATNR", MAX(TRIM("CAT_CODE")) AS "CAT_CODE" FROM "{schema}"."ZIVR_SKUMaster_01_TR" GROUP BY TRIM("MATNR")) sku ON TRIM(t."MATNR") = sku."MATNR" '
                        f'INNER JOIN "{schema}"."ZIVF_CategoryMaster_01_TR" cat ON sku."CAT_CODE" = TRIM(cat."CAT_CODE") '
                        f'{_tgt_where}'
                        f'GROUP BY cat."REP_CAT"'
                    )
                    cursor.execute(_tgt_sql)
                    _tgt_map = {str(r[0]).strip().upper(): float(r[1] or 0) for r in cursor.fetchall() if r[0]}
                    for _item in results:
                        _cat_k = str(_item.get("category") or "").strip().upper()
                        _t_cr = _tgt_map.get(_cat_k, 0.0)
                        _a_cr = float(_item.get("total_sales_cr") or 0)
                        _item["val_ach_pct"] = round((_a_cr / _t_cr) * 100, 2) if _t_cr > 0 else 0.0
                except Exception as _ach_err:
                    print(f"[Category Sales] Ach % calc skipped: {_ach_err}", flush=True)
            cursor.close()
        else:
            cursor = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
            results = calculate_category_sales_mysql(cursor, effective_session, zone=zone, region=region)
            cursor.close()

        # 3. Save into `dashboard_category_sales` table
        if results:
            save_category_sales_to_table(mysql_conn, effective_session, zone, results, region=region, year=year, month=month)

        return jsonify({
            "status": "success",
            "source": "dashboard_category_sales",
            "fy_label": fy_label,
            "data": results or []
        }), 200

    except Exception as e:
        print(f"[Category Sales] Controller error: {e}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        _close_connections(mysql_conn, hana_conn, tunnel)


def bulk_sync_category_sales(mysql_conn, session_id: str, user_id=None):
    """
    Syncs Category Sales for the last 3 Financial Years (Pan-India: zone='ALL', region='ALL').
    Runs 1 HANA sales query + 1 HANA target query per FY (grouped by REP_MONTH and REP_CAT)
    and populates both every individual month ('1'..'12') and FY YTD ('ALL') in `dashboard_category_sales`.
    """
    if not mysql_conn or not session_id:
        return False

    from collections import defaultdict
    from helper.sap_connection import get_sap_connection_for_session, sanitize_and_execute_hana, get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        get_rep_year_bounds,
        get_common_sales_where_clause,
        get_common_customer_filter,
    )

    ensure_category_sales_table(mysql_conn)
    hana_conn = None
    tunnel = None
    try:
        hana_conn, tunnel, schema = get_sap_connection_for_session(mysql_conn, session_id, user_id=user_id)
        if not hana_conn:
            return False
        schema = schema or "SAP_S4"
        cursor = hana_conn.cursor()
        boundary_date = get_rolling_sales_boundary(cursor, schema)
        sales_filter = get_common_sales_where_clause("s", include_land1=True)
        cust_filter = get_common_customer_filter("cust")

        now = datetime.now()
        curr_fy = now.year if now.month >= 4 else now.year - 1
        fy_list = [curr_fy, curr_fy - 1, curr_fy - 2]

        ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime('%Y-%m-%d %H:%M:%S')
        _use_main_db(mysql_conn)
        m_cur = mysql_conn.cursor()

        # Check existing cached (year_val, month_val) slices in MySQL for incremental skip
        cached_years = set()
        cached_curr_months = set()
        try:
            m_cur.execute(
                "SELECT DISTINCT year_val, month_val FROM `dashboard_category_sales` "
                "WHERE session_id = %s AND zone_code = 'ALL' AND region_code = 'ALL'",
                (str(session_id).strip(),)
            )
            for cy, cm in m_cur.fetchall():
                if cy:
                    cached_years.add(str(cy).strip())
                    if str(cy).strip() == str(curr_fy) and cm and str(cm).strip() != "ALL":
                        cached_curr_months.add(str(cm).strip())
        except Exception:
            cached_years, cached_curr_months = set(), set()

        insert_sql = """
            INSERT INTO `dashboard_category_sales`
                (`session_id`, `zone_code`, `region_code`, `year_val`, `month_val`, `category_name`, `total_sales_cr`, `total_tyre_quantity`, `val_ach_pct`, `last_synced_at`, `created_at`)
            VALUES (%s, 'ALL', 'ALL', %s, %s, %s, %s, %s, %s, %s, %s)
        """

        for yr_int in fy_list:
            yr_str = str(yr_int)
            if yr_int < curr_fy and yr_str in cached_years:
                print(f"[Bulk Sync Category Sales] FY {yr_str}: already cached in MySQL -> skipping HANA scan.", flush=True)
                continue

            inc_rms = []
            if yr_int == curr_fy and len(cached_curr_months) >= 1:
                try:
                    cursor.execute(f'SELECT MAX("REP_MONTH") FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "Date_" = CURRENT_DATE')
                    rm_row = cursor.fetchone()
                    if rm_row and rm_row[0]:
                        curr_rm = str(rm_row[0]).strip()
                        inc_rms = [curr_rm]
                        if now.day <= 3:
                            cursor.execute(f'SELECT MAX("REP_MONTH") FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "REP_MONTH" < ?', (curr_rm,))
                            prm_row = cursor.fetchone()
                            if prm_row and prm_row[0]:
                                inc_rms.insert(0, str(prm_row[0]).strip())
                except Exception:
                    inc_rms = []

            if inc_rms:
                rm_in = ", ".join(f"'{r}'" for r in inc_rms)
                cursor.execute(
                    f'SELECT MIN("Date_"), MAX("Date_") FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "REP_MONTH" IN ({rm_in})'
                )
                b_row = cursor.fetchone()
                rep_s = str(b_row[0])[:10] if b_row and b_row[0] else None
                rep_e = str(b_row[1])[:10] if b_row and b_row[1] else None
                print(f"[Bulk Sync Category Sales] FY {yr_str}: incremental mode for REP_MONTH {inc_rms} ({rep_s}..{rep_e})", flush=True)
            else:
                rep_s, rep_e = get_rep_year_bounds(cursor, schema, yr_int)

            if rep_s and rep_e:
                yr_cond = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD') AND s.\"invoice_date\" <= TO_DATE('{rep_e}', 'YYYY-MM-DD')"
            elif rep_s:
                yr_cond = f"AND s.\"invoice_date\" >= TO_DATE('{rep_s}', 'YYYY-MM-DD')"
            else:
                yr_cond = f"AND YEAR(s.\"invoice_date\") = {yr_int}"

            # 1) Single HANA sales query per FY grouped by (REP_MONTH, REP_CAT)
            hana_sql = f"""
            SELECT
                cs."REP_MONTH",
                cat."REP_CAT" AS "category",
                SUM(COALESCE(cs."NDP_VALUE", 0)) AS "raw_ndp",
                SUM(COALESCE(cs."TYRE_QTY", 0)) AS "total_tyre_quantity"
            FROM (
                SELECT s."DEALER_CODE", s."SKU", cal."REP_MONTH",
                       SUM(COALESCE(s."NDP_VALUE", 0)) AS "NDP_VALUE",
                       SUM(COALESCE(s."Tyre_Quantity", 0)) AS "TYRE_QTY"
                FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
                INNER JOIN "{schema}"."ZITR_DayAttribute_01_TR" cal ON s."invoice_date" = cal."Date_"
                WHERE {sales_filter}
                  AND s."invoice_date" < '{boundary_date}'
                  {yr_cond}
                GROUP BY s."DEALER_CODE", s."SKU", cal."REP_MONTH"
                UNION ALL
                SELECT s."DEALER_CODE", s."SKU", cal."REP_MONTH",
                       SUM(COALESCE(s."NDP_VALUE", 0)) AS "NDP_VALUE",
                       SUM(COALESCE(s."Tyre_Quantity", 0)) AS "TYRE_QTY"
                FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" s
                INNER JOIN "{schema}"."ZITR_DayAttribute_01_TR" cal ON s."invoice_date" = cal."Date_"
                WHERE {sales_filter}
                  AND s."invoice_date" >= '{boundary_date}'
                  {yr_cond}
                GROUP BY s."DEALER_CODE", s."SKU", cal."REP_MONTH"
            ) cs
            INNER JOIN (
                SELECT TRIM("MATNR") AS "MATNR", MAX(TRIM("CAT_CODE")) AS "CAT_CODE"
                FROM "{schema}"."ZIVR_SKUMaster_01_TR"
                GROUP BY TRIM("MATNR")
            ) sku ON (TRIM(cs."SKU") = sku."MATNR")
            INNER JOIN "{schema}"."ZIVF_CategoryMaster_01_TR" cat
                ON (sku."CAT_CODE" = TRIM(cat."CAT_CODE"))
            INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cust
                ON (LTRIM(TRIM(cs."DEALER_CODE"), '0') = LTRIM(TRIM(cust."KUNNR"), '0'))
            WHERE {cust_filter}
              AND cat."REP_CAT" IS NOT NULL
              AND TRIM(cat."REP_CAT") <> ''
              AND TRIM(cat."REP_CAT") <> '0'
              AND cat."CAT_CODE" NOT IN ('TR', 'NT', 'AL')
            GROUP BY cs."REP_MONTH", cat."REP_CAT"
            HAVING SUM(COALESCE(cs."NDP_VALUE", 0)) > 0
            """
            sanitize_and_execute_hana(cursor, schema, hana_sql)
            sales_rows = cursor.fetchall()

            # 2) Single HANA target query per FY grouped by (YMONTH6, REP_CAT)
            tgt_map = defaultdict(float)
            tgt_ytd_map = defaultdict(float)
            try:
                tgt_sql = (
                    f'SELECT LEFT(CAST(t."YMONTH" AS NVARCHAR(20)), 6) AS rep_m, cat."REP_CAT", '
                    f'SUM(COALESCE(t."PLAN_VALUE", 0)) AS raw_plan '
                    f'FROM "{schema}"."ZIVF_SD_Sales_Plan_Target_01_TR" t '
                    f'INNER JOIN (SELECT TRIM("MATNR") AS "MATNR", MAX(TRIM("CAT_CODE")) AS "CAT_CODE" FROM "{schema}"."ZIVR_SKUMaster_01_TR" GROUP BY TRIM("MATNR")) sku ON TRIM(t."MATNR") = sku."MATNR" '
                    f'INNER JOIN "{schema}"."ZIVF_CategoryMaster_01_TR" cat ON sku."CAT_CODE" = TRIM(cat."CAT_CODE") '
                    f'WHERE LEFT(CAST(t."YMONTH" AS NVARCHAR(20)), 6) IN (SELECT DISTINCT "REP_MONTH" FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "FIN_YEAR" = \'{yr_str}\') '
                    f'GROUP BY LEFT(CAST(t."YMONTH" AS NVARCHAR(20)), 6), cat."REP_CAT"'
                )
                cursor.execute(tgt_sql)
                for r in cursor.fetchall():
                    if r[0] and r[1]:
                        rm_s = str(r[0]).strip()
                        cat_u = str(r[1]).strip().upper()
                        raw_p = float(r[2] or 0.0)
                        tgt_map[(rm_s, cat_u)] += raw_p
                        tgt_ytd_map[cat_u] += raw_p
            except Exception as _te:
                print(f"[Bulk Sync Category Sales] Target skip FY {yr_str}: {_te}", flush=True)

            # 3) Aggregate per month ('1'..'12') and YTD ('ALL') in Python
            monthly_agg = defaultdict(lambda: [0.0, 0.0])  # (m_str, cat_name) -> [raw_ndp, qty]
            ytd_agg = defaultdict(lambda: [0.0, 0.0])      # cat_name -> [raw_ndp, qty]
            rep_m_for_month = {}                           # m_str -> rep_month ('YYYYMM')

            for r in sales_rows:
                rm_s = str(r[0] or "").strip()
                cat_name = str(r[1] or "").strip()[:100]
                if len(rm_s) < 6 or not rm_s[4:6].isdigit() or not cat_name or cat_name in ('0', '', 'Z'):
                    continue
                m_str = str(int(rm_s[4:6]))
                rep_m_for_month[m_str] = rm_s
                raw_ndp = float(r[2] or 0.0)
                qty_val = float(r[3] or 0.0)
                monthly_agg[(m_str, cat_name)][0] += raw_ndp
                monthly_agg[(m_str, cat_name)][1] += qty_val
                ytd_agg[cat_name][0] += raw_ndp
                ytd_agg[cat_name][1] += qty_val

            batch = []
            for (m_str, cat_name), (raw_ndp, qty_val) in monthly_agg.items():
                cr = round(raw_ndp / 10000000.0, 2)
                if cr <= 0 and qty_val <= 0:
                    continue
                rm_s = rep_m_for_month.get(m_str, "")
                t_raw = tgt_map.get((rm_s, cat_name.upper()), 0.0)
                ach = round((raw_ndp / t_raw) * 100.0, 2) if t_raw > 0 else 0.0
                batch.append((str(session_id).strip(), yr_str, m_str, cat_name, cr, qty_val, ach, ist_now, ist_now))

            for cat_name, (raw_ndp, qty_val) in ytd_agg.items():
                cr = round(raw_ndp / 10000000.0, 2)
                if cr <= 0 and qty_val <= 0:
                    continue
                t_raw = tgt_ytd_map.get(cat_name.upper(), 0.0)
                ach = round((raw_ndp / t_raw) * 100.0, 2) if t_raw > 0 else 0.0
                batch.append((str(session_id).strip(), yr_str, "ALL", cat_name, cr, qty_val, ach, ist_now, ist_now))

            if inc_rms and batch:
                active_m_strs = [str(int(r[4:6])) for r in inc_rms if len(r) >= 6 and r[4:6].isdigit()]
                month_batch = [b for b in batch if b[2] != "ALL"]
                if active_m_strs:
                    m_ph = ", ".join(["%s"] * len(active_m_strs))
                    m_cur.execute(
                        f"DELETE FROM `dashboard_category_sales` WHERE session_id = %s AND zone_code = 'ALL' AND region_code = 'ALL' AND year_val = %s AND month_val IN ({m_ph}, 'ALL')",
                        tuple([str(session_id).strip(), yr_str] + active_m_strs)
                    )
                    if month_batch:
                        m_cur.executemany(insert_sql, month_batch)
                    m_cur.execute(
                        "SELECT category_name, SUM(total_sales_cr), SUM(total_tyre_quantity) "
                        "FROM `dashboard_category_sales` "
                        "WHERE session_id = %s AND zone_code = 'ALL' AND region_code = 'ALL' AND year_val = %s AND month_val <> 'ALL' "
                        "GROUP BY category_name",
                        (str(session_id).strip(), yr_str)
                    )
                    all_batch = []
                    for cname_r, sum_cr_r, sum_qty_r in m_cur.fetchall():
                        cr_f = round(float(sum_cr_r or 0.0), 2)
                        qty_f = float(sum_qty_r or 0.0)
                        if cr_f <= 0:
                            continue
                        t_raw = tgt_ytd_map.get(str(cname_r).strip().upper(), 0.0)
                        ach_f = round(((cr_f * 10000000.0) / t_raw) * 100.0, 2) if t_raw > 0 else 0.0
                        all_batch.append((str(session_id).strip(), yr_str, "ALL", str(cname_r).strip(), cr_f, qty_f, ach_f, ist_now, ist_now))
                    if all_batch:
                        m_cur.executemany(insert_sql, all_batch)
                    mysql_conn.commit()
                    print(f"[Bulk Sync Category Sales] FY {yr_str} (incremental): saved {len(month_batch)} monthly + {len(all_batch)} ALL rows", flush=True)
            elif batch:
                m_cur.execute(
                    "DELETE FROM `dashboard_category_sales` WHERE session_id = %s AND zone_code = 'ALL' AND region_code = 'ALL' AND year_val = %s",
                    (str(session_id).strip(), yr_str)
                )
                m_cur.executemany(insert_sql, batch)
                mysql_conn.commit()
                print(f"[Bulk Sync Category Sales] FY {yr_str}: saved {len(batch)} rows (ALL + monthly)", flush=True)

        m_cur.close()
        cursor.close()
        return True
    except Exception as e:
        print(f"[Bulk Sync Category Sales] Error: {e}", flush=True)
        return False
    finally:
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


