"""
account_category_sales_dashboard_controller.py
─────────────────────────────────────────────────────────────────────────────
Dedicated controller for Actual Sales by Account Category (Cr).
Reads from and synchronizes MySQL table `dashboard_account_category_sales`.

Customer categories are dynamically bound to CH_TYPE from:
SELECT DISTINCT "CH_TYPE" AS CUSTOMER_TYPE
FROM "SAP_S4"."ZIVF_CustomerMaster_01_MD"
WHERE "CH_TYPE" IS NOT NULL
  AND "KLABC" <> 'X'
ORDER BY "CH_TYPE";
(Values: DB, DL, ED, FL, GT, IN, OD, OT)
Self-contained query functions without external service fallback.
─────────────────────────────────────────────────────────────────────────────
"""

import time
from datetime import datetime, timezone, timedelta
from flask import request, jsonify
from database.config import MYSQL_CONFIG

ACCOUNT_CATEGORY_SALES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `dashboard_account_category_sales` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
    `session_id` VARCHAR(100) NOT NULL,
    `zone_code` VARCHAR(20) NOT NULL DEFAULT 'ALL',
    `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL',
    `category_title` VARCHAR(100) NOT NULL,
    `sales_value_cr` DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    `last_synced_at` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    `created_at` DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX `idx_session_zone` (`session_id`, `zone_code`),
    INDEX `idx_session_zone_reg` (`session_id`, `zone_code`, `region_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

_table_initialized = False


def _use_main_db(conn):
    try:
        main_db = MYSQL_CONFIG.get("database", "dagent_v2")
        cur = conn.cursor()
        cur.execute(f"USE `{main_db}`")
        cur.close()
    except Exception:
        pass


def ensure_account_category_sales_table(conn):
    global _table_initialized
    if _table_initialized or not conn:
        return
    try:
        _use_main_db(conn)
        cur = conn.cursor()
        cur.execute(ACCOUNT_CATEGORY_SALES_TABLE_SQL)
        # Check if region_code column exists, if not add it
        try:
            cur.execute("SELECT region_code FROM `dashboard_account_category_sales` LIMIT 1")
            cur.fetchall()
        except Exception:
            try:
                cur.execute("ALTER TABLE `dashboard_account_category_sales` ADD COLUMN `region_code` VARCHAR(50) NOT NULL DEFAULT 'ALL' AFTER `zone_code`")
                cur.execute("ALTER TABLE `dashboard_account_category_sales` ADD INDEX `idx_session_zone_reg` (`session_id`, `zone_code`, `region_code`)")
            except Exception:
                pass
        # Purge any empty or placeholder records
        cur.execute("""
            DELETE FROM `dashboard_account_category_sales`
            WHERE category_title = '' OR category_title IS NULL
               OR LOWER(TRIM(category_title)) IN ('account category', 'unknown', '0', 'null', 'none')
        """)
        conn.commit()
        cur.close()
        _table_initialized = True
    except Exception as e:
        print(f"[Account Category Sales] Table init note: {e}", flush=True)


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
        print(f"[Account Category Sales] HANA connection note: {e}", flush=True)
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


def get_cached_account_category_sales(mysql_conn, session_id, zone=None, region=None):
    _use_main_db(mysql_conn)
    ensure_account_category_sales_table(mysql_conn)
    z_code = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else "ALL"
    r_code = str(region).strip() if region and str(region).strip().lower() not in ("all", "null", "none", "") else "ALL"
    try:
        cur = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
        cur.execute("""
            SELECT category_title, sales_value_cr, last_synced_at
            FROM `dashboard_account_category_sales`
            WHERE session_id = %s AND zone_code = %s AND region_code = %s
              AND category_title IS NOT NULL
              AND TRIM(category_title) <> ''
              AND sales_value_cr > 0
              AND LOWER(TRIM(category_title)) NOT IN ('account category', 'unknown', '0', 'null', 'none')
            ORDER BY sales_value_cr DESC
        """, (str(session_id).strip(), z_code, r_code))
        rows = cur.fetchall()
        cur.close()
        if not rows:
            return None

        last_sync = rows[0].get("last_synced_at") if isinstance(rows[0], dict) else None
        res_list = []
        for r in rows:
            if isinstance(r, dict):
                ct, cr = r.get("category_title"), float(r.get("sales_value_cr") or 0)
            else:
                ct, cr = r[0], float(r[1] or 0)
            res_list.append({
                "title": ct,
                "valCr": cr,
                "value": f"₹{cr} Cr"
            })
        return {"data": res_list, "_last_synced_at": str(last_sync) if last_sync else None}
    except Exception as e:
        print(f"[Account Category Sales] Cache read error: {e}", flush=True)
        return None


def save_account_category_sales_to_table(mysql_conn, session_id, zone, data_list, region=None):
    if not mysql_conn or not session_id or not data_list:
        return False
    try:
        _use_main_db(mysql_conn)
        ensure_account_category_sales_table(mysql_conn)
        ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime('%Y-%m-%d %H:%M:%S')
        z_code = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else "ALL"
        r_code = str(region).strip() if region and str(region).strip().lower() not in ("all", "null", "none", "") else "ALL"
        cur = mysql_conn.cursor()
        cur.execute(
            "DELETE FROM `dashboard_account_category_sales` WHERE session_id = %s AND zone_code = %s AND region_code = %s",
            (str(session_id).strip(), z_code, r_code)
        )
        sql = """
            INSERT INTO `dashboard_account_category_sales`
                (`session_id`, `zone_code`, `region_code`, `category_title`, `sales_value_cr`, `last_synced_at`, `created_at`)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        batch = []
        for item in data_list:
            if isinstance(item, dict):
                ct = str(item.get("title") or item.get("TITLE") or item.get("label") or "").strip()[:100]
                if not ct or ct.lower() in ("account category", "unknown", "0", "null", "none"):
                    continue
                cr = float(item.get("valCr") or item.get("sales_value_cr") or 0.0)
                if not cr and item.get("value"):
                    val_str = str(item.get("value")).replace("₹", "").replace("Cr", "").strip()
                    try:
                        cr = float(val_str)
                    except Exception:
                        pass
                if cr <= 0:
                    continue
                batch.append((str(session_id).strip(), z_code, r_code, ct, cr, ist_now, ist_now))
        if batch:
            cur.executemany(sql, batch)
            mysql_conn.commit()
        cur.close()
        return True
    except Exception as e:
        print(f"[Account Category Sales] Save error: {e}", flush=True)
        return False


def calculate_account_category_sales_hana(cursor, schema, zone=None, region=None):
    import json, os, tempfile
    from datetime import datetime as _dt
    from helper.sap_connection import sanitize_and_execute_hana, detect_sales_dates, get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        get_rep_year_bounds,
        get_common_sales_where_clause,
        get_common_customer_filter,
        list_rep_months,
    )
    det_year, _, max_dt = detect_sales_dates(cursor, schema)
    curr_year = det_year or datetime.now().year
    rep_s, rep_e = get_rep_year_bounds(cursor, schema, curr_year)
    start_year_date = rep_s or f"{curr_year}-01-01"
    today_or_max = max_dt.strftime("%Y-%m-%d") if hasattr(max_dt, "strftime") else (str(max_dt)[:10] if max_dt else _dt.now().strftime("%Y-%m-%d"))
    end_year_date = min(rep_e, today_or_max) if rep_e else today_or_max
    boundary_date = get_rolling_sales_boundary(cursor, schema)

    hist_filter = get_common_sales_where_clause("s", include_land1=True)
    curr_filter = get_common_sales_where_clause("cs_raw", include_land1=True)
    cust_filter = get_common_customer_filter("cm")

    rep_months = list_rep_months(cursor, schema, start_year_date, end_year_date)
    if not rep_months:
        rep_months = [(start_year_date[:7].replace("-", ""), start_year_date, end_year_date, curr_year)]

    cache_dir = os.path.join(tempfile.gettempdir(), "dagent_fy_cache")
    curr_rm_code = str(rep_months[-1][0]).strip()
    prev_rm_code = str(rep_months[-2][0]).strip() if (len(rep_months) >= 2 and _dt.now().day <= 3) else ""
    safe_z = str(zone or "ALL").strip().replace(" ", "_")
    safe_r = str(region or "ALL").strip().replace(" ", "_")

    cat_totals = {}
    params = (
        zone, zone, zone, zone, zone, zone, zone, zone,
        region, region, region, region, region, region, region, region, region, region
    )

    for rm_code, rm_s, rm_e, _ in rep_months:
        rm_str = str(rm_code).strip()
        is_closed_rm = rm_str and rm_str != curr_rm_code and rm_str != prev_rm_code
        cache_file = os.path.join(cache_dir, f"acct_cat_v1_{schema}_{safe_z}_{safe_r}_{rm_str}.json")
        rm_rows = None
        if is_closed_rm and os.path.exists(cache_file):
            try:
                with open(cache_file, "r", encoding="utf-8") as cf:
                    rm_rows = json.load(cf)
            except Exception:
                rm_rows = None
        if rm_rows is None:
            rm_sql = f"""
            SELECT
                UPPER(TRIM(cm.CH_TYPE)) AS "title",
                SUM(COALESCE(cs.NDP_VALUE, 0)) AS "raw_ndp"
            FROM (
                SELECT s."DEALER_CODE", SUM(COALESCE(s."NDP_VALUE", 0)) AS "NDP_VALUE"
                FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR" s
                WHERE {hist_filter}
                  AND s."invoice_date" >= TO_DATE('{rm_s}', 'YYYY-MM-DD')
                  AND s."invoice_date" <= TO_DATE('{rm_e}', 'YYYY-MM-DD')
                  AND s."invoice_date" < '{boundary_date}'
                GROUP BY s."DEALER_CODE"
                UNION ALL
                SELECT cs_raw."DEALER_CODE", SUM(COALESCE(cs_raw."NDP_VALUE", 0)) AS "NDP_VALUE"
                FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" cs_raw
                WHERE {curr_filter}
                  AND cs_raw."invoice_date" >= TO_DATE('{rm_s}', 'YYYY-MM-DD')
                  AND cs_raw."invoice_date" <= TO_DATE('{rm_e}', 'YYYY-MM-DD')
                  AND cs_raw."invoice_date" >= '{boundary_date}'
                GROUP BY cs_raw."DEALER_CODE"
            ) cs
            INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cm ON (
                LTRIM(TRIM(TO_VARCHAR(cs.DEALER_CODE)), '0') = LTRIM(TRIM(TO_VARCHAR(cm.KUNNR)), '0')
            )
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON (TRIM(cm.BZIRK) = TRIM(tm.BZIRK))
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON (TRIM(tm.REGIO) = TRIM(rm.region_code))
            LEFT JOIN "{schema}"."ZIVF_ZoneMaster_01_TR" zm ON (zm.P_ZONE = COALESCE(NULLIF(TRIM(rm.zone_code), ''), NULLIF(TRIM(tm.P_ZONE), '')))
            WHERE cm.CH_TYPE IS NOT NULL
              AND TRIM(cm.CH_TYPE) <> ''
              AND {cust_filter}
              AND (? IS NULL OR ? = '' OR ? = 'null' OR ? = 'All'
                   OR zm.NAME = ? OR zm.P_ZONE = ?
                   OR UPPER(TRIM(zm.NAME)) = UPPER(TRIM(?)) OR UPPER(TRIM(zm.P_ZONE)) = UPPER(TRIM(?)))
              AND (? IS NULL OR ? = '' OR ? = 'null' OR ? = 'All'
                   OR rm."region_name" = ? OR rm."region_code" = ?
                   OR UPPER(TRIM(rm."region_name")) = UPPER(TRIM(?)) OR UPPER(TRIM(rm."region_code")) = UPPER(TRIM(?))
                   OR tm."REGIO" = ? OR UPPER(TRIM(tm."REGIO")) = UPPER(TRIM(?)))
            GROUP BY UPPER(TRIM(cm.CH_TYPE))
            """
            sanitize_and_execute_hana(cursor, schema, rm_sql, params)
            rm_rows = [[str(r[0]), float(r[1] or 0.0)] for r in cursor.fetchall() if r and r[0]]
            if is_closed_rm and rm_rows:
                try:
                    os.makedirs(cache_dir, exist_ok=True)
                    with open(cache_file, "w", encoding="utf-8") as cf:
                        json.dump(rm_rows, cf)
                except Exception:
                    pass
        for t_name, r_ndp in rm_rows:
            cat_totals[t_name] = cat_totals.get(t_name, 0.0) + float(r_ndp or 0.0)

    out = []
    for t_name, raw_sum in cat_totals.items():
        if raw_sum <= 0:
            continue
        val_cr = round(raw_sum / 10000000.0, 2)
        if val_cr > 0:
            out.append({"title": t_name, "valCr": val_cr, "value": f"₹{val_cr} Cr"})
    out.sort(key=lambda x: (-x["valCr"], x["title"]))
    return out


def calculate_account_category_sales_mysql(cursor, session_id, zone=None, region=None):
    """Direct self-contained MySQL query function."""
    try:
        from helper.sap_connection import _prepare_mysql_workspace
        _prepare_mysql_workspace(cursor, session_id)

        if region and str(region).strip().lower() not in ("all", "null", "none", ""):
            reg_val = str(region).strip()
            z_val = str(zone).strip() if zone and str(zone).strip().lower() not in ("all", "null", "none", "") else None
            sql = """
                SELECT
                    CASE
                        WHEN cm.BRAND_SHOP = 'Y' THEN 'Brand Shops'
                        ELSE COALESCE(ag.account_group_name, 'Other')
                    END AS title,
                    ROUND(SUM(sd.Invoice_Value_INR) / 10000000, 2) AS valCr,
                    CONCAT('₹', ROUND(SUM(sd.Invoice_Value_INR) / 10000000, 2), ' Cr') AS value
                FROM sales_data sd
                JOIN customer_master cm ON sd.customer = cm.KUNNR
                LEFT JOIN account_group_master ag ON cm.acc_grp = ag.KTOKD
                LEFT JOIN territory_master tm ON cm.territory = tm.territory_code
                LEFT JOIN region_master rm ON tm.region_code = rm.region
                WHERE (%s IS NULL OR rm.zone = %s)
                  AND (rm.region = %s OR rm.region_name = %s OR UPPER(TRIM(rm.region_name)) = UPPER(TRIM(%s)))
                GROUP BY title
                ORDER BY valCr DESC;
            """
            cursor.execute(sql, (z_val, z_val, reg_val, reg_val, reg_val))
            if hasattr(cursor, 'fetchall'):
                return cursor.fetchall()
            return []

        args = (zone,) if zone and str(zone).strip().lower() != "all" else (None,)
        cursor.callproc('sp_get_sales_by_account_category', args)
        rows = []
        if hasattr(cursor, 'stored_results'):
            for res in cursor.stored_results():
                rows = res.fetchall()
                break
        if not rows and hasattr(cursor, 'fetchall') and cursor.description:
            rows = cursor.fetchall()
        return rows
    except Exception as e:
        print(f"[Account Category Sales] MySQL calculation note: {e}", flush=True)
        return []
    finally:
        try:
            main_db = MYSQL_CONFIG.get("database", "dagent_v2")
            cursor.execute(f"USE `{main_db}`")
        except Exception:
            pass


def get_account_category_sales_controller(get_db_connection):
    session_id = request.args.get("session_id")
    zone = request.args.get("zone")
    region = request.args.get("region")
    force_refresh = request.args.get("force_refresh", "").lower() in ("true", "1")

    if request.is_json and request.get_json():
        body = request.get_json()
        session_id = session_id or body.get("session_id")
        zone = zone or body.get("zone")
        region = region or body.get("region")
        if not force_refresh:
            force_refresh = str(body.get("force_refresh", "")).lower() in ("true", "1")

    mysql_conn, hana_conn, tunnel, is_hana, schema, effective_session = \
        _get_connection_context(get_db_connection, session_id)

    if not mysql_conn:
        return jsonify({"status": "error", "message": "Database connection failed"}), 500

    try:
        # 1. Check MySQL table `dashboard_account_category_sales` first if not force_refresh
        if not force_refresh:
            cached = get_cached_account_category_sales(mysql_conn, effective_session, zone=zone, region=region)
            if cached and cached.get("data"):
                from helper.sales_filter_helper import get_current_fy_label
                return jsonify({
                    "status": "success",
                    "source": "dashboard_account_category_sales",
                    "fy_label": get_current_fy_label(),
                    "data": cached["data"],
                    "_cached": True,
                    "_last_synced_at": cached.get("_last_synced_at")
                }), 200

        # 2. Compute dynamically using self-contained controller query function
        from helper.sales_filter_helper import get_current_fy_label
        fy_label = get_current_fy_label()
        if is_hana:
            cursor = hana_conn.cursor()
            fy_label = get_current_fy_label(cursor, schema)
            results = calculate_account_category_sales_hana(cursor, schema, zone=zone, region=region)
            cursor.close()
        else:
            cursor = mysql_conn.cursor(dictionary=True) if hasattr(mysql_conn, "cursor") else mysql_conn.cursor()
            results = calculate_account_category_sales_mysql(cursor, effective_session, zone=zone, region=region)
            cursor.close()

        # 3. Save into `dashboard_account_category_sales` table
        if results:
            save_account_category_sales_to_table(mysql_conn, effective_session, zone, results, region=region)

        return jsonify({
            "status": "success",
            "source": "dashboard_account_category_sales",
            "fy_label": fy_label,
            "data": results or []
        }), 200

    except Exception as e:
        print(f"[Account Category Sales] Controller error: {e}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        _close_connections(mysql_conn, hana_conn, tunnel)
