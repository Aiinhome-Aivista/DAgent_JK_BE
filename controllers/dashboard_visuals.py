import json
import re
import calendar
from datetime import datetime, timedelta
from flask import request, jsonify
from model.llm_client import call_llm_chat
from database import config
from database.hana_metadata_service import HANA_DB_TYPES, TARGET_SCHEMA, get_hana_connection_from_credential
from helper.sap_connection import get_rolling_sales_boundary


# ─────────────────────────────────────────────────────────────────────────────
# DB / Cursor Helpers for Cross-DB Compatibility (MySQL & SAP HANA)
# ─────────────────────────────────────────────────────────────────────────────

def _get_dict_cursor(conn):
    try:
        return conn.cursor(dictionary=True)
    except TypeError:
        try:
            import pymysql.cursors
            return conn.cursor(pymysql.cursors.DictCursor)
        except Exception:
            return conn.cursor()


def get_sap_connection_for_session(mysql_conn, session_id, user_id=None):
    """
    Checks if session_id (or user_id) has SAP HANA credentials in database_credential
    or sap_hana_view_metadata.
    If yes, establishes a live SAP HANA connection and returns (hana_conn, tunnel, effective_schema).
    If not an SAP session or connection fails, returns (None, None, None).
    """
    if not session_id and not user_id:
        return None, None, None

    try:
        try:
            cur = mysql_conn.cursor(dictionary=True)
        except TypeError:
            cur = mysql_conn.cursor()

        row = None

        # 1. Look up database_credential by session_id with SAP type
        if session_id:
            cur.execute("""
                SELECT credential, db_type, connection_id
                FROM database_credential
                WHERE session_id = %s
                  AND LOWER(TRIM(db_type)) IN ('hana', 'sap_hana', 'saphana', 'sap', 'sap_datasphere')
                ORDER BY created_at DESC LIMIT 1
            """, (session_id,))
            row = cur.fetchone()

        # 2. Look up via sap_hana_view_metadata
        if not row and session_id:
            cur.execute("""
                SELECT connection_id, schema_name
                FROM sap_hana_view_metadata
                WHERE session_id = %s
                LIMIT 1
            """, (session_id,))
            meta_row = cur.fetchone()
            if meta_row and meta_row.get("connection_id"):
                cid = meta_row["connection_id"]
                cur.execute("""
                    SELECT credential, db_type, connection_id
                    FROM database_credential
                    WHERE connection_id = %s
                    LIMIT 1
                """, (cid,))
                row = cur.fetchone()

        # 3. Look up by user_id if still not found
        if not row and user_id:
            cur.execute("""
                SELECT credential, db_type, connection_id
                FROM database_credential
                WHERE user_id = %s
                  AND LOWER(TRIM(db_type)) IN ('hana', 'sap_hana', 'saphana', 'sap', 'sap_datasphere')
                ORDER BY created_at DESC LIMIT 1
            """, (user_id,))
            row = cur.fetchone()

        if not row:
            return None, None, None

        cred_raw = row.get("credential")
        if isinstance(cred_raw, str):
            external_db = json.loads(cred_raw)
        else:
            external_db = cred_raw or {}

        if not external_db:
            return None, None, None

        hana_conn, tunnel, effective_schema = get_hana_connection_from_credential(external_db)
        # Determine actual schema: SAP S/4HANA views live in 'SAP_S4'.
        # If user/credential has 'SAP_S4#AI_BI_EXT', strip the '#...' suffix or use 'SAP_S4'.
        schema = "SAP_S4"
        raw_schema = effective_schema or external_db.get("schema") or external_db.get("database")
        if raw_schema:
            clean_s = str(raw_schema).split("#")[0].strip()
            schema = clean_s if clean_s else "SAP_S4"
        else:
            schema = TARGET_SCHEMA or "SAP_S4"
        return hana_conn, tunnel, schema

    except Exception as e:
        # print(f"[SAP-CONN] Live HANA connection failed for session {session_id}: {e}")
        return None, None, None


def get_sap_table_columns(mysql_conn, hana_conn, schema, session_id):
    """
    Returns a dict mapping {table_name: {clean_col_name: actual_col_name}}
    First tries MySQL sap_hana_view_metadata cache, then falls back to live SYS.VIEW_COLUMNS.
    """
    table_columns = {}
    if mysql_conn and session_id:
        try:
            try:
                cur = mysql_conn.cursor(dictionary=True)
            except TypeError:
                cur = mysql_conn.cursor()
            cur.execute("""
                SELECT view_name, columns_detail
                FROM sap_hana_view_metadata
                WHERE session_id = %s AND columns_detail IS NOT NULL
            """, (session_id,))
            rows = cur.fetchall()
            for r in rows:
                v_name = r.get("view_name")
                cols_det = r.get("columns_detail")
                if isinstance(cols_det, str):
                    try:
                        cols_det = json.loads(cols_det)
                    except Exception:
                        cols_det = []
                if v_name and isinstance(cols_det, list):
                    cols_dict = {}
                    for c in cols_det:
                        c_name = c.get("name") if isinstance(c, dict) else str(c)
                        if c_name:
                            clean = str(c_name).lower().replace(' ', '').replace('_', '')
                            cols_dict[clean] = c_name
                    table_columns[v_name] = cols_dict
        except Exception as e:
            # print(f"[SAP-COLS] Error reading metadata cache: {e}")
            pass

    # Fallback to querying SYS.VIEW_COLUMNS live from HANA
    if not table_columns and hana_conn:
        try:
            h_cur = hana_conn.cursor()
            h_cur.execute("""
                SELECT VIEW_NAME, COLUMN_NAME
                FROM SYS.VIEW_COLUMNS
                WHERE SCHEMA_NAME = ?
                ORDER BY VIEW_NAME, POSITION
            """, (schema,))
            for r in h_cur.fetchall():
                v_name, c_name = r[0], r[1]
                if v_name not in table_columns:
                    table_columns[v_name] = {}
                clean = str(c_name).lower().replace(' ', '').replace('_', '')
                table_columns[v_name][clean] = c_name

            h_cur.execute("""
                SELECT TABLE_NAME, COLUMN_NAME
                FROM SYS.TABLE_COLUMNS
                WHERE SCHEMA_NAME = ?
                ORDER BY TABLE_NAME, POSITION
            """, (schema,))
            for r in h_cur.fetchall():
                t_name, c_name = r[0], r[1]
                if t_name not in table_columns:
                    table_columns[t_name] = {}
                clean = str(c_name).lower().replace(' ', '').replace('_', '')
                table_columns[t_name][clean] = c_name
            h_cur.close()
        except Exception as e:
            # print(f"[SAP-COLS] Error fetching columns from HANA catalog: {e}")
            pass

    return table_columns


def execute_query(cursor, query, params=None, is_hana=False):
    """Executes a query converting %s placeholders to ? for SAP HANA (hdbcli)."""
    params_tuple = tuple(params) if params else ()
    if is_hana:
        hana_query = query.replace("%s", "?")
        cursor.execute(hana_query, params_tuple)
    else:
        cursor.execute(query, params_tuple)


def fetchone_dict(cursor):
    """Fetches a single row as a lowercase-keyed dict."""
    row = cursor.fetchone()
    if row is None:
        return None
    if isinstance(row, dict):
        return {k.lower(): v for k, v in row.items()}
    cols = [desc[0].lower() for desc in cursor.description] if cursor.description else []
    return dict(zip(cols, row))


def fetchall_dict(cursor):
    """Fetches all rows as lowercase-keyed dicts."""
    rows = cursor.fetchall()
    if not rows:
        return []
    if isinstance(rows[0], dict):
        return [{k.lower(): v for k, v in r.items()} for r in rows]
    cols = [desc[0].lower() for desc in cursor.description] if cursor.description else []
    return [dict(zip(cols, r)) for r in rows]


# ─────────────────────────────────────────────────────────────────────────────
# 1. Chat Context Extraction Controllers (LLM-based)
# ─────────────────────────────────────────────────────────────────────────────

def graph_metrics_controller():
    """
    Extracts the 4 dashboard metrics dynamically from the chat context.
    Expects JSON: { "question": "...", "answer": "..." }
    """
    data = request.json
    if not data:
        return jsonify({"error": "No data provided"}), 400
        
    question = data.get("question", "")
    answer = data.get("answer", "")
    
    defaults = {
        "metric_1": {"label": "Metric 1", "value": "N/A", "subtext": "No data available"},
        "metric_2": {"label": "Metric 2", "value": "N/A", "subtext": "No data available"},
        "metric_3": {"label": "Metric 3", "value": "N/A", "subtext": "No data available"},
        "metric_4": {"label": "Metric 4", "value": "N/A", "subtext": "No data available"}
    }

    if not answer.strip():
        return jsonify({"status": "success", "data": defaults}), 200
    
    prompt = f"""
You are a data extraction assistant for a sales dashboard. 
Based on the user's question and the system's answer below, extract up to 4 key numerical highlights or metrics dynamically.

Instead of hardcoding specific metrics, find ANY 4 meaningful metrics from the text (e.g., "Average Bulk Invoice Value", "Average Retail Invoice Value", "Volume Discount", etc.).

Question: "{question}"
Answer: "{answer}"

Return EXACTLY a valid JSON object in this format, using dynamic labels for whatever metrics you find:
{{
  "metric_1": {{"label": "Name of Metric 1", "value": "...", "subtext": "..."}},
  "metric_2": {{"label": "Name of Metric 2", "value": "...", "subtext": "..."}},
  "metric_3": {{"label": "Name of Metric 3", "value": "...", "subtext": "..."}},
  "metric_4": {{"label": "Name of Metric 4", "value": "...", "subtext": "..."}}
}}

If you cannot find 4 metrics, return null for the remaining metric fields (e.g., "metric_3": null).
"""
    messages = [{"role": "user", "content": prompt}]
    
    try:
        response = call_llm_chat(messages, temperature=0.0)
        if response.startswith("```json"):
            response = response.replace("```json", "").replace("```", "").strip()
        elif response.startswith("```"):
            response = response.replace("```", "").strip()
            
        metrics = json.loads(response)
        
        for key in defaults:
            if key not in metrics or not metrics[key] or metrics[key].get("value") is None:
                metrics[key] = defaults[key]
            else:
                if not metrics[key].get("label"): metrics[key]["label"] = defaults[key]["label"]
                if not metrics[key].get("subtext"): metrics[key]["subtext"] = ""
                
        return jsonify({"status": "success", "data": metrics}), 200
    except Exception as e:
        # print(f"[Graph] Error extracting metrics: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500


def extract_graph_data_controller():
    """
    Extracts numerical data points from the chat context (question + answer)
    and formats them as structured chart data for frontend visualization.
    Expects JSON: { "question": "...", "answer": "..." }
    """
    data = request.json
    if not data:
        return jsonify({"error": "No data provided"}), 400
        
    question = data.get("question", "")
    answer = data.get("answer", "")
    
    prompt = f"""
You are a data visualization assistant.
Based on the user's question and the system's answer below, extract any numerical or sales data mentioned and format it as structured JSON.
You must categorize the extracted data into one of the following chart data formats based on what is being compared in the text:

1. "dummyYoYData": Use this if the data compares Year-over-Year sales (specifically 2025 vs 2026) for different regions or cities.
   Format of each item: {{ "name": "REGION_NAME", "y2026": float, "y2025": float }}
   
2. "dummyYearComparisonData": Use this if the data compares monthly sales across multiple years (2022 to 2026).
   Format of each item: {{ "month": "MONTH_NAME", "y2022": float, "y2023": float, "y2024": float, "y2025": float, "y2026": float }}
   
3. "dummyZoneData": Use this if the data shows sales across different geographic zones (e.g., Central, North, East, South, West).
   Format of each item: {{ "name": "ZONE_NAME", "value": float }}
   
4. "dummyTyreData": Use this if the data shows sales for different tyre categories (e.g., TRUCK, CAR, LCV, SCV, etc.).
   Format of each item: {{ "name": "VEHICLE _TYPE", "value": float }}

Important Instructions:
- Only populate the array that matches the data category discussed in the Q&A context. 
- For any of the 4 arrays that are NOT applicable or do not have any data mentioned in the text, return them as empty lists `[]`.
- Include the "COLORS" key exactly as shown below.
- Parse all numeric values as clean floats/integers.

Question: "{question}"
Answer: "{answer}"

Return EXACTLY a valid JSON object in this format, with no markdown formatting or extra text:
{{
  "dummyYoYData": [ ... ],
  "dummyYearComparisonData": [ ... ],
  "dummyZoneData": [ ... ],
  "COLORS": ["#0088FE", "#00C49F", "#FFBB28", "#FF8042", "#8884D8", "#E06666", "#93C47D"],
  "dummyTyreData": [ ... ]
}}
"""
    messages = [{"role": "user", "content": prompt}]
    
    try:
        response = call_llm_chat(messages, temperature=0.0)
        if response.startswith("```json"):
            response = response.replace("```json", "").replace("```", "").strip()
        elif response.startswith("```"):
            response = response.replace("```", "").strip()
            
        chart_data = json.loads(response)
        return jsonify({"status": "success", "data": chart_data}), 200
    except Exception as e:
        # print(f"[Graph] Error extracting chart data: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500


# ─────────────────────────────────────────────────────────────────────────────
# 2. Schema Inspection & Query Context Resolver
# ─────────────────────────────────────────────────────────────────────────────

def get_actual_column_name(cursor, table_name, expected_name, is_hana=False):
    """Finds matching column name in table or view."""
    try:
        if is_hana:
            safe_tbl = table_name.replace('"', '')
            schema = safe_tbl.split(".")[0] if "." in safe_tbl else TARGET_SCHEMA
            tbl = safe_tbl.split(".")[1] if "." in safe_tbl else safe_tbl
            cursor.execute("""
                SELECT COLUMN_NAME FROM SYS.VIEW_COLUMNS WHERE SCHEMA_NAME=? AND VIEW_NAME=?
                UNION
                SELECT COLUMN_NAME FROM SYS.TABLE_COLUMNS WHERE SCHEMA_NAME=? AND TABLE_NAME=?
            """, (schema, tbl, schema, tbl))
            columns = [r[0] for r in cursor.fetchall()]
        else:
            cursor.execute(f"SHOW COLUMNS FROM {table_name}")
            rows = cursor.fetchall()
            columns = [row['Field'] if isinstance(row, dict) else row[0] for row in rows]
        
        candidates = expected_name if isinstance(expected_name, (list, tuple)) else [expected_name]
        
        for cand in candidates:
            # 1. Exact match
            for col in columns:
                if col == cand:
                    return f'"{col}"' if is_hana else f"`{col}`"
                    
            # 2. Case insensitive match
            for col in columns:
                if col.lower() == cand.lower():
                    return f'"{col}"' if is_hana else f"`{col}`"
                    
            # 3. Fuzzy match
            target = cand.lower().replace('_', '').replace(' ', '')
            for col in columns:
                if col.lower().replace('_', '').replace(' ', '') == target:
                    return f'"{col}"' if is_hana else f"`{col}`"
                
    except Exception as e:
        # print(f"Error fetching columns for {table_name}: {e}")
        pass
        
    return None


def check_table_columns(cursor, table_name, required_columns, is_hana=False):
    found_cols = {}
    for col in required_columns:
        actual_col = get_actual_column_name(cursor, table_name, col, is_hana=is_hana)
        if not actual_col:
            return None
        found_cols[col] = actual_col
    return found_cols


def get_query_context_for_session(cursor, session_id, required_metrics, optional_dims, 
                                  is_hana=False, hana_schema=None, hana_table_columns=None, 
                                  mysql_conn=None, selected_years=None):
    """
    Builds the dynamic FROM and JOIN clauses and resolves column expressions
    for both SAP HANA (direct calculation views) and MySQL (synced tables).
    """
    table_columns = {}
    user_db = None

    if is_hana:
        raw_schema = hana_schema or TARGET_SCHEMA or "SAP_S4"
        if raw_schema and "#" in str(raw_schema):
            user_db = str(raw_schema).split("#")[0].strip() or "SAP_S4"
        else:
            user_db = str(raw_schema).strip() if raw_schema else "SAP_S4"
        table_columns = hana_table_columns or {}
        if not table_columns and mysql_conn:
            table_columns = get_sap_table_columns(mysql_conn, cursor, user_db, session_id)
    else:
        # Fetch MySQL tables synced for this session
        cursor.execute("""
            SELECT DISTINCT new_user_db, table_name 
            FROM external_db_sync_log 
            WHERE session_id=%s 
              AND new_user_db IS NOT NULL 
              AND table_name IS NOT NULL
        """, (session_id,))
        rows = cursor.fetchall()
        
        if not rows:
            cursor.execute("""
                SELECT DISTINCT new_user_db, table_name 
                FROM external_db_sync_log 
                WHERE new_user_db IS NOT NULL AND new_user_db != '' AND table_name IS NOT NULL
                ORDER BY id DESC LIMIT 10
            """)
            rows = cursor.fetchall()

        if not rows:
            return None, None, {}

        user_db = rows[0]["new_user_db"]
        synced_tables = [r["table_name"] for r in rows]
        
        try:
            cursor.execute(f"SHOW TABLES FROM `{user_db}`")
            db_tables = [list(r.values())[0] if isinstance(r, dict) else r[0] for r in cursor.fetchall()]
            all_tables = list(dict.fromkeys(synced_tables + db_tables))
        except Exception:
            all_tables = synced_tables

        for tbl in all_tables:
            try:
                cursor.execute(f"DESCRIBE `{user_db}`.`{tbl}`")
                cols = cursor.fetchall()
                table_columns[tbl] = {
                    (c["Field"] if isinstance(c, dict) else c[0]).lower().replace(' ', '').replace('_', ''): 
                    (c["Field"] if isinstance(c, dict) else c[0]) 
                    for c in cols
                }
            except Exception:
                pass

    if not table_columns:
        return None, None, {}

    def check_match(cols_dict, opts_list):
        if not cols_dict:
            return None
        for opt in opts_list:
            clean_opt = opt.lower().replace(' ', '').replace('_', '')
            if clean_opt in cols_dict:
                return cols_dict[clean_opt]
        return None

    def find_tbl(candidates):
        for cand in candidates:
            clean_cand = cand.lower().replace('_', '').replace('-', '')
            for tbl in table_columns.keys():
                clean_tbl = tbl.lower().replace('_', '').replace('-', '')
                if clean_cand in clean_tbl:
                    return tbl
        return None

    # Identify tables / SAP Calculation Views
    curr_sales_tbl = find_tbl(["zpvfsdcurrentsales", "currentsales", "current_sales"])
    hist_sales_tbl = find_tbl(["zpvfsdsaleshistory", "saleshistory", "sales_history"])
    sales_data_tbl = find_tbl(["salesdata", "sales_data"])
    cust_tbl = find_tbl(["zivfcustomermaster", "customermaster", "customer"])
    terr_tbl = find_tbl(["zivfterritorymaster", "territorymaster", "territory"])
    reg_tbl = find_tbl(["zivfregionmaster", "regionmaster", "region"])
    zone_tbl = find_tbl(["zivfzonemaster", "zonemaster", "zone"])
    sku_tbl = find_tbl(["zivrskumaster", "skumaster", "materialmaster", "material", "sku"])
    cat_tbl = find_tbl(["zivfcategorymaster", "categorymaster", "category"])
    tyre_tbl = find_tbl(["tyretypemaster", "tyretype"])
    canc_tbl = find_tbl(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled_sales_invoice", "cancelled"])

    def q_name(n):
        return f'"{n}"' if is_hana else f"`{n}`"

    def q_tbl(t):
        if is_hana:
            # SAP S/4HANA CDS views always live in schema SAP_S4
            if any(str(t).lower().startswith(p) for p in ("zivf", "zivr", "zitr", "zpvf")):
                return f'"SAP_S4"."{t}"'
            return f'"{user_db}"."{t}"'
        return f"`{user_db}`.`{t}`"

    def q_col(alias, c):
        return f'{alias}."{c}"' if is_hana else f'{alias}.`{c}`'

    can_filter = ""
    can_null = ""
    # In SAP HANA, do not join ZPVF_SD_CancelledSalesInvoice_01_TR on large datasets
    # because fact views already have indicator_cancel column and a multi-column join across 30M+ rows
    # exhausts HANA transient memory (GLOBAL_ALLOCATION_LIMIT).
    if canc_tbl and not is_hana:
        s_inv = check_match(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
        s_plant = check_match(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["plant", "werks"]) or "plant"
        s_fkart = check_match(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["fkart", "billing_type"]) or "fkart"
        
        c_inv = check_match(table_columns.get(canc_tbl, {}), ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
        c_plant = check_match(table_columns.get(canc_tbl, {}), ["plant", "werks"]) or "plant"
        c_fkart = check_match(table_columns.get(canc_tbl, {}), ["fkart", "billing_type"]) or "fkart"
        c_dist = check_match(table_columns.get(canc_tbl, {}), ["distribution_channel", "vtweg"]) or "distribution_channel"

        can_filter = f"LEFT JOIN {q_tbl(canc_tbl)} can ON s.{q_name(s_inv)} = can.{q_name(c_inv)} AND s.{q_name(s_plant)} = can.{q_name(c_plant)} AND s.{q_name(s_fkart)} = can.{q_name(c_fkart)}"
        can_null = f"AND can.{q_name(c_inv)} IS NULL"

    fact_from = None
    fact_cols = {}

    def build_aligned_union(curr_t, hist_t, c_curr_expr, c_hist_expr):
        curr_map = table_columns.get(curr_t, {})
        hist_map = table_columns.get(hist_t, {})
        common_cols = []
        for clean_k, c_n in curr_map.items():
            if clean_k in hist_map:
                common_cols.append((c_n, hist_map[clean_k]))
        
        # In SAP HANA, dynamically exclude duplicate handoff records on boundary date from CurrentSales
        curr_cond = c_curr_expr
        if is_hana:
            c_date = check_match(curr_map, ["invoice_date", "date", "fkdat"])
            h_date = check_match(hist_map, ["invoice_date", "date", "fkdat"])
            if c_date:
                boundary_date = None
                if h_date:
                    try:
                        execute_query(cursor, f'SELECT MAX("{h_date}") AS max_h FROM {q_tbl(hist_t)}', is_hana=is_hana)
                        b_row = fetchone_dict(cursor)
                        if b_row and b_row.get("max_h"):
                            boundary_date = str(b_row["max_h"])[:10]
                    except Exception:
                        pass
                if not boundary_date:
                    boundary_date = "2026-09-27"
                if boundary_date not in curr_cond:
                    curr_cond = (curr_cond.replace("WHERE", "WHERE 1=1 AND") if curr_cond else "WHERE 1=1") + f' AND c."{c_date}" > \'{boundary_date}\''

        if not common_cols:
            return f"(SELECT * FROM {q_tbl(curr_t)} c {curr_cond} UNION ALL SELECT * FROM {q_tbl(hist_t)} h {c_hist_expr})"
        c_proj = ", ".join([f'c.{q_name(c[0])} AS {q_name(c[0])}' for c in common_cols])
        h_proj = ", ".join([f'h.{q_name(c[1])} AS {q_name(c[0])}' for c in common_cols])
        return f"(SELECT {c_proj} FROM {q_tbl(curr_t)} c {curr_cond} UNION ALL SELECT {h_proj} FROM {q_tbl(hist_t)} h {c_hist_expr})"

    # Build cancellation & distribution channel conditions on fact tables
    cancel_expr_curr = ""
    cancel_expr_hist = ""
    if curr_sales_tbl:
        c_curr = check_match(table_columns[curr_sales_tbl], ["indicator_cancel", "cancel", "fksto"])
        d_curr = check_match(table_columns[curr_sales_tbl], ["distribution_channel", "vtweg"])
        curr_conds = []
        if c_curr: curr_conds.append(f"({q_name(c_curr)} IS NULL OR {q_name(c_curr)} NOT IN ('X', 'Y', '1'))")
        if d_curr:
            curr_conds.append(f"(TRIM(CAST({q_name(d_curr)} AS NVARCHAR(20))) IN ('10', '010', '1'))" if is_hana else f"({q_name(d_curr)} = 10 OR {q_name(d_curr)} = '10')")
        cancel_expr_curr = ("WHERE " + " AND ".join(curr_conds)) if curr_conds else ""

    if hist_sales_tbl:
        c_hist = check_match(table_columns[hist_sales_tbl], ["indicator_cancel", "cancel", "fksto"])
        d_hist = check_match(table_columns[hist_sales_tbl], ["distribution_channel", "vtweg"])
        hist_conds = []
        if c_hist: hist_conds.append(f"({q_name(c_hist)} IS NULL OR {q_name(c_hist)} NOT IN ('X', 'Y', '1'))")
        if d_hist:
            hist_conds.append(f"(TRIM(CAST({q_name(d_hist)} AS NVARCHAR(20))) IN ('10', '010', '1'))" if is_hana else f"({q_name(d_hist)} = 10 OR {q_name(d_hist)} = '10')")
        cancel_expr_hist = ("WHERE " + " AND ".join(hist_conds)) if hist_conds else ""

    # Parse years filter to pick the right table efficiently in SAP HANA
    valid_years = []
    if selected_years:
        for y in selected_years:
            if not y or str(y).strip().lower() == "all": continue
            try: valid_years.append(int(y))
            except ValueError: pass

    if is_hana and curr_sales_tbl and hist_sales_tbl:
        # If user queries strictly historical years <= 2025, query SalesHistory directly
        if valid_years and all(y <= 2025 for y in valid_years):
            fact_from = f"(SELECT s.* FROM {q_tbl(hist_sales_tbl)} s {can_filter} {cancel_expr_hist.replace('WHERE', 'WHERE 1=1 AND')} {can_null}) s"
            fact_cols = table_columns.get(hist_sales_tbl, {})
        else:
            # For 2026 (spans both views) or full lifetime dashboard, combine both views cleanly
            aligned_u = build_aligned_union(curr_sales_tbl, hist_sales_tbl, cancel_expr_curr, cancel_expr_hist)
            fact_from = f"(SELECT s.* FROM {aligned_u} s {can_filter} WHERE 1=1 {can_null}) s"
            fact_cols = table_columns.get(curr_sales_tbl) or table_columns.get(hist_sales_tbl) or {}
    elif curr_sales_tbl and hist_sales_tbl:
        aligned_u = build_aligned_union(curr_sales_tbl, hist_sales_tbl, cancel_expr_curr, cancel_expr_hist)
        fact_from = f"(SELECT s.* FROM {aligned_u} s {can_filter} WHERE 1=1 {can_null}) s"
        fact_cols = table_columns.get(curr_sales_tbl) or table_columns.get(hist_sales_tbl) or {}
    elif curr_sales_tbl:
        fact_from = f"(SELECT s.* FROM {q_tbl(curr_sales_tbl)} s {can_filter} {cancel_expr_curr.replace('WHERE', 'WHERE 1=1 AND')} {can_null}) s"
        fact_cols = table_columns.get(curr_sales_tbl, {})
    elif hist_sales_tbl:
        fact_from = f"(SELECT s.* FROM {q_tbl(hist_sales_tbl)} s {can_filter} {cancel_expr_hist.replace('WHERE', 'WHERE 1=1 AND')} {can_null}) s"
        fact_cols = table_columns.get(hist_sales_tbl, {})
    elif sales_data_tbl:
        fact_from = f"{q_tbl(sales_data_tbl)} s"
        fact_cols = table_columns.get(sales_data_tbl, {})
    else:
        req_keys = list(required_metrics.keys())
        first_req = req_keys[0] if req_keys else None
        found_fact = None
        if first_req:
            for tbl, cols in table_columns.items():
                if check_match(cols, required_metrics[first_req]):
                    found_fact = tbl
                    if any("invoice" in k for k in cols.keys()):
                        break
        if not found_fact and table_columns:
            found_fact = list(table_columns.keys())[0]
        if found_fact:
            fact_from = f"{q_tbl(found_fact)} s"
            fact_cols = table_columns.get(found_fact, {})

    if not fact_from or not fact_cols:
        return None, None, {}

    # Build Joins
    joins = []

    # 1. Customer Master `cm`
    if cust_tbl:
        s_cust = check_match(fact_cols, ["dealercode", "dealer_code", "customer", "kunnr"])
        c_cust = check_match(table_columns[cust_tbl], ["kunnr", "dealercode", "customer"])
        if s_cust and c_cust:
            joins.append(f"LEFT JOIN {q_tbl(cust_tbl)} cm ON s.{q_name(s_cust)} = cm.{q_name(c_cust)}")

    # 2. Territory Master `tm` (Customer Geography prioritized over manufacturing plant)
    if terr_tbl:
        c_terr = check_match(table_columns.get(cust_tbl, {}), ["bzirk", "territory", "territory_code"]) if cust_tbl else None
        t_terr = check_match(table_columns[terr_tbl], ["bzirk", "territory_code", "territory"])
        s_plant = check_match(fact_cols, ["plant", "werks", "vwerk"])
        t_plant = check_match(table_columns[terr_tbl], ["werks", "plant"])

        if cust_tbl and any("cm" in j for j in joins) and c_terr and t_terr:
            joins.append(f"LEFT JOIN {q_tbl(terr_tbl)} tm ON cm.{q_name(c_terr)} = tm.{q_name(t_terr)}")
        elif s_plant and t_plant:
            joins.append(f"LEFT JOIN {q_tbl(terr_tbl)} tm ON s.{q_name(s_plant)} = tm.{q_name(t_plant)}")

    # 3. Region Master `rm`
    if reg_tbl:
        if terr_tbl and any("tm" in j for j in joins):
            t_reg = check_match(table_columns[terr_tbl], ["regio", "region_code", "region", "area"])
            r_reg = check_match(table_columns[reg_tbl], ["region_code", "region", "regio"])
            if t_reg and r_reg:
                joins.append(f"LEFT JOIN {q_tbl(reg_tbl)} rm ON tm.{q_name(t_reg)} = rm.{q_name(r_reg)}")
        elif cust_tbl and any("cm" in j for j in joins):
            c_reg = check_match(table_columns[cust_tbl], ["regio", "region_code", "region"])
            r_reg = check_match(table_columns[reg_tbl], ["region_code", "region", "regio"])
            if c_reg and r_reg:
                joins.append(f"LEFT JOIN {q_tbl(reg_tbl)} rm ON cm.{q_name(c_reg)} = rm.{q_name(r_reg)}")

    # 4. Zone Master `zm`
    if zone_tbl:
        if terr_tbl and any("tm" in j for j in joins):
            t_zone = check_match(table_columns[terr_tbl], ["p_zone", "zone_code", "zone"])
            z_zone = check_match(table_columns[zone_tbl], ["p_zone", "zone_code", "zone"])
            if t_zone and z_zone:
                joins.append(f"LEFT JOIN {q_tbl(zone_tbl)} zm ON tm.{q_name(t_zone)} = zm.{q_name(z_zone)}")
        elif reg_tbl and any("rm" in j for j in joins):
            r_zone = check_match(table_columns[reg_tbl], ["zone_code", "zone", "p_zone"])
            z_zone = check_match(table_columns[zone_tbl], ["p_zone", "zone_code", "zone"])
            if r_zone and z_zone:
                joins.append(f"LEFT JOIN {q_tbl(zone_tbl)} zm ON rm.{q_name(r_zone)} = zm.{q_name(z_zone)}")
        elif cust_tbl and any("cm" in j for j in joins):
            c_zone = check_match(table_columns[cust_tbl], ["p_zone", "zone_code", "zone"])
            z_zone = check_match(table_columns[zone_tbl], ["p_zone", "zone_code", "zone"])
            if c_zone and z_zone:
                joins.append(f"LEFT JOIN {q_tbl(zone_tbl)} zm ON cm.{q_name(c_zone)} = zm.{q_name(z_zone)}")

    # 5. SKU Master `sm`
    if sku_tbl:
        s_mat = check_match(fact_cols, ["sku", "material", "matnr"])
        sm_mat = check_match(table_columns[sku_tbl], ["matnr", "sku", "material"])
        if s_mat and sm_mat:
            joins.append(f"LEFT JOIN {q_tbl(sku_tbl)} sm ON s.{q_name(s_mat)} = sm.{q_name(sm_mat)}")

    # 6. Category Master `catm`
    if cat_tbl and sku_tbl and any("sm" in j for j in joins):
        sm_cat = check_match(table_columns[sku_tbl], ["cat_code", "category", "catg", "prd_cat"])
        catm_cat = check_match(table_columns[cat_tbl], ["cat_code", "category_code", "category"])
        if sm_cat and catm_cat:
            joins.append(f"LEFT JOIN {q_tbl(cat_tbl)} catm ON sm.{q_name(sm_cat)} = catm.{q_name(catm_cat)}")

    # 7. Tyre Type Master `ttm`
    if tyre_tbl and sku_tbl and any("sm" in j for j in joins):
        sm_tyre = check_match(table_columns[sku_tbl], ["tyre_type", "tyretype"])
        ttm_tyre = check_match(table_columns[tyre_tbl], ["tyre_type_code", "tyre_type"])
        if sm_tyre and ttm_tyre:
            joins.append(f"LEFT JOIN {q_tbl(tyre_tbl)} ttm ON sm.{q_name(sm_tyre)} = ttm.{q_name(ttm_tyre)}")

    alias_map = [
        ("s", fact_cols),
        ("ttm", table_columns.get(tyre_tbl, {}) if tyre_tbl and any("ttm" in j for j in joins) else {}),
        ("catm", table_columns.get(cat_tbl, {}) if cat_tbl and any("catm" in j for j in joins) else {}),
        ("zm", table_columns.get(zone_tbl, {}) if zone_tbl and any("zm" in j for j in joins) else {}),
        ("rm", table_columns.get(reg_tbl, {}) if reg_tbl and any("rm" in j for j in joins) else {}),
        ("tm", table_columns.get(terr_tbl, {}) if terr_tbl and any("tm" in j for j in joins) else {}),
        ("sm", table_columns.get(sku_tbl, {}) if sku_tbl and any("sm" in j for j in joins) else {}),
        ("cm", table_columns.get(cust_tbl, {}) if cust_tbl and any("cm" in j for j in joins) else {}),
    ]

    resolved_cols = {}
    all_metrics = {**required_metrics, **optional_dims}

    for req_key, opts in all_metrics.items():
        found_expr = None
        for alias, cols in alias_map:
            if not cols:
                continue
            matched = check_match(cols, opts)
            if matched:
                found_expr = q_col(alias, matched)
                break
        resolved_cols[req_key] = found_expr

    for req_key in required_metrics.keys():
        if not resolved_cols.get(req_key):
            return None, None, {}

    from_clause = fact_from
    if joins:
        unique_joins = list(dict.fromkeys(joins))
        from_clause += " " + " ".join(unique_joins)

    return from_clause, user_db, resolved_cols


# ─────────────────────────────────────────────────────────────────────────────
# 3. Tyre Sales Data Controller (Top 10 Tyre Types Chart)
# ─────────────────────────────────────────────────────────────────────────────

def tyre_sales_data_controller(get_db_connection):
    data = request.json or {}
    session_id = data.get("session_id")
    user_id = data.get("user_id")

    def make_list(val):
        if val is None:
            return []
        if isinstance(val, list):
            return [v for v in val if v]
        return [val] if val else []

    selected_years = make_list(data.get("selected_years") or data.get("years") or data.get("year"))
    selected_customer_categories = make_list(data.get("selected_customer_categories") or data.get("customer_categories") or data.get("customer_category") or data.get("selected_customer_types") or data.get("customer_types") or data.get("customer_type"))
    selected_zones = make_list(data.get("selected_zones") or data.get("zones") or data.get("Zone") or data.get("zone"))
    selected_regions = make_list(data.get("selected_regions") or data.get("regions") or data.get("Region") or data.get("region"))
    selected_constructions = make_list(data.get("selected_constructions") or data.get("construction_types") or data.get("construction_type") or data.get("constructions") or data.get("construction"))
    force_refresh = bool(data.get("force_refresh", False))
    is_default_filter = not (selected_years or selected_customer_categories or selected_zones or selected_regions or selected_constructions)

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None
    chart_data = []

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"error": "Failed to connect to database."}), 500

        # Enforce user hierarchy access control
        if user_id and conn:
            try:
                cur_uha = _get_dict_cursor(conn)
                cur_uha.execute("SELECT rank_id, zone_code, region_code FROM user_hierarchy_access WHERE user_id = %s LIMIT 1", (user_id,))
                uha_row = cur_uha.fetchone()
                cur_uha.close()
                if uha_row:
                    rank_id = uha_row.get("rank_id")
                    u_zc = uha_row.get("zone_code")
                    u_rc = uha_row.get("region_code")
                    is_nat = (rank_id == 1) or not u_zc or str(u_zc).strip().upper() == "ALL"
                    if not is_nat and u_zc:
                        selected_zones = [str(u_zc).strip()]
                        if u_rc and str(u_rc).strip().upper() != "ALL":
                            selected_regions = [str(u_rc).strip()]
                        is_default_filter = False
            except Exception as e:
                print(f"[Tyre Sales] User hierarchy enforcement error: {e}", flush=True)

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )

        if not session_id:
            try:
                cur_ws = _get_dict_cursor(conn)
                cur_ws.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
                ws_row = cur_ws.fetchone()
                if ws_row and ws_row.get("session_id"):
                    session_id = ws_row["session_id"]
                cur_ws.close()
            except Exception:
                pass

        from helper.dashboard_cache_service import get_tyre_sales_table_data, save_tyre_sales_table_data
        if not force_refresh and is_default_filter:
            tbl_tyre = get_tyre_sales_table_data(conn, session_id)
            if tbl_tyre and tbl_tyre.get("data"):
                return jsonify({
                    "status": "success",
                    "source": "dashboard_tyre_sales_top_10",
                    "visualizations": [{
                        "data": tbl_tyre["data"],
                        "seriesKey": "",
                        "title": "Top 10 Categories by Sales",
                        "type": "horizontal_bar_chart",
                        "xKey": "sales_value",
                        "yKey": "category"
                    }],
                    "data": tbl_tyre["data"],
                    "message": "Data retrieved successfully.",
                    "sql_error": "",
                    "_cached": True,
                    "_last_synced_at": tbl_tyre.get("_last_synced_at")
                }), 200

        filter_context = make_filter_context(data)
        if not force_refresh:
            cached_res = get_cached_component_data(conn, session_id, "tyre_sales", filter_context)
            if not cached_res and filter_context != "all":
                pass
            if cached_res and cached_res.get("data"):
                cdata = cached_res["data"]
                return jsonify({
                    "status": "success",
                    "visualizations": cdata.get("visualizations", []),
                    "data": cdata.get("data", []),
                    "message": "Data retrieved successfully.",
                    "sql_error": "",
                    "_cached": True,
                    "_last_synced_at": cached_res.get("_last_synced_at")
                }), 200

        if not session_id:
            return jsonify({"error": "Missing session_id"}), 400

        # Try live SAP HANA connection first
        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        if is_hana:
            cursor = hana_conn.cursor()
            sap_table_cols = get_sap_table_columns(conn, hana_conn, sap_schema, session_id)
        else:
            try:
                cursor = conn.cursor(dictionary=True)
            except TypeError:
                cursor = conn.cursor()
            sap_schema = None
            sap_table_cols = None

        def has_valid_filters(filters):
            return any(f and str(f).strip().lower() != "all" for f in filters)

        required_metrics = {
            "vehicle_type": ["cat_desc", "category_name", "category", "tyre_type_description", "tyre_type_desc", "tyre_type_name", "vehicle_type", "tyre_type", "maktx"],
            "invoice_value": ["ndp_value", "ndp", "ndp_inr", "invoice_value", "taxable_value"]
        }
        optional_dims = {}
        if has_valid_filters(selected_years):
            optional_dims["invoice_date"] = ["invoice_date", "date", "billing__doc_date", "fkdat"]
        if has_valid_filters(selected_customer_categories):
            optional_dims["customer_category"] = ["ch_type", "ktokd", "customer_type", "customer_category", "cust_type", "type"]
        if has_valid_filters(selected_zones):
            optional_dims["zone"] = ["name", "p_zone", "Zone", "zone"]
        if has_valid_filters(selected_regions):
            optional_dims["region"] = ["region_name", "region_code", "Region", "region", "regio"]
        if has_valid_filters(selected_constructions):
            optional_dims["construction_type"] = ["constuction", "construction_type", "construction"]

        from_clause, user_db, cols = get_query_context_for_session(
            cursor, session_id, required_metrics, optional_dims,
            is_hana=is_hana, hana_schema=sap_schema, hana_table_columns=sap_table_cols,
            mysql_conn=conn, selected_years=selected_years
        )

        if not from_clause:
            return jsonify({"status": "success", "data": chart_data, "message": "Required metrics (vehicle_type, invoice_value) not found."}), 200

        if not is_hana:
            cursor.execute(f"USE `{user_db}`")
        
        actual_vehicle_type = cols["vehicle_type"]
        actual_invoice_value = cols["invoice_value"]
        actual_invoice_date = cols.get("invoice_date")
        actual_customer_category = cols.get("customer_category")
        actual_zone = cols.get("zone")
        actual_region = cols.get("region")
        actual_construction = cols.get("construction_type")

        revenue_expr = f"COALESCE({actual_invoice_value}, 0)" if is_hana else f"CAST(REPLACE(TRIM({actual_invoice_value}), ',', '') AS DECIMAL(18,2))"
        where_clauses = [f"{actual_vehicle_type} IS NOT NULL", f"{actual_vehicle_type} <> ''"]
        params = []

        # Years filter
        if actual_invoice_date and selected_years:
            valid_years = []
            for y in selected_years:
                if str(y).strip().lower() == "all": continue
                try: valid_years.append(int(y))
                except ValueError: pass
            if valid_years:
                placeholders = ",".join(["%s"] * len(valid_years))
                where_clauses.append(f"YEAR({actual_invoice_date}) IN ({placeholders})")
                params.extend(valid_years)

        # Customer Category Filter
        if actual_customer_category and selected_customer_categories:
            valid_categories = [str(c).strip() for c in selected_customer_categories if c and str(c).strip().lower() != "all"]
            if valid_categories:
                placeholders = ",".join(["%s"] * len(valid_categories))
                where_clauses.append(f"{actual_customer_category} IN ({placeholders})")
                params.extend(valid_categories)

        # Zone Filter
        if actual_zone and selected_zones:
            valid_zones = []
            for z in selected_zones:
                if not z or str(z).strip().lower() == "all": continue
                sz = str(z).strip()
                valid_zones.append(sz)
                sz_u = sz.upper()
                name_to_code = {
                    "CENTRAL ZONE": "CZ", "EAST": "EZ", "NEPAL": "NP",
                    "NORTH": "NZ", "SOUTH": "SZ", "SOUTH ZONE - II": "TZ",
                    "SOUTH ZONE-II": "TZ", "SOUTH ZONE II": "TZ", "WEST": "WZ"
                }
                code_to_name = {
                    "CZ": "Central Zone", "EZ": "EAST", "NP": "Nepal",
                    "NZ": "NORTH", "SZ": "SOUTH", "TZ": "South Zone - II", "WZ": "WEST"
                }
                if sz_u in name_to_code:
                    valid_zones.append(name_to_code[sz_u])
                if sz_u in code_to_name:
                    valid_zones.append(code_to_name[sz_u])
            valid_zones = list(dict.fromkeys(valid_zones))
            if valid_zones:
                placeholders = ",".join(["%s"] * len(valid_zones))
                where_clauses.append(f"{actual_zone} IN ({placeholders})")
                params.extend(valid_zones)

        # Region Filter
        if actual_region and selected_regions:
            valid_regions = [str(r).strip() for r in selected_regions if r and str(r).strip().lower() != "all"]
            if valid_regions:
                placeholders = ",".join(["%s"] * len(valid_regions))
                where_clauses.append(f"{actual_region} IN ({placeholders})")
                params.extend(valid_regions)

        # Construction Filter
        if actual_construction and selected_constructions:
            valid_constructions = []
            for c in selected_constructions:
                if not c or str(c).strip().lower() == "all": continue
                s_c = str(c).strip().lower()
                if s_c == "radial":
                    valid_constructions.extend(["2", "5", "Radial", "RADIAL"])
                elif s_c == "bias":
                    valid_constructions.extend(["1", "3", "4", "6", "Bias", "BIAS"])
                elif s_c == "others":
                    valid_constructions.extend(["Others", "OTHERS"])
                else:
                    valid_constructions.append(c)
            if valid_constructions:
                placeholders = ",".join(["%s"] * len(valid_constructions))
                where_clauses.append(f"{actual_construction} IN ({placeholders})")
                params.extend(valid_constructions)

        where_sql = " AND ".join(where_clauses)
        error_msg = ""

        try:
            query = f"""
                SELECT
                    {actual_vehicle_type} as category,
                    ROUND(SUM({revenue_expr}), 2) AS sales_value
                FROM {from_clause}
                WHERE {where_sql}
                GROUP BY {actual_vehicle_type}
                ORDER BY sales_value DESC
                LIMIT 10
            """
            execute_query(cursor, query, params, is_hana=is_hana)
            chart_data = fetchall_dict(cursor)
            for r in chart_data:
                if "category" in r and "vehicle_type" not in r:
                    r["vehicle_type"] = r["category"]
                elif "vehicle_type" in r and "category" not in r:
                    r["category"] = r["vehicle_type"]
                r["sales_value"] = float(r.get("sales_value") or 0.0)
        except Exception as e:
            # print(f"[Tyre Sales Data] Execution error: {e}")
            if is_hana and ("cannot allocate enough memory" in str(e).lower() or "allocation failed" in str(e).lower()):
                try:
                    # print("[Tyre Sales Data] Retrying with lightweight current sales view due to HANA memory limit...")
                    lean_from = f"(SELECT * FROM \"SAP_S4\".\"ZPVF_SD_CurrentSales_01_TR\" WHERE (distribution_channel=10 OR distribution_channel='10') AND (indicator_cancel IS NULL OR indicator_cancel NOT IN ('X', 'Y', '1'))) s"
                    retry_query = re.sub(r'FROM\s+\(.*?\)\s+s', f'FROM {lean_from}', query, count=1, flags=re.DOTALL)
                    execute_query(cursor, retry_query, params, is_hana=is_hana)
                    chart_data = fetchall_dict(cursor)
                    for r in chart_data:
                        if "category" in r and "vehicle_type" not in r:
                            r["vehicle_type"] = r["category"]
                        elif "vehicle_type" in r and "category" not in r:
                            r["category"] = r["vehicle_type"]
                        r["sales_value"] = float(r.get("sales_value") or 0.0)
                    error_msg = ""
                except Exception as retry_e:
                    error_msg = str(e)
            else:
                error_msg = str(e)

        visualizations = []
        if chart_data:
            visualizations.append({
                "data": chart_data,
                "seriesKey": "",
                "title": "Top 10 Categories by Sales",
                "type": "horizontal_bar_chart",
                "xKey": "sales_value",
                "yKey": "category"
            })

        if chart_data and not error_msg:
            save_tyre_sales_table_data(conn, session_id, chart_data)
            set_cached_component_data(conn, session_id, "tyre_sales", {
                "visualizations": visualizations,
                "data": chart_data
            }, filter_context)

        return jsonify({
            "status": "success" if not error_msg else "error",
            "visualizations": visualizations,
            "data": chart_data,
            "message": "Data retrieved successfully." if not error_msg else "",
            "sql_error": error_msg
        }), 200 if not error_msg else 400

    except Exception as exc:
        # print(f"[Tyre Sales Data] Database query failed: {exc}")
        return jsonify({"status": "error", "message": "Database query failed.", "details": str(exc)}), 500

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 4. Sales by Zone Controller (Pie Chart)
# ─────────────────────────────────────────────────────────────────────────────

def sales_by_zone_data_controller(get_db_connection):
    data = request.json or {}
    session_id = data.get("session_id")
    user_id = data.get("user_id")

    construction_type = data.get("construction_type") or data.get("construction")
    vehicle_type = data.get("vehicle_type") or data.get("tyre_type") or data.get("tyreType") or data.get("tyre_types")

    def make_list(val):
        if val is None:
            return []
        if isinstance(val, list):
            return [v for v in val if v]
        return [val] if val else []

    selected_years = make_list(data.get("selected_years") or data.get("years") or data.get("year"))
    selected_months = make_list(data.get("selected_months") or data.get("months") or data.get("month"))
    selected_zones = make_list(data.get("selected_zones") or data.get("zones") or data.get("zone") or data.get("Zone"))
    force_refresh = bool(data.get("force_refresh", False))
    is_default_filter = (
        (not construction_type or str(construction_type).lower() == "all") and
        (not vehicle_type or str(vehicle_type).lower() == "all") and
        (not selected_years or selected_years == ["All"]) and
        (not selected_months or selected_months == ["All"]) and
        (not selected_zones or selected_zones == ["All"])
    )

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None
    chart_data = []
    error_msg = ""

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"error": "Failed to connect to database."}), 500

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )

        if not session_id:
            try:
                cur_ws = _get_dict_cursor(conn)
                cur_ws.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
                ws_row = cur_ws.fetchone()
                if ws_row and ws_row.get("session_id"):
                    session_id = ws_row["session_id"]
                cur_ws.close()
            except Exception:
                pass

        from helper.dashboard_cache_service import get_sales_by_zone_table_data, save_sales_by_zone_table_data
        zone_arg = selected_zones[0] if selected_zones else "ALL"
        if not force_refresh and is_default_filter:
            tbl_zone = get_sales_by_zone_table_data(conn, session_id, zone_arg)
            if tbl_zone and tbl_zone.get("data"):
                return jsonify({
                    "status": "success",
                    "source": "dashboard_sales_by_zone",
                    "visualizations": [{
                        "data": tbl_zone["data"],
                        "seriesKey": "",
                        "title": "Sales by Zone",
                        "type": "pie_chart",
                        "xKey": "name",
                        "yKey": "value"
                    }],
                    "data": tbl_zone["data"],
                    "message": "Data retrieved successfully.",
                    "sql_error": "",
                    "_cached": True,
                    "_last_synced_at": tbl_zone.get("_last_synced_at")
                }), 200

        filter_context = make_filter_context(data)
        if not force_refresh:
            cached_res = get_cached_component_data(conn, session_id, "sales_by_zone", filter_context)
            if cached_res and cached_res.get("data"):
                cdata = cached_res["data"]
                return jsonify({
                    "status": "success",
                    "visualizations": cdata.get("visualizations", []),
                    "data": cdata.get("data", []),
                    "message": "Data retrieved successfully.",
                    "sql_error": "",
                    "_cached": True,
                    "_last_synced_at": cached_res.get("_last_synced_at")
                }), 200

        if not session_id:
            return jsonify({"error": "Missing session_id"}), 400

        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        if is_hana:
            cursor = hana_conn.cursor()
            sap_table_cols = get_sap_table_columns(conn, hana_conn, sap_schema, session_id)
        else:
            try:
                cursor = conn.cursor(dictionary=True)
            except TypeError:
                cursor = conn.cursor()
            sap_schema = None
            sap_table_cols = None

        if is_hana:
            # ── Dedicated SAP HANA Path (CTE based on verified reference query) ──
            try:
                schema = sap_schema or "SAP_S4"

                def find_hana_tbl(candidates):
                    if sap_table_cols:
                        for c in candidates:
                            for tbl in sap_table_cols.keys():
                                if c.lower() in tbl.lower():
                                    return tbl
                    return None

                cust_tbl = find_hana_tbl(["zivfcustomermaster", "customermaster", "customer"]) or "ZIVF_CustomerMaster_01_MD"
                terr_tbl = find_hana_tbl(["zivfterritorymaster", "territorymaster", "territory"]) or "ZIVF_TerritoryMaster_01_TR"
                reg_tbl  = find_hana_tbl(["zivfregionmaster", "regionmaster", "region"]) or "ZIVF_RegionMaster_MD_01"
                zone_tbl = find_hana_tbl(["zivfzonemaster", "zonemaster", "zone"]) or "ZIVF_ZoneMaster_01_TR"
                sku_tbl  = find_hana_tbl(["zivrskumaster", "skumaster", "sku"]) or "ZIVR_SKUMaster_01_TR"
                cat_tbl  = find_hana_tbl(["zivfcategorymaster", "categorymaster", "category"]) or "ZIVF_CategoryMaster_01_TR"
                canc_tbl = find_hana_tbl(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled"]) or "ZPVF_SD_CancelledSalesInvoice_01_TR"
                hist_tbl = find_hana_tbl(["zpvfsdsaleshistory", "saleshistory"]) or "ZPVF_SD_SalesHistory_01_TR"
                curr_tbl = find_hana_tbl(["zpvfsdcurrentsales", "currentsales"]) or "ZPVF_SD_CurrentSales_01_TR"

                filter_conds = [
                    '(S."DISTRIBUTION_CHANNEL" = \'10\' OR S."DISTRIBUTION_CHANNEL" = 10)',
                    "COALESCE(S.\"indicator_cancel\", '') NOT IN ('X', 'Y', '1')"
                ]

                # Year filter
                valid_years = []
                if selected_years:
                    for y in selected_years:
                        if not y or str(y).strip().lower() == "all": continue
                        try: valid_years.append(int(y))
                        except ValueError: pass
                if valid_years:
                    yrs_str = ", ".join(str(y) for y in valid_years)
                    filter_conds.append(f'YEAR(S."INVOICE_DATE") IN ({yrs_str})')

                # Month filter
                valid_months = []
                if selected_months:
                    month_to_num = {calendar.month_name[i].lower(): i for i in range(1, 13)}
                    for m in selected_months:
                        if not m or str(m).strip().lower() == "all": continue
                        sm = str(m).strip().lower()
                        if sm in month_to_num: valid_months.append(month_to_num[sm])
                        elif sm.isdigit(): valid_months.append(int(sm))
                if valid_months:
                    mths_str = ", ".join(str(m) for m in valid_months)
                    filter_conds.append(f'MONTH(S."INVOICE_DATE") IN ({mths_str})')



                # Construction Type filter
                if construction_type and str(construction_type).strip().lower() != 'all':
                    c_val = str(construction_type).strip().lower()
                    if c_val == 'radial':
                        cond_const = "SKU.\"CONSTUCTION\" IN ('2', '5') OR UPPER(TRIM(SKU.\"CONSTUCTION\")) = 'RADIAL'"
                    elif c_val == 'bias':
                        cond_const = "SKU.\"CONSTUCTION\" IN ('1', '3', '4', '6') OR UPPER(TRIM(SKU.\"CONSTUCTION\")) = 'BIAS'"
                    elif c_val == 'others':
                        cond_const = "SKU.\"CONSTUCTION\" NOT IN ('1', '2', '3', '4', '5', '6') OR UPPER(TRIM(SKU.\"CONSTUCTION\")) = 'OTHERS'"
                    else:
                        c_val_esc = c_val.replace("'", "''")
                        cond_const = f"UPPER(TRIM(SKU.\"CONSTUCTION\")) = '{c_val_esc.upper()}'"

                    filter_conds.append(f"""EXISTS (
                        SELECT 1 FROM "{schema}"."{sku_tbl}" SKU
                        WHERE SKU."MATNR" = S."SKU"
                          AND ({cond_const})
                    )""")

                # Vehicle / Tyre Type filter
                if vehicle_type and str(vehicle_type).strip().lower() != 'all':
                    v_val = str(vehicle_type).strip().replace("'", "''")
                    filter_conds.append(f"""EXISTS (
                        SELECT 1 FROM "{schema}"."{sku_tbl}" SKU
                        LEFT JOIN "{schema}"."{cat_tbl}" CAT ON CAT."CAT_CODE" = SKU."CAT_CODE"
                        WHERE SKU."MATNR" = S."SKU"
                          AND (CAT."REP_CAT" = '{v_val}' OR SKU."CAT_CODE" = '{v_val}' OR SKU."TT_TYPE" = '{v_val}')
                    )""")

                # Cancelled invoices exclusion
                filter_conds.append(f"""NOT EXISTS (
                    SELECT 1 FROM "{schema}"."{canc_tbl}" C
                    WHERE (CAST(C."DISTRIBUTION_CHANNEL" AS NVARCHAR(10)) = '10' OR C."DISTRIBUTION_CHANNEL" = 10)
                      AND C."INVOICE_NUMBER" = S."INVOICE_NUMBER"
                      AND C."PLANT" = S."PLANT"
                      AND C."FKART" = S."FKART"
                )""")

                from helper.sap_connection import get_rolling_sales_boundary
                boundary_date = get_rolling_sales_boundary(cursor, schema)

                # Sales source selection (strictly NDP value, with dynamic rolling boundary)
                if valid_years and all(y <= 2025 for y in valid_years):
                    sales_src_sql = f"""SELECT "invoice_number", "plant", "FKART", "dealer_code", "SKU", "invoice_date",
                                   "distribution_channel", "indicator_cancel", "ndp_value", "Tyre_Quantity"
                            FROM "{schema}"."{hist_tbl}" """
                else:
                    sales_src_sql = f"""SELECT "invoice_number", "plant", "FKART", "dealer_code", "SKU", "invoice_date",
                                   "distribution_channel", "indicator_cancel", "ndp_value", "Tyre_Quantity"
                            FROM "{schema}"."{hist_tbl}"
                            WHERE "invoice_date" < '{boundary_date}'
                            UNION ALL
                            SELECT "invoice_number", "plant", "FKART", "dealer_code", "SKU", "invoice_date",
                                   "distribution_channel", "indicator_cancel", "ndp_value", "Tyre_Quantity"
                            FROM "{schema}"."{curr_tbl}"
                            WHERE "invoice_date" >= '{boundary_date}' """

                where_combined = " AND ".join(filter_conds)

                hana_zone_sql = f"""
WITH CUSTOMER_MAP AS (
    SELECT DISTINCT
        "KUNNR",
        TRIM("BZIRK") AS "BZIRK"
    FROM "{schema}"."{cust_tbl}"
    WHERE IFNULL("KLABC", '') <> 'X'
),
TERRITORY_MAP AS (
    SELECT DISTINCT
        TRIM(TM."BZIRK") AS "BZIRK",
        COALESCE(NULLIF(TRIM(RM."zone_code"), ''), NULLIF(TRIM(TM."P_ZONE"), '')) AS "P_ZONE"
    FROM "{schema}"."{terr_tbl}" TM
    LEFT JOIN "{schema}"."{reg_tbl}" RM
        ON TRIM(TM."REGIO") = TRIM(RM."region_code")
),
ZONE_MAP AS (
    SELECT DISTINCT
        "P_ZONE",
        "NAME"
    FROM "{schema}"."{zone_tbl}"
    WHERE "NAME" IS NOT NULL AND TRIM("NAME") <> '' AND UPPER(TRIM("NAME")) NOT LIKE '%UNKNOWN%'
),
SALES_SOURCE AS (
    {sales_src_sql}
),
SALES_AGGREGATED AS (
    SELECT
        TM."P_ZONE",
        ROUND(SUM(COALESCE(S."ndp_value", 0)), 2) AS "TOTAL_SALES",
        ROUND(SUM(COALESCE(S."Tyre_Quantity", 0)), 2) AS "TOTAL_QUANTITY",
        COUNT(*) AS "TOTAL_RECORDS",
        COUNT(DISTINCT S."invoice_number") AS "TOTAL_INVOICES",
        COUNT(DISTINCT S."dealer_code") AS "TOTAL_DEALERS"
    FROM SALES_SOURCE S
    INNER JOIN CUSTOMER_MAP CM
        ON (LPAD(TRIM(S."dealer_code"), 10, '0') = CM."KUNNR" OR LTRIM(S."dealer_code", '0') = LTRIM(CM."KUNNR", '0'))
    INNER JOIN TERRITORY_MAP TM
        ON CM."BZIRK" = TM."BZIRK"
    WHERE
        {where_combined}
    GROUP BY TM."P_ZONE"
)
SELECT
    ZM."P_ZONE" AS "ZONE_CODE",
    ZM."NAME" AS "ZONE_NAME",
    IFNULL(SA."TOTAL_SALES", 0) AS "TOTAL_SALES",
    IFNULL(SA."TOTAL_QUANTITY", 0) AS "TOTAL_QUANTITY",
    IFNULL(SA."TOTAL_RECORDS", 0) AS "TOTAL_RECORDS",
    IFNULL(SA."TOTAL_INVOICES", 0) AS "TOTAL_INVOICES",
    IFNULL(SA."TOTAL_DEALERS", 0) AS "TOTAL_DEALERS"
FROM ZONE_MAP ZM
LEFT JOIN SALES_AGGREGATED SA
    ON ZM."P_ZONE" = SA."P_ZONE"
ORDER BY IFNULL(SA."TOTAL_SALES", 0) DESC
"""
                try:
                    execute_query(cursor, hana_zone_sql, is_hana=True)
                    results = fetchall_dict(cursor)
                except Exception as union_e:
                    # Fallback to SalesHistory only if UNION hits memory limit
                    sales_src_sql_fb = f"""SELECT "invoice_number", "plant", "FKART", "dealer_code", "SKU", "invoice_date",
                                       "distribution_channel", "indicator_cancel", "ndp_value", "Tyre_Quantity"
                                FROM "{schema}"."{hist_tbl}" """
                    hana_zone_sql_fb = hana_zone_sql.replace(sales_src_sql, sales_src_sql_fb)
                    execute_query(cursor, hana_zone_sql_fb, is_hana=True)
                    results = fetchall_dict(cursor)

                valid_selected_zones = [str(z).strip().upper() for z in selected_zones if z and str(z).strip().lower() != "all"]
                if valid_selected_zones:
                    results = [r for r in results if str(r.get('zone_code') or r.get('ZONE_CODE') or '').strip().upper() in valid_selected_zones]

                total_sales = sum(float(r.get('total_sales') or r.get('TOTAL_SALES') or r.get('sales_value') or 0.0) for r in results)

                for r in results:
                    raw_code = str(r.get('zone_code') or r.get('ZONE_CODE') or r.get('zone') or '').strip().upper()
                    raw_name = str(r.get('zone_name') or r.get('ZONE_NAME') or r.get('name') or '').strip()
                    val = float(r.get('total_sales') or r.get('TOTAL_SALES') or r.get('sales_value') or 0.0)
                    r['zone'] = raw_code
                    r['name'] = raw_name if raw_name else raw_code
                    r['sales_value'] = val
                    r['value'] = val
                    r['quantity'] = float(r.get('total_quantity') or r.get('TOTAL_QUANTITY') or r.get('quantity') or 0.0)
                    r['percentage'] = round((val / total_sales) * 100, 1) if total_sales > 0 else 0.0

                chart_data = [r for r in results if r['value'] > 0] or results
                # print(f"[Sales by Zone] HANA query returned {len(chart_data)} zones, total sales: ₹{total_sales/10000000:,.2f} Cr")
            except Exception as hana_err:
                # print(f"[Sales by Zone] Dedicated HANA query failed: {hana_err}")
                error_msg = str(hana_err)

        else:
            # ── Non-HANA / MySQL Fallback Path ──
            def has_valid_filters(filters):
                return any(f and str(f).strip().lower() != "all" for f in filters)

            required_metrics = {
                "zone": ["name", "p_zone", "Zone", "zone"],
                "invoice_value": ["ndp_value", "ndp", "ndp_inr", "invoice_value", "taxable_value", "Invoice_Value", "Invoice_Value_INR"]
            }
            optional_dims = {}
            if has_valid_filters(selected_years) or has_valid_filters(selected_months):
                optional_dims["invoice_date"] = ["invoice_date", "date", "billing__doc_date", "fkdat"]

            if vehicle_type and str(vehicle_type).lower() != 'all':
                optional_dims["vehicle_type"] = ["cat_code", "cat_desc", "tyre_type", "vehicle_type", "tyre_type_name", "maktx"]
            if construction_type and str(construction_type).lower() != 'all':
                optional_dims["construction_type"] = ["constuction", "CONSTRUCTION", "construction_type", "construction"]

            from_clause, user_db, cols = get_query_context_for_session(
                cursor, session_id, required_metrics, optional_dims,
                is_hana=is_hana, hana_schema=sap_schema, hana_table_columns=sap_table_cols,
                mysql_conn=conn, selected_years=selected_years
            )

            if not from_clause:
                return jsonify({"status": "success", "data": chart_data, "message": "Required metrics (zone, invoice_value) not found."}), 200

            cursor.execute(f"USE `{user_db}`")

            actual_zone = cols["zone"]
            actual_invoice_value = cols["invoice_value"]
            revenue_expr = f"CAST(REPLACE(TRIM({actual_invoice_value}), ',', '') AS DECIMAL(18,2))"

            actual_invoice_date = cols.get("invoice_date")
            actual_cat = cols.get("customer_category")
            actual_const = cols.get("construction_type")
            actual_tyre = cols.get("vehicle_type")

            where_clauses = [f"{actual_zone} IS NOT NULL", f"{actual_zone} <> ''"]
            if "cm" in from_clause:
                klabc_col = 'cm.`klabc`'
                where_clauses.append(f"({klabc_col} IS NULL OR UPPER(TRIM({klabc_col})) <> 'X')")
            params = []



            if construction_type and str(construction_type).lower() != 'all' and actual_const:
                label_to_id = {
                    "bias": "1", "radial": "2", "tubeless bias": "3", "tubeless radial": "4",
                    "radial (tube type)": "5", "radial (tubeless)": "6", "solid / otr": "7"
                }
                c_val = str(construction_type).strip()
                c_val = label_to_id.get(c_val.lower(), c_val)
                where_clauses.append(f"{actual_const} = %s")
                params.append(c_val)

            if vehicle_type and str(vehicle_type).lower() != 'all' and actual_tyre:
                where_clauses.append(f"{actual_tyre} = %s")
                params.append(vehicle_type)

            # Years filter
            if actual_invoice_date and selected_years:
                valid_years = []
                for y in selected_years:
                    if str(y).strip().lower() == "all": continue
                    try: valid_years.append(int(y))
                    except ValueError: pass
                if valid_years:
                    placeholders = ",".join(["%s"] * len(valid_years))
                    where_clauses.append(f"YEAR({actual_invoice_date}) IN ({placeholders})")
                    params.extend(valid_years)

            # Months filter
            if actual_invoice_date and selected_months:
                month_to_num = {calendar.month_name[i].lower(): i for i in range(1, 13)}
                valid_month_nums = []
                for m in selected_months:
                    if not m or str(m).strip().lower() == "all": continue
                    sm = str(m).strip().lower()
                    if sm in month_to_num: valid_month_nums.append(month_to_num[sm])
                    elif sm.isdigit(): valid_month_nums.append(int(sm))
                if valid_month_nums:
                    placeholders = ",".join(["%s"] * len(valid_month_nums))
                    where_clauses.append(f"MONTH({actual_invoice_date}) IN ({placeholders})")
                    params.extend(valid_month_nums)

            # Zones filter
            if actual_zone and selected_zones:
                valid_zones = [str(z).strip() for z in selected_zones if z and str(z).strip().lower() != "all"]
                if valid_zones:
                    placeholders = ",".join(["%s"] * len(valid_zones))
                    where_clauses.append(f"{actual_zone} IN ({placeholders})")
                    params.extend(valid_zones)

            where_sql = " AND ".join(where_clauses)

            try:
                query = f"""
                    SELECT
                        {actual_zone} as zone,
                        ROUND(SUM({revenue_expr}), 2) AS sales_value
                    FROM {from_clause}
                    WHERE {where_sql}
                    GROUP BY {actual_zone}
                    ORDER BY sales_value DESC
                """
                execute_query(cursor, query, params, is_hana=False)
                results = fetchall_dict(cursor)

                total_sales = sum(float(r.get('sales_value') or 0.0) for r in results)

                for r in results:
                    raw_zone = str(r.get('zone') or '').strip()
                    r['name'] = raw_zone
                    r['value'] = float(r.get('sales_value') or 0.0)
                    r['percentage'] = round((r['value'] / total_sales) * 100, 1) if total_sales > 0 else 0.0

                chart_data = results
            except Exception as e:
                # print(f"[Sales by Zone] MySQL Execution error: {e}")
                error_msg = str(e)

        visualizations = []
        if chart_data:
            visualizations.append({
                "data": chart_data,
                "seriesKey": "",
                "title": "Sales by Zone",
                "type": "pie_chart",
                "xKey": "name",
                "yKey": "value"
            })

        if chart_data and not error_msg:
            save_sales_by_zone_table_data(conn, session_id, zone_arg, chart_data)
            set_cached_component_data(conn, session_id, "sales_by_zone", {
                "visualizations": visualizations,
                "data": chart_data
            }, filter_context)

        return jsonify({
            "status": "success" if not error_msg else "error",
            "visualizations": visualizations,
            "data": chart_data,
            "message": "Data retrieved successfully." if not error_msg else "",
            "sql_error": error_msg
        }), 200 if not error_msg else 400

    except Exception as exc:
        # print(f"[Sales by Zone] Database query failed: {exc}")
        return jsonify({"status": "error", "message": "Database query failed.", "details": str(exc)}), 500

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 5. Year-Wise Sales Comparison Controller (Bar Chart)
# ─────────────────────────────────────────────────────────────────────────────

def year_wise_sales_comparison_controller(get_db_connection):
    """
    Fetches Year-wise Sales Comparison data grouped by month and year.
    Returns:
    {
      "seriesKey": "year",
      "title": "Year-wise Sales Comparison",
      "type": "bar_chart",
      "xKey": "month",
      "yKey": "sales_value",
      "visualization": [ { "month": "January", "sales_value": ..., "year": "2026" }, ... ]
    }
    """
    data = request.get_json(force=True, silent=True) or {}
    session_id = data.get("session_id", "")
    user_id = data.get("user_id")

    if not session_id:
        return jsonify({"error": "Missing session_id"}), 400

    def make_list(val):
        if val is None:
            return []
        if isinstance(val, list):
            return [v for v in val if v]
        return [val] if val else []

    selected_years = make_list(data.get("selected_years") or data.get("years") or data.get("year"))
    selected_zones = make_list(data.get("selected_zones") or data.get("zones") or data.get("Zone") or data.get("zone"))
    selected_regions = make_list(data.get("selected_regions") or data.get("regions") or data.get("Region") or data.get("region"))
    selected_months = make_list(data.get("selected_months") or data.get("months") or data.get("Month") or data.get("month"))
    selected_customer_types = make_list(data.get("selected_customer_types") or data.get("customer_types") or data.get("customer_type"))
    force_refresh = bool(data.get("force_refresh", False))
    is_default_filter = not (selected_years or selected_zones or selected_regions or selected_months or selected_customer_types)

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None
    visualization_data = []

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"error": "Failed to connect to database."}), 500

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )

        if not session_id:
            try:
                cur_ws = _get_dict_cursor(conn)
                cur_ws.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
                ws_row = cur_ws.fetchone()
                if ws_row and ws_row.get("session_id"):
                    session_id = ws_row["session_id"]
                cur_ws.close()
            except Exception:
                pass

        filter_context = make_filter_context(data)
        if not force_refresh:
            cached_res = get_cached_component_data(conn, session_id, "year_wise_sales", filter_context)
            if cached_res and cached_res.get("data"):
                cdata = cached_res["data"]
                return jsonify({
                    "seriesKey": "year",
                    "title": "Year-wise Sales Comparison",
                    "type": "bar_chart",
                    "xKey": "month",
                    "yKey": "sales_value",
                    "visualization": cdata.get("visualization", []) if isinstance(cdata, dict) else cdata,
                    "_cached": True,
                    "_last_synced_at": cached_res.get("_last_synced_at")
                }), 200

        if not session_id:
            return jsonify({"error": "Missing session_id"}), 400

        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        if is_hana:
            cursor = hana_conn.cursor()
            sap_table_cols = get_sap_table_columns(conn, hana_conn, sap_schema, session_id)
        else:
            try:
                cursor = conn.cursor(dictionary=True)
            except TypeError:
                cursor = conn.cursor()
            sap_schema = None
            sap_table_cols = None

        def has_valid_filters(filters):
            return any(f and str(f).strip().lower() != "all" for f in filters)

        required_metrics = {
            "invoice_value": ["ndp_value", "ndp", "ndp_inr", "invoice_value", "taxable_value"],
            "invoice_date": ["invoice_date", "date", "billing__doc_date", "fkdat"]
        }
        optional_dims = {}
        if has_valid_filters(selected_zones):
            optional_dims["zone"] = ["name", "p_zone", "Zone", "zone"]
        if has_valid_filters(selected_regions):
            optional_dims["region"] = ["region_name", "region_code", "Region", "region", "regio"]
        if has_valid_filters(selected_customer_types):
            optional_dims["customer_type"] = ["ch_type", "ktokd", "customer_type", "customer_category", "cust_type", "type"]

        from_clause, user_db, cols = get_query_context_for_session(
            cursor, session_id, required_metrics, optional_dims,
            is_hana=is_hana, hana_schema=sap_schema, hana_table_columns=sap_table_cols,
            mysql_conn=conn, selected_years=selected_years
        )

        if not from_clause:
            return jsonify({
                "seriesKey": "year",
                "title": "Year-wise Sales Comparison",
                "type": "bar_chart",
                "xKey": "month",
                "yKey": "sales_value",
                "visualization": []
            }), 200

        if not is_hana:
            cursor.execute(f"USE `{user_db}`")

        actual_invoice_date_expr = cols["invoice_date"]
        actual_invoice_value_expr = cols["invoice_value"]
        actual_zone = cols.get("zone")
        actual_region = cols.get("region")
        actual_customer_type_expr = cols.get("customer_type")

        revenue_expr = f"COALESCE({actual_invoice_value_expr}, 0)" if is_hana else f"CAST(REPLACE(TRIM({actual_invoice_value_expr}), ',', '') AS DECIMAL(18,2))"
        where_clauses = [f"{actual_invoice_date_expr} IS NOT NULL"]
        params = []

        # Years filter
        if selected_years:
            valid_years = []
            for y in selected_years:
                if str(y).strip().lower() == "all": continue
                try: valid_years.append(int(y))
                except ValueError: pass
            if valid_years:
                placeholders = ",".join(["%s"] * len(valid_years))
                where_clauses.append(f"YEAR({actual_invoice_date_expr}) IN ({placeholders})")
                params.extend(valid_years)

        # Months filter
        if selected_months:
            month_to_num = {calendar.month_name[i].lower(): i for i in range(1, 13)}
            valid_month_nums = []
            for m in selected_months:
                if not m or str(m).strip().lower() == "all": continue
                sm = str(m).strip().lower()
                if sm in month_to_num: valid_month_nums.append(month_to_num[sm])
                elif sm.isdigit(): valid_month_nums.append(int(sm))
            if valid_month_nums:
                placeholders = ",".join(["%s"] * len(valid_month_nums))
                where_clauses.append(f"MONTH({actual_invoice_date_expr}) IN ({placeholders})")
                params.extend(valid_month_nums)

        # Zone Filter
        if actual_zone and selected_zones:
            valid_zones = []
            for z in selected_zones:
                if not z or str(z).strip().lower() == "all": continue
                sz = str(z).strip()
                valid_zones.append(sz)
                sz_u = sz.upper()
                name_to_code = {
                    "CENTRAL ZONE": "CZ", "EAST": "EZ", "NEPAL": "NP",
                    "NORTH": "NZ", "SOUTH": "SZ", "SOUTH ZONE - II": "TZ",
                    "SOUTH ZONE-II": "TZ", "SOUTH ZONE II": "TZ", "WEST": "WZ"
                }
                code_to_name = {
                    "CZ": "Central Zone", "EZ": "EAST", "NP": "Nepal",
                    "NZ": "NORTH", "SZ": "SOUTH", "TZ": "South Zone - II", "WZ": "WEST"
                }
                if sz_u in name_to_code:
                    valid_zones.append(name_to_code[sz_u])
                if sz_u in code_to_name:
                    valid_zones.append(code_to_name[sz_u])
            valid_zones = list(dict.fromkeys(valid_zones))
            if valid_zones:
                placeholders = ",".join(["%s"] * len(valid_zones))
                where_clauses.append(f"{actual_zone} IN ({placeholders})")
                params.extend(valid_zones)

        # Region Filter
        if actual_region and selected_regions:
            valid_regions = [str(r).strip() for r in selected_regions if r and str(r).strip().lower() != "all"]
            if valid_regions:
                placeholders = ",".join(["%s"] * len(valid_regions))
                where_clauses.append(f"{actual_region} IN ({placeholders})")
                params.extend(valid_regions)

        # Customer Type Filter
        if actual_customer_type_expr and selected_customer_types:
            valid_types = [str(c).strip().upper() for c in selected_customer_types if c and str(c).strip().lower() != "all"]
            if valid_types:
                placeholders = ",".join(["%s"] * len(valid_types))
                where_clauses.append(f"UPPER({actual_customer_type_expr}) IN ({placeholders})")
                params.extend(valid_types)

        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

        month_expr = f"MONTH({actual_invoice_date_expr})"
        year_expr = f"YEAR({actual_invoice_date_expr})"

        query = f"""
            SELECT 
                {month_expr} AS month_num,
                {year_expr} AS year,
                ROUND(SUM({revenue_expr}), 2) AS total_sales
            FROM {from_clause}
            {where_sql}
            GROUP BY {year_expr}, {month_expr}
            ORDER BY year ASC, month_num ASC
        """

        execute_query(cursor, query, params, is_hana=is_hana)
        results = fetchall_dict(cursor)

        for row in results:
            m_num = int(row.get("month_num") or 1)
            m_name = calendar.month_name[m_num] if (1 <= m_num <= 12) else str(row.get("month_name") or "")
            visualization_data.append({
                "month": m_name,
                "sales_value": float(row.get("total_sales") or 0.0),
                "year": str(row.get("year"))
            })

        if visualization_data:
            set_cached_component_data(conn, session_id, "year_wise_sales", {
                "visualization": visualization_data
            }, filter_context)

        return jsonify({
            "seriesKey": "year",
            "title": "Year-wise Sales Comparison",
            "type": "bar_chart",
            "xKey": "month",
            "yKey": "sales_value",
            "visualization": visualization_data
        }), 200

    except Exception as exc:
        # print(f"[Year-wise Sales Comparison] Database query failed: {exc}")
        return jsonify({"status": "error", "message": "Database query failed.", "details": str(exc)}), 500

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 6. Available Years & Filters Metadata Controller
# ─────────────────────────────────────────────────────────────────────────────

def available_years_controller(get_db_connection):
    """
    Fetches distinct years, zones, regions, months, customer types, and construction types
    available for the active session (from SAP HANA views or MySQL synced tables).
    """
    session_id = request.args.get("session_id", "").strip()
    user_id = request.args.get("user_id")

    if not session_id:
        return jsonify({"error": "Missing session_id"}), 400

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None

    years = []
    zones = []
    regions = []
    months = []
    customer_types = []
    construction_types = []

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"error": "Failed to connect to database."}), 500

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )
        cached_res = get_cached_component_data(conn, session_id, "available_years", "all")
        if cached_res and cached_res.get("data"):
            return jsonify(cached_res["data"]), 200

        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        if is_hana:
            cursor = hana_conn.cursor()
            table_columns = get_sap_table_columns(conn, hana_conn, sap_schema, session_id)
            user_db = sap_schema
            all_tables = list(table_columns.keys())
        else:
            try:
                cursor = conn.cursor(dictionary=True)
            except TypeError:
                cursor = conn.cursor()

            cursor.execute("""
                SELECT new_user_db 
                FROM external_db_sync_log 
                WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''
                ORDER BY id DESC LIMIT 1
            """, (session_id,))
            sync_row = cursor.fetchone()

            if not sync_row:
                cursor.execute("""
                    SELECT new_user_db 
                    FROM external_db_sync_log 
                    WHERE new_user_db IS NOT NULL AND new_user_db != ''
                    ORDER BY id DESC LIMIT 1
                """)
                sync_row = cursor.fetchone()

            if not sync_row:
                return jsonify({
                    "status": "success", "years": [], "zones": [], "regions": [],
                    "months": [], "customer_types": [], "construction_types": []
                }), 200

            user_db = sync_row["new_user_db"]
            cursor.execute(f"USE `{user_db}`")
            cursor.execute("SHOW TABLES")
            all_tables = [list(r.values())[0] if isinstance(r, dict) else r[0] for r in cursor.fetchall()]

        # Helper to format qualified table name
        def q_tbl(t): return f'"{user_db}"."{t}"' if is_hana else f"`{user_db}`.`{t}`"

        all_years = set()
        month_set = set()

        # 1. Fetch Years and Months from sales views / tables
        for tbl in all_tables:
            tbl_lower = tbl.lower()
            if any(k in tbl_lower for k in ["dayattribute", "calendar", "target", "budget", "plan"]):
                continue
            if not any(k in tbl_lower for k in ["sales", "currentsales", "saleshistory", "invoice"]):
                continue

            t_name = q_tbl(tbl)
            date_col = get_actual_column_name(cursor, t_name, ["invoice_date", "date", "billing__doc_date", "fkdat"], is_hana=is_hana)
            if date_col:
                try:
                    q_yr = f"SELECT DISTINCT YEAR({date_col}) AS yr FROM {t_name} WHERE {date_col} IS NOT NULL"
                    execute_query(cursor, q_yr, is_hana=is_hana)
                    for r in fetchall_dict(cursor):
                        if r.get("yr") and 2000 <= int(r["yr"]) <= 2100:
                            all_years.add(int(r["yr"]))

                    q_m = f"SELECT DISTINCT MONTH({date_col}) AS m_num FROM {t_name} WHERE {date_col} IS NOT NULL"
                    execute_query(cursor, q_m, is_hana=is_hana)
                    for r in fetchall_dict(cursor):
                        if r.get("m_num"):
                            m_idx = int(r["m_num"])
                            if 1 <= m_idx <= 12:
                                month_set.add(m_idx)
                except Exception as e:
                    # print(f"[Available Years] Date query error for {tbl}: {e}")
                    pass

        if all_years:
            years = sorted(list(all_years))
        if month_set:
            months = [calendar.month_name[m] for m in sorted(list(month_set))]

        # 2. Fetch Zones
        for tbl in all_tables:
            t_name = q_tbl(tbl)
            actual_zone = get_actual_column_name(cursor, t_name, ["name", "p_zone", "zone", "zone_name"], is_hana=is_hana)
            if actual_zone and any(z in tbl.lower() for z in ["zone", "customermaster", "customer"]):
                try:
                    q_z = f"SELECT DISTINCT {actual_zone} as val FROM {t_name} WHERE {actual_zone} IS NOT NULL AND {actual_zone} <> '' ORDER BY val ASC"
                    execute_query(cursor, q_z, is_hana=is_hana)
                    zones = [r["val"] for r in fetchall_dict(cursor) if r.get("val")]
                    if zones: break
                except Exception as e:
                    # print(f"[Available Years] Zone error: {e}")
                    pass

        # 3. Fetch Regions (Prioritize RegionMaster and text names over numeric codes)
        sorted_region_tables = sorted(all_tables, key=lambda t: 0 if "regionmaster" in t.lower() else (1 if "region" in t.lower() else 2))
        for tbl in sorted_region_tables:
            t_name = q_tbl(tbl)
            actual_region = get_actual_column_name(cursor, t_name, ["region_name", "region", "name", "region_code", "regio"], is_hana=is_hana)
            if actual_region and any(r in tbl.lower() for r in ["region", "territory"]):
                try:
                    q_r = f"SELECT DISTINCT {actual_region} as val FROM {t_name} WHERE {actual_region} IS NOT NULL AND {actual_region} <> '' ORDER BY val ASC"
                    execute_query(cursor, q_r, is_hana=is_hana)
                    fetched_regs = [r["val"] for r in fetchall_dict(cursor) if r.get("val")]
                    has_alpha = any(re.search(r'[a-zA-Z]', str(x)) for x in fetched_regs)
                    if fetched_regs and (has_alpha or not regions):
                        regions = fetched_regs
                        if has_alpha:
                            break
                except Exception as e:
                    # print(f"[Available Years] Region error: {e}")
                    pass

        # 4. Fetch Customer Types
        for tbl in all_tables:
            t_name = q_tbl(tbl)
            actual_customer_type = get_actual_column_name(cursor, t_name, ["ch_type", "ktokd", "customer_type", "customer_category", "cust_type", "type"], is_hana=is_hana)
            if actual_customer_type and any(c in tbl.lower() for c in ["customer", "customermaster"]):
                try:
                    q_c = f"SELECT DISTINCT {actual_customer_type} as val FROM {t_name} WHERE {actual_customer_type} IS NOT NULL AND {actual_customer_type} <> '' ORDER BY val ASC"
                    execute_query(cursor, q_c, is_hana=is_hana)
                    customer_types = [r["val"] for r in fetchall_dict(cursor) if r.get("val")]
                    if customer_types: break
                except Exception as e:
                    # print(f"[Available Years] Customer types error: {e}")
                    pass

        # 5. Fetch Construction Types (Mapped: 1,3,4,6 -> Bias; 2,5 -> Radial; else Others)
        try:
            from controllers.sales_by_zone_dashboard_controller import fetch_master_construction_types
            schema_name = sap_schema if is_hana and 'sap_schema' in locals() and sap_schema else (user_db if 'user_db' in locals() and user_db else "")
            construction_types = fetch_master_construction_types(cursor, is_hana, schema_name, user_db)
        except Exception:
            construction_types = [
                {"label": "All", "value": "ALL"},
                {"label": "Radial", "value": "Radial"},
                {"label": "Bias", "value": "Bias"},
                {"label": "Others", "value": "Others"}
            ]

        resp_data = {
            "status": "success",
            "years": years,
            "zones": zones,
            "regions": regions,
            "months": months,
            "customer_types": customer_types,
            "construction_types": construction_types
        }
        set_cached_component_data(conn, session_id, "available_years", resp_data, "all")
        return jsonify(resp_data), 200

    except Exception as exc:
        # print(f"[Available Years] Database query failed: {exc}")
        return jsonify({"status": "error", "message": "Database query failed.", "details": str(exc)}), 500

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 7. Dashboard Filters Controller (Categories, Constructions, TyreTypes)
# ─────────────────────────────────────────────────────────────────────────────

def dashboard_filters_controller(get_db_connection):
    session_id = request.args.get("session_id", "").strip()
    user_id = request.args.get("user_id")

    if not session_id:
        return jsonify({"error": "Missing session_id"}), 400

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None

    filters_data = {
        "categories": [],
        "constructions": [],
        "tyreTypes": [],
        "years": [],
        "months": []
    }

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"status": "success", **filters_data}), 200

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )
        cached_res = get_cached_component_data(conn, session_id, "dashboard_filters", "all")
        if cached_res and cached_res.get("data"):
            return jsonify(cached_res["data"]), 200

        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        if is_hana:
            cursor = hana_conn.cursor()
            table_columns = get_sap_table_columns(conn, hana_conn, sap_schema, session_id)
            user_db = sap_schema
            tables = list(table_columns.keys())
        else:
            try:
                cursor = conn.cursor(dictionary=True)
            except TypeError:
                cursor = conn.cursor()

            cursor.execute("""
                SELECT new_user_db 
                FROM external_db_sync_log 
                WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''
                ORDER BY id DESC LIMIT 1
            """, (session_id,))
            row = cursor.fetchone()

            if not row:
                cursor.execute("""
                    SELECT new_user_db 
                    FROM external_db_sync_log 
                    WHERE new_user_db IS NOT NULL AND new_user_db != ''
                    ORDER BY id DESC LIMIT 1
                """)
                row = cursor.fetchone()

            if not row:
                return jsonify({"status": "success", **filters_data}), 200

            user_db = row["new_user_db"]
            cursor.execute(f"USE `{user_db}`")
            cursor.execute("SHOW TABLES")
            tables = [list(r.values())[0] if isinstance(r, dict) else r[0] for r in cursor.fetchall()]

        def q_tbl(t): return f'"{user_db}"."{t}"' if is_hana else f"`{user_db}`.`{t}`"

        # 1. Categories
        for tbl in tables:
            if "category" in tbl.lower():
                t_name = q_tbl(tbl)
                code_col = get_actual_column_name(cursor, t_name, ["cat_code", "category_code", "code"], is_hana=is_hana)
                desc_col = get_actual_column_name(cursor, t_name, ["cat_desc", "category_name", "category"], is_hana=is_hana)
                if code_col and desc_col:
                    try:
                        q_cat = f"SELECT DISTINCT {code_col} as val_code, {desc_col} as val_label FROM {t_name} WHERE {desc_col} IS NOT NULL AND {desc_col} != '' ORDER BY val_label ASC"
                        execute_query(cursor, q_cat, is_hana=is_hana)
                        res = [{"value": r["val_code"], "label": r["val_label"]} for r in fetchall_dict(cursor) if r.get("val_label")]
                        if res:
                            filters_data["categories"] = res
                            break
                    except Exception as e:
                        # print(f"[Filters] Categories error for {tbl}: {e}")
                        pass

        if not filters_data["categories"]:
            for tbl in tables:
                t_name = q_tbl(tbl)
                cat = get_actual_column_name(cursor, t_name, ["cat_desc", "catg", "prd_cat", "product_category", "category", "product_type"], is_hana=is_hana)
                if cat:
                    try:
                        q_cat = f"SELECT DISTINCT {cat} as val FROM {t_name} WHERE {cat} IS NOT NULL AND {cat} != '' ORDER BY val ASC"
                        execute_query(cursor, q_cat, is_hana=is_hana)
                        res = [{"value": r["val"], "label": r["val"]} for r in fetchall_dict(cursor) if r.get("val")]
                        if res:
                            filters_data["categories"] = res
                            break
                    except Exception as e:
                        # print(f"[Filters] Categories fallback error: {e}")
                        pass

        # 2. Constructions
        construction_labels = {
            1: "Bias", 2: "Radial", 3: "Tubeless Bias", 4: "Tubeless Radial",
            5: "Radial (Tube Type)", 6: "Radial (Tubeless)", 7: "Solid / OTR"
        }
        for tbl in tables:
            t_name = q_tbl(tbl)
            const = get_actual_column_name(cursor, t_name, ["constuction", "construction_type", "construction"], is_hana=is_hana)
            if const:
                try:
                    q_con = f"SELECT DISTINCT {const} as val FROM {t_name} WHERE {const} IS NOT NULL AND {const} != '' ORDER BY val ASC"
                    execute_query(cursor, q_con, is_hana=is_hana)
                    res = []
                    for r in fetchall_dict(cursor):
                        raw_val = r["val"]
                        try:
                            val_int = int(raw_val)
                            lbl = construction_labels.get(val_int, f"Type {raw_val}")
                        except (ValueError, TypeError):
                            lbl = str(raw_val)
                        res.append({"value": raw_val, "label": lbl})
                    if res:
                        filters_data["constructions"] = res
                        break
                except Exception as e:
                    # print(f"[Filters] Constructions error: {e}")
                    pass

        # 3. Tyre Types
        for tbl in tables:
            if "category" in tbl.lower():
                t_name = q_tbl(tbl)
                code_col = get_actual_column_name(cursor, t_name, ["cat_code", "category_code", "code"], is_hana=is_hana)
                desc_col = get_actual_column_name(cursor, t_name, ["cat_desc", "category_name", "category"], is_hana=is_hana)
                if desc_col:
                    try:
                        q_tyre = f"SELECT DISTINCT {code_col or desc_col} as val_code, {desc_col} as val_label FROM {t_name} WHERE {desc_col} IS NOT NULL AND {desc_col} != '' ORDER BY val_label ASC"
                        execute_query(cursor, q_tyre, is_hana=is_hana)
                        res = [{"value": r["val_code"], "label": r["val_label"]} for r in fetchall_dict(cursor) if r.get("val_label")]
                        if res:
                            filters_data["tyreTypes"] = res
                            break
                    except Exception as e:
                        # print(f"[Filters] Tyre types error: {e}")
                        pass

        if not filters_data["tyreTypes"]:
            for tbl in tables:
                t_name = q_tbl(tbl)
                tyre = get_actual_column_name(cursor, t_name, ["tyre_type", "vehicle_type", "tyre_type_name"], is_hana=is_hana)
                if tyre:
                    try:
                        q_tyre = f"SELECT DISTINCT {tyre} as val FROM {t_name} WHERE {tyre} IS NOT NULL AND {tyre} != '' ORDER BY val ASC"
                        execute_query(cursor, q_tyre, is_hana=is_hana)
                        res = [{"value": r["val"], "label": r["val"]} for r in fetchall_dict(cursor) if r.get("val")]
                        if res:
                            filters_data["tyreTypes"] = res
                            break
                    except Exception as e:
                        # print(f"[Filters] Tyre fallback error: {e}")
                        pass

        # 4. Years and Months
        all_years = set()
        month_set = set()
        for tbl in tables:
            tbl_lower = tbl.lower()
            if any(k in tbl_lower for k in ["dayattribute", "calendar", "target", "budget", "plan"]):
                continue
            if not any(k in tbl_lower for k in ["sales", "invoice", "currentsales", "saleshistory"]):
                continue

            t_name = q_tbl(tbl)
            date_col = get_actual_column_name(cursor, t_name, ["invoice_date", "date", "billing__doc_date", "fkdat"], is_hana=is_hana)
            if date_col:
                try:
                    q_y = f"SELECT DISTINCT YEAR({date_col}) as yr FROM {t_name} WHERE {date_col} IS NOT NULL"
                    execute_query(cursor, q_y, is_hana=is_hana)
                    for r in fetchall_dict(cursor):
                        if r.get("yr") and 2000 <= int(r["yr"]) <= 2100:
                            all_years.add(int(r["yr"]))

                    q_m = f"SELECT DISTINCT MONTH({date_col}) as m_num FROM {t_name} WHERE {date_col} IS NOT NULL"
                    execute_query(cursor, q_m, is_hana=is_hana)
                    for r in fetchall_dict(cursor):
                        if r.get("m_num"):
                            m_idx = int(r["m_num"])
                            if 1 <= m_idx <= 12:
                                month_set.add(m_idx)
                except Exception as e:
                    # print(f"[Filters] Date error: {e}")
                    pass

        if all_years:
            filters_data["years"] = sorted(list(all_years))
        if month_set:
            filters_data["months"] = [calendar.month_name[m] for m in sorted(list(month_set))]

        filt_payload = {"status": "success", **filters_data}
        if any(filters_data.values()):
            set_cached_component_data(conn, session_id, "dashboard_filters", filt_payload, "all")
        return jsonify(filt_payload), 200

    except Exception as exc:
        # print(f"[Dashboard Filters] query failed: {exc}")
        return jsonify({"status": "success", **filters_data}), 200

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


# ─────────────────────────────────────────────────────────────────────────────
# 8. Default Dashboard Metrics Controller (16 Executive KPI Metrics)
# ─────────────────────────────────────────────────────────────────────────────

def default_dashboard_metrics_controller(get_db_connection):
    """
    Fetches the 16 executive summary metrics for the right-side dashboard panels.
    Supports live SAP HANA calculation views and MySQL synced databases.
    """
    data = request.json or {}
    session_id = data.get("session_id", "").strip()
    user_id = data.get("user_id")
    force_refresh = bool(data.get("force_refresh", False))

    year_param = data.get("year")
    month_param = data.get("month")
    months_param = data.get("months") or data.get("selected_months")
    start_date = data.get("start_date")
    end_date = data.get("end_date")
    zone_param = data.get("zone")
    region_param = data.get("region")
    territory_param = data.get("territory")

    # Clean filter params
    if str(year_param).strip().upper() in ("ALL", "", "NONE", "NULL"):
        year_param = None
    if str(month_param).strip().upper() in ("ALL", "", "NONE", "NULL"):
        month_param = None
    if str(start_date).strip() in ("", "None", "null"):
        start_date = None
    if str(end_date).strip() in ("", "None", "null"):
        end_date = None
    if str(zone_param).strip().upper() in ("ALL", "", "NONE", "NULL"):
        zone_param = None
    if str(region_param).strip().upper() in ("ALL", "", "NONE", "NULL"):
        region_param = None
    if str(territory_param).strip().upper() in ("ALL", "", "NONE", "NULL"):
        territory_param = None

    cleaned_months = []
    if months_param:
        if isinstance(months_param, (list, tuple, set)):
            cleaned_months = [int(m) for m in months_param if str(m).strip().isdigit()]
        elif isinstance(months_param, str):
            cleaned_months = [int(m.strip()) for m in months_param.split(",") if m.strip().isdigit()]
    elif month_param and str(month_param).strip().isdigit():
        cleaned_months = [int(month_param)]
    cleaned_months = sorted(list(set(cleaned_months)))

    is_filtered = bool(year_param or cleaned_months or start_date or end_date or zone_param or region_param or territory_param)
    months_ctx = "-".join(str(m) for m in cleaned_months) if cleaned_months else "all"
    geo_ctx = f"geo_{zone_param or 'all'}_{region_param or 'all'}_{territory_param or 'all'}"
    filter_context = f"{geo_ctx}_filter_{year_param or 'all'}_{months_ctx}_{start_date or 'none'}_{end_date or 'none'}_v6" if is_filtered else "all"

    conn = None
    hana_conn = None
    tunnel = None
    cursor = None

    metrics_data = {
        "metric_1": {"label": "Total Sales Revenue", "value": "N/A", "subtext": "No data available"},
        "metric_2": {"label": "Top Performing Tyre", "value": "N/A", "subtext": "No data available"},
        "metric_3": {"label": "Leading Region", "value": "N/A", "subtext": "No data available"},
        "metric_4": {"label": "Year-over-Year Growth", "value": "N/A", "subtext": "No data available"},
        "metric_5": {"label": "Achievement", "value": "N/A", "subtext": "Current achievement"},
        "metric_6": {"label": "Sales Target", "value": "N/A", "subtext": "Target sales"},
        "metric_7": {"label": "Sales Actual", "value": "N/A", "subtext": "Actual sales"},
        "metric_10": {"label": "Billing Scope", "value": "N/A", "subtext": "Billing scope"},
        "metric_11": {"label": "Dealer Spread", "value": "N/A", "subtext": "Dealer spread"},
        "metric_15": {"label": "New Dealer", "value": "N/A", "subtext": "New dealers"},
        "metric_16": {"label": "Attrition", "value": "N/A", "subtext": "Attrition count"}
    }

    try:
        conn = get_db_connection()
        if not conn:
            return jsonify({"error": "Failed to connect to database."}), 500

        # Dynamically resolve user hierarchy boundary if user_id is provided
        user_rank_id = None
        user_assigned_zone = None
        user_assigned_region = None
        user_assigned_territory = None

        if user_id:
            try:
                cur_h = _get_dict_cursor(conn)
                cur_h.execute("""
                    SELECT zone_code, region_code, territory_code, rank_id
                    FROM user_hierarchy_access
                    WHERE user_id = %s
                    LIMIT 1
                """, (user_id,))
                h_row = cur_h.fetchone()
                cur_h.close()
                if h_row:
                    user_rank_id = int(h_row.get("rank_id") or 4)
                    z = h_row.get("zone_code") if isinstance(h_row, dict) else h_row[0]
                    r = h_row.get("region_code") if isinstance(h_row, dict) else h_row[1]
                    t = h_row.get("territory_code") if isinstance(h_row, dict) else h_row[2]
                    if z and str(z).strip().upper() not in ("ALL", "NONE", "NULL", ""):
                        user_assigned_zone = str(z).strip()
                    if r and str(r).strip().upper() not in ("ALL", "NONE", "NULL", ""):
                        user_assigned_region = str(r).strip()
                    if t and str(t).strip().upper() not in ("ALL", "NONE", "NULL", ""):
                        user_assigned_territory = str(t).strip()
                    if not zone_param and user_assigned_zone:
                        zone_param = user_assigned_zone
                    if not region_param and user_assigned_region:
                        region_param = user_assigned_region
                    if not territory_param and user_assigned_territory:
                        territory_param = user_assigned_territory
            except Exception:
                pass

        ZONE_CODE_MAP = {
            "CENTRAL ZONE": "CZ", "CZ": "CZ",
            "EAST ZONE": "EZ", "EZ": "EZ",
            "NORTH ZONE": "NZ", "NZ": "NZ",
            "SOUTH ZONE I": "SZ", "SZ": "SZ", "SOUTH ZONE": "SZ",
            "SOUTH ZONE II": "TZ", "TZ": "TZ",
            "WEST ZONE": "WZ", "WZ": "WZ"
        }
        ZONE_NAME_MAP = {
            "CZ": "Central Zone", "CENTRAL ZONE": "Central Zone",
            "EZ": "East Zone", "EAST ZONE": "East Zone",
            "NZ": "North Zone", "NORTH ZONE": "North Zone",
            "SZ": "South Zone I", "SOUTH ZONE I": "South Zone I", "SOUTH ZONE": "South Zone I",
            "TZ": "South Zone II", "SOUTH ZONE II": "South Zone II",
            "WZ": "West Zone", "WEST ZONE": "West Zone"
        }

        norm_zone_code = ZONE_CODE_MAP.get(zone_param.upper(), zone_param) if zone_param else None
        norm_zone_name = ZONE_NAME_MAP.get(zone_param.upper(), ZONE_NAME_MAP.get(norm_zone_code, zone_param)) if zone_param else None

        is_geo_restricted = bool(
            (user_rank_id and user_rank_id > 1 and (user_assigned_zone or user_assigned_region or user_assigned_territory))
            or (zone_param and str(zone_param).strip().upper() not in ("ALL", "NONE", "NULL", ""))
            or (region_param and str(region_param).strip().upper() not in ("ALL", "NONE", "NULL", ""))
            or (territory_param and str(territory_param).strip().upper() not in ("ALL", "NONE", "NULL", ""))
        )
        if is_geo_restricted:
            is_filtered = True
            geo_ctx = f"geo_{zone_param or 'all'}_{region_param or 'all'}_{territory_param or 'all'}"
            filter_context = f"{geo_ctx}_filter_{year_param or 'all'}_{months_ctx}_{start_date or 'none'}_{end_date or 'none'}_v6"

        from helper.dashboard_cache_service import (
            get_cached_component_data,
            set_cached_component_data,
            make_filter_context,
            ensure_key_metrics_table,
            get_dashboard_key_metrics,
            save_dashboard_key_metrics
        )

        if not session_id:
            try:
                cur_ws = _get_dict_cursor(conn)
                cur_ws.execute("SELECT session_id FROM workspaces WHERE session_id IS NOT NULL AND session_id != '' ORDER BY id ASC LIMIT 1")
                ws_row = cur_ws.fetchone()
                if ws_row and ws_row.get("session_id"):
                    session_id = ws_row["session_id"]
                cur_ws.close()
            except Exception:
                pass

        # Check dedicated dashboard_key_metrics table first (for default un-filtered state)
        ensure_key_metrics_table(conn)
        if not force_refresh and not is_filtered:
            km_res = get_dashboard_key_metrics(conn, session_id)
            if km_res and km_res.get("data") and "metric_8" not in km_res["data"] and "metric_12" not in km_res["data"]:
                return jsonify({
                    "status": "success",
                    "source": "dashboard_key_metrics",
                    "data": km_res["data"],
                    "_cached": True,
                    "_last_synced_at": km_res.get("_last_synced_at")
                }), 200

            cached_res = get_cached_component_data(conn, session_id, "key_metrics", "all")
            if cached_res and cached_res.get("data") and "metric_8" not in cached_res["data"] and "metric_12" not in cached_res["data"]:
                return jsonify({
                    "status": "success",
                    "source": "dashboard_cached_metrics",
                    "data": cached_res["data"],
                    "_cached": True,
                    "_last_synced_at": cached_res.get("_last_synced_at")
                }), 200

        # Check cached_component_data for filtered query
        if not force_refresh and is_filtered:
            cached_res = get_cached_component_data(conn, session_id, "key_metrics", filter_context)
            if cached_res and cached_res.get("data") and "metric_8" not in cached_res["data"] and "metric_12" not in cached_res["data"]:
                return jsonify({
                    "status": "success",
                    "source": "dashboard_cached_metrics",
                    "data": cached_res["data"],
                    "_cached": True,
                    "_last_synced_at": cached_res.get("_last_synced_at")
                }), 200

        # Build dynamic date condition based on filter
        m_names = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        if start_date and end_date:
            date_cond = f"t.\"invoice_date\" >= '{start_date}' AND t.\"invoice_date\" <= '{end_date}'"
            filter_subtext = f"{start_date} to {end_date}"
        elif year_param and cleaned_months:
            yr_num_lbl = int(year_param)
            if len(cleaned_months) == 1:
                date_cond = f"YEAR(t.\"invoice_date\") = {yr_num_lbl} AND MONTH(t.\"invoice_date\") = {cleaned_months[0]}"
                m_idx = cleaned_months[0]
                m_lbl = m_names[m_idx] if 0 < m_idx < len(m_names) else str(m_idx)
                disp_yr = yr_num_lbl + 1 if m_idx in (1, 2, 3) else yr_num_lbl
                filter_subtext = f"{m_lbl} {disp_yr}"
            else:
                months_in = ", ".join(str(m) for m in cleaned_months)
                date_cond = f"YEAR(t.\"invoice_date\") = {yr_num_lbl} AND MONTH(t.\"invoice_date\") IN ({months_in})"
                month_labels = [m_names[m] for m in cleaned_months if 0 < m < len(m_names)]
                disp_yr = yr_num_lbl + 1 if all(m in (1, 2, 3) for m in cleaned_months) else yr_num_lbl
                if cleaned_months == [4, 5, 6]:
                    filter_subtext = f"Q1 (Apr-Jun) {yr_num_lbl}"
                elif cleaned_months == [7, 8, 9]:
                    filter_subtext = f"Q2 (Jul-Sep) {yr_num_lbl}"
                elif cleaned_months == [10, 11, 12]:
                    filter_subtext = f"Q3 (Oct-Dec) {yr_num_lbl}"
                elif cleaned_months == [1, 2, 3]:
                    filter_subtext = f"Q4 (Jan-Mar) {yr_num_lbl + 1}"
                else:
                    filter_subtext = f"{', '.join(month_labels[:3])}{'...' if len(month_labels) > 3 else ''} {disp_yr}"
        elif year_param:
            date_cond = f"YEAR(t.\"invoice_date\") = {int(year_param)}"
            filter_subtext = f"Year {year_param}"
        elif cleaned_months:
            months_in = ", ".join(str(m) for m in cleaned_months)
            date_cond = f"MONTH(t.\"invoice_date\") IN ({months_in})"
            month_labels = [m_names[m] for m in cleaned_months if 0 < m < len(m_names)]
            filter_subtext = f"Months: {', '.join(month_labels[:3])}"
        else:
            date_cond = "t.\"invoice_date\" >= '2020-01-01'"
            filter_subtext = None

        if not session_id:
            return jsonify({"error": "Missing session_id"}), 400

        import time
        start_calc_t = time.time()

        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        is_hana = bool(hana_conn)

        table_columns = {}
        user_db = None

        if is_hana:
            cursor = hana_conn.cursor()
            user_db = sap_schema
            table_columns = get_sap_table_columns(conn, hana_conn, user_db, session_id)
            # Upgrade date_cond to use SAP HANA REP_MONTH / FIN_YEAR from ZITR_DayAttribute_01_TR
            if start_date and end_date:
                pass
            elif year_param and cleaned_months:
                yr_int = int(year_param)
                ym_in = ", ".join(
                    f"'{yr_int if m >= 4 else yr_int + 1}{str(m).zfill(2)}'"
                    for m in cleaned_months
                )
                date_cond = (
                    f't."invoice_date" IN (SELECT "Date_" FROM "{user_db}"."ZITR_DayAttribute_01_TR" '
                    f'WHERE CAST("FIN_YEAR" AS INT) = {yr_int} AND CAST("REP_MONTH" AS VARCHAR) IN ({ym_in}))'
                )
            elif year_param:
                from helper.sales_filter_helper import get_rep_year_bounds
                rep_s, rep_e = get_rep_year_bounds(cursor, user_db, int(year_param))
                if rep_s and rep_e:
                    date_cond = f"t.\"invoice_date\" >= '{rep_s}' AND t.\"invoice_date\" <= '{rep_e}'"
                elif rep_s:
                    date_cond = f"t.\"invoice_date\" >= '{rep_s}'"
            elif cleaned_months:
                months_in = ", ".join(str(m) for m in cleaned_months)
                date_cond = f't."invoice_date" IN (SELECT "Date_" FROM "{user_db}"."ZITR_DayAttribute_01_TR" WHERE CAST(SUBSTRING(CAST("REP_MONTH" AS VARCHAR), 5, 2) AS INT) IN ({months_in}))'
        else:
            cursor = _get_dict_cursor(conn)

            cursor.execute("""
                SELECT new_user_db, table_name 
                FROM external_db_sync_log 
                WHERE session_id=%s 
                  AND new_user_db IS NOT NULL 
                  AND new_user_db != ''
                  AND table_name IS NOT NULL
                ORDER BY id DESC LIMIT 1
            """, (session_id,))
            sync_row = cursor.fetchone()

            if not sync_row:
                # print(f"[Default Metrics] No dynamic table found for session {session_id}")
                return jsonify({"status": "success", "data": metrics_data}), 200

            user_db = sync_row["new_user_db"] if isinstance(sync_row, dict) else sync_row[0]
            cursor.execute(f"USE `{user_db}`")
            cursor.execute("SHOW TABLES")
            db_tables = [list(r.values())[0] if isinstance(r, dict) else r[0] for r in cursor.fetchall()]

            for tbl in db_tables:
                try:
                    cursor.execute(f"DESCRIBE `{tbl}`")
                    cols = cursor.fetchall()
                    table_columns[tbl] = {
                        (c["Field"] if isinstance(c, dict) else c[0]).lower().replace(' ', '').replace('_', ''): 
                        (c["Field"] if isinstance(c, dict) else c[0]) 
                        for c in cols
                    }
                except Exception as e:
                    # print(f"[Default Metrics] Describe table {tbl} failed: {e}")
                    pass

        def check_col(cols_dict, opts_list):
            if not cols_dict:
                return None
            for opt in opts_list:
                clean_opt = opt.lower().replace(' ', '').replace('_', '')
                if clean_opt in cols_dict:
                    return cols_dict[clean_opt]
            return None

        def find_table(candidates):
            for cand in candidates:
                clean_cand = cand.lower().replace('_', '').replace('-', '')
                for tbl in table_columns.keys():
                    clean_tbl = tbl.lower().replace('_', '').replace('-', '')
                    if clean_cand in clean_tbl:
                        return tbl
            return None

        def q_tbl(t): return f'"{user_db}"."{t}"' if is_hana else f"`{user_db}`.`{t}`"
        def q_col(alias, c): return f'{alias}."{c}"' if is_hana else f'{alias}.`{c}`'
        def q_name(n): return f'"{n}"' if is_hana else f"`{n}`"

        # Identify SAP & Legacy Tables
        curr_sales_tbl = find_table(["zpvfsdcurrentsales", "currentsales", "current_sales"])
        hist_sales_tbl = find_table(["zpvfsdsaleshistory", "saleshistory", "sales_history"])
        sales_data_tbl = find_table(["salesdata", "sales_data"])
        cust_tbl = find_table(["zivfcustomermaster", "customermaster", "customer"])
        terr_tbl = find_table(["zivfterritorymaster", "territorymaster", "territory"])
        reg_tbl = find_table(["zivfregionmaster", "regionmaster", "region"])
        zone_tbl = find_table(["zivfzonemaster", "zonemaster", "zone"])
        sku_tbl = find_table(["zivrskumaster", "skumaster", "materialmaster", "material", "sku"])
        cat_tbl = find_table(["catgmaster", "catg_master", "catg", "zivfcategorymaster", "categorymaster", "category"])
        tyre_tbl = find_table(["tyretypemaster", "tyretype"])
        day_attr_tbl = find_table(["zitrdayattribute", "dayattribute", "day_attribute"])
        target_tbl = find_table(["zivfsdsalesplantarget", "salestarget", "sales_target", "target", "budget", "sales_plan"])
        canc_tbl = find_table(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled_sales_invoice", "cancelled"])

        can_filter = ""
        can_null = ""
        # On SAP HANA, skip joining ZPVF_SD_CancelledSalesInvoice_01_TR on default metrics
        # as indicator_cancel is already on fact views and 30M row string join causes GLOBAL_ALLOCATION_LIMIT
        if canc_tbl and not is_hana:
            s_inv = check_col(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
            s_plant = check_col(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["plant", "werks"]) or "plant"
            s_fkart = check_col(table_columns.get(curr_sales_tbl or hist_sales_tbl or sales_data_tbl, {}), ["fkart", "billing_type"]) or "fkart"
            c_inv = check_col(table_columns.get(canc_tbl, {}), ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
            c_plant = check_col(table_columns.get(canc_tbl, {}), ["plant", "werks"]) or "plant"
            c_fkart = check_col(table_columns.get(canc_tbl, {}), ["fkart", "billing_type"]) or "fkart"
            c_dist = check_col(table_columns.get(canc_tbl, {}), ["distribution_channel", "vtweg"]) or "distribution_channel"

            can_filter = f"LEFT JOIN {q_tbl(canc_tbl)} can ON s.{q_name(s_inv)} = can.{q_name(c_inv)} AND s.{q_name(s_plant)} = can.{q_name(c_plant)} AND s.{q_name(s_fkart)} = can.{q_name(c_fkart)}"
            can_null = f"AND can.{q_name(c_inv)} IS NULL"

        def build_aligned_union(curr_t, hist_t, c_curr_expr, c_hist_expr):
            curr_map = table_columns.get(curr_t, {})
            hist_map = table_columns.get(hist_t, {})
            common_cols = []
            for clean_k, c_n in curr_map.items():
                if clean_k in hist_map:
                    common_cols.append((c_n, hist_map[clean_k]))
            if not common_cols:
                return f"(SELECT * FROM {q_tbl(curr_t)} {c_curr_expr} UNION ALL SELECT * FROM {q_tbl(hist_t)} {c_hist_expr})"
            c_proj = ", ".join([f'c.{q_name(c[0])} AS {q_name(c[0])}' for c in common_cols])
            h_proj = ", ".join([f'h.{q_name(c[1])} AS {q_name(c[0])}' for c in common_cols])
            return f"(SELECT {c_proj} FROM {q_tbl(curr_t)} c {c_curr_expr} UNION ALL SELECT {h_proj} FROM {q_tbl(hist_t)} h {c_hist_expr})"

        cancel_expr_curr = ""
        cancel_expr_hist = ""
        if curr_sales_tbl:
            c_curr = check_col(table_columns[curr_sales_tbl], ["indicator_cancel", "cancel", "fksto"])
            d_curr = check_col(table_columns[curr_sales_tbl], ["distribution_channel", "vtweg"])
            curr_conds = []
            if c_curr: curr_conds.append(f"({q_name(c_curr)} IS NULL OR {q_name(c_curr)} NOT IN ('X', 'Y', '1'))")
            if d_curr:
                curr_conds.append(f"(TRIM(CAST({q_name(d_curr)} AS NVARCHAR(20))) IN ('10', '010', '1'))" if is_hana else f"({q_name(d_curr)} = 10 OR {q_name(d_curr)} = '10')")
            cancel_expr_curr = ("WHERE " + " AND ".join(curr_conds)) if curr_conds else ""

        if hist_sales_tbl:
            c_hist = check_col(table_columns[hist_sales_tbl], ["indicator_cancel", "cancel", "fksto"])
            d_hist = check_col(table_columns[hist_sales_tbl], ["distribution_channel", "vtweg"])
            hist_conds = []
            if c_hist: hist_conds.append(f"({q_name(c_hist)} IS NULL OR {q_name(c_hist)} NOT IN ('X', 'Y', '1'))")
            if d_hist:
                hist_conds.append(f"(TRIM(CAST({q_name(d_hist)} AS NVARCHAR(20))) IN ('10', '010', '1'))" if is_hana else f"({q_name(d_hist)} = 10 OR {q_name(d_hist)} = '10')")
            cancel_expr_hist = ("WHERE " + " AND ".join(hist_conds)) if hist_conds else ""

        if is_hana and curr_sales_tbl and hist_sales_tbl:
            # Both SAP calculation views present: Combine into unified lifetime sales view
            curr_c = table_columns.get(curr_sales_tbl, {})
            hist_c = table_columns.get(hist_sales_tbl, {})

            c_rev = check_col(curr_c, ["ndp_value", "ndp", "ndp_inr"]) or "NDP_VALUE"
            h_rev = check_col(hist_c, ["ndp_value", "ndp", "ndp_inr"]) or "NDP_VALUE"

            c_date = check_col(curr_c, ["invoice_date", "date", "fkdat"]) or "invoice_date"
            h_date = check_col(hist_c, ["invoice_date", "date", "fkdat"]) or "invoice_date"

            c_cust = check_col(curr_c, ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
            h_cust = check_col(hist_c, ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"

            c_sku = check_col(curr_c, ["sku", "material", "matnr"]) or "SKU"
            h_sku = check_col(hist_c, ["sku", "material", "matnr"]) or "SKU"

            c_plt = check_col(curr_c, ["plant", "werks"]) or "plant"
            h_plt = check_col(hist_c, ["plant", "werks"]) or "plant"

            c_qty = check_col(curr_c, ["tyre_quantity", "quantity", "menge"]) or "Tyre_Quantity"
            h_qty = check_col(hist_c, ["tyre_quantity", "quantity", "menge"]) or "Tyre_Quantity"

            # In CurrentSales, dynamically eliminate duplicate handoff records on boundary date from SalesHistory
            boundary_date = None
            try:
                execute_query(cursor, f'SELECT MAX("{h_date}") AS max_h FROM {q_tbl(hist_sales_tbl)}', is_hana=is_hana)
                b_row = fetchone_dict(cursor)
                if b_row and b_row.get("max_h"):
                    boundary_date = str(b_row["max_h"])[:10]
            except Exception as b_err:
                # print(f"[Default Metrics] Boundary date query fallback: {b_err}")
                pass
            if not boundary_date:
                boundary_date = "2026-09-27"

            curr_where = cancel_expr_curr.replace('WHERE', 'WHERE 1=1 AND') if cancel_expr_curr else "WHERE 1=1"
            curr_where += f' AND "{c_date}" > \'{boundary_date}\''

            hist_where = cancel_expr_hist.replace('WHERE', 'WHERE 1=1 AND') if cancel_expr_hist else "WHERE 1=1"

            sales_from = f"""(
                SELECT 
                    "{h_rev}" AS "invoice_value",
                    "{h_date}" AS "invoice_date",
                    "{h_cust}" AS "dealer_code",
                    "{h_sku}" AS "SKU",
                    "{h_plt}" AS "plant",
                    "{h_qty}" AS "Tyre_Quantity"
                FROM {q_tbl(hist_sales_tbl)}
                {hist_where}
                UNION ALL
                SELECT 
                    "{c_rev}" AS "invoice_value",
                    "{c_date}" AS "invoice_date",
                    "{c_cust}" AS "dealer_code",
                    "{c_sku}" AS "SKU",
                    "{c_plt}" AS "plant",
                    "{c_qty}" AS "Tyre_Quantity"
                FROM {q_tbl(curr_sales_tbl)}
                {curr_where}
            ) s"""

            sales_cols = {
                "invoicevalue": "invoice_value",
                "invoicedate": "invoice_date",
                "dealercode": "dealer_code",
                "sku": "SKU",
                "plant": "plant",
                "tyrequantity": "Tyre_Quantity"
            }
            primary_sales_tbl = hist_sales_tbl
        elif curr_sales_tbl and hist_sales_tbl:
            aligned_u = build_aligned_union(curr_sales_tbl, hist_sales_tbl, cancel_expr_curr, cancel_expr_hist)
            sales_from = f"(SELECT s.* FROM {aligned_u} s {can_filter} WHERE 1=1 {can_null}) s"
            sales_cols = table_columns.get(curr_sales_tbl) or table_columns.get(hist_sales_tbl) or {}
            primary_sales_tbl = curr_sales_tbl
        elif curr_sales_tbl:
            sales_from = f"(SELECT s.* FROM {q_tbl(curr_sales_tbl)} s {can_filter} {cancel_expr_curr.replace('WHERE', 'WHERE 1=1 AND')} {can_null}) s"
            sales_cols = table_columns.get(curr_sales_tbl, {})
            primary_sales_tbl = curr_sales_tbl
        elif hist_sales_tbl:
            sales_from = f"(SELECT s.* FROM {q_tbl(hist_sales_tbl)} s {can_filter} {cancel_expr_hist.replace('WHERE', 'WHERE 1=1 AND')} {can_null}) s"
            sales_cols = table_columns.get(hist_sales_tbl, {})
            primary_sales_tbl = hist_sales_tbl
        elif sales_data_tbl:
            sales_from = f"{q_tbl(sales_data_tbl)} s"
            sales_cols = table_columns.get(sales_data_tbl, {})
            primary_sales_tbl = sales_data_tbl
        else:
            found_tbl = list(table_columns.keys())[0] if table_columns else "sales"
            for tbl, cols in table_columns.items():
                if check_col(cols, ["invoice_value", "ndp_value", "invoice_value_inr", "taxable_value"]):
                    found_tbl = tbl
                    break
            sales_from = f"{q_tbl(found_tbl)} s"
            sales_cols = table_columns.get(found_tbl, {})
            primary_sales_tbl = found_tbl

        real_revenue_col = check_col(sales_cols, ["ndp_value", "ndp", "ndp_inr", "invoice_value", "taxable_value"])
        has_revenue = bool(real_revenue_col)

        # MySQL / single-table geo-filtering wrapper for sales_from
        sales_cust_c = check_col(sales_cols, ["customer", "dealercode", "dealer_code", "kunnr"]) or "customer"
        cust_pk = check_col(table_columns.get(cust_tbl, {}), ["kunnr", "customer", "dealercode"]) or "kunnr" if cust_tbl else None
        cust_terr = check_col(table_columns.get(cust_tbl, {}), ["territory", "bzirk", "territory_code"]) if cust_tbl else None
        t_code = check_col(table_columns.get(terr_tbl, {}), ["territory_code", "bzirk", "territory"]) or "territory_code" if terr_tbl else None
        t_name = check_col(table_columns.get(terr_tbl, {}), ["territory_name", "name"]) if terr_tbl else None
        terr_reg = check_col(table_columns.get(terr_tbl, {}), ["region_code", "regio", "region", "area"]) if terr_tbl else None
        r_code = check_col(table_columns.get(reg_tbl, {}), ["region", "region_code", "regio"]) or "region" if reg_tbl else None
        r_name = check_col(table_columns.get(reg_tbl, {}), ["region_name", "name"]) if reg_tbl else None
        reg_zone = check_col(table_columns.get(reg_tbl, {}), ["zone", "zone_code", "p_zone"]) if reg_tbl else None
        z_code = check_col(table_columns.get(zone_tbl, {}), ["zone_code", "p_zone", "zone"]) or "zone_code" if zone_tbl else None
        z_name = check_col(table_columns.get(zone_tbl, {}), ["zone_name", "name"]) if zone_tbl else None

        # Dynamically resolve zone code and zone name from master view (e.g. ZIVF_ZoneMaster_01_TR)
        if zone_tbl and zone_param and z_code:
            try:
                name_col_sql = f", {q_name(z_name)}" if z_name else ""
                execute_query(cursor, f"SELECT {q_name(z_code)} AS zc {name_col_sql} FROM {q_tbl(zone_tbl)}", is_hana=is_hana)
                for _zr in fetchall_dict(cursor):
                    _zc = str(_zr.get("zc") or _zr.get("z_code") or _zr.get("P_ZONE") or "").strip()
                    _zn = str((_zr.get(z_name) if z_name else None) or _zr.get("NAME") or _zr.get("zone_name") or _zc).strip()
                    if zone_param.strip().upper() in (_zc.upper(), _zn.upper()):
                        norm_zone_code = _zc
                        norm_zone_name = _zn
                        break
            except Exception:
                pass

        if not is_hana and is_geo_restricted and cust_tbl:
            geo_joins = f" JOIN {q_tbl(cust_tbl)} cm_geo ON (s.{q_name(sales_cust_c)} = cm_geo.{q_name(cust_pk)})"
            geo_wheres = []

            if terr_tbl and cust_terr:
                geo_joins += f" JOIN {q_tbl(terr_tbl)} tm_geo ON cm_geo.{q_name(cust_terr)} = tm_geo.{q_name(t_code)}"
                if territory_param:
                    if t_name:
                        geo_wheres.append(f"(tm_geo.{q_name(t_code)} = '{territory_param}' OR UPPER(TRIM(tm_geo.{q_name(t_name)})) = UPPER(TRIM('{territory_param}')))")
                    else:
                        geo_wheres.append(f"tm_geo.{q_name(t_code)} = '{territory_param}'")

                if reg_tbl and terr_reg:
                    geo_joins += f" JOIN {q_tbl(reg_tbl)} rm_geo ON tm_geo.{q_name(terr_reg)} = rm_geo.{q_name(r_code)}"
                    if region_param:
                        if r_name:
                            geo_wheres.append(f"(UPPER(TRIM(rm_geo.{q_name(r_name)})) = UPPER(TRIM('{region_param}')) OR CAST(rm_geo.{q_name(r_code)} AS CHAR) = '{region_param}')")
                        else:
                            geo_wheres.append(f"CAST(rm_geo.{q_name(r_code)} AS CHAR) = '{region_param}'")

                    if zone_tbl and reg_zone:
                        geo_joins += f" JOIN {q_tbl(zone_tbl)} zm_geo ON rm_geo.{q_name(reg_zone)} = zm_geo.{q_name(z_code)}"
                        if zone_param:
                            z_conds = [f"rm_geo.{q_name(reg_zone)} = '{norm_zone_code}'", f"rm_geo.{q_name(reg_zone)} = '{zone_param}'"]
                            if z_name:
                                z_conds.append(f"UPPER(TRIM(zm_geo.{q_name(z_name)})) = UPPER(TRIM('{norm_zone_name}'))")
                                z_conds.append(f"UPPER(TRIM(zm_geo.{q_name(z_name)})) = UPPER(TRIM('{zone_param}'))")
                            geo_wheres.append(f"({' OR '.join(z_conds)})")
                    elif reg_zone and zone_param:
                        geo_wheres.append(f"(rm_geo.{q_name(reg_zone)} = '{norm_zone_code}' OR rm_geo.{q_name(reg_zone)} = '{zone_param}')")

            klabc_geo = check_col(table_columns.get(cust_tbl, {}), ["klabc"])
            if klabc_geo:
                geo_wheres.append(f"(cm_geo.{q_name(klabc_geo)} IS NULL OR cm_geo.{q_name(klabc_geo)} <> 'X')")

            geo_where_str = ("WHERE " + " AND ".join(geo_wheres)) if geo_wheres else ""
            sales_from = f"""(
                SELECT s.* FROM {sales_from}
                {geo_joins}
                {geo_where_str}
            ) s"""

        if has_revenue:
            if is_hana:
                join_revenue_expr = f"COALESCE(s.{q_name(real_revenue_col)}, 0)"
            else:
                join_revenue_expr = f"COALESCE(CAST(REPLACE(TRIM(s.{q_name(real_revenue_col)}), ',', '') AS DECIMAL(18,2)), 0)"
        else:
            join_revenue_expr = "0.0"

        real_date_col = check_col(sales_cols, ["invoice_date", "date", "billing__doc_date", "billing_doc_date", "fkdat"])

        # Reusable SAP HANA Geo-Filter strings
        hana_geo_exists_sales = ""
        hana_geo_in_sales = ""
        hana_geo_join_cm = ""
        hana_geo_where_cm = ""
        if is_hana and is_geo_restricted:
            geo_conds_h = []
            if zone_param:
                geo_conds_h.append(f"(COALESCE(tm_bz.\"P_ZONE\", rm.ZONE_CODE) = '{norm_zone_code}' OR UPPER(TRIM(COALESCE(tm_bz.\"P_ZONE\", rm.ZONE_CODE))) = UPPER(TRIM('{zone_param}')) OR UPPER(TRIM(COALESCE(zm.\"NAME\", zm.\"P_ZONE\"))) LIKE UPPER(TRIM('%{zone_param}%')))")
            if region_param:
                geo_conds_h.append(f"(UPPER(TRIM(rm.REGION_NAME)) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(rm.REGION_CODE)) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(tm_bz.\"REGIO\")) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(rm.REGION_NAME)) LIKE UPPER(TRIM('%{region_param}%')))")
            if territory_param:
                geo_conds_h.append(f"(tm_bz.\"BZIRK\" = '{territory_param}' OR UPPER(TRIM(tm_bz.\"NAME\")) = UPPER(TRIM('{territory_param}')))")

            if geo_conds_h:
                geo_where_str = " AND ".join(geo_conds_h)
                hana_c_tbl = cust_tbl or "ZIVF_CustomerMaster_01_MD"
                hana_t_tbl = terr_tbl or "ZIVF_TerritoryMaster_01_TR"
                hana_r_tbl = reg_tbl or "ZIVF_RegionMaster_MD_01"
                hana_z_tbl = zone_tbl or "ZIVF_ZoneMaster_01_TR"

                hana_geo_in_sales = f"""
                      AND LTRIM(TRIM(t."dealer_code"), '0') IN (
                          SELECT LTRIM(TRIM(cm_g."KUNNR"), '0') FROM "{user_db}"."{hana_c_tbl}" cm_g
                          LEFT JOIN "{user_db}"."{hana_t_tbl}" tm_bz ON (TRIM(cm_g."BZIRK") = TRIM(tm_bz."BZIRK") OR LTRIM(TRIM(cm_g."BZIRK"), '0') = LTRIM(TRIM(tm_bz."BZIRK"), '0'))
                          LEFT JOIN (
                              SELECT DISTINCT TRIM("region_code") AS REGION_CODE, TRIM("region_name") AS REGION_NAME, TRIM("zone_code") AS ZONE_CODE
                              FROM "{user_db}"."{hana_r_tbl}"
                          ) rm ON (rm.REGION_CODE = tm_bz."REGIO" OR (tm_bz."P_ZONE" = rm.ZONE_CODE AND tm_bz."REGIO" = rm.REGION_NAME) OR rm.REGION_CODE = TO_VARCHAR(cm_g."REGIO"))
                          LEFT JOIN "{user_db}"."{hana_z_tbl}" zm ON (zm."P_ZONE" = COALESCE(NULLIF(TRIM(tm_bz."P_ZONE"), ''), NULLIF(TRIM(rm.ZONE_CODE), '')))
                          WHERE {geo_where_str}
                      )"""

                hana_geo_exists_sales = f"""
                      AND EXISTS (
                          SELECT 1 FROM "{user_db}"."{hana_c_tbl}" cm_g
                          LEFT JOIN "{user_db}"."{hana_t_tbl}" tm_bz ON (TRIM(cm_g."BZIRK") = TRIM(tm_bz."BZIRK") OR LTRIM(TRIM(cm_g."BZIRK"), '0') = LTRIM(TRIM(tm_bz."BZIRK"), '0'))
                          LEFT JOIN (
                              SELECT DISTINCT TRIM("region_code") AS REGION_CODE, TRIM("region_name") AS REGION_NAME, TRIM("zone_code") AS ZONE_CODE
                              FROM "{user_db}"."{hana_r_tbl}"
                          ) rm ON (rm.REGION_CODE = tm_bz."REGIO" OR (tm_bz."P_ZONE" = rm.ZONE_CODE AND tm_bz."REGIO" = rm.REGION_NAME) OR rm.REGION_CODE = TO_VARCHAR(cm_g."REGIO"))
                          LEFT JOIN "{user_db}"."{hana_z_tbl}" zm ON (zm."P_ZONE" = COALESCE(NULLIF(TRIM(tm_bz."P_ZONE"), ''), NULLIF(TRIM(rm.ZONE_CODE), '')))
                          WHERE (
                              LPAD(TRIM(t."dealer_code"), 10, '0') = LPAD(TO_NVARCHAR(cm_g."KUNNR"), 10, '0')
                              OR LTRIM(t."dealer_code", '0') = LTRIM(cm_g."KUNNR", '0')
                          )
                            AND {geo_where_str}
                      )"""

                hana_geo_join_cm = f"""
                LEFT JOIN "{user_db}"."{hana_t_tbl}" tm_bz ON (TRIM(cm."BZIRK") = TRIM(tm_bz."BZIRK") OR LTRIM(TRIM(cm."BZIRK"), '0') = LTRIM(TRIM(tm_bz."BZIRK"), '0'))
                LEFT JOIN (
                    SELECT DISTINCT TRIM("region_code") AS REGION_CODE, TRIM("region_name") AS REGION_NAME, TRIM("zone_code") AS ZONE_CODE
                    FROM "{user_db}"."{hana_r_tbl}"
                ) rm ON (rm.REGION_CODE = tm_bz."REGIO" OR (tm_bz."P_ZONE" = rm.ZONE_CODE AND tm_bz."REGIO" = rm.REGION_NAME) OR rm.REGION_CODE = TO_VARCHAR(cm."REGIO"))
                LEFT JOIN "{user_db}"."{hana_z_tbl}" zm ON (zm."P_ZONE" = COALESCE(NULLIF(TRIM(tm_bz."P_ZONE"), ''), NULLIF(TRIM(rm.ZONE_CODE), '')))
                """
                hana_geo_where_cm = f" AND {geo_where_str}"

        # 1. Total Sales Revenue & Dynamic Lifetime Period
        # For SAP HANA (both history + current views): exact CTE matching the reference query -
        #   UNION ALL both views, filter distribution_channel='10', exclude cancelled invoices
        #   via NOT EXISTS on CancelledSalesInvoice, exclude dummy/internal accounts (KLABC='X'),
        #   and use lifetime date range >= '2020-01-01'.
        # This matches the verified reference value (e.g. ₹61,672.55 Cr).
        total_revenue = 0.0
        min_sales_yr = None
        max_sales_yr = None
        if has_revenue:
            try:
                if is_hana and curr_sales_tbl and hist_sales_tbl:
                    # Resolve exact column names from the view metadata
                    curr_c = table_columns.get(curr_sales_tbl, {})
                    hist_c = table_columns.get(hist_sales_tbl, {})
                    _c_rev  = "ndp_value"
                    _h_rev  = "ndp_value"
                    _c_date = check_col(curr_c, ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _h_date = check_col(hist_c, ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _c_cust = check_col(curr_c, ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _h_cust = check_col(hist_c, ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _c_plt  = check_col(curr_c, ["plant", "werks"]) or "plant"
                    _h_plt  = check_col(hist_c, ["plant", "werks"]) or "plant"
                    _c_inv  = check_col(curr_c, ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _h_inv  = check_col(hist_c, ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _c_fk   = check_col(curr_c, ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _h_fk   = check_col(hist_c, ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _c_dc   = check_col(curr_c, ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _h_dc   = check_col(hist_c, ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _c_canc = check_col(curr_c, ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"
                    _h_canc = check_col(hist_c, ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"

                    from helper.sap_connection import get_rolling_sales_boundary
                    from helper.sales_filter_helper import prime_cancel_columns
                    prime_cancel_columns(cursor, user_db)
                    _bnd1 = _default_metrics_boundary(cursor, user_db)
                    _geo1 = hana_geo_in_sales if (is_geo_restricted and hana_geo_in_sales) else ""
                    _union1 = _hana_grouped_fact_union(
                        user_db, _bnd1, date_cond,
                        select_list=('t."dealer_code" AS "dealer_code", SUM(COALESCE(t."ndp_value", 0)) AS "invoice_value", '
                                     'MIN(YEAR(t."invoice_date")) AS min_yr, MAX(YEAR(t."invoice_date")) AS max_yr'),
                        group_list='t."dealer_code"',
                        extra_where=_hana_not_inactive_dealer(user_db) + _geo1
                    )
                    rev_q = f"""
                    SELECT
                        ROUND(SUM(COALESCE(x."invoice_value", 0)) / 10000000, 2) AS total_sales_revenue,
                        MIN(x.min_yr) AS min_yr,
                        MAX(x.max_yr) AS max_yr
                    FROM (
                        {_union1}
                    ) x
                    """

                    execute_query(cursor, rev_q, is_hana=True)
                    row = fetchone_dict(cursor)
                    if row:
                        total_revenue = float(row.get("total_sales_revenue") or 0)
                        min_sales_yr  = row.get("min_yr")
                        max_sales_yr  = row.get("max_yr")
                else:
                    # MySQL / single-table path: use existing sales_from
                    rev_q = f"SELECT SUM({join_revenue_expr}) AS total_sales_revenue"
                    if real_date_col:
                        rev_q += f", MIN(YEAR(s.{q_name(real_date_col)})) AS min_yr, MAX(YEAR(s.{q_name(real_date_col)})) AS max_yr"
                    rev_q += f" FROM {sales_from}"
                    execute_query(cursor, rev_q, is_hana=is_hana)
                    row = fetchone_dict(cursor)
                    if row:
                        total_revenue = float(row.get("total_sales_revenue") or 0)
                        min_sales_yr  = row.get("min_yr")
                        max_sales_yr  = row.get("max_yr")
            except Exception as rev_err:
                print(f"[Default Metrics] Total revenue query failed: {rev_err}", flush=True)
                try:
                    from utils.logger_service import log_system_error
                    log_system_error(session_id=session_id, module_name="key_metrics:total_revenue", error_msg=str(rev_err))
                except Exception:
                    pass
                # Fallback: plain SUM without filters
                try:
                    rev_q_fb = f"SELECT SUM({join_revenue_expr}) AS total_sales_revenue FROM {sales_from}"
                    execute_query(cursor, rev_q_fb, is_hana=is_hana)
                    row = fetchone_dict(cursor)
                    if row:
                        total_revenue = float(row.get("total_sales_revenue") or 0)
                        if is_hana and total_revenue >= 10000000:
                            total_revenue = total_revenue / 10000000
                except Exception:
                    pass

        # 2. Top Performing Tyre
        top_tyre = "N/A"
        if has_revenue:
            # ── SAP HANA path: full CTE with NOT EXISTS cancellation & dummy-account filters ──
            if is_hana and curr_sales_tbl and hist_sales_tbl:
                try:
                    curr_c2 = table_columns.get(curr_sales_tbl, {})
                    hist_c2 = table_columns.get(hist_sales_tbl, {})
                    _h_rev2  = "ndp_value"
                    _c_rev2  = "ndp_value"
                    _h_date2 = check_col(hist_c2,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _c_date2 = check_col(curr_c2,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _h_cust2 = check_col(hist_c2,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _c_cust2 = check_col(curr_c2,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _h_plt2  = check_col(hist_c2,  ["plant", "werks"]) or "plant"
                    _c_plt2  = check_col(curr_c2,  ["plant", "werks"]) or "plant"
                    _h_inv2  = check_col(hist_c2,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _c_inv2  = check_col(curr_c2,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _h_fk2   = check_col(hist_c2,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _c_fk2   = check_col(curr_c2,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _h_dc2   = check_col(hist_c2,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _c_dc2   = check_col(curr_c2,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _h_canc2 = check_col(hist_c2,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"
                    _c_canc2 = check_col(curr_c2,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"
                    _h_sku2  = check_col(hist_c2,  ["sku", "material", "matnr"]) or "SKU"
                    _c_sku2  = check_col(curr_c2,  ["sku", "material", "matnr"]) or "SKU"

                    canc_tbl2 = find_table(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled_sales_invoice", "cancelled"])
                    cust_tbl2 = find_table(["zivfcustomermaster", "customermaster", "customer"])

                    if sku_tbl and cat_tbl:
                        sku_mat2 = check_col(table_columns.get(sku_tbl, {}), ["matnr", "sku", "material"]) or "MATNR"
                        sku_cat2 = check_col(table_columns.get(sku_tbl, {}), ["cat_code", "catcode", "category_code", "category"]) or "CAT_CODE"
                        cat_code2 = check_col(table_columns.get(cat_tbl, {}), ["cat_code", "catcode", "category_code"]) or "CAT_CODE"
                        cat_desc2 = check_col(table_columns.get(cat_tbl, {}), ["cat_desc", "catdesc", "category_desc", "category_name", "cat_name"]) or "REP_CAT"

                        from helper.sap_connection import get_rolling_sales_boundary
                        from helper.sales_filter_helper import prime_cancel_columns, sku_dim_sql, get_tyre_sku_filter
                        prime_cancel_columns(cursor, user_db)
                        _bnd2 = _default_metrics_boundary(cursor, user_db)
                        _geo2 = hana_geo_in_sales if (is_geo_restricted and hana_geo_in_sales) else ""
                        _union2 = _hana_grouped_fact_union(
                            user_db, _bnd2, date_cond,
                            select_list='t."SKU" AS "SKU", SUM(COALESCE(t."ndp_value", 0)) AS "invoice_value"',
                            group_list='t."SKU"',
                            extra_where=_hana_not_inactive_dealer(user_db) + _geo2
                        )
                        q_tyre_hana = f"""
SELECT COALESCE(NULLIF(TRIM(cat."{cat_desc2}"), ''), NULLIF(TRIM(sk."TYRE_TYPE"), '')) AS vehicle_type,
       ROUND(SUM(COALESCE(t."invoice_value", 0)) / 10000000, 2) AS revenue
FROM (
    {_union2}
) t
JOIN ({sku_dim_sql(user_db)}) sk ON sk.MATNR_T = TRIM(t."SKU")
LEFT JOIN (SELECT TRIM("{cat_code2}") AS "{cat_code2}", MAX("{cat_desc2}") AS "{cat_desc2}" FROM {q_tbl(cat_tbl)} GROUP BY TRIM("{cat_code2}")) cat
    ON cat."{cat_code2}" = sk."CAT_CODE"
WHERE (cat."{cat_code2}" IS NULL OR cat."{cat_code2}" NOT IN ('TR', 'NT', 'AL'))
  AND COALESCE(NULLIF(TRIM(cat."{cat_desc2}"), ''), NULLIF(TRIM(sk."TYRE_TYPE"), '')) IS NOT NULL
GROUP BY COALESCE(NULLIF(TRIM(cat."{cat_desc2}"), ''), NULLIF(TRIM(sk."TYRE_TYPE"), ''))
ORDER BY revenue DESC
LIMIT 1"""

                        execute_query(cursor, q_tyre_hana, is_hana=True)
                        row = fetchone_dict(cursor)
                        if row and row.get("vehicle_type"):
                            top_tyre = row["vehicle_type"]
                            # print(f"[Default Metrics] HANA Top Tyre Category: {top_tyre}")
                except Exception as tyre_hana_err:
                    print(f"[Default Metrics] HANA Top Tyre query failed: {tyre_hana_err}", flush=True)

            # ── Non-HANA / fallback paths (skip when filtered period has 0 revenue) ──
            if top_tyre == "N/A" and not (is_filtered and total_revenue <= 0):
                if sku_tbl and cat_tbl:
                    sales_mat = check_col(sales_cols, ["sku", "material", "matnr"])
                    sku_mat = check_col(table_columns[sku_tbl], ["matnr", "sku", "material"])
                    sku_cat = check_col(table_columns[sku_tbl], ["cat_code", "catcode", "category_code", "category", "catg_code", "db_catg"])
                    cat_code = check_col(table_columns[cat_tbl], ["cat_code", "catcode", "category_code", "catg_code"])
                    cat_desc = check_col(table_columns[cat_tbl], ["cat_desc", "catdesc", "category_desc", "category_name", "cat_name", "catg_description", "catg_desc"])

                    if sales_mat and sku_mat and sku_cat and cat_code and cat_desc:
                        try:
                            q_t = f"""
                                SELECT
                                    cat.{q_name(cat_desc)} AS vehicle_type,
                                    ROUND(SUM(ms.mat_rev), 2) AS revenue
                                FROM (
                                    SELECT s.{q_name(sales_mat)} AS mat_id, SUM({join_revenue_expr}) AS mat_rev
                                    FROM {sales_from}
                                    WHERE s.{q_name(sales_mat)} IS NOT NULL
                                    GROUP BY s.{q_name(sales_mat)}
                                ) ms
                                JOIN {q_tbl(sku_tbl)} sm ON (ms.mat_id = sm.{q_name(sku_mat)}{" OR LTRIM(ms.mat_id, '0') = LTRIM(sm." + q_name(sku_mat) + ", '0')" if is_hana else ""})
                                JOIN {q_tbl(cat_tbl)} cat ON sm.{q_name(sku_cat)} = cat.{q_name(cat_code)}
                                WHERE cat.{q_name(cat_desc)} IS NOT NULL AND cat.{q_name(cat_desc)} <> ''
                                GROUP BY cat.{q_name(cat_desc)}
                                ORDER BY revenue DESC
                                LIMIT 1
                            """
                            execute_query(cursor, q_t, is_hana=is_hana)
                            row = fetchone_dict(cursor)
                            if row and row.get("vehicle_type"):
                                top_tyre = row["vehicle_type"]
                        except Exception as tyre_err:
                            # print(f"[Default Metrics] Category master join query failed: {tyre_err}")
                            pass

                if top_tyre == "N/A" and cat_tbl:
                    sales_mat = check_col(sales_cols, ["sku", "material", "matnr"])
                    cat_mat = check_col(table_columns[cat_tbl], ["matnr", "sku", "material"])
                    cat_desc = check_col(table_columns[cat_tbl], ["cat_desc", "catdesc", "category_desc", "category_name"])
                    if sales_mat and cat_mat and cat_desc:
                        try:
                            q_t2 = f"""
                                SELECT
                                    cat.{q_name(cat_desc)} AS vehicle_type,
                                    ROUND(SUM(ms.mat_rev), 2) AS revenue
                                FROM (
                                    SELECT s.{q_name(sales_mat)} AS mat_id, SUM({join_revenue_expr}) AS mat_rev
                                    FROM {sales_from}
                                    WHERE s.{q_name(sales_mat)} IS NOT NULL
                                    GROUP BY s.{q_name(sales_mat)}
                                ) ms
                                JOIN {q_tbl(cat_tbl)} cat ON (ms.mat_id = cat.{q_name(cat_mat)}{" OR LTRIM(ms.mat_id, '0') = LTRIM(cat." + q_name(cat_mat) + ", '0')" if is_hana else ""})
                                WHERE cat.{q_name(cat_desc)} IS NOT NULL AND cat.{q_name(cat_desc)} <> ''
                                GROUP BY cat.{q_name(cat_desc)}
                                ORDER BY revenue DESC
                                LIMIT 1
                            """
                            execute_query(cursor, q_t2, is_hana=is_hana)
                            row = fetchone_dict(cursor)
                            if row and row.get("vehicle_type"):
                                top_tyre = row["vehicle_type"]
                        except Exception as tyre_err:
                            # print(f"[Default Metrics] Direct category master query failed: {tyre_err}")
                            pass

                if top_tyre == "N/A" and sku_tbl:
                    sales_mat = check_col(sales_cols, ["sku", "material", "matnr"])
                    sku_mat = check_col(table_columns[sku_tbl], ["matnr", "sku", "material"])
                    sku_tyre = check_col(table_columns[sku_tbl], ["tyre_type", "tyretype", "vehicle_type", "maktx"])
                    if sales_mat and sku_mat and sku_tyre:
                        try:
                            q_t3 = f"""
                                SELECT
                                    sm.{q_name(sku_tyre)} AS vehicle_type,
                                    ROUND(SUM(ms.mat_rev), 2) AS revenue
                                FROM (
                                    SELECT s.{q_name(sales_mat)} AS mat_id, SUM({join_revenue_expr}) AS mat_rev
                                    FROM {sales_from}
                                    WHERE s.{q_name(sales_mat)} IS NOT NULL
                                    GROUP BY s.{q_name(sales_mat)}
                                ) ms
                                JOIN {q_tbl(sku_tbl)} sm ON (ms.mat_id = sm.{q_name(sku_mat)}{" OR LTRIM(ms.mat_id, '0') = LTRIM(sm." + q_name(sku_mat) + ", '0')" if is_hana else ""})
                                WHERE sm.{q_name(sku_tyre)} IS NOT NULL AND sm.{q_name(sku_tyre)} NOT IN ('', '0', '-')
                                GROUP BY sm.{q_name(sku_tyre)}
                                ORDER BY revenue DESC
                                LIMIT 1
                            """
                            execute_query(cursor, q_t3, is_hana=is_hana)
                            row = fetchone_dict(cursor)
                            if row and row.get("vehicle_type"):
                                top_tyre = row["vehicle_type"]
                        except Exception as tyre_err:
                            # print(f"[Default Metrics] SKU tyre_type query failed: {tyre_err}")
                            pass


        # 3. Leading Region (Prioritize Customer Market Geography over Factory Plant location)
        leading_region = "N/A"
        if has_revenue:
            # ── SAP HANA path: full CTE with LTRIM join + BZIRK→REGIO→region_code path ──
            if is_hana and curr_sales_tbl and hist_sales_tbl:
                try:
                    curr_c3 = table_columns.get(curr_sales_tbl, {})
                    hist_c3 = table_columns.get(hist_sales_tbl, {})
                    _h_rev3  = "ndp_value"
                    _c_rev3  = "ndp_value"
                    _h_date3 = check_col(hist_c3,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _c_date3 = check_col(curr_c3,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _h_cust3 = check_col(hist_c3,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _c_cust3 = check_col(curr_c3,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _h_plt3  = check_col(hist_c3,  ["plant", "werks"]) or "plant"
                    _c_plt3  = check_col(curr_c3,  ["plant", "werks"]) or "plant"
                    _h_inv3  = check_col(hist_c3,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _c_inv3  = check_col(curr_c3,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _h_fk3   = check_col(hist_c3,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _c_fk3   = check_col(curr_c3,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _h_dc3   = check_col(hist_c3,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _c_dc3   = check_col(curr_c3,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _h_canc3 = check_col(hist_c3,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"
                    _c_canc3 = check_col(curr_c3,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"

                    canc_tbl3 = find_table(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled_sales_invoice", "cancelled"])
                    cust_tbl3 = find_table(["zivfcustomermaster", "customermaster", "customer"])

                    if cust_tbl3 and terr_tbl and reg_tbl:
                        r_name3 = check_col(table_columns.get(reg_tbl, {}), ["region_name", "region", "name"]) or "region_name"
                        r_code3 = check_col(table_columns.get(reg_tbl, {}), ["region_code", "region", "regio"]) or "region_code"

                        from helper.sap_connection import get_rolling_sales_boundary
                        from helper.sales_filter_helper import prime_cancel_columns, customer_dim_sql
                        prime_cancel_columns(cursor, user_db)
                        _bnd3 = _default_metrics_boundary(cursor, user_db)
                        _geo3 = hana_geo_in_sales if (is_geo_restricted and hana_geo_in_sales) else ""
                        _union3 = _hana_grouped_fact_union(
                            user_db, _bnd3, date_cond,
                            select_list='t."dealer_code" AS "dealer_code", SUM(COALESCE(t."ndp_value", 0)) AS rev',
                            group_list='t."dealer_code"',
                            extra_where=_geo3
                        )
                        q_region_hana = f"""
SELECT rm."{r_name3}" AS region_name,
       ROUND(SUM(agg.rev) / 10000000, 2) AS revenue
FROM (
    SELECT LTRIM(TRIM(t."dealer_code"), '0') AS dlr, SUM(t.rev) AS rev
    FROM (
        {_union3}
    ) t
    GROUP BY LTRIM(TRIM(t."dealer_code"), '0')
) agg
JOIN ({customer_dim_sql(user_db, extra_columns=("BZIRK",))}) cm ON cm."KUNNR_N" = agg.dlr
JOIN {q_tbl(terr_tbl)} tm ON TRIM(tm."BZIRK") = cm."BZIRK"
JOIN {q_tbl(reg_tbl)} rm ON TRIM(rm."{r_code3}") = TRIM(tm."REGIO")
WHERE rm."{r_name3}" IS NOT NULL AND rm."{r_name3}" <> ''
GROUP BY rm."{r_name3}"
ORDER BY revenue DESC
LIMIT 1"""

                        execute_query(cursor, q_region_hana, is_hana=True)
                        row = fetchone_dict(cursor)
                        if row and row.get("region_name"):
                            leading_region = row["region_name"]
                            # print(f"[Default Metrics] HANA Leading Region: {leading_region}")
                except Exception as reg_hana_err:
                    print(f"[Default Metrics] HANA Leading Region query failed: {reg_hana_err}", flush=True)
                    try:
                        from utils.logger_service import log_system_error
                        log_system_error(session_id=session_id, module_name="key_metrics:leading_region", error_msg=str(reg_hana_err))
                    except Exception:
                        pass

            # ── Non-HANA / fallback paths (skip when filtered period has 0 revenue) ──
            if leading_region == "N/A" and not (is_filtered and total_revenue <= 0):
                if cust_tbl and reg_tbl:
                    sales_cust = check_col(sales_cols, ["dealercode", "dealer_code", "customer", "kunnr"])
                    cust_id = check_col(table_columns[cust_tbl], ["kunnr", "dealercode", "customer"])
                    r_name = check_col(table_columns[reg_tbl], ["region_name", "region", "name"])

                    if terr_tbl:
                        cust_terr = check_col(table_columns[cust_tbl], ["bzirk", "territory", "territory_code"])
                        terr_code = check_col(table_columns[terr_tbl], ["bzirk", "territory_code", "territory"])
                        terr_reg = check_col(table_columns[terr_tbl], ["regio", "region_code", "region", "area"])
                        cust_reg = check_col(table_columns[cust_tbl], ["regio", "region_code", "region"])
                        r_code = check_col(table_columns[reg_tbl], ["region_code", "region", "regio"])

                        r_join_cond = f"(t.{q_name(terr_reg)} = r.{q_name(r_code)} OR c.{q_name(cust_reg)} = r.{q_name(r_code)})" if cust_reg else f"t.{q_name(terr_reg)} = r.{q_name(r_code)}"
                        if sales_cust and cust_id and cust_terr and terr_code and terr_reg and r_code and r_name:
                            try:
                                q_r3 = f"""
                                    SELECT
                                        COALESCE(r.{q_name(r_name)}, r.{q_name(r_code)}, 'Unknown') AS region_name,
                                        ROUND(SUM(ds.dealer_rev), 2) AS revenue
                                    FROM (
                                        SELECT s.{q_name(sales_cust)} AS d_code, SUM({join_revenue_expr}) AS dealer_rev
                                        FROM {sales_from}
                                        WHERE s.{q_name(sales_cust)} IS NOT NULL
                                        GROUP BY s.{q_name(sales_cust)}
                                    ) ds
                                    JOIN {q_tbl(cust_tbl)} c ON (ds.d_code = c.{q_name(cust_id)}{" OR LTRIM(ds.d_code, '0') = LTRIM(c." + q_name(cust_id) + ", '0')" if is_hana else ""})
                                    LEFT JOIN {q_tbl(terr_tbl)} t ON c.{q_name(cust_terr)} = t.{q_name(terr_code)}
                                    LEFT JOIN {q_tbl(reg_tbl)} r ON {r_join_cond}
                                    WHERE (c.{q_name('KLABC')} IS NULL OR c.{q_name('KLABC')} <> 'X')
                                      AND r.{q_name(r_name)} IS NOT NULL AND r.{q_name(r_name)} <> ''
                                    GROUP BY COALESCE(r.{q_name(r_name)}, r.{q_name(r_code)}, 'Unknown')
                                    ORDER BY revenue DESC
                                    LIMIT 1
                                """
                                execute_query(cursor, q_r3, is_hana=is_hana)
                                row = fetchone_dict(cursor)
                                if row and row.get("region_name"):
                                    leading_region = row["region_name"]
                            except Exception as reg_err:
                                # print(f"[Default Metrics] Customer territory region query failed: {reg_err}")
                                pass

                if leading_region == "N/A" and cust_tbl and reg_tbl:
                    sales_cust = check_col(sales_cols, ["dealercode", "dealer_code", "customer", "kunnr"])
                    cust_id = check_col(table_columns[cust_tbl], ["kunnr", "dealercode", "customer"])
                    cust_reg = check_col(table_columns[cust_tbl], ["regio", "region_code", "region"])
                    r_code = check_col(table_columns[reg_tbl], ["region_code", "region", "regio"])
                    r_name = check_col(table_columns[reg_tbl], ["region_name", "region", "name"])

                    if sales_cust and cust_id and cust_reg and r_code and r_name:
                        try:
                            q_r_direct = f"""
                                SELECT
                                    r.{q_name(r_name)} AS region_name,
                                    ROUND(SUM(ds.dealer_rev), 2) AS revenue
                                FROM (
                                    SELECT s.{q_name(sales_cust)} AS d_code, SUM({join_revenue_expr}) AS dealer_rev
                                    FROM {sales_from}
                                    WHERE s.{q_name(sales_cust)} IS NOT NULL
                                    GROUP BY s.{q_name(sales_cust)}
                                ) ds
                                JOIN {q_tbl(cust_tbl)} c ON (ds.d_code = c.{q_name(cust_id)}{" OR LTRIM(ds.d_code, '0') = LTRIM(c." + q_name(cust_id) + ", '0')" if is_hana else ""})
                                JOIN {q_tbl(reg_tbl)} r ON c.{q_name(cust_reg)} = r.{q_name(r_code)}
                                WHERE (c.{q_name('KLABC')} IS NULL OR c.{q_name('KLABC')} <> 'X')
                                  AND r.{q_name(r_name)} IS NOT NULL AND r.{q_name(r_name)} <> ''
                                GROUP BY r.{q_name(r_name)}
                                ORDER BY revenue DESC
                                LIMIT 1
                            """
                            execute_query(cursor, q_r_direct, is_hana=is_hana)
                            row = fetchone_dict(cursor)
                            if row and row.get("region_name"):
                                leading_region = row["region_name"]
                        except Exception as reg_err:
                            # print(f"[Default Metrics] Direct customer region query failed: {reg_err}")
                            pass

                if leading_region == "N/A" and terr_tbl and reg_tbl:
                    sales_plant = check_col(sales_cols, ["plant", "werks"])
                    terr_werks = check_col(table_columns[terr_tbl], ["werks", "plant"])
                    terr_area = check_col(table_columns[terr_tbl], ["area", "region_code", "region", "regio"])
                    r_code = check_col(table_columns[reg_tbl], ["region_code", "region", "regio"])
                    r_name = check_col(table_columns[reg_tbl], ["region_name", "region", "name"])

                    if sales_plant and terr_werks and terr_area and r_code and r_name:
                        try:
                            q_r2 = f"""
                                SELECT
                                    r.{q_name(r_name)} AS region_name,
                                    ROUND(SUM({join_revenue_expr}), 2) AS revenue
                                FROM {sales_from}
                                JOIN {q_tbl(terr_tbl)} t ON s.{q_name(sales_plant)} = t.{q_name(terr_werks)}
                                JOIN {q_tbl(reg_tbl)} r ON t.{q_name(terr_area)} = r.{q_name(r_code)}
                                WHERE r.{q_name(r_name)} IS NOT NULL AND r.{q_name(r_name)} <> ''
                                GROUP BY r.{q_name(r_name)}
                                ORDER BY revenue DESC
                                LIMIT 1
                            """
                            execute_query(cursor, q_r2, is_hana=is_hana)
                            row = fetchone_dict(cursor)
                            if row and row.get("region_name"):
                                leading_region = row["region_name"]
                        except Exception as reg_err:
                            # print(f"[Default Metrics] Plant territory region query failed: {reg_err}")
                            pass


        # 4. YoY Growth
        current_year = 0.0
        previous_year = 0.0
        current_year_num = None
        prev_year_num = None
        yoy = 0.0
        yoy_subtext = "No data available"

        if has_revenue:
            # ── SAP HANA path: full CTE with NOT EXISTS cancellation filters ──
            if is_hana and curr_sales_tbl and hist_sales_tbl:
                try:
                    curr_c4 = table_columns.get(curr_sales_tbl, {})
                    hist_c4 = table_columns.get(hist_sales_tbl, {})
                    _h_rev4  = "ndp_value"
                    _c_rev4  = "ndp_value"
                    _h_date4 = check_col(hist_c4,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _c_date4 = check_col(curr_c4,  ["invoice_date", "date", "fkdat"]) or "invoice_date"
                    _h_cust4 = check_col(hist_c4,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _c_cust4 = check_col(curr_c4,  ["dealer_code", "dealercode", "customer", "kunnr"]) or "dealer_code"
                    _h_plt4  = check_col(hist_c4,  ["plant", "werks"]) or "plant"
                    _c_plt4  = check_col(curr_c4,  ["plant", "werks"]) or "plant"
                    _h_inv4  = check_col(hist_c4,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _c_inv4  = check_col(curr_c4,  ["invoice_number", "invoicenumber", "vbeln"]) or "invoice_number"
                    _h_fk4   = check_col(hist_c4,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _c_fk4   = check_col(curr_c4,  ["fkart", "billing_type", "bill_type"]) or "FKART"
                    _h_dc4   = check_col(hist_c4,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _c_dc4   = check_col(curr_c4,  ["distribution_channel", "vtweg"]) or "distribution_channel"
                    _h_canc4 = check_col(hist_c4,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"
                    _c_canc4 = check_col(curr_c4,  ["indicator_cancel", "cancel", "fksto"]) or "indicator_cancel"

                    canc_tbl4 = find_table(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled_sales_invoice", "cancelled"])
                    cust_tbl4 = find_table(["zivfcustomermaster", "customermaster", "customer"])

                    boundary_date_yoy = get_rolling_sales_boundary(cursor, user_db)
                    q_yoy_hana = f"""
WITH base AS (
    SELECT "{_h_inv4}" AS "invoice_number", "{_h_plt4}" AS "plant", "{_h_fk4}" AS "FKART",
           "{_h_cust4}" AS "dealer_code", "{_h_date4}" AS "invoice_date",
           "{_h_dc4}" AS "distribution_channel", "{_h_canc4}" AS "indicator_cancel",
           "LAND1" AS "LAND1", "{_h_rev4}" AS "invoice_value"
    FROM {q_tbl(hist_sales_tbl)}
    WHERE "{_h_date4}" < '{boundary_date_yoy}'
      AND CAST("{_h_dc4}" AS NVARCHAR(10)) IN ('10', '50')
      AND "SPART" IN ('10', '20')
      AND COALESCE("{_h_canc4}", '') NOT IN ('X', 'Y', '1')
    UNION ALL
    SELECT "{_c_inv4}" AS "invoice_number", "{_c_plt4}" AS "plant", "{_c_fk4}" AS "FKART",
           "{_c_cust4}" AS "dealer_code", "{_c_date4}" AS "invoice_date",
           "{_c_dc4}" AS "distribution_channel", "{_c_canc4}" AS "indicator_cancel",
           "LAND1" AS "LAND1", "{_c_rev4}" AS "invoice_value"
    FROM {q_tbl(curr_sales_tbl)}
    WHERE "{_c_date4}" >= '{boundary_date_yoy}'
      AND CAST("{_c_dc4}" AS NVARCHAR(10)) IN ('10', '50')
      AND "SPART" IN ('10', '20')
      AND COALESCE("{_c_canc4}", '') NOT IN ('X', 'Y', '1')
)
SELECT CAST(da."FIN_YEAR" AS INT) AS yr,
       ROUND(SUM(COALESCE(t."invoice_value", 0)) / 10000000, 2) AS revenue
FROM base t
INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da
    ON t."invoice_date" = da."Date_"
WHERE (
      (CAST(t."distribution_channel" AS NVARCHAR(10)) = '10' AND COALESCE(NULLIF(t."LAND1", ''), 'IN') IN ('IN', 'NP', 'BT'))
      OR
      (CAST(t."distribution_channel" AS NVARCHAR(10)) = '50' AND t."LAND1" IN ('NP', 'BT'))
  )
  AND t."invoice_date" >= '2020-01-01'
  AND da."FIN_YEAR" IS NOT NULL"""

                    if cust_tbl4:
                        q_yoy_hana += f"""
  AND LTRIM(TRIM(t."dealer_code"), '0') IN (
      SELECT LTRIM(TRIM(cm."KUNNR"), '0') FROM {q_tbl(cust_tbl4)} cm
      WHERE COALESCE(cm."KLABC", '') <> 'X' AND cm."KUNNR" IS NOT NULL
  )"""

                    if is_geo_restricted and hana_geo_exists_sales:
                        q_yoy_hana += hana_geo_exists_sales

                    q_yoy_hana += """
GROUP BY CAST(da."FIN_YEAR" AS INT)
ORDER BY yr DESC"""

                    execute_query(cursor, q_yoy_hana, is_hana=True)
                    year_rows = fetchall_dict(cursor)

                    if year_rows and len(year_rows) > 0:
                        sel_yr_int = int(str(year_param).strip()) if (year_param and str(year_param).strip().isdigit()) else None
                        if sel_yr_int is not None:
                            current_year_row = next((r for r in year_rows if int(r["yr"]) == sel_yr_int), year_rows[0])
                            prev_year_row = next((r for r in year_rows if int(r["yr"]) == sel_yr_int - 1), None)
                        else:
                            current_year_row = year_rows[0]
                            prev_year_row = year_rows[1] if len(year_rows) > 1 else None

                        current_year = float(current_year_row.get("revenue") or 0.0)
                        current_year_num = int(current_year_row["yr"])

                        if prev_year_row:
                            previous_year = float(prev_year_row.get("revenue") or 0.0)
                            prev_year_num = int(prev_year_row["yr"])

                            if previous_year > 0:
                                # Compare ongoing FY YTD against same period in previous FY
                                try:
                                    if not is_filtered:
                                        from helper.sales_filter_helper import prime_cancel_columns, get_cancelled_not_exists
                                        prime_cancel_columns(cursor, user_db)
                                        _sp_common = _default_metrics_common_where("s")
                                        _sp_cancel = get_cancelled_not_exists(user_db, "s")
                                        _sp_cust = _hana_active_dealer_in(user_db, "s")
                                        _same_period_sql = f"""
                                            SELECT SUM(COALESCE(s."ndp_value", 0))
                                            FROM "{user_db}"."ZPVF_SD_SalesHistory_01_TR" s
                                            INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"
                                            WHERE CAST(da."FIN_YEAR" AS INT) = {prev_year_num}
                                              AND s."invoice_date" <= ADD_YEARS((SELECT MAX("invoice_date") FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR"), -1)
                                              AND {_sp_common}
                                              AND {_sp_cancel}
                                              {_sp_cust}
                                        """
                                        cursor.execute(_same_period_sql)
                                        _sp_row = cursor.fetchone()
                                        _sp_prev = float(_sp_row[0] or 0.0) if _sp_row else 0.0
                                        if _sp_prev > 0:
                                            if current_year < 1000000 and _sp_prev >= 1000000:
                                                _sp_prev = _sp_prev / 10000000.0
                                            previous_year = _sp_prev
                                            yoy = round(((current_year - previous_year) / previous_year) * 100, 2)
                                            yoy_subtext = f"vs FY {prev_year_num}-{str(prev_year_num + 1)[-2:]} (Same Period)"
                                        else:
                                            yoy = round(((current_year - previous_year) / previous_year) * 100, 2)
                                            yoy_subtext = f"Compared to FY {prev_year_num}-{str(prev_year_num + 1)[-2:]}"
                                    else:
                                        yoy = round(((current_year - previous_year) / previous_year) * 100, 2)
                                        yoy_subtext = f"Compared to FY {prev_year_num}-{str(prev_year_num + 1)[-2:]}"
                                except Exception:
                                    yoy = round(((current_year - previous_year) / previous_year) * 100, 2)
                                    yoy_subtext = f"Compared to FY {prev_year_num}-{str(prev_year_num + 1)[-2:]}"
                            else:
                                yoy_subtext = f"{current_year_num} sales only"
                        else:
                            yoy_subtext = f"{current_year_num} sales only"
                        # print(f"[Default Metrics] HANA YoY: {current_year_num}={current_year:.2f}Cr, {prev_year_num}={previous_year:.2f}Cr, growth={yoy:+.2f}%")
                except Exception as yoy_hana_err:
                    print(f"[Default Metrics] HANA YoY query failed: {yoy_hana_err}", flush=True)

            # ── Non-HANA / fallback path (unchanged) ──
            if current_year == 0.0 and real_date_col:
                try:
                    year_expr = f"YEAR(s.{q_name(real_date_col)})"
                    date_filter = f"s.{q_name(real_date_col)} IS NOT NULL"

                    q_yoy = f"""
                        SELECT {year_expr} AS yr, ROUND(SUM({join_revenue_expr}), 2) AS revenue
                        FROM {sales_from}
                        WHERE {date_filter} AND {year_expr} IS NOT NULL AND {year_expr} > 2000
                        GROUP BY {year_expr}
                        ORDER BY yr DESC
                    """
                    execute_query(cursor, q_yoy, is_hana=is_hana)
                    year_rows = fetchall_dict(cursor)

                    if year_rows and len(year_rows) > 0:
                        sel_yr_int = int(str(year_param).strip()) if (year_param and str(year_param).strip().isdigit()) else None
                        if sel_yr_int is not None:
                            current_year_row = next((r for r in year_rows if int(r["yr"]) == sel_yr_int), year_rows[0])
                            prev_year_row = next((r for r in year_rows if int(r["yr"]) == sel_yr_int - 1), None)
                        else:
                            current_year_row = year_rows[0]
                            prev_year_row = year_rows[1] if len(year_rows) > 1 else None

                        current_year = float(current_year_row.get("revenue") or 0.0)
                        current_year_num = int(current_year_row["yr"])

                        if prev_year_row:
                            previous_year = float(prev_year_row.get("revenue") or 0.0)
                            prev_year_num = int(prev_year_row["yr"])

                            if previous_year > 0:
                                yoy = round(((current_year - previous_year) / previous_year) * 100, 2)
                                if current_year_num - prev_year_num == 1:
                                    yoy_subtext = f"Compared to {prev_year_num}"
                                else:
                                    yoy_subtext = f"Compared to {prev_year_num}"
                            else:
                                yoy_subtext = f"{current_year_num} sales only"
                        else:
                            yoy_subtext = f"{current_year_num} sales only"
                except Exception as yoy_err:
                    # print(f"[Default Metrics] YoY query failed: {yoy_err}")
                    pass

        # 5. Billing Scope, Dealer Spread, Financials & Network Health KPIs
        if current_year_num is None and year_param and str(year_param).strip().isdigit():
            current_year_num = int(str(year_param).strip())
        billing_scope = "N/A"
        dealer_spread = "N/A"
        exposure_val = "N/A"
        overdue_val = "N/A"
        overdue_num = 0.0
        exposure_num = 0.0
        sas_in_val = "₹0.00"
        sas_variance_val = "0.0%"
        rotation_val = "0.0x"
        rot_subtext = "Receivables turnover"
        attrition = "N/A"
        att_subtext = "Inactive from last month"
        new_dealer_val = "N/A"
        target_yr_str = str(current_year_num) if current_year_num else str(datetime.now().year)
        if year_param and cleaned_months and filter_subtext:
            new_dealer_subtext = f"Onboarded in {filter_subtext}"
        else:
            new_dealer_subtext = f"Onboarded in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if str(target_yr_str).isdigit() else f"Onboarded in {target_yr_str}"

        if is_hana and curr_sales_tbl and hist_sales_tbl:
            # ── Dedicated Optimized SAP HANA Path ──
            cust_tbl_h = find_table(["zivfcustomermaster", "customermaster", "customer"])
            canc_tbl_h = find_table(["zpvfsdcancelledsalesinvoice", "cancelledsalesinvoice", "cancelled"])

            # Geo filters for SAP HANA Customer Master
            cm_geo_join = hana_geo_join_cm
            cm_geo_where = hana_geo_where_cm

            # 5. Billing Scope (Distinct customers billed in selected period or operational FIN_YEAR)
            try:
                boundary_date_bscope = get_rolling_sales_boundary(cursor, user_db)
                if start_date and end_date:
                    bscope_where_dt = f"s.\"invoice_date\" BETWEEN '{start_date}' AND '{end_date}'"
                elif year_param and cleaned_months:
                    yr_bs = int(year_param)
                    ym_in_bs = ", ".join(f"'{yr_bs if m >= 4 else yr_bs + 1}{str(m).zfill(2)}'" for m in cleaned_months)
                    bscope_where_dt = f'CAST(da."FIN_YEAR" AS INT) = {yr_bs} AND CAST(da."REP_MONTH" AS VARCHAR) IN ({ym_in_bs})'
                else:
                    bscope_where_dt = f"CAST(da.\"FIN_YEAR\" AS VARCHAR) = '{target_yr_str}'"
                q_bscope_h = f"""
                SELECT COUNT(DISTINCT s."dealer_code") AS cust_count
                FROM (
                    SELECT "dealer_code", "distribution_channel", "indicator_cancel", "invoice_number", "plant", "FKART", "invoice_date", "LAND1"
                    FROM {q_tbl(hist_sales_tbl)}
                    WHERE "invoice_date" < '{boundary_date_bscope}'
                      AND CAST("distribution_channel" AS NVARCHAR(10)) IN ('10', '50')
                      AND "SPART" IN ('10', '20')
                      AND COALESCE("indicator_cancel", '') NOT IN ('X', 'Y', '1')
                    UNION ALL
                    SELECT "dealer_code", "distribution_channel", "indicator_cancel", "invoice_number", "plant", "FKART", "invoice_date", "LAND1"
                    FROM {q_tbl(curr_sales_tbl)}
                    WHERE "invoice_date" >= '{boundary_date_bscope}'
                      AND CAST("distribution_channel" AS NVARCHAR(10)) IN ('10', '50')
                      AND "SPART" IN ('10', '20')
                      AND COALESCE("indicator_cancel", '') NOT IN ('X', 'Y', '1')
                ) s
                INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da
                    ON s."invoice_date" = da."Date_"
                WHERE {bscope_where_dt}
                  AND (
                      (CAST(s."distribution_channel" AS NVARCHAR(10)) = '10' AND COALESCE(NULLIF(s."LAND1", ''), 'IN') IN ('IN', 'NP', 'BT'))
                      OR
                      (CAST(s."distribution_channel" AS NVARCHAR(10)) = '50' AND s."LAND1" IN ('NP', 'BT'))
                  )
                """
                if cust_tbl_h:
                    q_bscope_h += f"""
                  AND NOT EXISTS (
                      SELECT 1 FROM {q_tbl(cust_tbl_h)} cm
                      WHERE (cm."KUNNR" = s."dealer_code" OR LTRIM(cm."KUNNR", '0') = LTRIM(s."dealer_code", '0')) AND UPPER(TRIM(cm."KLABC")) = 'X'
                  )"""
                if is_geo_restricted and hana_geo_exists_sales:
                    q_bscope_h += hana_geo_exists_sales.replace('t."dealer_code"', 's."dealer_code"')
                execute_query(cursor, q_bscope_h, is_hana=True)
                b_row = fetchone_dict(cursor)
                if b_row and b_row.get("cust_count") is not None:
                    billing_scope = str(b_row["cust_count"])
            except Exception as b_err:
                print(f"[Default Metrics] HANA Billing Scope failed: {b_err}", flush=True)
                try:
                    from utils.logger_service import log_system_error
                    log_system_error(session_id=session_id, module_name="key_metrics:billing_scope", error_msg=str(b_err))
                except Exception:
                    pass
                pass

            # 6 to 10 & 12: CustomerMaster-based KPIs in a single fast query
            if cust_tbl_h:
                try:
                    if year_param and cleaned_months:
                        yr_nd_i = int(year_param)
                        ym_in_nd = ", ".join(f"'{yr_nd_i if m >= 4 else yr_nd_i + 1}{str(m).zfill(2)}'" for m in cleaned_months)
                        nd_case_cond = (
                            f'LEFT(REPLACE(CAST(cm."ERDAT" AS NVARCHAR(20)), \'-\', \'\'), 6) IN ({ym_in_nd}) '
                            f'OR LEFT(REPLACE(CAST(cm."FS_BILL_DT" AS NVARCHAR(20)), \'-\', \'\'), 6) IN ({ym_in_nd})'
                        )
                    else:
                        nd_case_cond = (
                            f'LEFT(CAST(cm."ERDAT" AS NVARCHAR(20)), 4) = \'{target_yr_str}\' '
                            f'OR LEFT(CAST(cm."FS_BILL_DT" AS NVARCHAR(20)), 4) = \'{target_yr_str}\''
                        )
                    q_cm_kpis = f"""
                    SELECT 
                        COUNT(DISTINCT CASE 
                            WHEN (UPPER(TRIM(cm."CH_TYPE")) = 'DL' OR cm."KTOKD" IN ('0001', 'Z001') OR COALESCE(cm."DLR_CNT", 0) > 0)
                              AND UPPER(TRIM(cm."ACTIVE_CM")) = 'Y'
                            THEN cm."KUNNR" END
                        ) AS active_dealers,
                        
                        SUM(CASE WHEN COALESCE(cm."OUTSTAND", 0) > 0 THEN cm."OUTSTAND" ELSE 0 END) AS tot_overdue,
                        SUM(COALESCE(cm."EXPOSURE", 0)) AS tot_exposure,
                        
                        SUM(COALESCE(cm."SAS_CURR", cm."DMBTR_SAS", cm."OPEN_SAS", 0)) AS tot_sas_in,
                        SUM(COALESCE(cm."SAS_CURR", 0)) AS curr_sas,
                        SUM(COALESCE(cm."OPEN_SAS", 0)) AS open_sas,
                        
                        SUM(COALESCE(cm."SALE_TOT", 0)) AS tot_sale_tot,
                        
                        COUNT(DISTINCT CASE 
                            WHEN {nd_case_cond}
                            THEN cm."KUNNR" END
                        ) AS new_dealers_curr,
                        
                        COUNT(DISTINCT CASE 
                            WHEN UPPER(TRIM(cm."ATTRATION")) IN ('Y', '1', 'TRUE') 
                              OR UPPER(TRIM(cm."LM_NOBILL")) = 'Y'
                            THEN cm."KUNNR" END
                        ) AS attrition_count
                    FROM {q_tbl(cust_tbl_h)} cm
                    {cm_geo_join}
                    WHERE COALESCE(cm."KLABC", '') <> 'X'
                    {cm_geo_where}
                    """
                    execute_query(cursor, q_cm_kpis, is_hana=True)
                    cm_row = fetchone_dict(cursor)
                    if cm_row:
                        # Dealer Spread (Active authorized dealers)
                        act_dlrs = int(cm_row.get("active_dealers") or 0)
                        if act_dlrs > 0:
                            dealer_spread = str(act_dlrs)
                        elif billing_scope != "N/A":
                            dealer_spread = billing_scope

                        # Overdue
                        od_val = float(cm_row.get("tot_overdue") or 0)
                        overdue_num = od_val
                        if od_val >= 10000000: overdue_val = f"₹{(od_val / 10000000):.2f} Cr"
                        elif od_val >= 100000: overdue_val = f"₹{(od_val / 100000):.2f} Lac"
                        elif od_val > 0: overdue_val = f"₹{od_val:,.2f}"
                        else: overdue_val = "₹0.00"

                        # Exposure
                        exp_val = float(cm_row.get("tot_exposure") or 0)
                        exposure_num = exp_val
                        if exp_val >= 10000000: exposure_val = f"₹{(exp_val / 10000000):.2f} Cr"
                        elif exp_val >= 100000: exposure_val = f"₹{(exp_val / 100000):.2f} Lac"
                        elif exp_val > 0: exposure_val = f"₹{exp_val:,.2f}"
                        else: exposure_val = "₹0.00"

                        # SAS IN
                        sas_val = float(cm_row.get("tot_sas_in") or 0)
                        if sas_val >= 10000000: sas_in_val = f"₹{(sas_val / 10000000):.2f} Cr"
                        elif sas_val >= 100000: sas_in_val = f"₹{(sas_val / 100000):.2f} Lac"
                        elif sas_val > 0: sas_in_val = f"₹{sas_val:,.2f}"
                        else: sas_in_val = "₹0.00"

                        # SAS Variance
                        c_sas = float(cm_row.get("curr_sas") or 0)
                        o_sas = float(cm_row.get("open_sas") or 0)
                        if o_sas > 0:
                            s_var = ((c_sas - o_sas) / o_sas) * 100
                            sas_variance_val = f"{s_var:+.1f}%"
                        else:
                            sas_variance_val = "0.0%"

                        # Rotation (Receivables Turnover Ratio = Annual Sales / Receivables)
                        curr_yr_raw = current_year if current_year >= 10000000 else (current_year * 10000000.0)
                        ref_sales_amt = curr_yr_raw if current_year > 0 else float(cm_row.get("tot_sale_tot") or 0)
                        sas_rec_amt = float(cm_row.get("tot_sas_in") or 0)
                        if ref_sales_amt > 0 and sas_rec_amt > 0:
                            rot = round(ref_sales_amt / sas_rec_amt, 1)
                            rotation_val = f"{rot:.1f}x"
                            rot_subtext = "Receivables turnover"
                        elif od_val > 1000000 and ref_sales_amt > 0:
                            rot = round(ref_sales_amt / od_val, 1)
                            rotation_val = f"{rot:.1f}x"
                            rot_subtext = "Overdue turnover"
                        else:
                            rotation_val = "N/A"
                            rot_subtext = "Turnover ratio"

                        # New Dealer
                        nd_cnt = int(cm_row.get("new_dealers_curr") or 0)
                        if nd_cnt > 0:
                            new_dealer_val = str(nd_cnt)
                        else:
                            new_dealer_val = "0"

                        # Attrition
                        att_cnt = int(cm_row.get("attrition_count") or 0)
                        if att_cnt > 0:
                            attrition = str(att_cnt)
                            att_subtext = f"Inactive since {target_yr_str}"
                        else:
                            # Dynamic Attrition: Billed in previous year (e.g. 2025) but zero bills in current year (2026)
                            try:
                                prev_yr_num = int(target_yr_str) - 1
                                geo_filter_att = (
                                    hana_geo_exists_sales.replace('t."dealer_code"', 's."dealer_code"')
                                    if (is_geo_restricted and hana_geo_exists_sales)
                                    else ""
                                )
                                q_att_h = f"""
                                SELECT COUNT(DISTINCT d_prev."dealer_code") AS att_cnt
                                FROM (
                                    SELECT DISTINCT s."dealer_code"
                                    FROM {q_tbl(hist_sales_tbl)} s
                                    WHERE YEAR(s."invoice_date") = {prev_yr_num}
                                      AND CAST(s."distribution_channel" AS NVARCHAR(10)) = '10'
                                      AND COALESCE(s."indicator_cancel", '') NOT IN ('X', 'Y', '1')
                                      {geo_filter_att}
                                ) d_prev
                                WHERE d_prev."dealer_code" NOT IN (
                                    SELECT DISTINCT "dealer_code"
                                    FROM (
                                        SELECT "dealer_code" FROM {q_tbl(hist_sales_tbl)} WHERE YEAR("invoice_date") = {int(target_yr_str)} AND CAST("distribution_channel" AS NVARCHAR(10)) = '10' AND COALESCE("indicator_cancel", '') NOT IN ('X', 'Y', '1')
                                        UNION
                                        SELECT "dealer_code" FROM {q_tbl(curr_sales_tbl)} WHERE YEAR("invoice_date") = {int(target_yr_str)} AND CAST("distribution_channel" AS NVARCHAR(10)) = '10' AND COALESCE("indicator_cancel", '') NOT IN ('X', 'Y', '1')
                                    )
                                )
                                """
                                execute_query(cursor, q_att_h, is_hana=True)
                                att_row = fetchone_dict(cursor)
                                if att_row and att_row.get("att_cnt") is not None:
                                    attrition = str(att_row["att_cnt"])
                                    att_subtext = f"Inactive in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if str(target_yr_str).isdigit() else f"Inactive in {target_yr_str}"
                                else:
                                    attrition = "0"
                                    att_subtext = f"Inactive in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if str(target_yr_str).isdigit() else f"Inactive in {target_yr_str}"
                            except Exception as att_e:
                                attrition = "0"
                                att_subtext = f"Inactive in {target_yr_str}"
                except Exception as cm_err:
                    print(f"[Default Metrics] HANA CustomerMaster KPIs query failed: {cm_err}", flush=True)
                    try:
                        from utils.logger_service import log_system_error
                        log_system_error(session_id=session_id, module_name="key_metrics:customer_master_kpis", error_msg=str(cm_err))
                    except Exception:
                        pass
                    pass

        else:
            # ── Non-HANA / MySQL Fallback Path ──
            real_cust_col_sales = check_col(sales_cols, ["dealercode", "dealer_code", "customer", "kunnr"])
            if real_cust_col_sales:
                try:
                    execute_query(cursor, f"SELECT COUNT(DISTINCT s.{q_name(real_cust_col_sales)}) AS cust_count FROM {sales_from}", is_hana=is_hana)
                    row = fetchone_dict(cursor)
                    if row and row.get("cust_count") is not None:
                        billing_scope = str(row["cust_count"])
                except Exception as e:
                    # print(f"[Default Metrics] Billing scope query failed: {e}")
                    pass

            if real_cust_col_sales and cust_tbl:
                cust_id_col = check_col(table_columns[cust_tbl], ["kunnr", "dealercode", "customer"])
                dealer_type_col = check_col(table_columns[cust_tbl], ["ch_type", "ktokd", "acc_grp", "customer_type"])
                dlr_cnt_col = check_col(table_columns[cust_tbl], ["dlr_cnt", "dlrcnt", "dealer_cnt"])
                klabc_col = check_col(table_columns[cust_tbl], ["klabc"])
                klabc_filter = f"AND (c.{q_name(klabc_col)} IS NULL OR c.{q_name(klabc_col)} <> 'X')" if klabc_col else ""

                if cust_id_col:
                    try:
                        conds = []
                        if dealer_type_col:
                            conds.append(f"UPPER(TRIM(CAST(c.{q_name(dealer_type_col)} AS NVARCHAR(20)))) IN ('DL', '0001', 'Z001')")
                        if dlr_cnt_col:
                            conds.append(f"COALESCE(c.{q_name(dlr_cnt_col)}, 0) > 0")
                        dealer_filter = f"AND ({' OR '.join(conds)})" if conds else ""

                        q_ds = f"""
                            SELECT COUNT(DISTINCT s.d_code) AS dealer_count
                            FROM (
                                SELECT DISTINCT s.{q_name(real_cust_col_sales)} AS d_code
                                FROM {sales_from}
                                WHERE s.{q_name(real_cust_col_sales)} IS NOT NULL
                            ) s
                            JOIN {q_tbl(cust_tbl)} c 
                              ON (s.d_code = c.{q_name(cust_id_col)}{" OR LTRIM(s.d_code, '0') = LTRIM(CAST(c." + q_name(cust_id_col) + " AS NVARCHAR(20)), '0')" if is_hana else ""})
                            WHERE 1=1 {klabc_filter} {dealer_filter}
                        """
                        execute_query(cursor, q_ds, is_hana=is_hana)
                        row = fetchone_dict(cursor)
                        if row and row.get("dealer_count") is not None and int(row["dealer_count"]) > 0:
                            dealer_spread = str(row["dealer_count"])
                        elif billing_scope != "N/A":
                            dealer_spread = billing_scope
                    except Exception as e:
                        # print(f"[Default Metrics] Dealer spread query failed: {e}")
                        if billing_scope != "N/A":
                            dealer_spread = billing_scope

            if cust_tbl:
                exp_col = check_col(table_columns[cust_tbl], ["exposure"])
                out_col = check_col(table_columns[cust_tbl], ["outstand", "outstanding"])
                klabc_col = check_col(table_columns[cust_tbl], ["klabc"])
                klabc_filter = f"WHERE ({q_name(klabc_col)} IS NULL OR {q_name(klabc_col)} <> 'X')" if klabc_col else "WHERE 1=1"

                c_joins_sql = ""
                c_wheres_sql = ""
                if not is_hana and is_geo_restricted:
                    c_joins_list = []
                    c_wheres_list = []
                    if terr_tbl and cust_terr:
                        c_joins_list.append(f"JOIN {q_tbl(terr_tbl)} tm_c ON c.{q_name(cust_terr)} = tm_c.{q_name(t_code)}")
                        if reg_tbl and terr_reg:
                            c_joins_list.append(f"JOIN {q_tbl(reg_tbl)} rm_c ON tm_c.{q_name(terr_reg)} = rm_c.{q_name(r_code)}")
                            if zone_tbl and reg_zone:
                                c_joins_list.append(f"JOIN {q_tbl(zone_tbl)} zm_c ON rm_c.{q_name(reg_zone)} = zm_c.{q_name(z_code)}")
                    if zone_param:
                        c_wheres_list.append(f"(zm_c.{q_name(z_code)} = '{norm_zone_code}' OR UPPER(TRIM(zm_c.{q_name(z_code)})) = UPPER(TRIM('{zone_param}')) OR UPPER(TRIM(zm_c.{q_name(z_name)})) = UPPER(TRIM('{zone_param}')))")
                    if region_param:
                        c_wheres_list.append(f"(rm_c.{q_name(r_code)} = '{region_param}' OR UPPER(TRIM(rm_c.{q_name(r_name)})) = UPPER(TRIM('{region_param}')))")
                    if territory_param:
                        c_wheres_list.append(f"(tm_c.{q_name(t_code)} = '{territory_param}' OR UPPER(TRIM(tm_c.{q_name(t_name)})) = UPPER(TRIM('{territory_param}')))")
                    if c_joins_list:
                        c_joins_sql = " " + " ".join(c_joins_list)
                    if c_wheres_list:
                        c_wheres_sql = " AND " + " AND ".join(c_wheres_list)

                c_klabc = f"WHERE (c.{q_name(klabc_col)} IS NULL OR c.{q_name(klabc_col)} <> 'X')" if klabc_col else "WHERE 1=1"

                if exp_col:
                    try:
                        execute_query(cursor, f"SELECT SUM(CAST(REPLACE(TRIM(c.{q_name(exp_col)}), ',', '') AS DECIMAL(18,2))) AS val FROM {q_tbl(cust_tbl)} c{c_joins_sql} {c_klabc} AND c.{q_name(exp_col)} IS NOT NULL AND c.{q_name(exp_col)} != ''{c_wheres_sql}", is_hana=is_hana)
                        row = fetchone_dict(cursor)
                        if row and row.get("val") is not None:
                            exposure_num = float(row["val"])
                            if exposure_num >= 10000000: exposure_val = f"₹{(exposure_num / 10000000):.2f} Cr"
                            elif exposure_num >= 100000: exposure_val = f"₹{(exposure_num / 100000):.2f} Lac"
                            else: exposure_val = f"₹{exposure_num:,.2f}"
                    except Exception as e:
                        # print(f"[Default Metrics] Exposure query failed: {e}")
                        pass

                if out_col:
                    try:
                        execute_query(cursor, f"SELECT SUM(CAST(REPLACE(TRIM(c.{q_name(out_col)}), ',', '') AS DECIMAL(18,2))) AS val FROM {q_tbl(cust_tbl)} c{c_joins_sql} {c_klabc} AND c.{q_name(out_col)} IS NOT NULL AND c.{q_name(out_col)} != ''{c_wheres_sql}", is_hana=is_hana)
                        row = fetchone_dict(cursor)
                        if row and row.get("val") is not None:
                            overdue_num = float(row["val"])
                            if overdue_num >= 10000000: overdue_val = f"₹{(overdue_num / 10000000):.2f} Cr"
                            elif overdue_num >= 100000: overdue_val = f"₹{(overdue_num / 100000):.2f} Lac"
                            else: overdue_val = f"₹{overdue_num:,.2f}"
                    except Exception as e:
                        # print(f"[Default Metrics] Outstanding query failed: {e}")
                        pass

                dmbtr_sas_col = check_col(table_columns[cust_tbl], ["dmbtr_sas", "dmbtrsas"])
                sas_curr_col = check_col(table_columns[cust_tbl], ["sas_curr", "sascurr"])
                open_sas_col = check_col(table_columns[cust_tbl], ["open_sas", "opensas"])
                cols_to_sum = []
                if dmbtr_sas_col: cols_to_sum.append(f"SUM(COALESCE(c.{q_name(dmbtr_sas_col)}, 0)) AS d_sas")
                if sas_curr_col: cols_to_sum.append(f"SUM(COALESCE(c.{q_name(sas_curr_col)}, 0)) AS c_sas")
                if open_sas_col: cols_to_sum.append(f"SUM(COALESCE(c.{q_name(open_sas_col)}, 0)) AS o_sas")
                if cols_to_sum:
                    try:
                        q_sas = f"SELECT {', '.join(cols_to_sum)} FROM {q_tbl(cust_tbl)} c{c_joins_sql} {c_klabc}{c_wheres_sql}"
                        execute_query(cursor, q_sas, is_hana=is_hana)
                        row = fetchone_dict(cursor)
                        if row:
                            d_val = float(row.get("d_sas") or 0)
                            c_val = float(row.get("c_sas") or 0)
                            o_val = float(row.get("o_sas") or 0)
                            sas_num = d_val if d_val > 0 else (c_val if c_val > 0 else o_val)
                            if sas_num > 0:
                                if sas_num >= 10000000: sas_in_val = f"₹{(sas_num / 10000000):.2f} Cr"
                                elif sas_num >= 100000: sas_in_val = f"₹{(sas_num / 100000):.2f} Lac"
                                else: sas_in_val = f"₹{sas_num:,.2f}"
                                if o_val > 0:
                                    s_var = ((c_val - o_val) / o_val) * 100
                                    sas_variance_val = f"{s_var:+.1f}%"
                    except Exception as e:
                        # print(f"[Default Metrics] SAS query failed: {e}")
                        pass

                # Rotation in Non-HANA path
                if overdue_num > 0:
                    raw_rev = current_year if current_year > 0 else total_revenue
                    ref_rev = raw_rev if raw_rev > 100000 else (raw_rev * 10000000)
                    if ref_rev > 0:
                        rot = round(ref_rev / overdue_num, 1)
                        rotation_val = f"{rot:.1f}X"

                att_col = check_col(table_columns[cust_tbl], ["attration", "attrition"])
                nobill_col = check_col(table_columns[cust_tbl], ["lm_nobill", "l2m_nobill", "l3m_nobill"])
                target_att_cols = [c for c in [att_col, nobill_col] if c]
                if target_att_cols:
                    try:
                        att_conds = [f"UPPER(TRIM(CAST({q_name(c)} AS NVARCHAR(10)))) IN ('Y', '1', 'X', 'TRUE')" for c in target_att_cols]
                        q_att_cust = f"SELECT COUNT(*) AS att_count FROM {q_tbl(cust_tbl)} WHERE ({' OR '.join(att_conds)}) {klabc_filter.replace('WHERE', 'AND')}"
                        execute_query(cursor, q_att_cust, is_hana=is_hana)
                        row = fetchone_dict(cursor)
                        if row and row.get("att_count") is not None and int(row["att_count"]) > 0:
                            attrition = str(row["att_count"])
                    except Exception as e:
                        # print(f"[Default Metrics] Attrition query failed: {e}")
                        pass

            if attrition == "N/A":
                attrition = "0"

            # Dynamic non-HANA fallback for New Dealer & Attrition from sales_data
            if new_dealer_val in ("N/A", "0") and real_date_col and real_cust_col_sales:
                try:
                    q_nd_dyn = f"""
                        SELECT COUNT(DISTINCT first_billed.cust) AS nd_count
                        FROM (
                            SELECT s.{q_name(real_cust_col_sales)} AS cust, MIN(YEAR(s.{q_name(real_date_col)})) AS first_yr
                            FROM {sales_from}
                            GROUP BY s.{q_name(real_cust_col_sales)}
                            HAVING first_yr = {int(current_year_num) if current_year_num else 2026}
                        ) first_billed
                    """
                    execute_query(cursor, q_nd_dyn, is_hana=is_hana)
                    row_nd = fetchone_dict(cursor)
                    if row_nd and row_nd.get("nd_count") is not None and int(row_nd["nd_count"]) > 0:
                        new_dealer_val = str(row_nd["nd_count"])
                        new_dealer_subtext = f"Onboarded in {current_year_num or '2026'}"
                except Exception:
                    pass

            if attrition in ("N/A", "0") and real_date_col and real_cust_col_sales:
                try:
                    q_att_dyn = f"""
                        SELECT COUNT(DISTINCT d_prev.cust) AS att_cnt
                        FROM (
                            SELECT DISTINCT s.{q_name(real_cust_col_sales)} AS cust
                            FROM {sales_from}
                            WHERE YEAR(s.{q_name(real_date_col)}) = {int(current_year_num) - 1 if current_year_num else 2025}
                        ) d_prev
                        LEFT JOIN (
                            SELECT DISTINCT s.{q_name(real_cust_col_sales)} AS cust
                            FROM {sales_from}
                            WHERE YEAR(s.{q_name(real_date_col)}) = {int(current_year_num) if current_year_num else 2026}
                        ) d_curr ON d_prev.cust = d_curr.cust
                        WHERE d_curr.cust IS NULL
                    """
                    execute_query(cursor, q_att_dyn, is_hana=is_hana)
                    row_att = fetchone_dict(cursor)
                    if row_att and row_att.get("att_cnt") is not None and int(row_att["att_cnt"]) > 0:
                        attrition = str(row_att["att_cnt"])
                        att_subtext = f"Inactive since {current_year_num or '2026'}"
                except Exception:
                    pass


        # 11. Sales Target and Achievement
        sales_target_val = "N/A"
        achievement_val = "N/A"
        target_subtext = "Target sales"
        ach_subtext = "Current achievement"
        if target_tbl:
            try:
                target_col = check_col(table_columns[target_tbl], ["plan_value", "rev_plan_val", "plan_ho_val", "rev_plan", "org_plan", "value", "target", "target_value", "sales_target"])
                ymonth_col = check_col(table_columns[target_tbl], ["ymonth", "year_month", "month", "calmonth"])
                if target_col:
                    t_val = 0.0
                    ref_sales = 0.0
                    target_conds = []
                    if ymonth_col and year_param and cleaned_months:
                        yr_tgt = int(year_param)
                        ym_in_tgt = ", ".join(f"'{yr_tgt if m >= 4 else yr_tgt + 1}{str(m).zfill(2)}'" for m in cleaned_months)
                        target_conds.append(f"LEFT(CAST({q_name(ymonth_col)} AS NVARCHAR(20)), 6) IN ({ym_in_tgt})" if is_hana else f"LEFT(CAST(st.{q_name(ymonth_col)} AS CHAR(20)), 6) IN ({ym_in_tgt})")
                        ref_sales = total_revenue
                        target_subtext = f"{filter_subtext} Target" if filter_subtext else f"{yr_tgt} Target"
                        ach_subtext = f"{filter_subtext} Achievement" if filter_subtext else f"{yr_tgt} Achievement"
                    elif ymonth_col and current_year > 0 and current_year_num:
                        if is_hana:
                            target_conds.append(f"LEFT(CAST(st.{q_name(ymonth_col)} AS NVARCHAR(20)), 6) IN (SELECT DISTINCT \"REP_MONTH\" FROM \"{user_db}\".\"ZITR_DayAttribute_01_TR\" WHERE \"FIN_YEAR\" = '{current_year_num}')")
                        else:
                            next_yr_num = int(current_year_num) + 1
                            target_conds.append(f"LEFT(CAST(st.{q_name(ymonth_col)} AS CHAR(20)), 6) BETWEEN '{current_year_num}04' AND '{next_yr_num}03'")
                        ref_sales = current_year
                        target_subtext = f"FY {current_year_num}-{str(current_year_num + 1)[-2:]} Target"
                        ach_subtext = f"FY {current_year_num}-{str(current_year_num + 1)[-2:]} Achievement"
                    else:
                        ref_sales = total_revenue
                        target_subtext = "Lifetime Target"
                        ach_subtext = "Lifetime Achievement"

                    target_joins = ""
                    if is_hana and is_geo_restricted and terr_tbl:
                        hana_t_tbl = terr_tbl or "ZIVF_TerritoryMaster_01_TR"
                        hana_r_tbl = reg_tbl or "ZIVF_RegionMaster_MD_01"
                        hana_z_tbl = zone_tbl or "ZIVF_ZoneMaster_01_TR"
                        t_col_terr = check_col(table_columns[target_tbl], ["terr_code", "territory_code", "bzirk"]) or "TERR_CODE"
                        target_joins = f"""
                            INNER JOIN "{user_db}"."{hana_t_tbl}" tm_tgt ON (TRIM(st."{t_col_terr}") = TRIM(tm_tgt."BZIRK") OR LTRIM(TRIM(st."{t_col_terr}"), '0') = LTRIM(TRIM(tm_tgt."BZIRK"), '0'))
                            LEFT JOIN (
                                SELECT DISTINCT TRIM("region_code") AS REGION_CODE, TRIM("region_name") AS REGION_NAME, TRIM("zone_code") AS ZONE_CODE
                                FROM "{user_db}"."{hana_r_tbl}"
                            ) rm_tgt ON (rm_tgt.REGION_CODE = tm_tgt."REGIO" OR (tm_tgt."P_ZONE" = rm_tgt.ZONE_CODE AND tm_tgt."REGIO" = rm_tgt.REGION_NAME))
                            LEFT JOIN "{user_db}"."{hana_z_tbl}" zm_tgt ON (zm_tgt."P_ZONE" = COALESCE(NULLIF(TRIM(tm_tgt."P_ZONE"), ''), NULLIF(TRIM(rm_tgt.ZONE_CODE), '')))
                        """
                        if zone_param:
                            target_conds.append(f"(COALESCE(tm_tgt.\"P_ZONE\", rm_tgt.ZONE_CODE) = '{norm_zone_code}' OR UPPER(TRIM(COALESCE(zm_tgt.\"NAME\", zm_tgt.\"P_ZONE\"))) = UPPER(TRIM('{zone_param}')) OR UPPER(TRIM(COALESCE(zm_tgt.\"NAME\", zm_tgt.\"P_ZONE\"))) LIKE UPPER(TRIM('%{zone_param}%')))")
                        if region_param:
                            target_conds.append(f"(UPPER(TRIM(rm_tgt.REGION_NAME)) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(rm_tgt.REGION_CODE)) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(tm_tgt.\"REGIO\")) = UPPER(TRIM('{region_param}')) OR UPPER(TRIM(rm_tgt.REGION_NAME)) LIKE UPPER(TRIM('%{region_param}%')))")
                        if territory_param:
                            target_conds.append(f"(tm_tgt.\"BZIRK\" = '{territory_param}' OR UPPER(TRIM(tm_tgt.\"NAME\")) = UPPER(TRIM('{territory_param}')))")
                    elif is_geo_restricted and terr_tbl:
                        t_col_terr = check_col(table_columns[target_tbl], ["terr_code", "territory_code", "bzirk"])
                        if t_col_terr:
                            t_code_tgt = check_col(table_columns[terr_tbl], ["territory_code", "bzirk", "territory"]) or "territory_code"
                            t_name_tgt = check_col(table_columns[terr_tbl], ["territory_name", "name"])
                            target_joins += f" JOIN {q_tbl(terr_tbl)} tm_tgt ON st.{q_name(t_col_terr)} = tm_tgt.{q_name(t_code_tgt)}"
                            if territory_param:
                                if t_name_tgt:
                                    target_conds.append(f"(tm_tgt.{q_name(t_code_tgt)} = '{territory_param}' OR UPPER(TRIM(tm_tgt.{q_name(t_name_tgt)})) = UPPER(TRIM('{territory_param}')))")
                                else:
                                    target_conds.append(f"tm_tgt.{q_name(t_code_tgt)} = '{territory_param}'")
                            terr_reg_tgt = check_col(table_columns[terr_tbl], ["region_code", "regio", "region", "area"])
                            if reg_tbl and terr_reg_tgt:
                                r_code_tgt = check_col(table_columns[reg_tbl], ["region", "region_code", "regio"]) or "region"
                                r_name_tgt = check_col(table_columns[reg_tbl], ["region_name", "name"])
                                target_joins += f" JOIN {q_tbl(reg_tbl)} rm_tgt ON tm_tgt.{q_name(terr_reg_tgt)} = rm_tgt.{q_name(r_code_tgt)}"
                                if region_param:
                                    if r_name_tgt:
                                        target_conds.append(f"(UPPER(TRIM(rm_tgt.{q_name(r_name_tgt)})) = UPPER(TRIM('{region_param}')) OR CAST(rm_tgt.{q_name(r_code_tgt)} AS CHAR) = '{region_param}')")
                                    else:
                                        target_conds.append(f"CAST(rm_tgt.{q_name(r_code_tgt)} AS CHAR) = '{region_param}'")
                                reg_zone_tgt = check_col(table_columns[reg_tbl], ["zone", "zone_code", "p_zone"])
                                if zone_tbl and reg_zone_tgt:
                                    z_code_tgt = check_col(table_columns[zone_tbl], ["zone_code", "p_zone", "zone"]) or "zone_code"
                                    z_name_tgt = check_col(table_columns[zone_tbl], ["zone_name", "name"])
                                    target_joins += f" JOIN {q_tbl(zone_tbl)} zm_tgt ON rm_tgt.{q_name(reg_zone_tgt)} = zm_tgt.{q_name(z_code_tgt)}"
                                    if zone_param:
                                        z_conds_t = [f"rm_tgt.{q_name(reg_zone_tgt)} = '{norm_zone_code}'", f"rm_tgt.{q_name(reg_zone_tgt)} = '{zone_param}'"]
                                        if z_name_tgt:
                                            z_conds_t.append(f"UPPER(TRIM(zm_tgt.{q_name(z_name_tgt)})) = UPPER(TRIM('{norm_zone_name}'))")
                                            z_conds_t.append(f"UPPER(TRIM(zm_tgt.{q_name(z_name_tgt)})) = UPPER(TRIM('{zone_param}'))")
                                        target_conds.append(f"({' OR '.join(z_conds_t)})")
                                elif reg_zone_tgt and zone_param:
                                    target_conds.append(f"(rm_tgt.{q_name(reg_zone_tgt)} = '{norm_zone_code}' OR rm_tgt.{q_name(reg_zone_tgt)} = '{zone_param}')")

                    target_filter = ("WHERE " + " AND ".join(target_conds)) if target_conds else ""
                    if is_hana:
                        execute_query(cursor, f"SELECT SUM(COALESCE(st.{q_name(target_col)}, 0)) AS total_target FROM {q_tbl(target_tbl)} st {target_joins} {target_filter}", is_hana=is_hana)
                    else:
                        execute_query(cursor, f"SELECT SUM(CAST(REPLACE(TRIM(st.{q_name(target_col)}), ',', '') AS DECIMAL(18,2))) AS total_target FROM {q_tbl(target_tbl)} st {target_joins} {target_filter}", is_hana=is_hana)
                    t_row = fetchone_dict(cursor)
                    if t_row and t_row.get("total_target") is not None and float(t_row["total_target"]) > 0:
                        t_val = float(t_row["total_target"])
                    elif target_filter and not is_geo_restricted:
                        # Fallback to total target if year filter yielded zero
                        if is_hana:
                            execute_query(cursor, f"SELECT SUM(COALESCE({q_name(target_col)}, 0)) AS total_target FROM {q_tbl(target_tbl)}", is_hana=is_hana)
                        else:
                            execute_query(cursor, f"SELECT SUM(CAST(REPLACE(TRIM({q_name(target_col)}), ',', '') AS DECIMAL(18,2))) AS total_target FROM {q_tbl(target_tbl)}", is_hana=is_hana)
                        t_row = fetchone_dict(cursor)
                        if t_row and t_row.get("total_target") is not None:
                            t_val = float(t_row["total_target"])
                            ref_sales = total_revenue
                            target_subtext = "Lifetime Target"
                            ach_subtext = "Lifetime Achievement"

                    if t_val > 0:
                        t_val_cr = t_val / 10000000.0 if t_val >= 10000000 else t_val
                        sales_target_val = f"₹{t_val_cr:,.2f} Cr"
                        if ref_sales > 0:
                            ref_sales_cr = ref_sales / 10000000.0 if ref_sales >= 10000000 else ref_sales
                            ach = (ref_sales_cr / t_val_cr) * 100
                            achievement_val = f"{ach:.2f}%"
            except Exception as e:
                print(f"[Default Metrics] Sales target query failed: {e}", flush=True)
                try:
                    from utils.logger_service import log_system_error
                    log_system_error(session_id=session_id, module_name="key_metrics:sales_target", error_msg=str(e))
                except Exception:
                    pass

        # 12. New Dealer (Onboarded in current operational year, e.g. 2026)
        target_yr_str = str(current_year_num) if current_year_num else str(datetime.now().year)
        if new_dealer_val == "N/A":
            new_dealer_subtext = f"Onboarded in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if str(target_yr_str).isdigit() else f"Onboarded in {target_yr_str}"
        if cust_tbl and new_dealer_val in ("N/A", "0"):
            erdat_col = check_col(table_columns[cust_tbl], ["erdat", "created_date", "fs_bill_dt", "first_bill_date"])
            klabc_col = check_col(table_columns[cust_tbl], ["klabc"])
            klabc_filter = f"AND ({q_name(klabc_col)} IS NULL OR {q_name(klabc_col)} <> 'X')" if klabc_col else ""

            if erdat_col:
                try:
                    q_nd = f"""
                        SELECT COUNT(*) AS nd_count 
                        FROM {q_tbl(cust_tbl)} cm
                        {hana_geo_join_cm if is_hana else ''}
                        WHERE cm.{q_name(erdat_col)} IS NOT NULL 
                          AND (
                              CAST(cm.{q_name(erdat_col)} AS NVARCHAR(20)) LIKE '{target_yr_str}%'
                              OR LEFT(CAST(cm.{q_name(erdat_col)} AS NVARCHAR(20)), 4) = '{target_yr_str}'
                          )
                          {klabc_filter}
                          {hana_geo_where_cm if is_hana else ''}
                    """ if is_hana else f"""
                        SELECT COUNT(*) AS nd_count 
                        FROM {q_tbl(cust_tbl)} 
                        WHERE {q_name(erdat_col)} IS NOT NULL 
                          AND (
                              CAST({q_name(erdat_col)} AS CHAR(20)) LIKE '{target_yr_str}%'
                              OR LEFT(CAST({q_name(erdat_col)} AS CHAR(20)), 4) = '{target_yr_str}'
                          )
                          {klabc_filter}
                    """
                    execute_query(cursor, q_nd, is_hana=is_hana)
                    row = fetchone_dict(cursor)
                    if row and row.get("nd_count") is not None and int(row["nd_count"]) > 0:
                        new_dealer_val = str(row["nd_count"])
                except Exception as e:
                    # print(f"[Default Metrics] New dealer query failed: {e}")
                    pass

        # Dynamic fallback for New Dealer from sales_from if still N/A or 0
        if new_dealer_val in ("N/A", "0") and real_date_col and real_cust_col_sales:
            try:
                q_nd_dyn = f"""
                    SELECT COUNT(DISTINCT first_billed.cust) AS nd_count
                    FROM (
                        SELECT s.{q_name(real_cust_col_sales)} AS cust, MIN(YEAR(s.{q_name(real_date_col)})) AS first_yr
                        FROM {sales_from}
                        GROUP BY s.{q_name(real_cust_col_sales)}
                        HAVING first_yr = {int(target_yr_str)}
                    ) first_billed
                """
                execute_query(cursor, q_nd_dyn, is_hana=is_hana)
                row_nd = fetchone_dict(cursor)
                if row_nd and row_nd.get("nd_count") is not None and int(row_nd["nd_count"]) > 0:
                    new_dealer_val = str(row_nd["nd_count"])
                    new_dealer_subtext = f"Onboarded in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if str(target_yr_str).isdigit() else f"Onboarded in {target_yr_str}"
            except Exception:
                pass

        # Format total revenue
        # Total Sales Revenue
        if is_hana:
            formatted_revenue = f"₹{float(total_revenue):,.2f} Cr"
        else:
            formatted_revenue = f"₹{float(total_revenue):,.2f}"
            if total_revenue >= 10000000:
                formatted_revenue = f"₹{(total_revenue / 10000000):.2f} Cr"
            elif total_revenue >= 100000:
                formatted_revenue = f"₹{(total_revenue / 100000):.2f} Lac"

        if is_filtered and filter_subtext:
            rev_subtext = filter_subtext
        elif current_year > 0 and current_year_num:
            rev_cr = current_year / 10000000.0 if current_year >= 10000000 else current_year
            formatted_revenue = f"₹{rev_cr:,.2f} Cr"
            rev_subtext = f"FY {current_year_num}-{str(current_year_num + 1)[-2:]} revenue"
        elif min_sales_yr and max_sales_yr:
            rev_subtext = f"Lifetime revenue ({min_sales_yr}-{max_sales_yr})"
        else:
            rev_subtext = "Lifetime revenue"

        # Format Sales Actual
        actual_subtext = "Actual sales"
        if cleaned_months or (start_date and end_date):
            formatted_actual = formatted_revenue
            actual_subtext = f"{filter_subtext} Actual" if filter_subtext else "Actual sales"
        elif current_year > 0 and current_year_num:
            actual_revenue = current_year
            actual_cr = actual_revenue / 10000000.0 if actual_revenue >= 10000000 else actual_revenue
            formatted_actual = f"₹{actual_cr:,.2f} Cr"
            actual_subtext = f"FY {current_year_num}-{str(current_year_num + 1)[-2:]} Actual"
        else:
            formatted_actual = formatted_revenue
            actual_subtext = "Lifetime Actual"

        if is_filtered and total_revenue <= 0:
            attrition = "N/A"
            att_subtext = f"No data for {filter_subtext}" if filter_subtext else "No data"

        # Determine KPI #3 (Position / Leading Region)
        kpi3_label = "Leading Region"
        kpi3_val = str(leading_region)
        kpi3_subtext = "Most profitable region"

        if is_geo_restricted:
            if region_param:
                # Region restricted: show region's position within their zone
                reg_rank = None
                zone_display = norm_zone_name or norm_zone_code or "Central Zone"
                try:
                    if not norm_zone_code and reg_tbl:
                        r_code_c = check_col(table_columns.get(reg_tbl, {}), ["region", "region_code", "regio"]) or "region"
                        r_name_c = check_col(table_columns.get(reg_tbl, {}), ["region_name", "name"]) or "region_name"
                        reg_zone_c = check_col(table_columns.get(reg_tbl, {}), ["zone", "zone_code"])
                        if reg_zone_c:
                            execute_query(cursor, f"SELECT {q_name(reg_zone_c)} AS z FROM {q_tbl(reg_tbl)} WHERE UPPER(TRIM({q_name(r_name_c)})) = UPPER(TRIM('{region_param}')) OR CAST({q_name(r_code_c)} AS CHAR) = '{region_param}' LIMIT 1", is_hana=is_hana)
                            zr = fetchone_dict(cursor)
                            if zr and zr.get("z"):
                                norm_zone_code = ZONE_CODE_MAP.get(str(zr["z"]).strip().upper(), str(zr["z"]).strip())
                                zone_display = ZONE_NAME_MAP.get(norm_zone_code.upper(), norm_zone_code)

                    z_cond = f"WHERE rm_rnk.{q_name(reg_zone or 'zone')} = '{norm_zone_code}'" if norm_zone_code and reg_zone else ""
                    if zone_tbl and norm_zone_name and z_name and reg_zone:
                        z_cond = f"WHERE (rm_rnk.{q_name(reg_zone)} = '{norm_zone_code}' OR UPPER(TRIM(zm_rnk.{q_name(z_name)})) = UPPER(TRIM('{norm_zone_name}')))"

                    rank_q = f"""
                        SELECT rm_rnk.{q_name(r_name or 'region_name')} AS reg_name, SUM({join_revenue_expr.replace('s.', 's_rnk.')}) AS rev
                        FROM {q_tbl(primary_sales_tbl)} s_rnk
                        JOIN {q_tbl(cust_tbl)} cm_rnk ON (s_rnk.{q_name(sales_cust_c)} = cm_rnk.{q_name(cust_pk)})
                        JOIN {q_tbl(terr_tbl)} tm_rnk ON cm_rnk.{q_name(cust_terr)} = tm_rnk.{q_name(t_code)}
                        JOIN {q_tbl(reg_tbl)} rm_rnk ON tm_rnk.{q_name(terr_reg)} = rm_rnk.{q_name(r_code)}
                        LEFT JOIN {q_tbl(zone_tbl)} zm_rnk ON rm_rnk.{q_name(reg_zone or 'zone')} = zm_rnk.{q_name(z_code or 'zone_code')}
                        {z_cond}
                        GROUP BY rm_rnk.{q_name(r_name or 'region_name')}
                        ORDER BY rev DESC
                    """
                    execute_query(cursor, rank_q, is_hana=is_hana)
                    rank_rows = fetchall_dict(cursor)
                    if rank_rows:
                        for idx, r_row in enumerate(rank_rows):
                            r_nm = str(r_row.get("reg_name") or "").strip().upper()
                            if r_nm == region_param.strip().upper():
                                reg_rank = idx + 1
                                break
                except Exception:
                    pass

                kpi3_label = "Region Position"
                kpi3_val = f"#{reg_rank}" if reg_rank else "#1"
                kpi3_subtext = f"Position in {zone_display}"
            elif zone_param:
                # Zone restricted: show zone's position among all zones
                zone_rank = None
                try:
                    rank_z_q = f"""
                        SELECT zm_rnk.{q_name(z_code or 'zone_code')} AS z_code, zm_rnk.{q_name(z_name or 'zone_name')} AS z_name, SUM({join_revenue_expr.replace('s.', 's_rnk.')}) AS rev
                        FROM {q_tbl(primary_sales_tbl)} s_rnk
                        JOIN {q_tbl(cust_tbl)} cm_rnk ON (s_rnk.{q_name(sales_cust_c)} = cm_rnk.{q_name(cust_pk)})
                        JOIN {q_tbl(terr_tbl)} tm_rnk ON cm_rnk.{q_name(cust_terr)} = tm_rnk.{q_name(t_code)}
                        JOIN {q_tbl(reg_tbl)} rm_rnk ON tm_rnk.{q_name(terr_reg)} = rm_rnk.{q_name(r_code)}
                        JOIN {q_tbl(zone_tbl)} zm_rnk ON rm_rnk.{q_name(reg_zone or 'zone')} = zm_rnk.{q_name(z_code or 'zone_code')}
                        GROUP BY zm_rnk.{q_name(z_code or 'zone_code')}, zm_rnk.{q_name(z_name or 'zone_name')}
                        ORDER BY rev DESC
                    """
                    execute_query(cursor, rank_z_q, is_hana=is_hana)
                    z_rows = fetchall_dict(cursor)
                    if z_rows:
                        for idx, z_row in enumerate(z_rows):
                            zc_m = str(z_row.get("z_code") or "").strip().upper()
                            zn_m = str(z_row.get("z_name") or "").strip().upper()
                            if (norm_zone_code and zc_m == norm_zone_code.upper()) or (norm_zone_name and zn_m == norm_zone_name.upper()) or (zone_param and (zc_m == zone_param.upper() or zn_m == zone_param.upper())):
                                zone_rank = idx + 1
                                break
                except Exception:
                    pass

                kpi3_label = "Zone Position"
                kpi3_val = f"#{zone_rank}" if zone_rank else "#1"
                kpi3_subtext = "Position among all Zones"
            elif territory_param:
                # Territory restricted: show territory position in region
                terr_rank = None
                reg_disp = region_param or "Region"
                try:
                    rank_t_q = f"""
                        SELECT tm_rnk.{q_name(t_code or 'territory_code')} AS t_code, tm_rnk.{q_name(t_name or 'territory_name')} AS t_name, SUM({join_revenue_expr.replace('s.', 's_rnk.')}) AS rev
                        FROM {q_tbl(primary_sales_tbl)} s_rnk
                        JOIN {q_tbl(cust_tbl)} cm_rnk ON (s_rnk.{q_name(sales_cust_c)} = cm_rnk.{q_name(cust_pk)})
                        JOIN {q_tbl(terr_tbl)} tm_rnk ON cm_rnk.{q_name(cust_terr)} = tm_rnk.{q_name(t_code)}
                        JOIN {q_tbl(reg_tbl)} rm_rnk ON tm_rnk.{q_name(terr_reg)} = rm_rnk.{q_name(r_code)}
                        WHERE (rm_rnk.{q_name(r_name or 'region_name')} = '{region_param}' OR CAST(rm_rnk.{q_name(r_code or 'region')} AS CHAR) = '{region_param}')
                        GROUP BY tm_rnk.{q_name(t_code or 'territory_code')}, tm_rnk.{q_name(t_name or 'territory_name')}
                        ORDER BY rev DESC
                    """
                    execute_query(cursor, rank_t_q, is_hana=is_hana)
                    t_rows = fetchall_dict(cursor)
                    if t_rows:
                        for idx, t_row in enumerate(t_rows):
                            tc_m = str(t_row.get("t_code") or "").strip().upper()
                            tn_m = str(t_row.get("t_name") or "").strip().upper()
                            if tc_m == territory_param.strip().upper() or tn_m == territory_param.strip().upper():
                                terr_rank = idx + 1
                                break
                except Exception:
                    pass

                kpi3_label = "Territory Position"
                kpi3_val = f"#{terr_rank}" if terr_rank else "#1"
                kpi3_subtext = f"Position in {reg_disp}"

        mtd_rev_val = None
        mtd_rev_sub = "Current Month MTD"
        if is_hana and not is_filtered:
            try:
                _mtd_sql = f"""
                    SELECT
                        ROUND(SUM(COALESCE(s."ndp_value", 0)) / 10000000.0, 2) AS mtd_cr,
                        MAX(da."REP_MONTH") AS rep_m
                    FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR" s
                    INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"
                    INNER JOIN "{user_db}"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = LTRIM(TRIM(TO_VARCHAR(cm."KUNNR")), '0')
                    WHERE da."REP_MONTH" = (
                        SELECT MAX(da2."REP_MONTH")
                        FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR" s2
                        INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da2 ON s2."invoice_date" = da2."Date_"
                    )
                      AND s."distribution_channel" IN ('10', '50') AND s."SPART" IN ('10', '20')
                      AND ((s."distribution_channel" = '10' AND COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') IN ('IN', 'NP', 'BT')) OR (s."distribution_channel" = '50' AND TRIM(s."LAND1") IN ('NP', 'BT')))
                      AND COALESCE(s."indicator_cancel", '') <> 'X'
                      AND COALESCE(cm."KLABC", '') <> 'X'
                """
                cursor.execute(_mtd_sql)
                _mtd_r = cursor.fetchone()
                if _mtd_r and _mtd_r[0] is not None:
                    mtd_rev_val = f"₹{float(_mtd_r[0]):,.2f} Cr"
                    _rm = str(_mtd_r[1] or "").strip()
                    if len(_rm) == 6 and _rm.isdigit():
                        import calendar as _cal
                        mtd_rev_sub = f"{_cal.month_abbr[int(_rm[4:6])]} {_rm[:4]} MTD"
            except Exception as _mtd_err:
                print(f"[Default Metrics] MTD calc skipped: {_mtd_err}", flush=True)

            # Align Billing Scope, Dealer Spread, New Dealer, and Attrition to FY-wise (REP_MONTH <= Current Month)
            try:
                _fy_yr = int(current_year_num or 2026)
                _prev_fy_yr = _fy_yr - 1
                _curr_rm_sql = f'SELECT MAX(da."REP_MONTH") FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR" s INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"'
                cursor.execute(_curr_rm_sql)
                _rm_row = cursor.fetchone()
                _curr_rm = str(_rm_row[0] or "").strip() if _rm_row else ""
                _rm_cond = f'AND da."REP_MONTH" <= \'{_curr_rm}\'' if len(_curr_rm) == 6 else ""

                _std_base = f"""
                    SELECT "dealer_code", "invoice_date", "distribution_channel", "SPART", "LAND1", "indicator_cancel", "invoice_number", "plant", "FKART"
                    FROM "{user_db}"."ZPVF_SD_SalesHistory_01_TR"
                    WHERE "invoice_date" < (SELECT COALESCE(MIN("invoice_date"), '9999-12-31') FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR")
                    UNION ALL
                    SELECT "dealer_code", "invoice_date", "distribution_channel", "SPART", "LAND1", "indicator_cancel", "invoice_number", "plant", "FKART"
                    FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR"
                    WHERE "invoice_date" >= (SELECT COALESCE(MIN("invoice_date"), '9999-12-31') FROM "{user_db}"."ZPVF_SD_CurrentSales_01_TR")
                """
                _std_where = f"""
                    s."distribution_channel" IN ('10', '50') AND s."SPART" IN ('10', '20')
                    AND ((s."distribution_channel" = '10' AND COALESCE(NULLIF(TRIM(s."LAND1"), ''), 'IN') IN ('IN', 'NP', 'BT')) OR (s."distribution_channel" = '50' AND TRIM(s."LAND1") IN ('NP', 'BT')))
                    AND COALESCE(s."indicator_cancel", '') <> 'X'
                    AND COALESCE(cm."KLABC", '') <> 'X'
                """
                cursor.execute(f"""
                    SELECT
                        COUNT(DISTINCT LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0')) AS bs,
                        COUNT(DISTINCT CASE WHEN (TRIM(cm."KTOKD") = 'Z001' OR UPPER(TRIM(cm."CH_TYPE")) = 'DL') THEN LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') END) AS ds
                    FROM ({_std_base}) s
                    INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"
                    INNER JOIN "{user_db}"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = LTRIM(TRIM(TO_VARCHAR(cm."KUNNR")), '0')
                    WHERE CAST(da."FIN_YEAR" AS INT) = {_fy_yr} {_rm_cond} AND {_std_where}
                """)
                _b_row = cursor.fetchone()
                if _b_row:
                    billing_scope = str(int(_b_row[0] or 0))
                    dealer_spread = str(int(_b_row[1] or 0))

                cursor.execute(f"""
                    SELECT COUNT(*) FROM (
                        SELECT LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') AS dlr, MIN(s."invoice_date") AS first_dt
                        FROM ({_std_base}) s
                        INNER JOIN "{user_db}"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = LTRIM(TRIM(TO_VARCHAR(cm."KUNNR")), '0')
                        WHERE {_std_where}
                        GROUP BY LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0')
                    ) t
                    INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON t.first_dt = da."Date_"
                    WHERE CAST(da."FIN_YEAR" AS INT) = {_fy_yr} {_rm_cond}
                """)
                _n_row = cursor.fetchone()
                if _n_row:
                    new_dealer_val = str(int(_n_row[0] or 0))

                cursor.execute(f"""
                    SELECT COUNT(DISTINCT p.dlr) FROM (
                        SELECT DISTINCT LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') AS dlr
                        FROM "{user_db}"."ZPVF_SD_SalesHistory_01_TR" s
                        INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"
                        INNER JOIN "{user_db}"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = LTRIM(TRIM(TO_VARCHAR(cm."KUNNR")), '0')
                        WHERE CAST(da."FIN_YEAR" AS INT) = {_prev_fy_yr} AND {_std_where}
                    ) p
                    WHERE NOT EXISTS (
                        SELECT 1 FROM ({_std_base}) s
                        INNER JOIN "{user_db}"."ZITR_DayAttribute_01_TR" da ON s."invoice_date" = da."Date_"
                        INNER JOIN "{user_db}"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = LTRIM(TRIM(TO_VARCHAR(cm."KUNNR")), '0')
                        WHERE CAST(da."FIN_YEAR" AS INT) = {_fy_yr} {_rm_cond}
                          AND LTRIM(TRIM(TO_VARCHAR(s."dealer_code")), '0') = p.dlr AND {_std_where}
                    )
                """)
                _a_row = cursor.fetchone()
                if _a_row:
                    attrition = str(int(_a_row[0] or 0))
            except Exception as _fy_cnt_err:
                print(f"[Default Metrics] FY counts calc skipped: {_fy_cnt_err}", flush=True)

        metrics_data = {
            "metric_1": {
                "label": "Total Sales Revenue", 
                "value": formatted_revenue, 
                "subtext": rev_subtext
            },
            **({"metric_17": {
                "label": "MTD Sales Revenue",
                "value": mtd_rev_val,
                "subtext": mtd_rev_sub
            }} if mtd_rev_val else {}),
            "metric_2": {
                "label": "Top Performing Tyre Category", 
                "value": str(top_tyre), 
                "subtext": f"Highest revenue generator (FY {current_year_num}-{str(current_year_num + 1)[-2:]})" if current_year_num else "Highest revenue generator"
            },
            "metric_3": {
                "label": kpi3_label, 
                "value": str(kpi3_val), 
                "subtext": f"{kpi3_subtext} (FY {current_year_num}-{str(current_year_num + 1)[-2:]})" if (not is_filtered and current_year_num) else kpi3_subtext
            },
            "metric_4": {
                "label": "Year-over-Year Growth", 
                "value": f"{yoy:+0.2f}%" if previous_year > 0 else ("0.00%" if current_year > 0 else "N/A"), 
                "subtext": yoy_subtext
            },
            "metric_5": {"label": "Achievement", "value": achievement_val, "subtext": ach_subtext},
            "metric_6": {"label": "Sales Target", "value": sales_target_val, "subtext": target_subtext},
            "metric_10": {"label": "Billing Scope", "value": billing_scope, "subtext": f"Billed in {filter_subtext}" if (cleaned_months and filter_subtext) else (f"Billed in FY {target_yr_str}-{str(int(target_yr_str) + 1)[-2:]}" if (target_yr_str and str(target_yr_str).isdigit()) else "Customers billed")},
            "metric_11": {"label": "Dealer Spread", "value": dealer_spread, "subtext": "Active dealers"},
            "metric_15": {"label": "New Dealer", "value": new_dealer_val, "subtext": new_dealer_subtext},
            "metric_16": {"label": "Attrition", "value": attrition, "subtext": att_subtext}
        }
        try:
            calc_sec = round(time.time() - start_calc_t, 2) if 'start_calc_t' in locals() else 0.0
            if is_filtered:
                set_cached_component_data(conn, session_id, "key_metrics", metrics_data, filter_context, duration_sec=calc_sec)
            else:
                save_dashboard_key_metrics(conn, session_id, metrics_data)
                set_cached_component_data(conn, session_id, "key_metrics", metrics_data, "all", duration_sec=calc_sec)
        except Exception:
            pass
        return jsonify({"status": "success", "data": metrics_data}), 200

    except Exception as exc:
        print(f"[Default Metrics] Database query failed: {exc}", flush=True)
        return jsonify({
            "status": "error",
            "message": "Database query failed.",
            "details": str(exc)
        }), 500

    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
        if cursor and not is_hana:
            try: cursor.close()
            except Exception: pass
        if conn and hasattr(conn, "is_connected") and conn.is_connected():
            try: conn.close()
            except Exception: pass


def _hana_grouped_fact_union(schema, boundary, date_cond, select_list, group_list, extra_where=""):
    """
    Memory-safe fact source for the Default Metrics queries.
    Every filter (channel / SPART / LAND1 / cancel / date_cond - exactly the original rules)
    is applied INSIDE each fact branch and each branch is GROUPed immediately, so HANA only ever
    returns a few thousand aggregate rows (per dealer / SKU) instead of 31M invoice rows.
    Alias of both branches is `t` (date_cond / extra_where reference t."...").
    """
    from helper.sales_filter_helper import SALES_HISTORY_VIEW, SALES_CURRENT_VIEW
    common = _default_metrics_common_where("t")
    b = f"TO_DATE('{str(boundary)[:10]}', 'YYYY-MM-DD')"
    hist = (f'SELECT {select_list} FROM "{schema}"."{SALES_HISTORY_VIEW}" t '
            f'WHERE {common} AND t."invoice_date" < {b} AND ({date_cond}){extra_where} GROUP BY {group_list}')
    curr = (f'SELECT {select_list} FROM "{schema}"."{SALES_CURRENT_VIEW}" t '
            f'WHERE {common} AND t."invoice_date" >= {b} AND ({date_cond}){extra_where} GROUP BY {group_list}')
    return hist + "\n UNION ALL\n " + curr


def _default_metrics_common_where(alias="t"):
    """The ORIGINAL Default-Metrics / Key-Metrics fact filter (unchanged business rules)."""
    p = f"{alias}." if alias else ""
    return (
        f"CAST({p}\"distribution_channel\" AS NVARCHAR(10)) IN ('10', '50') "
        f"AND {p}\"SPART\" IN ('10', '20') "
        f"AND COALESCE({p}\"indicator_cancel\", '') NOT IN ('X', 'Y', '1') "
        f"AND ("
        f"(CAST({p}\"distribution_channel\" AS NVARCHAR(10)) = '10' AND COALESCE(NULLIF({p}\"LAND1\", ''), 'IN') IN ('IN', 'NP', 'BT')) "
        f"OR "
        f"(CAST({p}\"distribution_channel\" AS NVARCHAR(10)) = '50' AND {p}\"LAND1\" IN ('NP', 'BT'))"
        f")"
    )


def _default_metrics_boundary(cursor, schema):
    """Original inline BOUNDARY: MIN(invoice_date) of qualifying CurrentSales rows (tiny 370k-row scan)."""
    min_curr = "9999-12-31"
    try:
        cursor.execute(
            f'SELECT COALESCE(MIN("invoice_date"), \'9999-12-31\') FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR" '
            f'WHERE CAST("distribution_channel" AS NVARCHAR(10)) IN (\'10\', \'50\') '
            f'AND "SPART" IN (\'10\', \'20\') AND COALESCE("indicator_cancel", \'\') NOT IN (\'X\', \'Y\', \'1\')'
        )
        r = cursor.fetchone()
        if r and r[0]:
            min_curr = str(r[0])[:10]
    except Exception:
        pass
    return min_curr


def _hana_not_inactive_dealer(schema, alias="t"):
    """
    Original rule for Total Sales Revenue / Top Tyre: exclude dealers whose CustomerMaster row has KLABC = 'X'
    (dealers MISSING from the master are kept, exactly like the original NOT EXISTS). Null-safe NOT IN
    on the normalised dealer key.
    """
    return (
        f' AND ({alias}."dealer_code" IS NULL OR LTRIM(TRIM({alias}."dealer_code"), \'0\') NOT IN ('
        f'SELECT LTRIM(TRIM("KUNNR"), \'0\') FROM "{schema}"."ZIVF_CustomerMaster_01_MD" '
        f'WHERE UPPER(TRIM("KLABC")) = \'X\' AND "KUNNR" IS NOT NULL))'
    )


def _hana_active_dealer_in(schema, alias="t"):
    """Semi-join: dealer must exist in CustomerMaster and COALESCE(KLABC,'') <> 'X' (single equality key)."""
    from helper.sales_filter_helper import customer_dim_sql
    return (f' AND LTRIM(TRIM({alias}."dealer_code"), \'0\') IN '
            f'(SELECT KUNNR_N FROM ({customer_dim_sql(schema, extra_columns=())}) )')


def _bulk_key_metrics_hana_chunked(cursor, schema):
    """
    Memory-safe replacement for the five 4-year full-history scans of the Key Metrics bulk sync.

    Every statement touches ONE reporting month (rev / tyre / region) or ONE financial year
    (billing scope / attrition), never the whole history, so no single HANA statement can approach
    STATEMENT_MEMORY_LIMIT.  Chunks run strictly one after another.

    Results are identical in shape to the old queries (rounded per (FY, YR, MO, group) exactly like
    before, then accumulated in Python), with the standard business rules applied by
    the same business rules as the original queries (channel 10/50, SPART, LAND1, cancel NOT IN X/Y/1;
    tyre filter only for Top Tyre; active-customer join only for Leading Region).
    """
    from datetime import date, timedelta
    from helper.sap_connection import get_rolling_sales_boundary
    from helper.sales_filter_helper import (
        prime_cancel_columns, build_sales_source, active_dealer_cond, list_rep_months, list_fin_years,
        customer_dim_sql, sku_dim_sql, get_tyre_sku_filter, run_chunked, CALENDAR_VIEW
    )

    prime_cancel_columns(cursor, schema)
    boundary = get_rolling_sales_boundary(cursor, schema)
    _common = _default_metrics_common_where("s")

    today = date.today()
    # Need current FY + 2 prior active FYs (2024..2026) + 1 baseline FY (2023) for YoY/Attrition; skip 2022.
    win_from = date(today.year - 3, 3, 28)
    win_from_s = win_from.isoformat()
    win_to_s = (today + timedelta(days=2)).isoformat()

    out = {
        "monthly_rev": {}, "fin_year_rev": {},
        "monthly_top_tyre": {}, "fin_year_top_tyre": {},
        "monthly_lead_reg": {}, "fin_year_lead_reg": {},
        "fin_year_bscope": {}, "qtr_bscope": {}, "monthly_bscope": {},
        "fin_year_attrition": {},
    }
    failed_fys = set()

    fys = list_fin_years(cursor, schema, win_from_s, win_to_s)
    max_fy = max(int(x[0]) for x in fys) if fys else 0
    print(f"[Bulk Sync Key Metrics] year-wise chunked: {len(fys)} financial years "
          f"(window {win_from_s}..{win_to_s}, boundary {boundary})", flush=True)

    cat_dedup = (f'SELECT TRIM("CAT_CODE") AS "CAT_CODE", MAX("REP_CAT") AS "REP_CAT" '
                 f'FROM "{schema}"."ZIVF_CategoryMaster_01_TR" GROUP BY TRIM("CAT_CODE")')

    def _per_fy_top(maps, key_fn):
        return {k: max(v.items(), key=lambda kv: kv[1])[0] for k, v in maps.items() if v}

    month_tyre, fy_tyre, month_reg, fy_reg = {}, {}, {}, {}
    fy_dealers = {}

    # ── one financial year: revenue + top tyre + leading region + billing scope + attrition ──
    def _fy_chunk(ch):
        import json, os, tempfile
        fy, d_from, d_to = ch
        cache_dir = os.path.join(tempfile.gettempdir(), "dagent_fy_cache")
        cache_file = os.path.join(cache_dir, f"km_fy_v1_{schema}_{fy}.json")
        if int(fy) < max_fy and os.path.exists(cache_file):
            try:
                with open(cache_file, "r", encoding="utf-8") as cf:
                    cached = json.load(cf)
                return (
                    int(cached["fy"]),
                    cached["rev_rows"],
                    cached["tyre_rows"],
                    cached["reg_rows"],
                    cached["bs_rows"],
                    set(cached["dealers"]),
                )
            except Exception:
                pass
        src_rev = build_sales_source(
            schema, d_from, d_to, ["invoice_date", "ndp_value", "dealer_code", "SKU"],
            boundary=boundary, alias="s", common_where=_common
        )
        src_bs = build_sales_source(
            schema, d_from, d_to, ["invoice_date", "dealer_code"],
            boundary=boundary, alias="s", common_where=_common
        )
        cal = (f'(SELECT "Date_", CAST("FIN_YEAR" AS INT) AS FY, CAST("REP_QTR" AS INT) AS QTR, '
               f'CAST(SUBSTRING(CAST("REP_MONTH" AS VARCHAR), 1, 4) AS INT) AS YR, '
               f'CAST(SUBSTRING(CAST("REP_MONTH" AS VARCHAR), 5, 2) AS INT) AS MO '
               f'FROM "{schema}"."{CALENDAR_VIEW}" '
               f'WHERE CAST("FIN_YEAR" AS INT) = {int(fy)} AND "REP_MONTH" IS NOT NULL)')

        rev_sql = f"""
            SELECT da.FY, da.YR, da.MO, SUM(COALESCE(x."ndp_value", 0)) / 10000000.0
            FROM ({src_rev}) x
            INNER JOIN {cal} da ON x."invoice_date" = da."Date_"
            WHERE 1=1 {_hana_active_dealer_in(schema, "x")}
            GROUP BY da.FY, da.YR, da.MO
        """
        cursor.execute(rev_sql)
        rev_rows = cursor.fetchall()

        tyre_sql = f"""
            SELECT a.FY, a.YR, a.MO,
                   COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), NULLIF(NULLIF(TRIM(sd."TYRE_TYPE"), ''), '0')) AS TT,
                   ROUND(SUM(a.V) / 10000000, 2) AS TOTAL_REV
            FROM (
                SELECT da.FY AS FY, da.YR AS YR, da.MO AS MO, x."SKU" AS SKU, SUM(COALESCE(x."ndp_value", 0)) AS V
                FROM ({src_rev}) x
                INNER JOIN {cal} da ON x."invoice_date" = da."Date_"
                GROUP BY da.FY, da.YR, da.MO, x."SKU"
            ) a
            INNER JOIN ({sku_dim_sql(schema)}) sd ON sd.MATNR_T = TRIM(a.SKU)
            LEFT JOIN ({cat_dedup}) cat ON cat."CAT_CODE" = sd."CAT_CODE"
            WHERE {get_tyre_sku_filter("sd")}
              AND COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), NULLIF(NULLIF(TRIM(sd."TYRE_TYPE"), ''), '0')) IS NOT NULL
            GROUP BY a.FY, a.YR, a.MO, COALESCE(NULLIF(TRIM(cat."REP_CAT"), ''), NULLIF(NULLIF(TRIM(sd."TYRE_TYPE"), ''), '0'))
        """
        cursor.execute(tyre_sql)
        tyre_rows = cursor.fetchall()

        reg_sql = f"""
            SELECT a.FY, a.YR, a.MO,
                   COALESCE(NULLIF(TRIM(rm."region_name"), ''), NULLIF(TRIM(rm."region_code"), ''), 'N/A') AS REGION_NAME,
                   ROUND(SUM(a.V) / 10000000, 2) AS TOTAL_REV
            FROM (
                SELECT da.FY AS FY, da.YR AS YR, da.MO AS MO, LTRIM(TRIM(x."dealer_code"), '0') AS DLR, SUM(COALESCE(x."ndp_value", 0)) AS V
                FROM ({src_rev}) x
                INNER JOIN {cal} da ON x."invoice_date" = da."Date_"
                GROUP BY da.FY, da.YR, da.MO, LTRIM(TRIM(x."dealer_code"), '0')
            ) a
            INNER JOIN ({customer_dim_sql(schema, extra_columns=("BZIRK",))}) cmd ON cmd.KUNNR_N = a.DLR
            LEFT JOIN "{schema}"."ZIVF_TerritoryMaster_01_TR" tm ON cmd."BZIRK" = TRIM(tm."BZIRK")
            LEFT JOIN "{schema}"."ZIVF_RegionMaster_MD_01" rm ON TRIM(tm."REGIO") = TRIM(rm."region_code")
            GROUP BY a.FY, a.YR, a.MO, rm."region_name", rm."region_code"
        """
        cursor.execute(reg_sql)
        reg_rows = cursor.fetchall()

        bs_sql = f"""
            SELECT da.FY, da.QTR, da.YR, da.MO, COUNT(DISTINCT x."dealer_code") AS CNT
            FROM ({src_bs}) x
            INNER JOIN {cal} da ON x."invoice_date" = da."Date_"
            GROUP BY GROUPING SETS ((da.FY), (da.FY, da.QTR), (da.YR, da.MO))
        """
        cursor.execute(bs_sql)
        bs_rows = cursor.fetchall()

        att_sql = f"""
            SELECT DISTINCT LTRIM(TRIM(TO_VARCHAR(x."dealer_code")), '0')
            FROM ({src_bs}) x
            INNER JOIN {cal} da ON x."invoice_date" = da."Date_"
        """
        cursor.execute(att_sql)
        dealers = {str(r[0]) for r in cursor.fetchall() if r and r[0] is not None}
        if int(fy) < max_fy and rev_rows:
            try:
                os.makedirs(cache_dir, exist_ok=True)
                with open(cache_file, "w", encoding="utf-8") as cf:
                    json.dump({
                        "fy": int(fy),
                        "rev_rows": [list(r) for r in rev_rows],
                        "tyre_rows": [list(r) for r in tyre_rows],
                        "reg_rows": [list(r) for r in reg_rows],
                        "bs_rows": [list(r) for r in bs_rows],
                        "dealers": list(dealers),
                    }, cf, default=str)
            except Exception:
                pass
        return int(fy), rev_rows, tyre_rows, reg_rows, bs_rows, dealers

    for ch, res in run_chunked("Bulk Sync Key Metrics:fy", fys, _fy_chunk):
        if res is None:
            failed_fys.add(ch[0])
            continue
        fy, rev_rows, tyre_rows, reg_rows, bs_rows, dealers = res
        for r in rev_rows:
            yr, mo = int(r[1]), int(r[2])
            v = float(r[3]) if r[3] is not None else 0.0
            out["monthly_rev"][(yr, mo)] = round(out["monthly_rev"].get((yr, mo), 0.0) + v, 2)
            if r[0] is not None:
                fy_k = int(r[0])
                out["fin_year_rev"][fy_k] = round(out["fin_year_rev"].get(fy_k, 0.0) + v, 2)
        for r in tyre_rows:
            yr, mo = int(r[1]), int(r[2])
            fy_v, t_type, v = r[0], (str(r[3]).strip() if r[3] else "N/A"), (float(r[4]) if r[4] is not None else 0.0)
            month_tyre.setdefault((yr, mo), {})[t_type] = month_tyre.get((yr, mo), {}).get(t_type, 0.0) + v
            if fy_v is not None:
                fy_tyre.setdefault(int(fy_v), {})[t_type] = fy_tyre.get(int(fy_v), {}).get(t_type, 0.0) + v
        for r in reg_rows:
            yr, mo = int(r[1]), int(r[2])
            fy_v, reg, v = r[0], (str(r[3]).strip().upper() if r[3] else "N/A"), (float(r[4]) if r[4] is not None else 0.0)
            month_reg.setdefault((yr, mo), {})[reg] = month_reg.get((yr, mo), {}).get(reg, 0.0) + v
            if fy_v is not None:
                fy_reg.setdefault(int(fy_v), {})[reg] = fy_reg.get(int(fy_v), {}).get(reg, 0.0) + v
        for r in bs_rows:
            fy_k, q_k, yr_k, mo_k, cnt_v = r[0], r[1], r[2], r[3], int(r[4] or 0)
            if fy_k is not None and q_k is None and yr_k is None:
                out["fin_year_bscope"][int(fy_k)] = cnt_v
            elif fy_k is not None and q_k is not None and yr_k is None:
                out["qtr_bscope"][(int(fy_k), int(q_k))] = cnt_v
            elif yr_k is not None and mo_k is not None and fy_k is None:
                out["monthly_bscope"][(int(yr_k), int(mo_k))] = cnt_v
        fy_dealers[fy] = dealers

    out["monthly_top_tyre"] = _per_fy_top(month_tyre, None)
    out["fin_year_top_tyre"] = _per_fy_top(fy_tyre, None)
    out["monthly_lead_reg"] = _per_fy_top(month_reg, None)
    out["fin_year_lead_reg"] = _per_fy_top(fy_reg, None)

    # attrition(FY+1) = dealers billed in FY but not in FY+1 (only when FY+1 has any billing)
    for p, p_set in fy_dealers.items():
        c_set = fy_dealers.get(p + 1)
        if c_set:
            out["fin_year_attrition"][p + 1] = len(p_set - c_set)

    # A financial year with any failed chunk would show an understated total: drop it instead of
    # showing a wrong number (the previous cached value / N/A is the honest answer).
    if failed_fys:
        print(f"[Bulk Sync Key Metrics] WARNING chunk failures -> dropping FY totals for {sorted(failed_fys)}", flush=True)
        for k in ("fin_year_rev", "fin_year_top_tyre", "fin_year_lead_reg", "fin_year_bscope", "fin_year_attrition"):
            for fy in failed_fys:
                out[k].pop(fy, None)
                if k == "fin_year_attrition":
                    out[k].pop(fy + 1, None)
        for (fy, q) in list(out["qtr_bscope"].keys()):
            if fy in failed_fys:
                out["qtr_bscope"].pop((fy, q), None)
    return out


def bulk_sync_key_metrics_permutations(mysql_conn, session_id: str, user_id=None, app_instance=None, get_db_conn_func=None):
    """
    Pre-computes and caches all Year & Month permutations for Key Metrics (16 KPIs).
    Stores them in MySQL table `dashboard_cached_metrics` under component_key='key_metrics'.
    Ensures that any Year or Month selected from the UI loads in < 5ms without live queries.
    """
    if not mysql_conn or not session_id:
        return False

    from helper.dashboard_cache_service import (
        get_cached_component_data,
        set_cached_component_data,
        save_dashboard_key_metrics,
        get_dashboard_key_metrics,
        ensure_cache_tables,
        ensure_key_metrics_table
    )

    ensure_cache_tables(mysql_conn)
    ensure_key_metrics_table(mysql_conn)

    # 1. First ensure default un-filtered metrics exist in dashboard_key_metrics
    base_metrics = None
    km_res = get_dashboard_key_metrics(mysql_conn, session_id)
    if km_res and km_res.get("data") and len(km_res["data"]) >= 5:
        base_metrics = km_res["data"]
    elif app_instance and get_db_conn_func:
        try:
            with app_instance.test_request_context(json={"session_id": session_id, "user_id": user_id, "force_refresh": True}):
                resp, status = default_dashboard_metrics_controller(get_db_conn_func)
                if status == 200:
                    r_data = resp.get_json() if hasattr(resp, "get_json") else (resp if isinstance(resp, dict) else {})
                    base_metrics = r_data.get("data")
        except Exception as e:
            print(f"[Bulk Sync Key Metrics] Base sync error: {e}", flush=True)

    if not base_metrics:
        base_metrics = {
            f"metric_{i}": {"label": f"Metric {i}", "value": "N/A", "subtext": ""}
            for i in range(1, 17)
        }

    # 2. Get connection to SAP HANA or user_db
    hana_conn, tunnel, sap_schema = get_sap_connection_for_session(mysql_conn, session_id, user_id=user_id)
    is_hana = bool(hana_conn)
    cursor = None
    user_db = None

    try:
        if is_hana:
            cursor = hana_conn.cursor()
            user_db = sap_schema or "SAP_S4"
        else:
            try:
                cursor = mysql_conn.cursor(dictionary=True)
            except TypeError:
                cursor = mysql_conn.cursor()
            try:
                cursor.execute("SELECT new_user_db FROM external_db_sync_log WHERE session_id=%s ORDER BY id DESC LIMIT 1", (session_id,))
                row = cursor.fetchone()
                user_db = row.get("new_user_db") if isinstance(row, dict) and row else (row[0] if row else None)
            except Exception:
                pass
            if not user_db:
                user_db = "jk_sales_workspace_db"

        # 3. Fast bulk aggregations by (YEAR, MONTH)
        m_names = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        curr_yr_now = datetime.now().year
        active_years = [curr_yr_now, curr_yr_now - 1, curr_yr_now - 2]

        # Monthly revenues: {(rep_year, rep_month): total_revenue_cr}
        monthly_rev = {}
        # FIN_YEAR revenues: {fin_year: total_revenue_cr}
        fin_year_rev = {}
        # Monthly top tyre: {(rep_year, rep_month): tyre_type}
        monthly_top_tyre = {}
        # FIN_YEAR top tyre: {fin_year: tyre_type}
        fin_year_top_tyre = {}
        # Monthly leading region: {(rep_year, rep_month): region_name}
        monthly_lead_reg = {}
        # FIN_YEAR leading region: {fin_year: region_name}
        fin_year_lead_reg = {}

        # Per-FIN_YEAR and per-(cal_yr, month) / (fy, qtr) maps
        fin_year_bscope = {}
        qtr_bscope = {}
        monthly_bscope = {}
        fin_year_target = {}
        monthly_target = {}
        year_new_dealer = {}
        monthly_new_dealer = {}
        fin_year_attrition = {}

        if is_hana:
            # Queries 1-4b (revenue, top tyre, leading region, billing scope, attrition) run CHUNKED:
            # one reporting month / one financial year per HANA statement (memory-safe).
            import time as _t_bs
            _km_t0 = _t_bs.time()
            try:
                _km = _bulk_key_metrics_hana_chunked(cursor, user_db)
                monthly_rev.update(_km["monthly_rev"]);            fin_year_rev.update(_km["fin_year_rev"])
                monthly_top_tyre.update(_km["monthly_top_tyre"]);  fin_year_top_tyre.update(_km["fin_year_top_tyre"])
                monthly_lead_reg.update(_km["monthly_lead_reg"]);  fin_year_lead_reg.update(_km["fin_year_lead_reg"])
                fin_year_bscope.update(_km["fin_year_bscope"]);    qtr_bscope.update(_km["qtr_bscope"])
                monthly_bscope.update(_km["monthly_bscope"]);      fin_year_attrition.update(_km["fin_year_attrition"])
                print(f"[Bulk Sync Key Metrics] chunked HANA aggregation done in {round(_t_bs.time() - _km_t0, 2)}s", flush=True)
            except Exception as e:
                print(f"[Bulk Sync Key Metrics] HANA chunked aggregation error: {e}", flush=True)

            # Query 5: Sales Target per Year & Month (from ZIVF_SD_Sales_Plan_Target_01_TR)
            try:
                sap_cols_map = get_sap_table_columns(mysql_conn, hana_conn, user_db, session_id)
                tgt_tbl_name = next((t for t in sap_cols_map.keys() if "sales_plan_target" in t.lower() or "salesplantarget" in t.lower()), "ZIVF_SD_Sales_Plan_Target_01_TR")
                tgt_cols = sap_cols_map.get(tgt_tbl_name, {})
                t_val_col = next((tgt_cols[k] for k in ["plan_value", "rev_plan_val", "plan_ho_val", "rev_plan", "org_plan", "value", "target", "target_value", "sales_target"] if k in tgt_cols), "REV_PLAN")
                t_ym_col = next((tgt_cols[k] for k in ["ymonth", "year_month", "month", "calmonth"] if k in tgt_cols), "YMONTH")
                tgt_q = f"""
                    SELECT LEFT(CAST("{t_ym_col}" AS NVARCHAR(20)), 6) AS YM,
                           SUM(COALESCE("{t_val_col}", 0)) AS TOT_TGT
                    FROM "{user_db}"."{tgt_tbl_name}"
                    WHERE "{t_ym_col}" IS NOT NULL
                    GROUP BY LEFT(CAST("{t_ym_col}" AS NVARCHAR(20)), 6)
                """
                cursor.execute(tgt_q)
                for r in cursor.fetchall():
                    ym_s = str(r[0] or "").strip()
                    if len(ym_s) == 6 and ym_s.isdigit():
                        c_yr, c_mo = int(ym_s[:4]), int(ym_s[4:])
                        val_f = float(r[1] or 0.0)
                        monthly_target[(c_yr, c_mo)] = monthly_target.get((c_yr, c_mo), 0.0) + val_f
                        fin_year_target[c_yr] = fin_year_target.get(c_yr, 0.0) + val_f
            except Exception as tgt_e:
                print(f"[Bulk Sync Key Metrics] HANA target aggregation error: {tgt_e}", flush=True)

            # Query 6: New Dealers per Year & Month (from CustomerMaster)
            try:
                nd_q = f"""
                    SELECT ym, COUNT(DISTINCT "KUNNR") AS CNT
                    FROM (
                        SELECT "KUNNR", LEFT(REPLACE(CAST("ERDAT" AS NVARCHAR(20)), '-', ''), 6) AS ym
                        FROM "{user_db}"."ZIVF_CustomerMaster_01_MD"
                        WHERE COALESCE("KLABC", '') <> 'X' AND "ERDAT" IS NOT NULL
                        UNION
                        SELECT "KUNNR", LEFT(REPLACE(CAST("FS_BILL_DT" AS NVARCHAR(20)), '-', ''), 6) AS ym
                        FROM "{user_db}"."ZIVF_CustomerMaster_01_MD"
                        WHERE COALESCE("KLABC", '') <> 'X' AND "FS_BILL_DT" IS NOT NULL
                    ) t
                    WHERE ym BETWEEN '202001' AND '203012'
                    GROUP BY ym
                """
                cursor.execute(nd_q)
                for r in cursor.fetchall():
                    ym_s = str(r[0] or "").strip()
                    if len(ym_s) == 6 and ym_s.isdigit():
                        c_yr, c_mo = int(ym_s[:4]), int(ym_s[4:])
                        cnt_i = int(r[1] or 0)
                        monthly_new_dealer[(c_yr, c_mo)] = monthly_new_dealer.get((c_yr, c_mo), 0) + cnt_i
                        year_new_dealer[c_yr] = year_new_dealer.get(c_yr, 0) + cnt_i
            except Exception:
                pass

        # 4. Roll up permutations in Python and batch-save to dashboard_cached_metrics
        import copy, json
        from helper.dashboard_cache_service import get_now_ist, _json_serial_default
        synced_count = 0
        cache_batch = []

        # Discover all available financial years from aggregated data or active_years
        all_yrs = sorted(
            list(set([fy for fy in fin_year_rev.keys() if fy <= curr_yr_now] + active_years)),
            reverse=True,
        )

        def _apply_year_metrics(kpis_obj, yr_num, rev_val_cr):
            # Target, Actual, Achievement, Billing Scope, New Dealer, Attrition for yr_num (FY Apr-Mar)
            fy_pairs = [(yr_num if m >= 4 else yr_num + 1, m) for m in range(1, 13)]
            yr_tgt_raw = sum(monthly_target.get(p, 0.0) for p in fy_pairs) or fin_year_target.get(yr_num, 0.0)
            yr_tgt_cr = yr_tgt_raw / 10000000.0 if yr_tgt_raw >= 100000 else yr_tgt_raw
            yr_act_cr = fin_year_rev.get(yr_num, rev_val_cr)
            if yr_tgt_cr > 0:
                kpis_obj["metric_6"] = {
                    "label": "Sales Target",
                    "value": f"₹{yr_tgt_cr:,.2f} Cr",
                    "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Target",
                }
                if yr_act_cr > 0:
                    ach_pct = (yr_act_cr / yr_tgt_cr) * 100.0
                    kpis_obj["metric_5"] = {
                        "label": "Achievement",
                        "value": f"{ach_pct:.2f}%",
                        "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Achievement",
                    }
                else:
                    kpis_obj["metric_5"] = {"label": "Achievement", "value": "N/A", "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Achievement"}
            else:
                kpis_obj["metric_6"] = {"label": "Sales Target", "value": "N/A", "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Target"}
                kpis_obj["metric_5"] = {"label": "Achievement", "value": "N/A", "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Achievement"}
            if yr_act_cr > 0:
                kpis_obj["metric_7"] = {
                    "label": "Sales Actual",
                    "value": f"₹{yr_act_cr:,.2f} Cr",
                    "subtext": f"FY {yr_num}-{str(yr_num + 1)[-2:]} Actual",
                }
            if yr_num in fin_year_bscope:
                kpis_obj["metric_10"] = {
                    "label": "Billing Scope",
                    "value": str(fin_year_bscope[yr_num]),
                    "subtext": f"Billed in {yr_num}",
                }
            if yr_num in year_new_dealer:
                kpis_obj["metric_15"] = {
                    "label": "New Dealer",
                    "value": str(year_new_dealer[yr_num]),
                    "subtext": f"Onboarded in FY {yr_num}-{str(yr_num + 1)[-2:]}",
                }
            if yr_num in fin_year_attrition:
                kpis_obj["metric_16"] = {
                    "label": "Attrition",
                    "value": str(fin_year_attrition[yr_num]),
                    "subtext": f"Inactive in FY {yr_num}-{str(yr_num + 1)[-2:]}",
                }

        # Default Total Sales Revenue should be for the current/latest FY (e.g. FY 2026)
        latest_fy = max(all_yrs) if all_yrs else 2026
        latest_fy_rev = round(fin_year_rev.get(latest_fy, 0.0), 2)
        if latest_fy_rev > 0:
            base_metrics["metric_1"] = {
                "label": "Total Sales Revenue",
                "value": f"₹{latest_fy_rev:,.2f} Cr",
                "subtext": f"FY {latest_fy}-{str(latest_fy + 1)[-2:]} revenue"
            }

        for yr in all_yrs:
            # A. Full Financial Year Permutation (geo_all_all_all_filter_{yr}_all_none_none_v2)
            fy_cal_pairs = [(yr if m >= 4 else yr + 1, m) for m in range(1, 13)]
            yr_rev = round(fin_year_rev.get(yr, sum(monthly_rev.get(p, 0.0) for p in fy_cal_pairs)), 2)
            active_fy_pairs = [p for p in fy_cal_pairs if monthly_rev.get(p, 0.0) > 0]
            is_partial_fy = (yr == latest_fy and 0 < len(active_fy_pairs) < 12)
            if is_partial_fy:
                prev_fy_pairs = [(p[0] - 1, p[1]) for p in active_fy_pairs]
                prev_yr_rev = round(sum(monthly_rev.get(p, 0.0) for p in prev_fy_pairs), 2)
                yoy_subtext = f"vs FY {yr - 1}-{str(yr)[-2:]} (Same Period)"
            else:
                prev_fy_pairs = [((yr - 1) if m >= 4 else yr, m) for m in range(1, 13)]
                prev_yr_rev = round(fin_year_rev.get(yr - 1, sum(monthly_rev.get(p, 0.0) for p in prev_fy_pairs)), 2)
                yoy_subtext = f"Compared to FY {yr - 1}-{str(yr)[-2:]}"

            yr_yoy_val = "N/A"
            if prev_yr_rev > 0:
                yoy_calc = ((yr_rev - prev_yr_rev) / prev_yr_rev) * 100
                yr_yoy_val = f"{yoy_calc:+0.2f}%"
            if yr == latest_fy and yr_yoy_val != "N/A":
                base_metrics["metric_4"] = {
                    "label": "Year-Over-Year Growth",
                    "value": yr_yoy_val,
                    "subtext": yoy_subtext,
                }

            yr_top_tyres = [monthly_top_tyre.get(p) for p in fy_cal_pairs if p in monthly_top_tyre]
            yr_tyre = (fin_year_top_tyre.get(yr) or (max(set(yr_top_tyres), key=yr_top_tyres.count) if yr_top_tyres else "N/A")) if yr_rev > 0 else "N/A"

            yr_regions = [monthly_lead_reg.get(p) for p in fy_cal_pairs if p in monthly_lead_reg]
            yr_reg = (fin_year_lead_reg.get(yr) or (max(set(yr_regions), key=yr_regions.count) if yr_regions else "N/A")) if yr_rev > 0 else "N/A"

            year_kpis = copy.deepcopy(base_metrics)
            _apply_year_metrics(year_kpis, yr, yr_rev)
            year_kpis["metric_1"] = {
                "label": "Total Sales Revenue",
                "value": f"₹{yr_rev:,.2f} Cr" if yr_rev > 0 else "₹0.00 Cr",
                "subtext": f"Year {yr}"
            }
            year_kpis["metric_2"] = {
                "label": "Top Performing Tyre",
                "value": yr_tyre,
                "subtext": "Highest revenue generator"
            }
            year_kpis["metric_3"] = {
                "label": "Leading Region",
                "value": yr_reg,
                "subtext": "Most profitable region"
            }
            year_kpis["metric_4"] = {
                "label": "Year-over-Year Growth",
                "value": yr_yoy_val,
                "subtext": f"Compared to {yr - 1}"
            }

            year_ctx = f"geo_all_all_all_filter_{yr}_all_none_none_v6"
            cache_batch.append((year_ctx, json.dumps(year_kpis, ensure_ascii=False, default=_json_serial_default)))
            synced_count += 1

            # B. Month-wise Permutations (Financial Year mapping: Apr-Dec -> yr, Jan-Mar -> yr+1)
            for m in range(1, 13):
                cal_yr = yr if m >= 4 else yr + 1
                prev_cal_yr = cal_yr - 1
                m_rev = monthly_rev.get((cal_yr, m), 0.0)
                prev_m_rev = monthly_rev.get((prev_cal_yr, m), 0.0)

                m_yoy_val = "N/A"
                if m_rev > 0 and prev_m_rev > 0:
                    yoy_calc = ((m_rev - prev_m_rev) / prev_m_rev) * 100
                    m_yoy_val = f"{yoy_calc:+0.2f}%"

                m_tyre = monthly_top_tyre.get((cal_yr, m), "N/A") if m_rev > 0 else "N/A"
                m_reg = monthly_lead_reg.get((cal_yr, m), "N/A") if m_rev > 0 else "N/A"
                m_lbl = m_names[m] if 0 < m < len(m_names) else str(m)

                month_kpis = copy.deepcopy(base_metrics)
                _apply_year_metrics(month_kpis, yr, yr_rev)
                m_tgt_raw = monthly_target.get((cal_yr, m), 0.0)
                m_tgt_cr = m_tgt_raw / 10000000.0 if m_tgt_raw >= 100000 else m_tgt_raw
                month_kpis["metric_6"] = {
                    "label": "Sales Target",
                    "value": f"₹{m_tgt_cr:,.2f} Cr" if m_tgt_cr > 0 else "N/A",
                    "subtext": f"{m_lbl} {cal_yr} Target"
                }
                month_kpis["metric_5"] = {
                    "label": "Achievement",
                    "value": f"{(m_rev / m_tgt_cr) * 100.0:.2f}%" if (m_tgt_cr > 0 and m_rev > 0) else "N/A",
                    "subtext": f"{m_lbl} {cal_yr} Achievement"
                }
                month_kpis["metric_7"] = {
                    "label": "Sales Actual",
                    "value": f"₹{m_rev:,.2f} Cr" if m_rev > 0 else "₹0.00 Cr",
                    "subtext": f"{m_lbl} {cal_yr} Actual"
                }
                month_kpis["metric_10"] = {
                    "label": "Billing Scope",
                    "value": str(monthly_bscope.get((cal_yr, m), 0)),
                    "subtext": f"Billed in {m_lbl} {cal_yr}"
                }
                month_kpis["metric_15"] = {
                    "label": "New Dealer",
                    "value": str(monthly_new_dealer.get((cal_yr, m), 0)),
                    "subtext": f"Onboarded in {m_lbl} {cal_yr}"
                }
                if m_rev <= 0:
                    month_kpis["metric_16"] = {"label": "Attrition", "value": "N/A", "subtext": f"No data for {m_lbl} {cal_yr}"}
                month_kpis["metric_1"] = {
                    "label": "Total Sales Revenue",
                    "value": f"₹{m_rev:,.2f} Cr" if m_rev > 0 else "₹0.00 Cr",
                    "subtext": f"{m_lbl} {cal_yr}"
                }
                month_kpis["metric_2"] = {
                    "label": "Top Performing Tyre",
                    "value": m_tyre,
                    "subtext": "Highest revenue generator"
                }
                month_kpis["metric_3"] = {
                    "label": "Leading Region",
                    "value": m_reg,
                    "subtext": "Most profitable region"
                }
                month_kpis["metric_4"] = {
                    "label": "Year-over-Year Growth",
                    "value": m_yoy_val,
                    "subtext": f"Compared to {yr - 1}"
                }

                month_ctx = f"geo_all_all_all_filter_{yr}_{m}_none_none_v6"
                cache_batch.append((month_ctx, json.dumps(month_kpis, ensure_ascii=False, default=_json_serial_default)))
                synced_count += 1

            # C. Financial Year Quarter Permutations: Q1 (Apr-Jun), Q2 (Jul-Sep), Q3 (Oct-Dec), Q4 (Jan-Mar)
            quarters = [
                (1, "Q1 (Apr-Jun)", [4, 5, 6]),
                (2, "Q2 (Jul-Sep)", [7, 8, 9]),
                (3, "Q3 (Oct-Dec)", [10, 11, 12]),
                (4, "Q4 (Jan-Mar)", [1, 2, 3]),
            ]
            for q_no, q_name, q_months in quarters:
                q_pairs = [(yr if m >= 4 else yr + 1, m) for m in q_months]
                prev_q_pairs = [((yr - 1) if m >= 4 else yr, m) for m in q_months]
                q_rev = round(sum(monthly_rev.get(p, 0.0) for p in q_pairs), 2)
                prev_q_rev = round(sum(monthly_rev.get(p, 0.0) for p in prev_q_pairs), 2)
                q_yoy_val = "N/A"
                if q_rev > 0 and prev_q_rev > 0:
                    yoy_calc = ((q_rev - prev_q_rev) / prev_q_rev) * 100
                    q_yoy_val = f"{yoy_calc:+0.2f}%"

                q_top_tyres = [monthly_top_tyre.get(p) for p in q_pairs if p in monthly_top_tyre]
                q_tyre = (max(set(q_top_tyres), key=q_top_tyres.count) if q_top_tyres else "N/A") if q_rev > 0 else "N/A"

                q_regions = [monthly_lead_reg.get(p) for p in q_pairs if p in monthly_lead_reg]
                q_reg = (max(set(q_regions), key=q_regions.count) if q_regions else "N/A") if q_rev > 0 else "N/A"

                q_kpis = copy.deepcopy(base_metrics)
                _apply_year_metrics(q_kpis, yr, yr_rev)
                q_disp_yr = yr + 1 if q_months == [1, 2, 3] else yr
                q_tgt_raw = sum(monthly_target.get(p, 0.0) for p in q_pairs)
                q_tgt_cr = q_tgt_raw / 10000000.0 if q_tgt_raw >= 100000 else q_tgt_raw
                q_kpis["metric_6"] = {
                    "label": "Sales Target",
                    "value": f"₹{q_tgt_cr:,.2f} Cr" if q_tgt_cr > 0 else "N/A",
                    "subtext": f"{q_name} {q_disp_yr} Target"
                }
                q_kpis["metric_5"] = {
                    "label": "Achievement",
                    "value": f"{(q_rev / q_tgt_cr) * 100.0:.2f}%" if (q_tgt_cr > 0 and q_rev > 0) else "N/A",
                    "subtext": f"{q_name} {q_disp_yr} Achievement"
                }
                q_kpis["metric_7"] = {
                    "label": "Sales Actual",
                    "value": f"₹{q_rev:,.2f} Cr" if q_rev > 0 else "₹0.00 Cr",
                    "subtext": f"{q_name} {q_disp_yr} Actual"
                }
                q_kpis["metric_10"] = {
                    "label": "Billing Scope",
                    "value": str(qtr_bscope.get((yr, q_no), 0)),
                    "subtext": f"Billed in {q_name} {q_disp_yr}"
                }
                q_kpis["metric_15"] = {
                    "label": "New Dealer",
                    "value": str(sum(monthly_new_dealer.get(p, 0) for p in q_pairs)),
                    "subtext": f"Onboarded in {q_name} {q_disp_yr}"
                }
                if q_rev <= 0:
                    q_kpis["metric_16"] = {"label": "Attrition", "value": "N/A", "subtext": f"No data for {q_name} {q_disp_yr}"}
                q_kpis["metric_1"] = {
                    "label": "Total Sales Revenue",
                    "value": f"₹{q_rev:,.2f} Cr" if q_rev > 0 else "₹0.00 Cr",
                    "subtext": f"{q_name} {q_disp_yr}"
                }
                q_kpis["metric_2"] = {
                    "label": "Top Performing Tyre",
                    "value": q_tyre,
                    "subtext": "Highest revenue generator"
                }
                q_kpis["metric_3"] = {
                    "label": "Leading Region",
                    "value": q_reg,
                    "subtext": "Most profitable region"
                }
                q_kpis["metric_4"] = {
                    "label": "Year-over-Year Growth",
                    "value": q_yoy_val,
                    "subtext": f"Compared to {yr - 1}"
                }

                q_ctx = f"geo_all_all_all_filter_{yr}_{'-'.join(str(m) for m in sorted(q_months))}_none_none_v6"
                cache_batch.append((q_ctx, json.dumps(q_kpis, ensure_ascii=False, default=_json_serial_default)))
                synced_count += 1

        if cache_batch:
            now_ist = get_now_ist()
            batch_cur = mysql_conn.cursor()
            try:
                batch_cur.executemany("""
                    INSERT INTO dashboard_cached_metrics
                        (session_id, component_key, filter_context, payload, sync_status, execution_duration_sec, last_synced_at)
                    VALUES (%s, %s, %s, %s, 'success', %s, %s)
                    ON DUPLICATE KEY UPDATE
                        payload = VALUES(payload),
                        sync_status = 'success',
                        execution_duration_sec = VALUES(execution_duration_sec),
                        last_synced_at = VALUES(last_synced_at)
                """, [(str(session_id), "key_metrics", ctx, p_json, 0.01, now_ist) for ctx, p_json in cache_batch])
                mysql_conn.commit()
            finally:
                try: batch_cur.close()
                except Exception: pass

        print(f"[Bulk Sync Key Metrics] ✅ Committed {synced_count} permutations into dashboard_cached_metrics.", flush=True)
        return True

    except Exception as e:
        print(f"[Bulk Sync Key Metrics] Error during bulk sync: {e}", flush=True)
        return False
    finally:
        if cursor and is_hana:
            try: cursor.close()
            except Exception: pass
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass
