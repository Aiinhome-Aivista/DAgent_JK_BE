"""
Shared SAP HANA SQL filter + query-shape helper for Replacement & Export sales.

BUSINESS RULES (single source of truth - every dashboard / report / sync must use these):
  - distribution_channel IN ('10', '50')            (column is NVARCHAR -> string compare only)
  - SPART IN ('10', '20')                            (NVARCHAR)
  - Country via LAND1: channel 10 -> IN/NP/BT (blank LAND1 treated as IN), channel 50 -> NP/BT
  - Cancelled invoice = indicator_cancel = 'X'
        OR (invoice_number, plant, FKART) exists in ZPVF_SD_CancelledSalesInvoice_01_TR
    Cancelled invoices are NOT considered.  (Y / 1 are NOT treated as cancelled.)
  - Customer must exist in ZIVF_CustomerMaster_01_MD (INNER JOIN) and COALESCE(KLABC,'') <> 'X'
  - Financial year (April-March) / reporting month come from ZITR_DayAttribute_01_TR
    (FIN_YEAR / REP_MONTH)
  - Tyre filter (SKU level dashboards ONLY): SKU CAT_CODE NOT IN ('TR','NT','AL')

MEMORY-SAFE QUERY SHAPE (why this module exists - HANA STATEMENT_MEMORY_LIMIT errors):
  1. Date range is pushed down as CONSTANTS inside every fact branch (never CROSS JOIN'd params,
     never applied after a UNION ALL), so HANA prunes before materialising rows.
  2. The 55k-row cancelled view is applied as NOT EXISTS (semi/anti-join, cannot multiply rows)
     on plain equality keys.
  3. Fact rows are aggregated to a small grain BEFORE joining any dimension.
  4. Dimensions are joined on ONE normalised equality key (no OR / LPAD / TRIM chains).
  5. Heavy syncs are chunked per REP_MONTH / FIN_YEAR so no single statement scans all history.
"""

import time

from helper.period_filter_helper import get_rep_month_bounds

SALES_HISTORY_VIEW = "ZPVF_SD_SalesHistory_01_TR"
SALES_CURRENT_VIEW = "ZPVF_SD_CurrentSales_01_TR"
CANCELLED_VIEW = "ZPVF_SD_CancelledSalesInvoice_01_TR"
CUSTOMER_VIEW = "ZIVF_CustomerMaster_01_MD"
SKU_VIEW = "ZIVR_SKUMaster_01_TR"
CALENDAR_VIEW = "ZITR_DayAttribute_01_TR"

TYRE_EXCLUDED_CAT_CODES = ("TR", "NT", "AL")

# ─────────────────────────────────────────────────────────────────────────────
# Financial year / reporting-month bounds
# ─────────────────────────────────────────────────────────────────────────────

_FY_BOUNDS_CACHE = {}


def get_rep_year_bounds(hana_cursor, schema, year):
    """Returns (start_date_str, end_date_str) for a Financial Year (April to March) via FIN_YEAR."""
    if not hana_cursor or not schema or not year or not str(year).strip().isdigit():
        return None, None
    yr_str = str(year).strip()
    key = (str(schema), yr_str)
    if key in _FY_BOUNDS_CACHE:
        return _FY_BOUNDS_CACHE[key]
    try:
        hana_cursor.execute(
            f'SELECT MIN("Date_"), MAX("Date_") FROM "{schema}"."{CALENDAR_VIEW}" WHERE "FIN_YEAR" = ?',
            (yr_str,)
        )
        row = hana_cursor.fetchone()
        if row and row[0] and row[1]:
            res = (str(row[0])[:10], str(row[1])[:10])
            _FY_BOUNDS_CACHE[key] = res
            return res
    except Exception:
        pass
    yr_int = int(yr_str)
    rep_s, _ = get_rep_month_bounds(hana_cursor, schema, f"{yr_int}04")
    _, rep_e = get_rep_month_bounds(hana_cursor, schema, f"{yr_int + 1}03")
    return rep_s, rep_e


def list_rep_months(hana_cursor, schema, from_date, to_date=None):
    """
    Returns [(rep_month 'YYYYMM', start 'YYYY-MM-DD', end 'YYYY-MM-DD', fin_year int|None), ...]
    ascending, for every reporting month with days inside [from_date, to_date].
    (start/end are clipped to the range.)  One tiny query on the 17k-row calendar view.
    ALWAYS pass to_date - the calendar runs decades into the future.
    """
    sql = (
        f'SELECT CAST("REP_MONTH" AS VARCHAR), MIN("Date_"), MAX("Date_"), MAX(CAST("FIN_YEAR" AS INT)) '
        f'FROM "{schema}"."{CALENDAR_VIEW}" WHERE "REP_MONTH" IS NOT NULL AND "Date_" >= TO_DATE(?, \'YYYY-MM-DD\') '
    )
    params = [str(from_date)[:10]]
    if to_date:
        sql += 'AND "Date_" <= TO_DATE(?, \'YYYY-MM-DD\') '
        params.append(str(to_date)[:10])
    sql += 'GROUP BY "REP_MONTH" ORDER BY "REP_MONTH" ASC'
    hana_cursor.execute(sql, tuple(params))
    return [
        (str(r[0]).strip(), str(r[1])[:10], str(r[2])[:10], (int(r[3]) if r[3] is not None else None))
        for r in hana_cursor.fetchall() if r and r[0]
    ]


def list_fin_years(hana_cursor, schema, from_date, to_date=None):
    """Returns [(fin_year int, start, end), ...] ascending for FYs overlapping the range."""
    sql = (
        f'SELECT CAST("FIN_YEAR" AS INT), MIN("Date_"), MAX("Date_") '
        f'FROM "{schema}"."{CALENDAR_VIEW}" WHERE "FIN_YEAR" IS NOT NULL AND "Date_" >= TO_DATE(?, \'YYYY-MM-DD\') '
    )
    params = [str(from_date)[:10]]
    if to_date:
        sql += 'AND "Date_" <= TO_DATE(?, \'YYYY-MM-DD\') '
        params.append(str(to_date)[:10])
    sql += 'GROUP BY CAST("FIN_YEAR" AS INT) ORDER BY 1 ASC'
    hana_cursor.execute(sql, tuple(params))
    return [(int(r[0]), str(r[1])[:10], str(r[2])[:10]) for r in hana_cursor.fetchall() if r and r[0] is not None]


# ─────────────────────────────────────────────────────────────────────────────
# Cancelled-invoice anti-join
# ─────────────────────────────────────────────────────────────────────────────

# Column names of the cancelled view (CDS views are case sensitive). Resolved from the catalog
# when a cursor is available (prime_cancel_columns), otherwise the fact-view naming is assumed.
_CANCEL_COLS = {}
_DEFAULT_CANCEL_COLS = {"invoice_number": "invoice_number", "plant": "plant", "fkart": "FKART"}


def prime_cancel_columns(hana_cursor, schema):
    """Resolve the real casing of invoice_number / plant / FKART on the cancelled view (cached)."""
    if schema in _CANCEL_COLS:
        return _CANCEL_COLS[schema]
    cols = dict(_DEFAULT_CANCEL_COLS)
    try:
        hana_cursor.execute(
            'SELECT COLUMN_NAME FROM SYS.VIEW_COLUMNS WHERE SCHEMA_NAME = ? AND VIEW_NAME = ?',
            (schema, CANCELLED_VIEW)
        )
        for (name,) in hana_cursor.fetchall():
            low = str(name).lower()
            if low in cols:
                cols[low] = str(name)
    except Exception:
        pass
    _CANCEL_COLS[schema] = cols
    return cols


def get_cancelled_not_exists(schema, alias="s"):
    """
    NOT EXISTS (semi-join) against the cancelled-invoice view on (invoice_number, plant, FKART).
    Plain equality on all 3 keys: no TRIM / CAST / OR, never multiplies fact rows.
    """
    c = _CANCEL_COLS.get(schema, _DEFAULT_CANCEL_COLS)
    p = f"{alias}." if alias else ""
    return (
        f'NOT EXISTS (SELECT 1 FROM "{schema}"."{CANCELLED_VIEW}" cx '
        f'WHERE cx."{c["invoice_number"]}" = {p}"invoice_number" '
        f'AND cx."{c["plant"]}" = {p}"plant" '
        f'AND cx."{c["fkart"]}" = {p}"FKART")'
    )


# ─────────────────────────────────────────────────────────────────────────────
# Fact / customer / SKU filters
# ─────────────────────────────────────────────────────────────────────────────

def get_common_sales_where_clause(alias="s", include_land1=True, schema=None):
    """
    Standard Replacement/Export sales filter for a FACT view alias (History / CurrentSales):
      - channel 10 & 50, SPART 10 & 20, country rule via LAND1
      - indicator_cancel <> 'X'
      - when `schema` is given: NOT cancelled in ZPVF_SD_CancelledSalesInvoice_01_TR
    All comparisons are string comparisons (columns are NVARCHAR).
    NOTE: the fact alias must expose invoice_number / plant / FKART when `schema` is given.
    """
    p = f"{alias}." if alias else ""
    base = (
        f'COALESCE({p}"indicator_cancel", \'\') <> \'X\' '
        f'AND ({p}"distribution_channel" IN (\'10\', \'50\') OR {p}"distribution_channel" IN (10, 50)) '
        f'AND {p}"SPART" IN (\'10\', \'20\')'
    )
    if include_land1:
        base += (
            f' AND ('
            f'({p}"distribution_channel" IN (\'10\', 10) AND COALESCE(NULLIF({p}"LAND1", \'\'), \'IN\') IN (\'IN\', \'NP\', \'BT\')) '
            f'OR ({p}"distribution_channel" IN (\'50\', 50) AND {p}"LAND1" IN (\'NP\', \'BT\'))'
            f')'
        )
    if schema:
        base += " AND " + get_cancelled_not_exists(schema, alias)
    return base


def get_cancel_filter(alias="s", schema=None):
    """Cancellation rule only: indicator_cancel <> 'X' AND (when schema) not in the cancelled-invoice view."""
    p = f"{alias}." if alias else ""
    out = f"COALESCE({p}\"indicator_cancel\", '') <> 'X'"
    if schema:
        out += " AND " + get_cancelled_not_exists(schema, alias)
    return out


def get_common_customer_filter(cust_alias="cm"):
    """Active customer filter: COALESCE(KLABC,'') <> 'X' (apply on an INNER JOINed customer)."""
    p = f"{cust_alias}." if cust_alias else ""
    return f'COALESCE({p}"KLABC", \'\') <> \'X\''


def get_tyre_sku_filter(sku_alias="sku"):
    """
    Tyre filter for SKU-level dashboards only (Category Sales, Top 10 Categories, Top Performing
    Tyre, Sales by Zone, Year-Wise, Toppers & Draggers, Sheet 4).
    Tested on the SKU master's own CAT_CODE so a SKU missing from CategoryMaster is still excluded.
    """
    p = f"{sku_alias}." if sku_alias else ""
    codes = ", ".join(f"'{c}'" for c in TYRE_EXCLUDED_CAT_CODES)
    return f'({p}"CAT_CODE" IS NULL OR TRIM({p}"CAT_CODE") NOT IN ({codes}))'


def customer_dim_sql(schema, extra_columns=("BZIRK", "CH_TYPE")):
    """
    One row per normalised customer key, ACTIVE customers only (KLABC <> 'X').
    Join with: ON LTRIM(TRIM(fact_dealer_code), '0') = cmd.KUNNR_N  (single equality).
    """
    cols = ", ".join(f'MAX(TRIM("{c}")) AS "{c}"' for c in extra_columns)
    cols = (", " + cols) if cols else ""
    return (
        f'SELECT LTRIM(TRIM("KUNNR"), \'0\') AS KUNNR_N{cols} '
        f'FROM "{schema}"."{CUSTOMER_VIEW}" '
        f'WHERE {get_common_customer_filter(None)} '
        f'GROUP BY LTRIM(TRIM("KUNNR"), \'0\')'
    )


def active_dealer_cond(schema, alias="s"):
    """
    '<dealer> IN (active customers)' (no leading AND): INNER JOIN CustomerMaster + COALESCE(KLABC,'')<>'X'
    expressed as a single-equality semi-join, so it can be applied INSIDE a fact branch
    (no row multiplication, customer dimension is deduplicated first).
    """
    return (f"LTRIM(TRIM({alias}.\"dealer_code\"), '0') IN "
            f"(SELECT KUNNR_N FROM ({customer_dim_sql(schema, extra_columns=())}) )")


def active_dealer_in(schema, alias="s"):
    """Same as active_dealer_cond but prefixed with ' AND ' for appending to a WHERE."""
    return " AND " + active_dealer_cond(schema, alias)


def dealer_key(expr):
    """Normalised dealer key expression matching customer_dim_sql's KUNNR_N."""
    return f"LTRIM(TRIM({expr}), '0')"


def sku_dim_sql(schema, extra_columns=("TYRE_TYPE",)):
    """One row per trimmed MATNR with CAT_CODE (+ extras). Join: ON TRIM(fact_sku) = sd.MATNR_T."""
    cols = "".join(f', MAX("{c}") AS "{c}"' for c in extra_columns)
    return (
        f'SELECT TRIM("MATNR") AS MATNR_T, MAX(TRIM("CAT_CODE")) AS "CAT_CODE"{cols} '
        f'FROM "{schema}"."{SKU_VIEW}" GROUP BY TRIM("MATNR")'
    )


# ─────────────────────────────────────────────────────────────────────────────
# Date-pruned fact source
# ─────────────────────────────────────────────────────────────────────────────

def _d(date_str):
    return f"TO_DATE('{str(date_str)[:10]}', 'YYYY-MM-DD')"


def build_sales_source(schema, date_from, date_to, columns=None, boundary=None, alias="s",
                       include_land1=True, extra_where="", select_sql=None, common_where=None):
    """
    Returns a SQL fragment (a UNION ALL of at most two branches) that yields only filtered,
    non-cancelled sales rows inside [date_from, date_to].

      - date predicates are constants inside each branch (pruned before any row is materialised)
      - SalesHistory is read only if the range reaches before `boundary`,
        CurrentSales only if it reaches `boundary` or later (`boundary` = MIN invoice_date of
        CurrentSales; get it from helper.sap_connection.get_rolling_sales_boundary)
      - `columns`: fact column names to project, OR `select_sql`: a raw select list (may contain
        expressions, written against `alias`)
      - `date_to=None` -> open ended;  `common_where` replaces the standard 10/50 business filter
        (used only by the channel-mix report, which must see channels 20/30/40)

    Wrap it:  FROM ( <build_sales_source(...)> ) s
    """
    if select_sql:
        cols = select_sql
    else:
        cols = ", ".join(f'{alias}."{c}"' for c in columns)
    where_common = common_where or get_common_sales_where_clause(alias, include_land1=include_land1)
    lo = f'{alias}."invoice_date" >= {_d(date_from)}'
    hi = f' AND {alias}."invoice_date" < ADD_DAYS({_d(date_to)}, 1)' if date_to else ""
    extra = f" AND {extra_where}" if extra_where else ""

    branches = []
    b = str(boundary)[:10] if boundary else None
    if b is None or not date_to or str(date_from)[:10] < b:
        if b is None or str(date_from)[:10] < b:
            branches.append(
                f'SELECT {cols} FROM "{schema}"."{SALES_HISTORY_VIEW}" {alias} '
                f'WHERE {where_common} AND {lo}{hi}'
                + (f' AND {alias}."invoice_date" < {_d(b)}' if b else "") + extra
            )
    if b is None or not date_to or str(date_to)[:10] >= b:
        branches.append(
            f'SELECT {cols} FROM "{schema}"."{SALES_CURRENT_VIEW}" {alias} '
            f'WHERE {where_common} AND {lo}{hi}'
            + (f' AND {alias}."invoice_date" >= {_d(b)}' if b else "") + extra
        )
    return "\n UNION ALL\n ".join(branches)


# ─────────────────────────────────────────────────────────────────────────────
# Memory guard
# ─────────────────────────────────────────────────────────────────────────────

def is_hana_memory_error(exc):
    msg = str(exc).lower()
    return "cannot allocate enough memory" in msg or "memory allocation failed" in msg \
        or "statement_memory_limit" in msg or "global_allocation_limit" in msg


def run_chunked(label, chunks, runner, max_retries=1, pause_seconds=0.5):
    """
    Runs `runner(chunk)` for every chunk sequentially (never concurrently).  On a HANA memory
    error the chunk is retried once after a short pause; a failure never aborts other chunks.
    Returns list of (chunk, result_or_None).
    """
    out = []
    for ch in chunks:
        res = None
        for attempt in range(max_retries + 1):
            t0 = time.time()
            try:
                res = runner(ch)
                print(f"[{label}] chunk {ch} done in {round(time.time() - t0, 2)}s", flush=True)
                break
            except Exception as e:
                print(f"[{label}] chunk {ch} attempt {attempt + 1} failed: {e}", flush=True)
                if attempt < max_retries and is_hana_memory_error(e):
                    time.sleep(pause_seconds * 4)
                    continue
                break
        out.append((ch, res))
        time.sleep(pause_seconds / 5)
    return out


def get_current_fy_label(hana_cursor=None, schema: str = "SAP_S4") -> str:
    """Return dynamic FY label like 'FY 2026-27 (Till Dec)' from ZITR_DayAttribute_01_TR."""
    from datetime import datetime
    now_dt = datetime.now()
    fy_start = now_dt.year if now_dt.month >= 4 else now_dt.year - 1
    if hana_cursor is not None:
        try:
            hana_cursor.execute(
                f'SELECT MAX("FIN_YEAR") FROM "{schema}"."ZITR_DayAttribute_01_TR" WHERE "Date_" = CURRENT_DATE'
            )
            row = hana_cursor.fetchone()
            if row and row[0]:
                fy_start = int(str(row[0]).strip())
        except Exception:
            pass
    return f"FY {fy_start}-{str(fy_start + 1)[-2:]} (Till {now_dt.strftime('%b')})"
