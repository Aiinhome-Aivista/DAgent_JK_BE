
# pyrefly: ignore [missing-import]
# controllers/session_rag_chat_controller.py
# ADVANCED HYBRID RAG
#
# Architecture:
#   1. Query Understanding  — extract intent, entities, table hints
#   2. Hybrid Retrieval     — BM25 keyword + semantic vector search + metadata filter
#   3. Re-ranking           — cross-encoder reranking (ms-marco-MiniLM-L-6-v2)
#   4. Answer Generation    — strict grounding, deep business analysis
#
# Optimizations applied:
#   - Global SentenceTransformer model (loaded once at startup)
#   - Global CrossEncoder model (loaded once at startup)
#   - Embedding cache for repeated queries
#   - Batch embedding for multiple queries
#   - Duplicate chunk deduplication before ranking
#   - Cross-encoder reranking top-40 → keep best 20
#   - MAX_CTX_CHARS reduced to 15000 for faster LLM
#   - Auto chat history save after every answer
import re, json, time, datetime, hashlib, math, requests, mysql.connector, threading, os
from collections import defaultdict

try:
    import psycopg2
    import psycopg2.extras
    PSYCOPG2_AVAILABLE = True
except ImportError:
    PSYCOPG2_AVAILABLE = False
    print("[RAG] psycopg2 not installed - PostgreSQL support disabled")

# pyrefly: ignore [missing-import]
from flask import request, jsonify
from database.config import MISTRAL_API_KEY, MISTRAL_MODEL, MYSQL_CONFIG
from database.prompt_loader import get_prompt
from controllers.kgraph_service import (
    load_kgraph, build_sql_rules, resolve_grouping, detect_drilldown, validate_sql
)
from controllers.intent_router import classify_intent
from controllers.query_branches import execute_hybrid
from helper.email_action_handler import is_email_action_request, execute_email_action
# ChromaDB persistent storage — vectors survive server restarts
CHROMA_PERSIST_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "chroma_store"
)
os.makedirs(CHROMA_PERSIST_DIR, exist_ok=True)

MISTRAL_URL        = "https://api.mistral.ai/v1/chat/completions"
MAX_ROWS           = 300
TOP_K              = 400
CACHE_TTL          = 600
MAX_CTX_CHARS      = 50000

_CACHE   = {}
_CLIENTS = {}
_LOCKS   = {}

_FOLLOWUP_CYCLE = ["What", "Where", "Why"]
_TURN_COUNTER   = {}

def _next_followup_type(session_id):
    turn = _TURN_COUNTER.get(session_id, 0)
    return _FOLLOWUP_CYCLE[turn % 3]

def _advance_turn(session_id):
    _TURN_COUNTER[session_id] = _TURN_COUNTER.get(session_id, 0) + 1

def _followup_instruction(ftype=None, question=None):
    """Build concise (7-12 word) investigative 5W Critical Insights instructions."""
    q_focus = (
        f'Focus strictly on the context of the user\'s query and your answer: "{question}". '
        if question else ""
    )
    return (
        "follow_up_questions: Generate exactly 5 new, context-aware Critical Insight questions based on your answer. "
    "ALWAYS try to cover all 5 pillars in order: (1) Why did it happen? (root cause), (2) Where did it start? (origin: zone/region/category/period), "
    "(3) What happens next? (forward impact/trend/risk), (4) Who is affected? (MUST ask about affected dealers, customers, or Replacement/Export segments — NEVER internal staff/admins like 'who should verify'), (5) What should we do? (action). "
    "Keep all questions strictly scoped to Replacement & Export (channels 10/50) and Territory -> Region -> Zone hierarchy. "
    "Only if one pillar genuinely does not apply to the data, repeat a strong question from one of the other pillars.\n"
        f"{q_focus}"
        "Rules:\n"
        "- Every follow-up suggestion MUST be concise and natural (around 7 to 12 words — not overly short or too long).\n"
        "- Frame each as an investigative '5W' question starting with Why, Where, What, or Who.\n"
        "- Ground them in the actual trend/entities in your answer (e.g., 'Why did [metric] drop?', 'Where is the main bottleneck?', 'Who is impacted most?', 'What happens if this continues?', 'What action should we take?')."
    )


def _build_combined_suggest_context(all_chunks, max_chars=24000):
    """Combine all available session context (counts, schemas, joins, analysis, samples) for default Critical Insights."""
    if not all_chunks:
        return ""
    priority_order = ("count", "analysis_db_meta", "analysis_web", "schema", "join", "row", "web")
    grouped = {k: [] for k in priority_order}
    other = []
    seen = set()
    for c in all_chunks:
        txt = (c.get("text") or "").strip()
        if not txt or txt in seen:
            continue
        seen.add(txt)
        kind = c.get("kind", "")
        if kind in grouped:
            grouped[kind].append(txt)
        else:
            other.append(txt)

    parts = []
    used = 0
    for kind in (*priority_order, "_other"):
        items = grouped.get(kind, []) if kind != "_other" else other
        if not items:
            continue
        section_text = "\n".join(items)
        if used + len(section_text) > max_chars:
            remaining = max_chars - used
            if remaining > 200:
                parts.append(section_text[:remaining])
            break
        parts.append(section_text)
        used += len(section_text) + 1
    return "\n\n".join(parts)

GRAPH_KW  = {"graph","chart","plot","visualize","visualise","bar","pie","line","histogram","scatter"}
REPORT_KW = {"report","summary report","generate report","make a report","create a report","write a report"}
GREET_RE  = re.compile(r'^\s*(hi+|hello+|hey+|howdy|greetings|sup|yo+|hiya|good\s*(morning|afternoon|evening|night)|what\'?s\s*up)\s*[!?.]*\s*$', re.I)

def _is_graph(q):  return bool(set(q.lower().split()) & GRAPH_KW)
def _is_report(q): return any(k in q.lower() for k in REPORT_KW)
def _is_greet(q):  return bool(GREET_RE.match(q.strip()))


# ══════════════════════════════════════════════════════
# OPTIMIZATION 1: Global models loaded once at startup
# ══════════════════════════════════════════════════════

_EMBED_MODEL   = None
_CROSS_ENCODER = None
_MODEL_LOCK    = threading.Lock()

# OPTIMIZATION 2: Embedding cache
_EMBED_CACHE   = {}


def _get_embed_model():
    global _EMBED_MODEL
    if _EMBED_MODEL is None:
        with _MODEL_LOCK:
            if _EMBED_MODEL is None:
                from sentence_transformers import SentenceTransformer
                print("[RAG] Loading SentenceTransformer globally...")
                import os
                base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                model_path = os.path.join(base_dir, 'local_models', 'all-MiniLM-L6-v2')
                _EMBED_MODEL = SentenceTransformer(model_path)
                print("[RAG] SentenceTransformer ready")
    return _EMBED_MODEL


def _get_cross_encoder():
    global _CROSS_ENCODER
    if _CROSS_ENCODER is None:
        with _MODEL_LOCK:
            if _CROSS_ENCODER is None:
                from sentence_transformers.cross_encoder import CrossEncoder
                print("[RAG] Loading CrossEncoder globally...")
                _CROSS_ENCODER = CrossEncoder("cross-encoder/ms-marco-MiniLM-L-6-v2")
                print("[RAG] CrossEncoder ready")
    return _CROSS_ENCODER


def _encode_texts(texts):
    """OPTIMIZATION 2+3: Cache-aware batch embedding."""
    model  = _get_embed_model()
    result = [None] * len(texts)
    uncached_idx   = []
    uncached_texts = []

    for i, t in enumerate(texts):
        if t in _EMBED_CACHE:
            result[i] = _EMBED_CACHE[t]
        else:
            uncached_idx.append(i)
            uncached_texts.append(t)

    if uncached_texts:
        new_embeds = model.encode(uncached_texts, batch_size=128, show_progress_bar=False).tolist()
        for idx, emb, txt in zip(uncached_idx, new_embeds, uncached_texts):
            _EMBED_CACHE[txt] = emb
            result[idx] = emb

    return result


# ══════════════════════════════════════════════════════
# BM25
# ══════════════════════════════════════════════════════

class BM25:
    def __init__(self, docs, k1=1.5, b=0.75):
        self.k1, self.b = k1, b
        self.docs = docs
        self.N = len(docs)
        self.tokenized = [self._tok(d) for d in docs]
        self.avgdl = sum(len(t) for t in self.tokenized) / max(self.N, 1)
        self.df = defaultdict(int)
        for td in self.tokenized:
            for w in set(td): self.df[w] += 1

    def _tok(self, text):
        return re.findall(r'\b\w+\b', text.lower())

    def score(self, query, top_k):
        q_terms = self._tok(query)
        scores  = []
        for i, td in enumerate(self.tokenized):
            tf_map = defaultdict(int)
            for w in td: tf_map[w] += 1
            s = 0.0
            for term in q_terms:
                if term not in tf_map: continue
                tf  = tf_map[term]
                idf = math.log((self.N - self.df[term] + 0.5) / (self.df[term] + 0.5) + 1)
                den = tf + self.k1 * (1 - self.b + self.b * len(td) / self.avgdl)
                s  += idf * (tf * (self.k1 + 1)) / den
            if s > 0: scores.append((i, s))
        scores.sort(key=lambda x: -x[1])
        return scores[:top_k]


# ══════════════════════════════════════════════════════
# DATA LOADERS
# ══════════════════════════════════════════════════════

def _local_conn(fn):
    c = fn()
    if not c: raise RuntimeError("Local DB failed")
    return c


def _dict_cursor(conn):
    """Safely returns a dictionary cursor for both pymysql and mysql.connector."""
    if conn is None:
        return None
    try:
        return conn.cursor(dictionary=True)
    except TypeError:
        return conn.cursor()


def _load_all(session_id, get_fn):
    chunks = []
    chunks += _load_db(session_id, get_fn)
    chunks += _load_sheets(session_id, get_fn)
    chunks += _load_web(session_id, get_fn)
    chunks += _load_analysis_report(session_id, get_fn)
    chunks += _load_hana(session_id, get_fn)
    return chunks


def _get_fallback_cols_for_sap_view(view_name):
    """Authoritative column lists from SYS.VIEW_COLUMNS for SAP S/4HANA views."""
    v = (view_name or "").upper()
    if "CUSTOMERMASTER" in v:
        return [
            "KUNNR", "VTWEG", "COUNC", "KTOKD", "KDGRP", "BRAN1", "VKBUR", "BZIRK",
            "ERDAT", "LEGAL_FLAG", "STATS", "DMBTR_SAS", "EXPOSURE", "OUTSTAND",
            "UPDATED_DT", "KUKLA", "DLR_CNT", "SUR_FLG", "BNAME", "GFORM",
            "DLR_CATG", "AI_FLG", "CLM_FLG", "BAHNE", "BAHNS", "BAHNE_K", "BAHNSK",
            "L3M_NOBILL", "L2M_NOBILL", "LM_NOBILL", "ATTRATION", "CLUB_CATG",
            "CLUB_CATG_CURR", "SAS_CURR", "SALE_TOT", "SALE_AVG", "PSTLZ", "DIST_ID",
            "LONG_1", "LAND_1", "KLABC", "ACTIVE_CM", "REV_STATUS", "REGIO",
            "ACTIVE_FIN", "BILL_STATUS", "J_1IPANNO", "J_1ICSTNO", "OTR_CATG",
            "APP_SYNC", "APP_SYNC_DT", "GRP_KUNNR", "LS_BILL_DT", "FS_BILL_DT",
            "DLR_LF_YR", "DLR_LF_MN", "CH_TYPE", "BRAND_SHOP", "T_TYPE", "VWERK",
            "OPEN_SAS", "DOWN_GRD", "NAME1"
        ]
    elif "SKUMASTER" in v:
        return [
            "MATNR", "CAT_CODE", "MTART", "MATKL", "CATG", "DB_CATG", "PREM_STATUS",
            "MAIN_SKU", "NEW_STATUS", "STATUS", "RIM_SIZE", "BRAND", "SUB_BRAND",
            "TT_TYPE", "ASPECT_RAT", "LOAD_INDEX", "PLY_RATING", "PARENT_SKU",
            "ACTIVE", "POWER_SKU", "COMP_CODE", "MATL_TYPE", "PAT_CODE", "PROD_TITLE",
            "DIAMETER", "CONSTUCTION", "NOM_SAC_WIDHT", "FIR_TYPE", "CATG_STATUS",
            "UPDATED_BY", "ERDAT", "UPDATED_DT", "TYRE_TYPE", "BULD_TYPE",
            "CONST_SKU", "SO_FLAG", "MAKTX", "TYRE_TP", "ZSIZE_CD", "ZVARIANT",
            "ROLL_WEIGHT", "SET_BILL", "PROD_TITLE_RET", "PLYRATE", "TB_TYPE",
            "PLAN_FLAG", "WARRNTY_FLAG", "OTH_FLAG", "SET_FLAG", "MKTG_CATG",
            "PROF_CLASS_10", "SALE_QTY", "PROF_CLASS_20", "PROF_CLASS_50",
            "PROF_CLASS_DM", "PROF_CLASS_AL", "CO_FLH", "SP_CATG", "CAT_CODE_OLD",
            "STEN_LEN_SKU", "TYRE_MATNR", "STEUC", "NTGEW", "SKU_UNIT"
        ]
    elif "CATEGORYMASTER" in v:
        return [
            "MANDT", "CAT_CODE", "CAT_DESC", "REP_CAT", "SEQ_NO", "MATNR", "SHORT_DESC",
            "AVG_FLAG", "MATNR_VIK", "TGT_CATG", "STEN_LEN", "TTF_RATIO"
        ]
    elif "DAYATTRIBUTE" in v:
        return [
            "WEEK", "YMONTH", "QTR", "FIN_YEAR", "CAL_YEAR", "HOLD_FLG", "ZDAY_NO",
            "WRK_DAY", "ZCNT", "ZDAY_NM", "REP_MONTH", "REP_QTR", "REP_WEEK",
            "REP_MN_NM", "Date_"
        ]
    elif "TERRITORYMASTER" in v:
        return [
            "BZIRK", "NAME", "WERKS", "AREA", "REGIO", "ERNAME", "USER_ID",
            "CURR_EMPNO", "CELL", "TERR_TYPE", "EMAIL_ID", "TERR_POSITION",
            "P_USER", "SAP_ID", "PLAN_STATUS", "AREA_SEQ", "TERR_CAT",
            "ESL_LVL1_ID", "ESL_LVL2_ID", "ESL_LVL3_ID", "TERR_SCOPE",
            "SO_NAME", "SO_DESIG", "UPDATION_DT", "DLR_CNT", "STATUS", "GUID",
            "SEGM", "P_ZONE", "KUNNR", "SE_TERR", "PERNR", "PERNR_DT", "RR_PER"
        ]
    elif "ZONEMASTER" in v:
        return ["P_ZONE", "NAME", "EMAIL_ID", "CELL", "USER_ID", "EMPNO", "HR_ZONE"]
    elif "REGIONMASTER" in v:
        return [
            "region_code", "region_name", "region_employee_number", "SmtpAddr",
            "person_responsible", "zone_code", "region_user_id", "mobile_number", "email_id"
        ]
    elif "CURRENTSALES" in v:
        return [
            "distribution_channel", "company_code", "invoice_type", "plant",
            "invoice_number", "invoice_date", "indicator_cancel", "dealer_code",
            "ship_to_party", "SKU", "batch", "volume", "ndp_value", "old_code",
            "total_discount", "gst", "invoice_value", "taxable_value", "FKART",
            "BILL_TYPE", "ACTIVITY", "Tyre_Quantity"
        ]
    elif "SALESHISTORY" in v or "SALES_HISTORY" in v:
        return [
            "distribution_channel", "company_code", "invoice_type", "plant",
            "invoice_number", "invoice_date", "indicator_cancel", "dealer_code",
            "ship_to_party", "SKU", "batch", "volume", "ndp_value", "old_code",
            "total_discount", "FKART", "gst", "BILL_TYPE", "invoice_value",
            "ACTIVITY", "taxable_value", "Tyre_Quantity"
        ]
    elif "CANCELLEDSALESINVOICE" in v:
        return [
            "distribution_channel", "company_code", "invoice_type", "plant",
            "invoice_number", "invoice_date", "indicator_cancel", "dealer_code",
            "ship_to_party", "SKU", "batch", "volume", "ndp_value", "old_code",
            "total_discount", "gst", "invoice_value", "taxable_value", "FKART",
            "BILL_TYPE", "ACTIVITY", "Tyre_Quantity"
        ]
    elif "SALES_PLAN_TARGET" in v or "PLAN_TARGET" in v:
        return [
            "TERR_CODE", "YMONTH", "MATNR", "T_TYPE", "MAT_TYPE", "ORG_PLAN",
            "REV_PLAN", "OLD_PLAN", "AREA_PLAN", "REG_PLAN", "DELAER_FORE",
            "HO_PLAN", "AREA_CODE", "CLASS", "INS_DT", "INS_TM", "UNAME",
            "CAT_CODE", "REV_PLAN_VAL", "PLAN_VALUE", "CAT_VALUE", "AREA_SEQ",
            "LYSM_SALE", "PM_SALE", "AVG_SALE", "PM_SALE_1", "AVG_SALE_VAL",
            "PLAN_HO", "PLAN_HO_VAL", "REG_CODE", "COMP_CODE", "AVG_FINAL",
            "STAR_PLAN", "POWER_SKU", "ECO_TYPE", "PREM_STATUS", "INCH",
            "DEALER_CNT", "SAS_VAL", "OUTSTD", "EXPOSURE"
        ]
    return []


def _get_default_sap_view_metadata():
    """Returns authoritative schema metadata for all 11 SAP S/4HANA CDS views."""
    views = [
        ("ZIVF_CustomerMaster_01_MD", 50000),
        ("ZIVR_SKUMaster_01_TR", 30000),
        ("ZIVF_CategoryMaster_01_TR", 100),
        ("ZITR_DayAttribute_01_TR", 5000),
        ("ZIVF_TerritoryMaster_01_TR", 1000),
        ("ZPVF_SD_SalesHistory_01_TR", 5000000),
        ("ZPVF_SD_CurrentSales_01_TR", 1000000),
        ("ZIVF_ZoneMaster_01_TR", 10),
        ("ZIVF_RegionMaster_MD_01", 100),
        ("ZPVF_SD_CancelledSalesInvoice_01_TR", 50000),
        ("ZIVF_SD_Sales_Plan_Target_01_TR", 200000)
    ]
    result = []
    for vname, rc in views:
        cols = _get_fallback_cols_for_sap_view(vname)
        result.append({
            "schema_name": "SAP_S4",
            "view_name": vname,
            "row_count": rc,
            "column_count": len(cols),
            "columns_detail": [{"name": c} for c in cols]
        })
    return result


def _load_hana(session_id, get_fn):
    chunks = []
    local = cur = None
    try:
        local = _local_conn(get_fn)
        cur   = _dict_cursor(local)
        cur.execute("""
            SELECT schema_name, view_name, row_count, column_count, columns_detail
            FROM sap_hana_view_metadata
            WHERE session_id = %s
        """, (session_id,))
        rows = cur.fetchall()

        # If not populated by session_id, check via connection_id in database_credential
        if not rows:
            cur.execute("""
                SELECT connection_id, credential, db_type
                FROM database_credential
                WHERE session_id = %s AND (LOWER(db_type) LIKE '%hana%' OR LOWER(db_type) LIKE '%sap%')
                LIMIT 1
            """, (session_id,))
            c_row = cur.fetchone()
            if c_row and c_row.get("connection_id"):
                cur.execute("""
                    SELECT schema_name, view_name, row_count, column_count, columns_detail
                    FROM sap_hana_view_metadata
                    WHERE connection_id = %s
                """, (c_row["connection_id"],))
                rows = cur.fetchall()
            
            # If still not found, check if session has any SAP credentials registered
            if not rows and c_row:
                rows = _get_default_sap_view_metadata()

        if not rows:
            # Check if this session is an SAP HANA workspace
            cur.execute("""
                SELECT 1 FROM database_credential
                WHERE (session_id = %s OR user_id = (SELECT user_id FROM workspaces WHERE session_id = %s LIMIT 1))
                  AND (LOWER(db_type) LIKE '%hana%' OR LOWER(db_type) LIKE '%sap%')
                LIMIT 1
            """, (session_id, session_id))
            if cur.fetchone():
                rows = _get_default_sap_view_metadata()

        if not rows:
            return chunks

        print(f"[RAG] Loading SAP HANA metadata: {len(rows)} views indexed")
        for r in rows:
            schema = r.get("schema_name") or "SAP_S4"
            view = r.get("view_name") or ""
            row_cnt = int(r.get("row_count") or 0)
            cols_raw = r.get("columns_detail")
            cols = []
            if isinstance(cols_raw, str):
                try:
                    c_json = json.loads(cols_raw)
                    if isinstance(c_json, list):
                        cols = [c["name"] if isinstance(c, dict) and "name" in c else str(c) for c in c_json]
                except Exception:
                    pass
            elif isinstance(cols_raw, list):
                cols = [c["name"] if isinstance(c, dict) and "name" in c else str(c) for c in cols_raw]

            if not cols:
                cols = _get_fallback_cols_for_sap_view(view)

            col_str = ", ".join(cols)  # Include ALL columns so NAME1 and other keys are preserved
            chunks.append(_chunk(
                f"[SCHEMA] db:{schema} table:{view} columns:{col_str} total_rows:{row_cnt}",
                db=schema, table=view, kind="schema"
            ))
            chunks.append(_chunk(
                f"[COUNT] db:{schema} table:{view} has {row_cnt:,} rows total.\n"
                f"Number of {view}: {row_cnt:,}\n"
                f"Columns in {view}: {col_str}",
                db=schema, table=view, kind="count"
            ))

        # Add SAP S4 Business Architecture & Rules chunk
        biz_rules = """[SCHEMA] db:SAP_S4 table:BUSINESS_RELATIONSHIPS_AND_RULES
SAP S/4HANA Sales & Distribution (SD) Architecture and Table Context:
1. Fact Views:
   - ZPVF_SD_SalesHistory_01_TR: Historical Invoices Fact view (~30,044,097 rows). Contains ALL historical invoices for ALL months and years prior to the active current rolling month. If the user asks for ANY month, quarter, or year prior to the current month, you MUST query ZPVF_SD_SalesHistory_01_TR!
   - ZPVF_SD_CurrentSales_01_TR: Current Period MTD Invoices Fact view (~1,000,000 rows). ONLY contains transactions for the active current rolling month. For ANY prior month, DO NOT use CurrentSales; query ZPVF_SD_SalesHistory_01_TR!
   - ZPVF_SD_CancelledSalesInvoice_01_TR: Cancelled Invoices Reference view (~50,000 rows). Contains list of cancelled invoices.
   - ZIVF_SD_Sales_Plan_Target_01_TR: Sales Plan & Target view (~200,000 rows). Target Value is PLAN_VALUE (or REV_PLAN_VAL), Target Qty is ORG_PLAN (or REV_PLAN).
   CRITICAL SAP HANA CASING FOR FACT COLUMNS (MUST USE DOUBLE QUOTES):
   "invoice_number", "invoice_date", "plant", "dealer_code", "ship_to_party", "SKU", "batch", "volume", "Tyre_Quantity", "ndp_value", "old_code", "invoice_value", "total_discount", "gst", "taxable_value", "FKART", "BILL_TYPE", "distribution_channel", "indicator_cancel".
   - Customer Master: ZIVF_CustomerMaster_01_MD (~69,104 rows, columns UPPERCASE). When ranking or listing customers/dealers (Top N, Worst N, Dealers), ALWAYS use JOIN (INNER JOIN) on (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0')) to guarantee valid registered customer names. Customer Name is COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code"). Filter: (cm.KLABC IS NULL OR cm.KLABC <> 'X'). Do NOT use cm.KUNNR IS NULL in ranking queries. (NOTE: SAP KUNNR often has 10-digit leading zeros '0001234567' while fact."dealer_code" is '1234567'. LTRIM matches them perfectly). Whenever listing or ranking customers/dealers, ALWAYS also LEFT JOIN Territory Master (`ZIVF_TerritoryMaster_01_TR` tm ON TRIM(cm."BZIRK") = TRIM(tm."BZIRK")) and Region Master (`ZIVF_RegionMaster_MD_01` rm ON TRIM(tm."REGIO") = TRIM(rm."region_code")) and include `tm."NAME" AS "Territory_Name"` and `rm."region_name" AS "Region_Name"` alongside Customer Name in both the SQL SELECT and the final response.
   - SKU / Material Master: ZIVR_SKUMaster_01_TR (~30,000 rows, columns UPPERCASE). Join on fact."SKU" = sk.MATNR. Description is sk.MAKTX or sk.PROD_TITLE, Brand is sk.BRAND, Sub Brand is sk.SUB_BRAND, Category Code is sk.CAT_CODE, Construction is sk.CONSTUCTION ('2', '5' = Radial; else Bias). For category (TBR, PCR, CR, TBB, LCR, FARM, etc.), ALWAYS join Category Master (cat."REP_CAT"), NEVER filter sk.TYRE_TYPE = 'CAR'.
   - Category Master: ZIVF_CategoryMaster_01_TR (columns UPPERCASE). Join on TRIM(sk.CAT_CODE) = TRIM(cat.CAT_CODE). Reporting Category Name (for category-wise grouping) is cat."REP_CAT" (TBR, PCR, TBB, LCR, 2/3WHL, FARM, LCB, SCR, SCB, JB, ADV, CB; exclude non-tyre CAT_CODE IN ('TR', 'NT', 'AL')). Specific sub-category description is cat."CAT_DESC" (e.g. CR for CAT_CODE='32', JR for '42', MOTOR for 'B1', SCOOTER for 'S1', 3WH for 'H1', TR.REAR for '51').
   - Territory Master: ZIVF_TerritoryMaster_01_TR (columns UPPERCASE). Join on cm.BZIRK = tm.BZIRK. Territory Name is tm.NAME, Region code is tm.REGIO, Zone code is tm.P_ZONE.
   - Region Master: ZIVF_RegionMaster_MD_01 (columns LOWERCASE). Join on tm.REGIO = rm."region_code" or cm.REGIO = rm."region_code". Region Name is rm."region_name", Zone code is rm."zone_code".
   - Zone Master: ZIVF_ZoneMaster_01_TR (columns UPPERCASE). Join on rm."zone_code" = zm.P_ZONE or tm.P_ZONE = zm.P_ZONE. Zone Name is zm.NAME (NORTH, WEST, EAST, SOUTH, etc.).
   - Date Master: ZITR_DayAttribute_01_TR. Join on fact."invoice_date" = da."Date_". When a user mentions a month (e.g. "November 2026", "Dec 2025"), ALWAYS filter using da."REP_MONTH" = 'YYYYMM' (e.g. '202611', '202512') instead of calendar month boundaries or da.YMONTH. Year is da.CAL_YEAR, Qtr is da.QTR.
   - Standard Replacement Sales Filters (apply by default unless user explicitly asks for OEM/STU/DEF or all channels):
     * fact."distribution_channel" IN ('10', '50') AND fact."SPART" IN ('10', '20') AND COALESCE(fact."indicator_cancel", '') <> 'X'
     * Customer Master KLABC filter: COALESCE(cm.KLABC, '') <> 'X'
     * Country Key (LAND1 on transactional table): ((fact."distribution_channel" IN ('10', 10) AND COALESCE(NULLIF(fact."LAND1", ''), 'IN') IN ('IN', 'NP', 'BT')) OR (fact."distribution_channel" IN ('50', 50) AND fact."LAND1" IN ('NP', 'BT')))
   - Sales Plan & Target Rules (ZIVF_SD_Sales_Plan_Target_01_TR):
     * Target Value: Use SUM(COALESCE(NULLIF(tgt.REV_PLAN_VAL, 0), tgt.PLAN_VALUE, 0)) AS target_sales_value (Target Value in ₹).
     * Target Quantity: Use SUM(COALESCE(NULLIF(tgt.REV_PLAN, 0), tgt.ORG_PLAN, 0)) AS target_sales_qty (Target Quantity in units).
     * Company-Wide / All-India Target: In ZIVF_SD_Sales_Plan_Target_01_TR, ALL records are granular by territory (TERR_CODE is NEVER null). NEVER add 'tgt.TERR_CODE IS NULL' or 'tgt.REG_CODE IS NULL' or 'tgt.CAT_CODE IS NULL' when calculating company-wide target. Company-wide target is simply SUM(COALESCE(tgt."REV_PLAN_VAL", 0)) for that YMONTH.
     * Territory: tgt.TERR_CODE = tm.BZIRK
     * Territory filtering MUST use tgt.TERR_CODE directly.
     * Do NOT filter target records using tgt.REG_CODE when a territory is requested.
     * Include records regardless of tgt.REG_CODE being NULL, blank, or populated.
     * Region mapping, when explicitly requested, must use tm.REGIO = rm."region_code".
     * Month filtering: tgt.YMONTH directly.
     * Never join DayAttribute to the target view for month filtering.
     * Product/SKU: tgt.MATNR = sk.MATNR
     * Category: tgt.CAT_CODE = cat.CAT_CODE
     * Target vs Actual Architecture: DO NOT directly join Sales Fact and Target Fact. Pre-aggregate Actual Sales and Target Plans in separate CTEs/subqueries by territory (tm.BZIRK) or region (rm."region_code") or month (da.YMONTH), then join the aggregated CTEs on the dimension key. For company-wide queries with NO dimension key, pre-aggregate Actual Sales in CTE 'actual_sales' and Target Plan in CTE 'target_plan', then CROSS JOIN them.
3. Filtering & Exclusion Rules:
   - Distribution Channel: ALWAYS filter fact."distribution_channel" IN ('10', '50') with fact."SPART" IN ('10', '20') and ((fact."distribution_channel" IN ('10', 10) AND COALESCE(NULLIF(fact."LAND1", ''), 'IN') IN ('IN', 'NP', 'BT')) OR (fact."distribution_channel" IN ('50', 50) AND fact."LAND1" IN ('NP', 'BT'))).
   - Cancelled Invoices Exclusion (CRITICAL FOR PERFORMANCE & MEMORY):
     ALWAYS filter directly on the fact view:
     AND (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
     NOTE: Both CurrentSales and SalesHistory fact views contain the indicator_cancel column ('X' indicates cancelled).
     DO NOT join ZPVF_SD_CancelledSalesInvoice_01_TR across 30M rows, as multi-column string join on 30M rows exhausts HANA memory (GLOBAL_ALLOCATION_LIMIT).
   - Customer Status: ALWAYS filter (cm.KLABC IS NULL OR cm.KLABC <> 'X') on ZIVF_CustomerMaster_01_MD (exclude deleted/test/scrap customers).
4. Business Metrics:
   - Sales / Revenue (Dashboard Standard) = SUM(fact."ndp_value")
   - Invoice Value = SUM(fact."invoice_value")
   - Volume = SUM(fact."volume")
   - Tyre Quantity = SUM(fact."Tyre_Quantity")
   - Sales Value / General Sales Rule (STRICT): Sales Value / Revenue / Turnover / general "Sales" MUST ALWAYS use SUM(fact."ndp_value") AS total_sales_value (and do NOT include invoice_value or fall back to invoice_value). ONLY return SUM(fact."invoice_value") AS total_invoice_value when the user explicitly asks for "invoice value" or "gross value" (e.g., "What is the invoice value of 2026?").
   - NDP Rule: When the user specifically asks for "NDP" or "NDP value", return SUM(fact."ndp_value") AS total_ndp_value (and note NDP stands for Net Dealer Price, NOT Net Direct Profit).
   - Net Sales = SUM(fact."ndp_value") - SUM(COALESCE(fact."total_discount", 0))
   - Average Realization = SUM(fact."ndp_value") / NULLIF(SUM(fact."Tyre_Quantity"), 0)
   - Planned Target Value = SUM(tgt.PLAN_VALUE), Planned Qty = SUM(tgt.ORG_PLAN)
   - Target Value Achievement % = (SUM(fact."ndp_value") / NULLIF(SUM(tgt.PLAN_VALUE), 0)) * 100
   - Target Qty Achievement % = (SUM(fact."Tyre_Quantity") / NULLIF(SUM(tgt.ORG_PLAN), 0)) * 100
"""
        chunks.append(_chunk(biz_rules, db="SAP_S4", table="BUSINESS_RULES", kind="schema"))

        # Distinct value enrichments for precise vector matching
        chunks.append(_chunk("[COUNT] db:SAP_S4 table:ZIVF_CategoryMaster_01_TR: All values of REP_CAT in ZIVF_CategoryMaster_01_TR: TBR, PCR, TBB, LCR, 2/3WHL, FARM, LCB, SCR, SCB, JB, ADV, CB (exclude non-tyre CAT_CODE IN ('TR', 'NT', 'AL')). Sub-category names in CAT_DESC: CR (32), JR (42), LCR(S) (22), LCR(N) (25), MOTOR (B1), SCOOTER (S1), 3WH (H1), TR.REAR (51), TR.FRONT (61), TR.TRAILER (71).", db="SAP_S4", table="ZIVF_CategoryMaster_01_TR", kind="count"))
        chunks.append(_chunk("[COUNT] db:SAP_S4 table:ZIVR_SKUMaster_01_TR: All values of CONSTUCTION in ZIVR_SKUMaster_01_TR: '2', '5' = Radial; all other values = Bias (NEVER filter CONSTUCTION = 'RADIAL' or 'BIAS')\nFor CR specifically, filter CategoryMaster CAT_DESC = 'CR' (CAT_CODE = '32'); for PCR, filter REP_CAT = 'PCR' (NEVER filter TYRE_TYPE = 'CAR')\nAll values of BRAND in ZIVR_SKUMaster_01_TR: JK TYRE, VIKRANT, BLAZE, ELANZO", db="SAP_S4", table="ZIVR_SKUMaster_01_TR", kind="count"))
        chunks.append(_chunk("[COUNT] db:SAP_S4 table:ZIVF_ZoneMaster_01_TR: All values of NAME in ZIVF_ZoneMaster_01_TR: North Zone, South Zone, East Zone, West Zone, Central Zone", db="SAP_S4", table="ZIVF_ZoneMaster_01_TR", kind="count"))
        chunks.append(_chunk("[COUNT] db:SAP_S4 table:ZIVF_CustomerMaster_01_MD: All values of KTOKD in ZIVF_CustomerMaster_01_MD: Dealer, Fleet, OEM, Institutional\nAll values of CLUB_CATG in ZIVF_CustomerMaster_01_MD: Champion, Club, Star, Retailer", db="SAP_S4", table="ZIVF_CustomerMaster_01_MD", kind="count"))
    except Exception as e:
        print(f"[RAG] _load_hana error: {e}")
    finally:
        if cur: cur.close()
        if local: local.close()
    return chunks


def _load_analysis_report(session_id, get_fn):
    chunks = []
    local = cur = None
    try:
        local = _local_conn(get_fn)
        cur   = _dict_cursor(local)
        cur.execute(
            """SELECT topic, title, url, brief FROM saved_web_results
               WHERE session_id=%s ORDER BY topic""",
            (session_id,)
        )
        web_rows = cur.fetchall()
        if web_rows:
            from collections import defaultdict as _dd
            by_topic = _dd(list)
            for r in web_rows:
                by_topic[r["topic"]].append(r)
            for topic, items in by_topic.items():
                lines = [f"[ANALYSIS_WEB] Web research topic: {topic} ({len(items)} results)"]
                for item in items:
                    lines.append(f"  Title: {item['title']}")
                    if item.get("brief"):
                        lines.append(f"  Brief: {str(item['brief'])[:400]}")
                chunks.append(_chunk("\n".join(lines), kind="analysis_web", table=topic))
            print(f"[RAG] analysis_web: {len(by_topic)} topics")
        cur.execute(
            """SELECT DISTINCT external_database, new_user_db, table_name
               FROM external_db_sync_log
               WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db!=''
               ORDER BY external_database, table_name""",
            (session_id,)
        )
        sync_rows = cur.fetchall()
        if sync_rows:
            from collections import defaultdict as _dd2
            by_db = _dd2(list)
            for r in sync_rows:
                by_db[r["external_database"]].append(r)
            for ext_db, rows in by_db.items():
                new_db = rows[0]["new_user_db"]
                tables = [r["table_name"] for r in rows if r["table_name"]]
                text = (
                    f"[ANALYSIS_DB_META] Database analyzed: {ext_db} "
                    f"(stored as: {new_db})\n"
                    f"Tables found: {', '.join(tables)}\n"
                    f"Total tables: {len(tables)}"
                )
                chunks.append(_chunk(text, kind="analysis_db_meta", db=new_db))
            print(f"[RAG] analysis_db_meta: {len(by_db)} databases")
    except Exception as e:
        print(f"[RAG] analysis_report load error: {e}")
    finally:
        if cur:   cur.close()
        if local: local.close()
    return chunks


def _load_db(session_id, get_fn):
    chunks = []
    local = cur = None
    try:
        local = _local_conn(get_fn)
        cur   = _dict_cursor(local)
        cur.execute("""SELECT DISTINCT new_user_db FROM external_db_sync_log
                       WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db!=''""",
                    (session_id,))
        dbs = [r["new_user_db"] for r in cur.fetchall()]
    finally:
        if cur:   cur.close()
        if local: local.close()

    for db in dbs:
        if not re.match(r'^\w+$', db): continue
        conn = c2 = None
        try:
            conn = mysql.connector.connect(
                host=MYSQL_CONFIG["host"], port=MYSQL_CONFIG["port"],
                user=MYSQL_CONFIG["user"], password=MYSQL_CONFIG["password"],
                database=db, connection_timeout=10)
            c2 = _dict_cursor(conn)
            c2.execute("SHOW TABLES")
            tables   = [list(r.values())[0] for r in c2.fetchall()]
            all_rows = {}

            for t in tables:
                if not re.match(r'^\w+$', t): continue
                try:
                    c2.execute(f"SELECT * FROM `{t}` LIMIT %s", (MAX_ROWS,))
                    rows = c2.fetchall()
                    if not rows: continue
                    
                    if t == 'workspace_files':
                        for r in rows:
                            try:
                                import json
                                file_data = json.loads(r['file_data']) if isinstance(r.get('file_data'), str) else (r.get('file_data') or {})
                                structured = file_data.get('structured_content')
                                if structured:
                                    paragraphs = structured.get('paragraphs', [])
                                    if paragraphs:
                                        all_rows['Document_Paragraphs'] = paragraphs
                                    for idx, vtable in enumerate(structured.get('tables', [])):
                                        base_vname = vtable.get('table_name', f"PDF_Table_{idx+1}")
                                        vname = base_vname
                                        v_counter = 1
                                        while vname in all_rows:
                                            vname = f"{base_vname} ({v_counter})"
                                            v_counter += 1
                                        vcols = vtable.get('headers', [])
                                        
                                        # Deduplicate headers
                                        seen_cols = {}
                                        dedup_cols = []
                                        for c in vcols:
                                            base = str(c).strip() if c else "Column"
                                            if base in seen_cols:
                                                seen_cols[base] += 1
                                                dedup_cols.append(f"{base} ({seen_cols[base]})")
                                            else:
                                                seen_cols[base] = 1
                                                dedup_cols.append(base)

                                        vrows = []
                                        for row_arr in vtable.get('rows', []):
                                            row_dict = {}
                                            for i, col in enumerate(dedup_cols):
                                                row_dict[col] = row_arr[i] if i < len(row_arr) else ""
                                            vrows.append(row_dict)
                                        all_rows[vname] = vrows
                            except Exception as e:
                                print(f"Error parsing workspace_files json in RAG: {e}")
                    else:
                        all_rows[t] = rows
                except Exception as e:
                    print(f"[RAG] skip {t}: {e}")

            for t, rows in all_rows.items():
                if not rows: continue
                cols = list(rows[0].keys())
                chunks.append(_chunk(
                    f"[SCHEMA] db:{db} table:{t} columns:{','.join(cols)} total_rows:{len(rows)}",
                    db=db, table=t, kind="schema"))
                lines = [
                    f"[COUNT] db:{db} table:{t} has {len(rows)} rows total.",
                    f"Number of {t}: {len(rows)}",
                    f"Total {t} count: {len(rows)}"
                ]
                for col in cols[:10]:
                    vals = list(dict.fromkeys(
                        str(r[col]) for r in rows if r.get(col) is not None and str(r.get(col)).strip()))
                    if vals:
                        lines.append(f"All values of {col} in {t}: {', '.join(vals[:40])}")
                chunks.append(_chunk("\n".join(lines), db=db, table=t, kind="count"))
                for i, row in enumerate(rows, 1):
                    parts = " | ".join(f"{k}:{v}" for k,v in row.items()
                                       if v is not None and str(v).strip())
                    chunks.append(_chunk(f"[ROW] db:{db} table:{t} row{i}: {parts}",
                                         db=db, table=t, kind="row"))
                print(f"[RAG] {db}.{t}: {len(rows)} rows → {len(rows)+2} chunks")

            chunks += _build_joins(db, all_rows)
        except Exception as e:
            print(f"[RAG] db connect {db}: {e}")
        finally:
            if c2:   c2.close()
            if conn: conn.close()
    return chunks


def _build_joins(db, all_rows):
    chunks = []
    user_tables = [t for t in all_rows if re.search(r'\busers?\b', t, re.I)]
    for ut in user_tables:
        u_rows = all_rows[ut]
        if not u_rows: continue
        ucols  = list(u_rows[0].keys())
        id_col = next((c for c in ucols if c in ('id','user_id','uid')), ucols[0])
        nm_col = next((c for c in ucols if re.search(r'\b(name|username)\b', c, re.I)), None)
        for ur in u_rows:
            uid   = str(ur.get(id_col,"")).strip()
            uname = str(ur.get(nm_col, uid)).strip() if nm_col else uid
            if not uid: continue
            for at, a_rows in all_rows.items():
                if at == ut or not a_rows: continue
                acols   = list(a_rows[0].keys())
                ref_col = next((c for c in acols if re.search(r'\buser_id\b|\buid\b|\bauthor\b', c, re.I)), None)
                if not ref_col: continue
                acts = [r for r in a_rows if str(r.get(ref_col,"")).strip() == uid]
                if not acts: continue
                detail = " || ".join(
                    " | ".join(f"{k}:{v}" for k,v in r.items() if v is not None and str(v).strip())
                    for r in acts[:15])
                chunks.append(_chunk(
                    f"[JOIN] db:{db} user:'{uname}' (id:{uid}) from:{ut} "
                    f"has {len(acts)} record(s) in table:{at}. data: {detail}",
                    db=db, table=f"{ut}+{at}", kind="join"))
    return chunks


def _load_sheets(session_id, get_fn):
    chunks = []
    local = cur = None
    try:
        local = _local_conn(get_fn)
        cur   = _dict_cursor(local)
        cur.execute("SELECT table_name,sheet_url FROM sheet_scans WHERE session_id=%s", (session_id,))
        for sc in cur.fetchall():
            t = sc["table_name"]
            if not re.match(r'^sheet_\w+$', t): continue
            try:
                cur.execute(f"SELECT * FROM `{t}` LIMIT %s", (MAX_ROWS,))
                rows = cur.fetchall()
                if not rows: continue
                cols = [c for c in rows[0].keys() if c != "_row_id"]
                chunks.append(_chunk(f"[SCHEMA] sheet:{t} url:{sc.get('sheet_url','')} columns:{','.join(cols)} rows:{len(rows)}", table=t, kind="schema"))
                lines = [f"[COUNT] sheet:{t} has {len(rows)} rows total."]
                for col in cols[:6]:
                    vals = list(dict.fromkeys(str(r[col]) for r in rows if r.get(col) is not None))
                    lines.append(f"All values of {col}: {', '.join(vals[:20])}")
                chunks.append(_chunk("\n".join(lines), table=t, kind="count"))
                for i, row in enumerate(rows, 1):
                    parts = " | ".join(f"{k}:{v}" for k,v in row.items()
                                       if k!="_row_id" and v is not None and str(v).strip())
                    chunks.append(_chunk(f"[ROW] sheet:{t} row{i}: {parts}", table=t, kind="row"))
            except Exception as e:
                print(f"[RAG] sheet {t}: {e}")
    except Exception as e:
        print(f"[RAG] sheets: {e}")
    finally:
        if cur:   cur.close()
        if local: local.close()
    return chunks


def _load_web(session_id, get_fn):
    chunks = []
    local = cur = None
    try:
        local = _local_conn(get_fn)
        cur   = _dict_cursor(local)
        cur.execute("SELECT title,url,brief,topic FROM saved_web_results WHERE session_id=%s", (session_id,))
        for r in cur.fetchall():
            chunks.append(_chunk(
                f"[WEB] title:{r['title']} url:{r['url']} topic:{r.get('topic','')} content:{r.get('brief','')}",
                kind="web"))
    except Exception as e:
        print(f"[RAG] web: {e}")
    finally:
        if cur:   cur.close()
        if local: local.close()
    return chunks


def _chunk(text, db="", table="", kind="row"):
    return {"text": text, "db": db, "table": table, "kind": kind}


# ══════════════════════════════════════════════════════
# VECTOR STORE (ChromaDB)
# ══════════════════════════════════════════════════════

def _get_or_create_lock(session_id):
    if session_id not in _LOCKS:
        _LOCKS[session_id] = threading.Lock()
    return _LOCKS[session_id]


def _col_safe_count(col):
    try:    return col.count()
    except: return 0


def _build_store(session_id, get_fn):
    import chromadb
    lock = _get_or_create_lock(session_id)
    with lock:
        now = time.time()
        if session_id in _CACHE:
            chunks, bm25, col, ts = _CACHE[session_id]
            if now - ts < CACHE_TTL and _col_safe_count(col) > 0:
                print(f"[RAG] cache hit — {len(chunks)} chunks")
                return chunks, bm25, col
            else:
                _CACHE.pop(session_id, None)

        print(f"[RAG] building store for {session_id[:8]}...")
        all_chunks = _load_all(session_id, get_fn)
        if not all_chunks:
            return None, None, None

        # OPTIMIZATION 4: Deduplicate chunks before indexing
        seen_texts = set()
        deduped    = []
        for c in all_chunks:
            if c["text"] not in seen_texts:
                seen_texts.add(c["text"])
                deduped.append(c)
        removed = len(all_chunks) - len(deduped)
        if removed > 0:
            print(f"[RAG] deduped {removed} duplicates → {len(deduped)} unique chunks")
        all_chunks = deduped

        texts    = [c["text"] for c in all_chunks]
        bm25_idx = BM25(texts)

        # Batch encode using global model + cache
        embeds = _encode_texts(texts)

        col_name = "s_" + hashlib.md5(session_id.encode()).hexdigest()[:12]
        if session_id not in _CLIENTS:
            _CLIENTS[session_id] = chromadb.PersistentClient(path=CHROMA_PERSIST_DIR)
        client = _CLIENTS[session_id]
        try: client.delete_collection(col_name)
        except: pass
        col = client.create_collection(col_name)

        for i in range(0, len(all_chunks), 500):
            b = all_chunks[i:i+500]
            col.add(
                documents  = [c["text"]  for c in b],
                embeddings = embeds[i:i+500],
                metadatas  = [{"db":c["db"],"table":c["table"],"kind":c["kind"]} for c in b],
                ids        = [f"c{i+j}" for j in range(len(b))]
            )

        _CLIENTS[session_id] = client
        _CACHE[session_id]   = (all_chunks, bm25_idx, col, now)
        print(f"[RAG] ✓ {len(all_chunks)} chunks indexed")
        return all_chunks, bm25_idx, col


# ══════════════════════════════════════════════════════
# QUERY UNDERSTANDING
# ══════════════════════════════════════════════════════

def _understand(question, all_chunks):
    q      = question.lower()
    tokens = set(re.findall(r'\b\w{3,}\b', q))
    known_tables = list(dict.fromkeys(c["table"] for c in all_chunks if c["table"]))

    table_hints = []
    for t in known_tables:
        t_parts = set(re.findall(r'\b\w{3,}\b', t.lower()))
        overlap = tokens & t_parts
        if overlap: table_hints.append((t, len(overlap)))
    table_hints.sort(key=lambda x: -x[1])
    matched_tables = [t for t,_ in table_hints[:5]]

    intent = "lookup"
    if re.search(r'\bhow\s+many\b|\bcount\b|\btotal\b|\bnumber\s+of\b|\bhow\s+much\b', q):
        intent = "count"
    elif re.search(r'\blist\b|\ball\b|\beveryone\b|\bnames?\b|\bshow\s+(me\s+)?all\b', q):
        intent = "list"
    elif re.search(r'\bwho\b|\bwhich\s+user\b|\bwhose\b', q):
        intent = "who"
    elif re.search(r'\bcreated\s+by\b|\bbelongs?\s+to\b|\bby\s+whom\b|\bowned\s+by\b', q):
        intent = "join"
    elif re.search(r'\bwhat\s+is\b|\bwhat\s+are\b|\btell\s+me\b|\bfind\b|\bget\b', q):
        intent = "lookup"

    entities = re.findall(r"'([^']+)'|\"([^\"]+)\"", question)
    entities = [e[0] or e[1] for e in entities]

    queries = [question]
    if intent == "count" and matched_tables:
        for t in matched_tables[:3]:
            queries += [f"COUNT {t} total rows", f"Number of {t}", f"how many {t}", f"[COUNT] {t}"]
    elif intent == "list" and matched_tables:
        for t in matched_tables[:2]:
            queries += [f"All values of", f"list all {t}", f"[COUNT] {t}"]
    elif intent == "join":
        queries += ["[JOIN]"] + [f"user '{e}'" for e in entities]
    elif entities:
        queries += [f"'{e}'" for e in entities] + [f"{e}" for e in entities]

    if not matched_tables:
        for t in known_tables:
            for tok in tokens:
                if tok in t.lower() and len(tok) > 3:
                    matched_tables.append(t); break
        matched_tables = list(dict.fromkeys(matched_tables))[:5]

    return {
        "intent":      intent,
        "table_hints": matched_tables,
        "entities":    entities,
        "queries":     list(dict.fromkeys(queries))
    }


# ══════════════════════════════════════════════════════
# HYBRID RETRIEVAL (BM25 + Vector + Cross-Encoder Rerank)
# ══════════════════════════════════════════════════════

def _retrieve(all_chunks, bm25_idx, col, question, understanding):
    intent   = understanding["intent"]
    hints    = understanding["table_hints"]
    queries  = understanding["queries"]
    entities = understanding["entities"]

    scores = defaultdict(float)

    # BM25
    for q in queries:
        for idx, s in bm25_idx.score(q, top_k=80):
            scores[idx] += s * 1.0

    # OPTIMIZATION 3: Batch encode all queries at once
    q_embeds = _encode_texts(queries)
    per_q    = max(8, TOP_K // len(queries))
    seen     = set()
    for q_emb in q_embeds:
        n = min(per_q, _col_safe_count(col))
        if n == 0: continue
        res = col.query(query_embeddings=[q_emb], n_results=n,
                        include=["documents","metadatas"])
        for doc, meta in zip(res["documents"][0], res["metadatas"][0]):
            key = doc[:100]
            if key in seen: continue
            seen.add(key)
            for i, c in enumerate(all_chunks):
                if c["text"][:100] == key:
                    scores[i] += 2.0; break

    # Boosts
    for i, c in enumerate(all_chunks):
        if c["table"] in hints:                               scores[i] += 5.0
        if intent == "count" and c["kind"] == "count":        scores[i] += 8.0
        elif intent == "list" and c["kind"] == "count":       scores[i] += 6.0
        elif intent == "join" and c["kind"] == "join":        scores[i] += 8.0
        for ent in entities:
            if ent.lower() in c["text"].lower():              scores[i] += 4.0

    ranked = sorted(scores.items(), key=lambda x: -x[1])

    forced = {i for i, c in enumerate(all_chunks)
              if c["kind"] == "count" and c["table"] in hints}

    candidate_indices = list(forced)
    for i, _ in ranked:
        if i not in forced: candidate_indices.append(i)
        if len(candidate_indices) >= TOP_K: break

    # OPTIMIZATION 5: Cross-encoder reranking top-300 → keep best 250
    RERANK_TOP  = 300
    RERANK_KEEP = 250
    rerank_pool = candidate_indices[:RERANK_TOP]

    if len(rerank_pool) > RERANK_KEEP:
        try:
            ce_model  = _get_cross_encoder()
            pairs     = [(question, all_chunks[i]["text"][:512]) for i in rerank_pool]
            ce_scores = ce_model.predict(pairs)
            reranked  = sorted(zip(rerank_pool, ce_scores), key=lambda x: -x[1])
            forced_in = [i for i in rerank_pool if i in forced]
            reranked_nf = [i for i, _ in reranked if i not in forced]
            rerank_pool = forced_in + reranked_nf[:RERANK_KEEP]
            candidate_indices = rerank_pool + candidate_indices[RERANK_TOP:]
            print(f"[RAG] cross-encoder reranked {RERANK_TOP} → kept {len(rerank_pool)}")
        except Exception as e:
            print(f"[RAG] cross-encoder skipped: {e}")

    parts, total = [], 0
    for i in candidate_indices:
        txt   = all_chunks[i]["text"]
        if total + len(txt) > MAX_CTX_CHARS: break
        parts.append(txt)
        total += len(txt)

    return "\n\n".join(parts)


# ══════════════════════════════════════════════════════
# AUTO CHAT HISTORY SAVE
# ══════════════════════════════════════════════════════

# One-time flag — drop UNIQUE constraint on server startup if present
_UNIQUE_FIXED = False

def _ensure_no_unique_on_chat_id(get_fn):
    """Drop UNIQUE constraint on chat_id column if present (once per server start)."""
    global _UNIQUE_FIXED
    if _UNIQUE_FIXED:
        return
    conn = cur = None
    try:
        conn = get_fn()
        cur  = conn.cursor()
        # Check if UNIQUE index named 'chat_id' exists
        cur.execute("""
            SELECT INDEX_NAME FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME   = 'session_chat_history'
              AND INDEX_NAME   = 'chat_id'
              AND NON_UNIQUE   = 0
            LIMIT 1
        """)
        row = cur.fetchone()
        if row:
            cur.execute("ALTER TABLE session_chat_history DROP INDEX chat_id")
            conn.commit()
            print("[History] ✓ UNIQUE index on chat_id dropped — multiple rows per chat_id now allowed")
        _UNIQUE_FIXED = True
    except Exception as e:
        print(f"[History] unique-fix skipped: {e}")
        _UNIQUE_FIXED = True  # Don't retry on error
    finally:
        if cur:  cur.close()
        if conn: conn.close()


_HISTORY_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS session_chat_history (
    id                  INT AUTO_INCREMENT PRIMARY KEY,
    session_id          VARCHAR(100) NOT NULL,
    user_id             INT          NOT NULL,
    turn_index          INT          NOT NULL DEFAULT 0,
    visit_number        INT          NOT NULL DEFAULT 1,
    local_turn_index    INT          NOT NULL DEFAULT 0,
    question            TEXT         NOT NULL,
    answer              LONGTEXT     NOT NULL,
    follow_up_questions JSON         DEFAULT NULL,
    intent              VARCHAR(50)  DEFAULT NULL,
    mode                VARCHAR(30)  DEFAULT 'answer',
    login_token         VARCHAR(255) DEFAULT NULL,
    chat_id             VARCHAR(64)  DEFAULT NULL,
    visualizations      JSON         DEFAULT NULL,
    created_at          DATETIME     DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_session      (session_id),
    INDEX idx_user         (user_id),
    INDEX idx_session_user (session_id, user_id),
    INDEX idx_chat_id      (chat_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

# SQL to drop UNIQUE constraint on chat_id if it exists (run once)
_FIX_UNIQUE_SQL = """
ALTER TABLE session_chat_history
DROP INDEX chat_id
"""

# ══════════════════════════════════════════════════
# CHAT_ID MANAGER
# ══════════════════════════════════════════════════

def _resolve_chat_id(get_fn, session_id, user_id, source_chat_id, force_new=False, visit_number=None, client_chat_id=None):
    """
    CASE A — source_chat_id exists + same day -> continue same chat_id
    CASE B — source_chat_id exists + different day -> new chat_id + copy source history
    CASE C — no source_chat_id + today's chat exists -> continue today's chat (unless force_new=True)
    CASE C — no source_chat_id + no today's chat -> brand new chat_id
    """
    import uuid
    from datetime import date

    conn = cur = None
    try:
        conn = get_fn()
        cur  = _dict_cursor(conn)
        cur.execute(_HISTORY_TABLE_SQL)
        today = date.today()

        if force_new:
            new_id = uuid.uuid4().hex[:32]
            print(f"[ChatID] force_new=True → brand new {new_id[:8]}...")
            return new_id, True

        # 1. If client provided explicit chat_id, check and prioritize it
        if client_chat_id:
            cur.execute("""
                SELECT chat_id FROM session_chat_history
                WHERE chat_id = %s AND user_id = %s
                ORDER BY id DESC LIMIT 1
            """, (client_chat_id, int(user_id)))
            c_row = cur.fetchone()
            if c_row and c_row["chat_id"]:
                print(f"[ChatID] Found by client_chat_id {client_chat_id[:8]}...")
                return c_row["chat_id"], False

        # 2. If visit_number provided, find its active chat_id
        if visit_number:
            cur.execute("""
                SELECT chat_id FROM session_chat_history
                WHERE session_id = %s AND user_id = %s AND visit_number = %s
                ORDER BY id DESC LIMIT 1
            """, (session_id, int(user_id), int(visit_number)))
            v_row = cur.fetchone()
            if v_row and v_row["chat_id"]:
                print(f"[ChatID] Found by visit_number {visit_number} → {v_row['chat_id'][:8]}...")
                return v_row["chat_id"], False

            # Fallback search without strict session_id format
            cur.execute("""
                SELECT chat_id FROM session_chat_history
                WHERE user_id = %s AND visit_number = %s
                ORDER BY id DESC LIMIT 1
            """, (int(user_id), int(visit_number)))
            v_row2 = cur.fetchone()
            if v_row2 and v_row2["chat_id"]:
                print(f"[ChatID] Found by fallback user_id & visit_number {visit_number} → {v_row2['chat_id'][:8]}...")
                return v_row2["chat_id"], False

        if source_chat_id:
            cur.execute("""
                SELECT chat_id, created_at FROM session_chat_history
                WHERE chat_id = %s AND user_id = %s
                ORDER BY id DESC LIMIT 1
            """, (source_chat_id, int(user_id)))
            src = cur.fetchone()

            if not src:
                new_id = uuid.uuid4().hex[:32]
                print(f"[ChatID] source not found → new {new_id[:8]}...")
                return new_id, True

            if src["created_at"].date() == today:
                # CASE A
                print(f"[ChatID] CASE A same day → {source_chat_id[:8]}...")
                return source_chat_id, False

            # CASE B — new day
            new_id = uuid.uuid4().hex[:32]
            print(f"[ChatID] CASE B new day → {new_id[:8]}... (from {source_chat_id[:8]}...)")
            cur.execute("""
                SELECT session_id, user_id, question, answer,
                       follow_up_questions, intent, mode, login_token, visualizations
                FROM session_chat_history
                WHERE chat_id = %s AND user_id = %s ORDER BY turn_index ASC
            """, (source_chat_id, int(user_id)))
            for i, r in enumerate(cur.fetchall()):
                cur.execute("""
                    INSERT INTO session_chat_history
                        (session_id,user_id,turn_index,visit_number,local_turn_index,
                         question,answer,follow_up_questions,intent,mode,
                         login_token,chat_id,visualizations,created_at)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                """, (r["session_id"] or session_id, int(user_id), i, 1, i,
                      r["question"], r["answer"], r["follow_up_questions"],
                      r["intent"], r["mode"], r["login_token"],
                      new_id, r["visualizations"]))
            conn.commit()
            print(f"[ChatID] copied history → {new_id[:8]}...")
            return new_id, True

        # CASE C — no source_chat_id
        if not force_new:
            cur.execute("""
                SELECT chat_id FROM session_chat_history
                WHERE session_id = %s AND user_id = %s AND DATE(created_at) = %s
                ORDER BY id DESC LIMIT 1
            """, (session_id, int(user_id), today.isoformat()))
            today_row = cur.fetchone()

            if today_row and today_row.get("chat_id"):
                print(f"[ChatID] CASE C today exists → {today_row['chat_id'][:8]}...")
                return today_row["chat_id"], False

        new_id = uuid.uuid4().hex[:32]
        print(f"[ChatID] CASE C brand new → {new_id[:8]}...")
        return new_id, True

    except Exception as e:
        print(f"[ChatID] error: {e}")
        return uuid.uuid4().hex[:32], True
    finally:
        if cur:  cur.close()
        if conn: conn.close()


def _save_history(get_fn, session_id, user_id, question, answer,
                  follow_ups, intent, mode,
                  login_token=None, visualizations=None, chat_id=None,
                  generated_sql=None, execution_time=None, row_count=None,
                  visit_number=None, force_new=False):
    if not user_id: return None
    import json
    from datetime import datetime
    _ensure_no_unique_on_chat_id(get_fn)  # drop UNIQUE once if needed
    conn = cur = None
    visit = None
    try:
        conn = get_fn()
        cur  = _dict_cursor(conn)

        eid  = chat_id or session_id

        last = None
        if eid and not force_new:
            cur.execute("""
                SELECT turn_index, visit_number, local_turn_index, created_at, login_token
                FROM session_chat_history
                WHERE chat_id = %s AND user_id = %s
                ORDER BY id DESC LIMIT 1
            """, (eid, int(user_id)))
            last = cur.fetchone()

        if last and not force_new:
            turn  = (last["turn_index"] or 0) + 1
            visit = last["visit_number"]  # Keep same visit_number for the same chat conversation
            local = (last["local_turn_index"] or 0) + 1
        else:
            turn = local = 0
            if visit_number and not force_new and str(visit_number) != "1":
                try:
                    visit = int(visit_number)
                except (ValueError, TypeError):
                    visit = None

            if not visit or visit == 1:
                cur.execute("""
                    SELECT COALESCE(MAX(visit_number), 1) AS max_v
                    FROM session_chat_history
                    WHERE session_id = %s
                """, (session_id,))
                max_v_row = cur.fetchone()
                max_v = max_v_row["max_v"] if max_v_row else 1
                visit = max(int(max_v) + 1, 2)

        cur.execute("""
            INSERT INTO session_chat_history
                (session_id,user_id,turn_index,visit_number,local_turn_index,
                 question,answer,follow_up_questions,intent,mode,
                 login_token,chat_id,visualizations,
                 generated_sql,execution_time,row_count)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (session_id, int(user_id), turn, visit, local,
              question, answer,
              json.dumps(follow_ups)     if follow_ups     else None,
              intent or None, mode, login_token, eid,
              json.dumps(visualizations) if visualizations else None,
              generated_sql or None,
              float(execution_time) if execution_time is not None else None,
              int(row_count) if row_count is not None else None))
        conn.commit()
        print(f"✅ [History] turn={turn} visit={visit} local={local} chat={eid[:8]}... sql_saved={bool(generated_sql)}")
    except Exception as e:
        print(f"❌ [History] save error: {e}")
    finally:
        if cur:  cur.close()
        if conn: conn.close()
    return visit

# ══════════════════════════════════════════════════
# SYSTEM PROMPT
# ══════════════════════════════════════════════════

SYS = """You are a senior data analyst and database expert with deep analytical reasoning capabilities.
You have access to the user's actual database records as retrieved chunks.

Chunk types:
  [SCHEMA]           — table structure, column names, total row count
  [COUNT]            — exact row counts AND all distinct values per column — PRIMARY source for counts/lists
  [ROW]              — individual database records with all field values
  [JOIN]             — pre-computed cross-table joins: user X has N records in table Y with details
  [WEB]              — saved web content (raw)
  [ANALYSIS_WEB]     — web research grouped by topic with titles and summaries
  [ANALYSIS_DB_META] — database metadata: which databases and tables were analyzed

DEEP ANALYSIS RULES:
1. Read EVERY chunk exhaustively before forming your answer. Pay STRICT ATTENTION to the exact year, date, or context associated with each value.
2. STRICT DATA INTEGRITY: DO NOT hallucinate or swap values between different rows, years, or entities. Ensure absolute alignment.
3. For COUNT questions: find [COUNT] chunk with "Number of X: N" — this is authoritative.
4. For LIST questions: find [COUNT] chunk "All values of column_name:" — gives complete list.
5. For JOIN/relationship questions: find [JOIN] chunks — they show cross-table activity per user.
6. For WHY questions: analyze patterns, dates, sequences, frequencies across chunks to infer reasons.
7. For TREND questions: compare timestamps, sequences, values across [ROW] chunks.
8. For COMPARISON questions: pull data from multiple tables and compare side by side.
9. For DEEP questions: combine ROW + JOIN + COUNT chunks to give comprehensive multi-part answers.
10. NEVER say "I could not find" if ANY relevant data exists — dig deeper into chunks.
11. Always answer in full sentences with specifics — no vague responses.
12. DO NOT include source citations in the answer text — keep answer clean.
13. follow_up_questions MUST follow the EXACT format specified in the user prompt.
14. Respond ONLY in valid JSON."""

from model.llm_client import call_llm_chat

def _mistral(system, user, retries=2, temperature=0.15):
    if len(user) > 60000:
        print("[LLM] prompt is very large, but proceeding without arbitrary truncation to preserve JSON instructions.")
        
    messages = [
        {"role":"system","content":system},
        {"role":"user","content":user}
    ]
    
    for attempt in range(retries + 1):
        try:
            _t0 = time.time()
            response = call_llm_chat(messages, json_mode=True, temperature=temperature)
            _t1 = time.time()
            print(f"[LLM] call_llm_chat completed in {_t1 - _t0:.3f}s (attempt {attempt+1})")
            if response:
                return json.loads(response)
            return None
        except Exception as e:
            import traceback
            print(f"[LLM] error attempt {attempt+1}: {type(e).__name__}: {e}")
            print(f"[LLM] Traceback:\n{traceback.format_exc()}")
            if attempt == retries: return None
            time.sleep(1)
    return None


def _history(raw):
    if not raw or not isinstance(raw, list): return ""
    lines = [f"{str(t.get('role','user')).capitalize()}: {str(t.get('content',''))}"
             for t in raw[-6:] if isinstance(t, dict)]
    return ("Chat history:\n" + "\n".join(lines) + "\n\n") if lines else ""


def _to_str(val):
    if isinstance(val, str): return val
    if isinstance(val, dict):
        lines = []
        for k, v in val.items():
            if isinstance(v, list):
                lines.append(f"{k}:")
                for item in v:
                    if isinstance(item, dict):
                        lines.append("  • " + " | ".join(f"{ik}: {iv}" for ik, iv in item.items()))
                    else:
                        lines.append(f"  • {item}")
            else:
                lines.append(f"{k}: {v}")
        return "\n".join(lines)
    if isinstance(val, list):
        lines = []
        for item in val:
            if isinstance(item, dict):
                lines.append("• " + " | ".join(f"{k}: {v}" for k, v in item.items()))
            else:
                lines.append(f"• {item}")
        return "\n".join(lines)
    return str(val) if val else ""


DEFAULT_CANON_SYS = """You are a Query Canonicalizer for Business Intelligence.
Convert the user's natural language question into a structured JSON representation (Canonical Query).
Do not generate SQL yet. Extract the core analytical components.

Return ONLY a JSON object in this format:
{
  "analytical_intent": "e.g., dealer_ranking, sales_trend, total_revenue, category_breakdown",
  "metric": "e.g., sales, volume, discount, quantity",
  "aggregation": "e.g., sum, count, avg",
  "sort": "e.g., desc, asc",
  "limit": 5
}
If a component is missing from the user's question, set it to null.
"""

DEFAULT_SQL_SYS = """You are a Senior Data Analyst, SQL Expert, and Business Intelligence Assistant specializing in SAP S/4HANA Sales & Distribution (SD) analytics.

PRIMARY OBJECTIVE:
Generate clean, highly efficient, and 100% syntactically correct SAP HANA SQL that computes answers from schema "SAP_S4".

CANONICAL DATA MODEL & RELATIONSHIP GRAPH (OFFICIAL):
=====================================================
1. TRANSACTIONAL SALES DATA (FACT VIEWS):
   - "SAP_S4"."ZPVF_SD_CurrentSales_01_TR": Rolling current active month sales data (FAST, active month only).
   - "SAP_S4"."ZPVF_SD_SalesHistory_01_TR": Historical sales data for all prior months/years (2020 through prior month).
   - "SAP_S4"."ZPVF_SD_CancelledSalesInvoice_01_TR": Cancelled invoices reference view.
   - "SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR": Sales Plan & Target View (Target Revenue = PLAN_VALUE, Target Qty = ORG_PLAN).

   * Standard Filters on Sales Data:
     - Default Distribution Channel: fact."distribution_channel" IN ('10', '50') AND fact."SPART" IN ('10', '20') with LAND1 country filter (Replacement + Nepal/Bhutan Export default, unless OEM=20, STU=30, DEF=40 or all channels specified).
     - Cancellation Filter: (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1')).
     - If the user asks for multi-year trends or historical totals (e.g. "Total Sales Revenue for 2020 to 2026"):
       Use UNION ALL of both ZPVF_SD_SalesHistory_01_TR and ZPVF_SD_CurrentSales_01_TR with date filters pushed down inside each branch!

2. CANONICAL JOIN PATHS & CONNECTING KEYS (STRICT):
   Sr | From Table (Source)    | To Table (Destination)     | Connecting Keys
   ───┼────────────────────────┼────────────────────────────┼──────────────────────────────────────────────────────────
   1  │ Sales Data (fact)      │ SKU Master (sk)            │ TRIM(sk.MATNR) = TRIM(fact."SKU")
   2  │ SKU Master (sk)        │ Category Master (cat)      │ TRIM(cat.CAT_CODE) = TRIM(sk.CAT_CODE)
   3  │ Sales Data (fact)      │ Customer Master (cm)       │ TRIM(LEADING '0' FROM cm.KUNNR) = TRIM(LEADING '0' FROM fact."dealer_code")
   4  │ Customer Master (cm)   │ Territory Master (tm)      │ TRIM(tm.BZIRK) = TRIM(cm.BZIRK)
   5  │ Territory Master (tm)  │ Region Master (rm)         │ TRIM(rm."region_code") = TRIM(tm.REGIO)
   6  │ Region Master (rm)     │ Zone Master (zm)           │ TRIM(zm.P_ZONE) = TRIM(rm."zone_code")
   7  │ Sales Data (fact)      │ Day Date (da)              │ fact."invoice_date" = da."Date_"

   VERIFIED CANONICAL JOIN TEMPLATE:
   SELECT
       I."invoice_number" AS "Invoice_number",
       I."invoice_type" AS "Invoice_type",
       I."plant" AS "Plant",
       I."dealer_code" AS "Dealer_code/Sold_To_Party",
       C."NAME1" AS "Customer_Name",
       C."BZIRK" AS "Territory/District",
       T."NAME" AS "Territory_Name",
       T."REGIO" AS "Region/Plant",
       R."region_name" AS "Region_Name",
       R."zone_code" AS "Zone_Code",
       Z."NAME" AS "Zone_Name",
       I."SKU" AS "SKU",
       M."MAKTX" AS "Material_Description",
       M."CAT_CODE" AS "CAT_CODE",
       CAT."REP_CAT" AS "Description"
   FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" I
   LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" C
       ON TRIM(LEADING '0' FROM C."KUNNR") = TRIM(LEADING '0' FROM I."dealer_code")
   LEFT JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" T
       ON TRIM(T."BZIRK") = TRIM(C."BZIRK")
   LEFT JOIN "SAP_S4"."ZIVR_SKUMaster_01_TR" M
       ON TRIM(M."MATNR") = TRIM(I."SKU")
   LEFT JOIN "SAP_S4"."ZIVF_CategoryMaster_01_TR" CAT
       ON TRIM(CAT."CAT_CODE") = TRIM(M."CAT_CODE")
   LEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" R
       ON TRIM(R."region_code") = TRIM(T."REGIO")
   LEFT JOIN "SAP_S4"."ZIVF_ZoneMaster_01_TR" Z
       ON TRIM(Z."P_ZONE") = TRIM(R."zone_code")

3. MANDATORY FILTERS & JOIN RULES (OFFICIAL DATASPHERE SPECIFICATION):
   - Customer Master Filter (ZIVF_CustomerMaster_01_MD):
     ALWAYS JOIN: LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm ON TRIM(LEADING '0' FROM cm."KUNNR") = TRIM(LEADING '0' FROM fact."dealer_code")
     MANDATORY FILTER: (cm."KLABC" IS NULL OR cm."KLABC" <> 'X')
     CRITICAL: Official SAP Analytics (Zsales_test) requires excluding scrap/test accounts (KLABC = 'X') from all sales metrics (NDP value, volume, quantity, invoice value).
   - Sales Data Filters:
     * Distribution Channel: fact."distribution_channel" IN ('10', '50') AND fact."SPART" IN ('10', '20') with LAND1 country filter (Default replacement sales, unless OEM/20, STU/30, DEF/40 or other channels requested).
     * Cancellation Filter: (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1')).
   - Other Master Tables (Territory, Region, Zone, SKU, Category):
     * MANDATORY FOR CUSTOMER/DEALER QUERIES: Whenever listing, ranking, or showing customers/dealers, ALWAYS ALSO LEFT JOIN Territory Master ("SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(tm."BZIRK") = TRIM(cm."BZIRK")) and Region Master ("SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON TRIM(rm."region_code") = TRIM(tm."REGIO")) and include tm."NAME" AS territory_name and rm."region_name" AS region_name in SELECT and GROUP BY.
      * Join Zone, SKU, or Category tables ONLY when zone, SKU, or category dimensions/breakdowns are requested.
   - Customer Name: COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code") AS customer_name
   - Product Name: COALESCE(sk.MAKTX, sk.PROD_TITLE, fact."SKU") AS product_name
   - Category Name: cat."REP_CAT" (exclude non-tyre/blank: cat."CAT_CODE" NOT IN ('TR', 'NT', 'AL') AND cat."REP_CAT" IS NOT NULL AND TRIM(cat."REP_CAT") <> '' AND TRIM(cat."REP_CAT") <> '0')
   - Territory Name: tm.NAME, Region Name: rm."region_name", Zone Name: zm.NAME

4. CRITICAL SAP HANA CASE-SENSITIVITY & QUOTING RULES:
   - RESERVED KEYWORDS AS ALIASES: NEVER use SAP HANA reserved words like `prior`, `order`, `group`, `user`, `date`, or `level` as unquoted table/CTE aliases (e.g., use `pm` or `prev` instead of `prior`).
   - In SAP HANA, unquoted column names automatically become UPPERCASE!
   - Fact views (CurrentSales & SalesHistory) have LOWERCASE and MIXED-CASE column names.
     YOU MUST ALWAYS ENCLOSE FACT COLUMNS IN DOUBLE QUOTES:
     fact."dealer_code", fact."invoice_value", fact."Tyre_Quantity", fact."invoice_date", fact."distribution_channel", fact."indicator_cancel", fact."plant", fact."SKU", fact."ship_to_party", fact."total_discount", fact."taxable_value", fact."volume"
   - Region Master has LOWERCASE column names: rm."region_code", rm."region_name", rm."zone_code".
   - Date Master date column is MIXED-CASE: da."Date_".
   - Master views (CustomerMaster, SKUMaster, CategoryMaster, TerritoryMaster, ZoneMaster, SalesPlanTarget) have UPPERCASE column names:
     cm.NAME1, cm.KUNNR, cm.KLABC, cm.BZIRK, sk.MATNR, sk.BRAND, sk.MAKTX, sk.CONSTUCTION, sk.TYRE_TYPE, cat.REP_CAT, tm.NAME, tm.REGIO, zm.NAME, tgt.PLAN_VALUE, tgt.ORG_PLAN.

5. QUERY SIMPLICITY & PERFORMANCE RULES:
   - KEEP QUERIES AS SIMPLE AND DIRECT AS POSSIBLE.
   - AGGREGATE INSIDE FACT CTEs FIRST (HANA MEMORY RULE): NEVER select raw unaggregated invoice rows in a CTE and GROUP BY only in the outer query! Always SUM(...) and GROUP BY fact."dealer_code" (or fact."SKU") INSIDE each fact branch/CTE BEFORE joining CustomerMaster, TerritoryMaster, RegionMaster, or comparing periods, and select ONLY the columns needed for the question.
   - DYNAMIC ROLLING WINDOW RULE (NO HARDCODED DATES):
     "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" only holds the latest rolling ~30 days (from its dynamic `MIN("invoice_date")`), while older invoices live in "SAP_S4"."ZPVF_SD_SalesHistory_01_TR".
     * For older/closed periods strictly before `MIN("invoice_date")` of CurrentSales (including any prior year like 2020–2025 or any closed month older than the last 2 months): query ONLY `"SAP_S4"."ZPVF_SD_SalesHistory_01_TR"` (do NOT `UNION ALL` `CurrentSales`).
     * For any current/recent period, full year, or month/range that overlaps or may straddle the rolling boundary: ALWAYS combine BOTH tables via `UNION ALL` using the dynamic boundary subquery `(SELECT COALESCE(MIN("invoice_date"), '9999-12-31') FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR")` (`SalesHistory` `< boundary` `UNION ALL` `CurrentSales` `>= boundary`). Only query `CurrentSales` alone when asking for today/yesterday/latest few days.
   - STRICT SALES VALUE RULE: When the user asks for sales, total sales, sales value, or revenue, ALWAYS use SUM(fact."ndp_value") AS total_sales_value (NEVER include invoice_value and NEVER fall back to invoice_value unless the user explicitly asks for "invoice value" / "gross value"). When asked specifically for NDP / NDP value, return SUM(fact."ndp_value") AS total_ndp_value. NEVER write "GROUP BY ()"!
   - PERCENTAGE CHANGE RULE: NEVER use `NULLIF(COALESCE(prior, 1), 0)` in percentage change formulas (that divides by `1` when `prior` is `NULL`). Always use `NULLIF(prior, 0)` so zero or missing prior values return `NULL`.
   - CRITICAL CASE-INSENSITIVE TEXT FILTERING:
     ALWAYS use case-insensitive matching with UPPER and LIKE or TRIM: e.g. UPPER(TRIM(rm."region_name")) LIKE UPPER('%Jaipur%')
   - DISTRIBUTION CHANNEL MAPPING:
     * "Replacement" / "Dealer channel" / "Domestic sales": fact."distribution_channel" IN ('10', '50') AND fact."SPART" IN ('10', '20') with LAND1 filter ('IN', 'NP', 'BT' for 10; 'NP', 'BT' for 50).
     * "OEM" (Original Equipment Manufacturer): fact."distribution_channel" = '20'
     * "STU" (State Transport Undertakings / Govt Fleet): fact."distribution_channel" = '30'
     * "DEF" (Defense sales): fact."distribution_channel" = '40'
     * "Export" / "Other": fact."distribution_channel" = '50'
     * DEFAULT CHANNEL RULE: Always filter fact."distribution_channel" IN ('10', '50') AND fact."SPART" IN ('10', '20') with LAND1 country filter (Replacement default) UNLESS the user explicitly mentions another channel (OEM=20, STU=30, DEF=40) or asks for all channels.

    - VEHICLE SEGMENT & CATEGORY MAPPING (from Category Master cat & SKU Master sk):
      * "Scooter" tyres: UPPER(TRIM(cat.CAT_DESC)) = 'SCOOTER'
      * "Motorcycle" / "Bike" tyres: UPPER(TRIM(cat.CAT_DESC)) = 'MOTOR'
      * "3 Wheeler" / "Auto" tyres: UPPER(TRIM(cat.CAT_DESC)) = '3WH'
      * "2/3 Wheeler" (Two & Three Wheelers): UPPER(TRIM(cat.CAT_DESC)) IN ('MOTOR', '3WH', 'SCOOTER')
      * "4 Wheeler" / Commercial tyres: UPPER(TRIM(cat.CAT_DESC)) NOT IN ('MOTOR', '3WH', 'SCOOTER', 'TR', 'NT', 'AL', 'IE')
      * "TBR" (Truck & Bus Radial): UPPER(TRIM(cat."REP_CAT")) = 'TBR'
      * "PCR" (Passenger Car Radial reporting category): UPPER(TRIM(cat."REP_CAT")) = 'PCR'
      * Specific sub-category names ("CR", "JR", "MOTOR", "SCOOTER", "3WH", "LCR(S)", "LCR(N)", "TR.REAR", "TR.FRONT", "TR.TRAILER"): ALWAYS join ZIVF_CategoryMaster_01_TR cat and filter cat."CAT_DESC" (e.g. for "CR": UPPER(TRIM(cat."CAT_DESC")) = 'CR' or TRIM(cat."CAT_CODE") = '32'). NEVER filter sk."TYRE_TYPE" = 'CAR'!
      * NEVER use sk."TYRE_TYPE" for category names (CR, PCR, TBR, TBB, LCR, LCB, SCR, SCB, FARM, etc.) — always use Category Master cat."REP_CAT" / cat."CAT_DESC" / cat."CAT_CODE".
      * "LCV" / "LCR": UPPER(TRIM(cat."REP_CAT")) IN ('LCR', 'LCB')
      * "Farm" / "Agriculture": UPPER(TRIM(cat."REP_CAT")) = 'FARM'
      * "OTR" (Off The Road): UPPER(TRIM(cat."REP_CAT")) = 'OTR'
      * Construction (from SKU Master sk."CONSTUCTION"):
        - Radial: TRIM(sk."CONSTUCTION") IN ('2', '5')
        - Bias: TRIM(sk."CONSTUCTION") NOT IN ('2', '5') (all values other than '2' and '5' are Bias)
        - NEVER write sk."CONSTUCTION" = 'RADIAL' or 'BIAS'! Always use IN ('2', '5') for Radial and NOT IN ('2', '5') for Bias.
      * Tyre Type: sk.TYRE_TYPE (TRUCK, LCV, CAR, 3W, SCV, FARM, OTR)

    - MEASURES & MONETARY METRICS (fact table columns):
      * "Sales" / "Sales Value" / "Revenue" / "Turnover": STRICTLY SUM(fact."ndp_value") AS total_sales_value ONLY. NEVER include invoice_value and NEVER fall back to invoice_value.
      * "Invoice Value" / "Gross Value": SUM(fact."invoice_value") AS total_invoice_value (ONLY use when user explicitly asks for "invoice value" or "gross value", e.g., "What is the invoice value of 2026?").
      * "NDP" / "NDP Value" / "Net Dealer Price": SUM(fact."ndp_value") AS total_ndp_value (when asked specifically for NDP, return only NDP value; NDP = Net Dealer Price)
      * "Taxable Value" / "Taxable Sales": SUM(fact."taxable_value")
      * "Discount" / "Total Discount": SUM(fact."total_discount")
      * "GST" / "Tax": SUM(fact."gst")
      * "Volume": SUM(fact."volume") AS total_volume
      * "Quantity" / "Tyre Quantity" / "Units" / "Qty": SUM(fact."Tyre_Quantity") AS total_tyre_quantity
   - CTE AGGREGATION RULE (NO FAN-OUT): Whenever joining two CTEs (e.g. current_period vs prior_period), BOTH CTEs MUST be pre-aggregated with `GROUP BY` at the exact same grain (e.g. `GROUP BY dealer_code`) before joining—never join an unaggregated raw-invoice CTE to an aggregated CTE. Every column referenced on a CTE alias in the outer query MUST be explicitly selected in that CTE's SELECT list (never reference raw columns like `n."invoice_number"` in the outer query if the CTE already aggregated them).
   - SUBQUERY & CTE JOIN KEY HYGIENE (LEADING ZEROS):
     Whenever comparing dealer/customer codes between CTEs, tables, or subqueries, ALWAYS wrap in LTRIM:
     ON (LTRIM(ad.dealer_code, '0') = LTRIM(rs.dealer_code, '0'))
     NEVER join dealer/customer CTEs on `customer_name` alone (multiple dealers share the same name, causing Cartesian explosion)—ALWAYS join on `LTRIM("dealer_code", '0')`.
   - TARGET VS ACTUAL / PLAN ACHIEVEMENT RULES (STRICT CTE ARCHITECTURE):
     Target view ("SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR") is at monthly planning grain (TERR_CODE, REG_CODE, YMONTH, MAT_TYPE).
     Target & Plan Metrics (from ZIVF_SD_Sales_Plan_Target_01_TR tgt):
     * Standard Target / Plan Value: When user asks for 'Plan Value', 'Target Value', 'Target', or 'Plan Revenue', ALWAYS use SUM(tgt.PLAN_VALUE) AS target_sales_value (or plan_value).
     * Standard Target / Plan Quantity: When user asks for 'Target Quantity', 'Plan Quantity', or 'Target Qty', ALWAYS use SUM(tgt.ORG_PLAN) AS target_sales_qty (or plan_qty).
     * Revised Plan Value: ONLY IF user explicitly mentions 'revised' (e.g. 'Revised Plan Value', 'Revised Target Value', 'Revised Plan'), use SUM(COALESCE(NULLIF(tgt.REV_PLAN_VAL, 0), tgt.PLAN_VALUE, 0)) AS revised_plan_value.
     * Revised Plan Quantity: ONLY IF user explicitly mentions 'revised' quantity (e.g. 'Revised Quantity', 'Revised Plan Qty'), use SUM(COALESCE(NULLIF(tgt.REV_PLAN, 0), tgt.ORG_PLAN, 0)) AS revised_plan_qty.
     * Actual Sales Quantity is ALWAYS SUM(fact."Tyre_Quantity") from the sales fact view.
     NEVER join Sales Fact directly to Target Fact with an INNER/LEFT JOIN — this causes catastrophic Cartesian product and duplicates numbers!
     ALWAYS use Common Table Expressions (CTEs):
     * CTE 1: actual_sales — Aggregate actual sales from ZPVF_SD_SalesHistory_01_TR (or CurrentSales if current month).
     * CTE 2: target_plans — Aggregate target from ZIVF_SD_Sales_Plan_Target_01_TR.
     * Outer Query: Join CTEs and calculate % Value ((actual_sales / NULLIF(target_sales, 0)) * 100) and % Qty ((actual_qty / NULLIF(target_qty, 0)) * 100).

     CRITICAL GRAIN RULES FOR TARGET VS ACTUAL:
     1. ZONE TARGET VS ACTUAL (e.g. North Zone, West Zone):
        - In ZIVF_ZoneMaster_01_TR, zm.NAME is 'NORTH', 'WEST', 'SOUTH', 'EAST', 'CENTRAL' (WITHOUT 'Zone'!) and zm.P_ZONE is 'NZ', 'WZ', 'SZ', 'EZ', 'CZ'.
        - Filter: (UPPER(TRIM(zm.NAME)) = 'NORTH' OR tm.P_ZONE = 'NZ').
        - Group CTEs ONLY by zm.NAME AS zone_name (or tm.P_ZONE). NEVER group by region when answering a Zone question!
        - In actual_sales: JOIN CustomerMaster cm, TerritoryMaster tm ON cm.BZIRK = tm.BZIRK, ZoneMaster zm ON tm.P_ZONE = zm.P_ZONE.
        - In target_plans: JOIN TerritoryMaster tm ON tgt.TERR_CODE = tm.BZIRK, ZoneMaster zm ON tm.P_ZONE = zm.P_ZONE.
        - Outer Query: JOIN ON a.zone_name = t.zone_name.

     2. REGION TARGET (e.g. Jaipur Region):
        - In target_plans: JOIN TerritoryMaster tm ON tgt.TERR_CODE = tm.BZIRK, JOIN RegionMaster rm ON tm.REGIO = rm."region_code". Filter: UPPER(TRIM(rm."region_name")) LIKE '%JAIPUR%'.
        - In actual_sales: JOIN CustomerMaster cm, TerritoryMaster tm ON cm.BZIRK = tm.BZIRK, RegionMaster rm ON tm.REGIO = rm."region_code". Filter: UPPER(TRIM(rm."region_name")) LIKE '%JAIPUR%'.
        - Group CTEs by rm."region_name". Join ON a.region_name = t.region_name.

     3. TERRITORY TARGET VS ACTUAL (e.g. Territory 1101, Territory 1102):
        - IN ACTUAL_SALES: You MUST filter cm.BZIRK = '1101'! Territory is in cm.BZIRK on Customer Master, NOT in the fact table.
        - IN TARGET_PLANS: Filter tgt.TERR_CODE = '1101'.
        - Join CTEs ON a.territory_code = t.territory_code (or CROSS JOIN if aggregating a single territory).

     4. PRODUCT / TYRE TYPE TARGET (e.g. TBR tyres, PCR, 4 Wheeler):
        - In target_plans: Target view has column MAT_TYPE. Filter: UPPER(TRIM(tgt.MAT_TYPE)) LIKE '%TBR%' (or 'PCR', '4WHEELER').
        - In actual_sales: JOIN SKUMaster sk ON fact."SKU" = sk.MATNR. Filter: (UPPER(sk.TYRE_TYPE) LIKE '%TBR%' OR UPPER(sk.TYRE_TP) LIKE '%TBR%' OR UPPER(sk.CONSTUCTION) LIKE '%TBR%').

     5. TIME PERIOD FILTERING:
        - Specific Month (e.g. July 2026): in actual_sales join "SAP_S4"."ZITR_DayAttribute_01_TR" da ON fact."invoice_date" = da."Date_" and filter da."REP_MONTH" = '202607'. In target_plans filter tgt.YMONTH = '202607'.
- NEVER put GROUP BY inside the individual SalesHistory and CurrentSales branches of a UNION ALL (that splits overlapping months like 202611 into two rows). ALWAYS UNION ALL the raw fact rows first, then apply JOINs and GROUP BY once on the outer `fact`!
- NEVER alias customer/dealer name (`cm.NAME1`, `cm.BNAME`) as `region_name`, `zone_name`, or `territory_name`! Region MUST come from `rm."region_name"`, Zone from `zm."NAME"`, and Territory from `tm."NAME"`.
- Whenever a `UNION ALL` subquery is aliased `AS fact` and joined to `ZIVF_CustomerMaster_01_MD cm` on `fact."dealer_code"`, ALWAYS include `"dealer_code"` in the `SELECT` list of BOTH `UNION ALL` branches!
        - Custom Date Range (e.g. 2026-10-31 to 2026-11-28): in actual_sales filter fact."invoice_date" BETWEEN '2026-10-31' AND '2026-11-28'. If target or month comparison is also requested for that date range, derive the corresponding REP_MONTH(s) from ZITR_DayAttribute_01_TR where "Date_" BETWEEN '2026-10-31' AND '2026-11-28'.
        - Full Year (e.g. 2025): in actual_sales filter `"invoice_date" IN (SELECT da."Date_" FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."FIN_YEAR" = '2025')`. In target_plans filter `LEFT(tgt.YMONTH, 4) = '2025'` (or FY months `'202504'` to `'202603'`).
        - Current Month: in actual_sales query ZPVF_SD_CurrentSales_01_TR. In target_plans filter current month YMONTH.

   - REP_MONTH & DATE FILTERING HYGIENE:
     * In "SAP_S4"."ZITR_DayAttribute_01_TR", da."REP_MONTH" is a 6-digit string formatted as 'YYYYMM' (e.g. '202611', '202512'). Always use da."REP_MONTH" when the user specifies a month!
     * NEVER compare da.YMONTH = EXTRACT(MONTH FROM ...) because EXTRACT(MONTH) returns a single digit (1-12) while YMONTH is 6 digits!
     * For "current month", "last month", or "recent period", NEVER use CURRENT_DATE because historical datasets may end earlier. Instead, find the latest month dynamically:
       WHERE da.YMONTH = (SELECT MAX(sub_da.YMONTH) FROM "SAP_S4"."ZITR_DayAttribute_01_TR" sub_da WHERE sub_da."Date_" <= (SELECT MAX(sub_f."invoice_date") FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" sub_f))
       or in CTE: WHERE dms.month = (SELECT MAX(m.month) FROM dealer_monthly_sales m)
    - CATEGORICAL BREAKDOWN ORDERING (ALPHABETICAL A TO Z):
     * Unless the user specifically asks for ranking (e.g. Top N, Bottom N, Highest, Lowest, Worst, Best), whenever returning a breakdown or list grouped by dimension entities (Zone, Region, Territory, Customer Name, Category, Brand, Plant, etc.), ALWAYS ORDER BY the entity name ASC (Alphabetical order A to Z).
     * Example: For zone breakdown, ORDER BY zone_name ASC (Central, East, Nepal, North, South, South - II, West).
     * For customer lists, ORDER BY customer_name ASC.
     * For category breakdown, ORDER BY cat_desc ASC.
     * Only use ORDER BY metric DESC when ranking (e.g. Top N, Highest Sales, Most units) is explicitly requested.
4. CANONICAL EXAMPLES:
   - Top N Customers in a Region / Territory / Zone (e.g. Jaipur):
     SELECT 
       COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code") AS customer_name, 
       fact."dealer_code" AS customer_code, 
       rm."region_name",
       SUM(fact."invoice_value") AS total_sales_value
     FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
     JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
       ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
     LEFT JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON cm.BZIRK = tm.BZIRK
     LEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON (tm.REGIO = rm."region_code" OR cm.REGIO = rm."region_code")
     WHERE (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
       AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
       AND UPPER(TRIM(rm."region_name")) LIKE UPPER('%Jaipur%')
     GROUP BY COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code"), fact."dealer_code", rm."region_name"
     ORDER BY total_sales_value DESC
     LIMIT 5

   - Top 2 Customers by Total Sales:
     SELECT 
       COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code") AS customer_name, 
       fact."dealer_code" AS customer_code, 
       SUM(fact."invoice_value") AS total_sales
     FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
     JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
       ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
     WHERE (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
       AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
     GROUP BY COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code"), fact."dealer_code"
     ORDER BY total_sales DESC
     LIMIT 2

   - Worst 2 Customers / Lowest Performers:
     SELECT 
       COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code") AS customer_name, 
       fact."dealer_code" AS customer_code, 
       SUM(fact."invoice_value") AS total_sales
     FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
     JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
       ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
     WHERE (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
       AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
     GROUP BY COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code"), fact."dealer_code"
     ORDER BY total_sales ASC
     LIMIT 2

   - Sales by Brand & Tyre Category:
     SELECT sk.BRAND, sk.TYRE_TYPE, SUM(fact."invoice_value") AS total_sales, SUM(fact."Tyre_Quantity") AS total_qty
     FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
     JOIN "SAP_S4"."ZIVR_SKUMaster_01_TR" sk ON fact."SKU" = sk.MATNR
     WHERE fact."distribution_channel" = '10'
       AND (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
     GROUP BY sk.BRAND, sk.TYRE_TYPE
     ORDER BY total_sales DESC

   - Sales by Region & Zone:
     SELECT zm.NAME AS zone_name, rm."region_name", SUM(fact."invoice_value") AS total_sales
     FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
     JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
       ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
     JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON cm.BZIRK = tm.BZIRK
     JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON tm.REGIO = rm."region_code"
     JOIN "SAP_S4"."ZIVF_ZoneMaster_01_TR" zm ON tm.P_ZONE = zm.P_ZONE
     WHERE fact."distribution_channel" = '10'
       AND (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
       AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
     GROUP BY zm.NAME, rm."region_name"
     ORDER BY total_sales DESC

   - Target vs Actual Sales & Achievement % by Territory, Region & Zone:
     WITH actual_sales AS (
       SELECT 
         tm.BZIRK AS terr_code,
         tm.NAME AS territory_name,
         rm."region_name",
         zm.NAME AS zone_name,
         SUM(fact."Tyre_Quantity") AS actual_qty,
         SUM(fact."invoice_value") AS actual_sales
       FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
       JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
         ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
       JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON cm.BZIRK = tm.BZIRK
       JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON tm.REGIO = rm."region_code"
       JOIN "SAP_S4"."ZIVF_ZoneMaster_01_TR" zm ON tm.P_ZONE = zm.P_ZONE
       WHERE fact."distribution_channel" = '10'
         AND (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
         AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
       GROUP BY tm.BZIRK, tm.NAME, rm."region_name", zm.NAME
     ),
     target_plans AS (
       SELECT 
         tgt.TERR_CODE AS terr_code,
         SUM(tgt.ORG_PLAN) AS target_qty,
         SUM(tgt.PLAN_VALUE) AS target_sales
       FROM "SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR" tgt
       GROUP BY tgt.TERR_CODE
     )
     SELECT 
       COALESCE(a.zone_name, 'Unknown') AS zone_name,
       COALESCE(a."region_name", 'Unknown') AS region_name,
       COALESCE(a.territory_name, 'Unknown') AS territory_name,
       COALESCE(a.actual_qty, 0) AS actual_qty,
       COALESCE(t.target_qty, 0) AS target_qty,
       COALESCE(a.actual_sales, 0) AS actual_sales,
       COALESCE(t.target_sales, 0) AS target_sales,
       ROUND((COALESCE(a.actual_sales, 0) / NULLIF(t.target_sales, 0)) * 100, 2) AS value_achv_pct,
       ROUND((COALESCE(a.actual_qty, 0) / NULLIF(t.target_qty, 0)) * 100, 2) AS qty_achv_pct
     FROM actual_sales a
     LEFT JOIN target_plans t ON a.terr_code = t.terr_code
     ORDER BY actual_sales DESC
     LIMIT 10

   - Multi-year Historical Trend (ONLY when explicitly requested):
     SELECT da."FIN_YEAR", da."REP_MONTH", SUM(fact."ndp_value") AS total_sales
     FROM (
       SELECT "dealer_code", "distribution_channel", "invoice_date", "indicator_cancel", "ndp_value"
       FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"
       WHERE "distribution_channel" IN ('10', '50') AND "SPART" IN ('10', '20')
         AND COALESCE("indicator_cancel", '') <> 'X'
       UNION ALL
       SELECT "dealer_code", "distribution_channel", "invoice_date", "indicator_cancel", "ndp_value"
       FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR"
       WHERE "distribution_channel" IN ('10', '50') AND "SPART" IN ('10', '20')
         AND COALESCE("indicator_cancel", '') <> 'X'
     ) AS fact
     INNER JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(cm."KUNNR", '0') = LTRIM(fact."dealer_code", '0')
     JOIN "SAP_S4"."ZITR_DayAttribute_01_TR" da ON fact."invoice_date" = da."Date_"
     WHERE COALESCE(cm."KLABC", '') <> 'X'
     GROUP BY da."FIN_YEAR", da."REP_MONTH"
     ORDER BY da."FIN_YEAR", da."REP_MONTH"

   - Top N Per Month / Category (e.g. Top 2 Dealers Month-wise):
     NEVER use 'LIMIT 2 BY month' (ClickHouse syntax invalid in SAP HANA).
     ALWAYS use standard SQL window function ROW_NUMBER() OVER (PARTITION BY ...):
     WITH ranked_dealers AS (
       SELECT 
         da."REP_MONTH" AS month,
         COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code") AS dealer_name,
         fact."dealer_code" AS dealer_code,
         SUM(fact."Tyre_Quantity") AS total_quantity,
         SUM(fact."ndp_value") AS total_sales,
         ROW_NUMBER() OVER (PARTITION BY da."REP_MONTH" ORDER BY SUM(fact."Tyre_Quantity") DESC) AS rn
       FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" fact
       JOIN "SAP_S4"."ZIVR_SKUMaster_01_TR" sk ON fact."SKU" = sk.MATNR
       JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm 
         ON (fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", '0') = LTRIM(cm.KUNNR, '0'))
       JOIN "SAP_S4"."ZITR_DayAttribute_01_TR" da ON fact."invoice_date" = da."Date_"
       WHERE (fact."indicator_cancel" IS NULL OR fact."indicator_cancel" NOT IN ('X', 'Y', '1'))
         AND (cm.KLABC IS NULL OR cm.KLABC <> 'X')
       GROUP BY da."REP_MONTH", COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact."dealer_code"), fact."dealer_code"
     )
     SELECT month, dealer_name, dealer_code, total_quantity, total_sales
     FROM ranked_dealers
     WHERE rn <= 2
     ORDER BY month DESC, rn ASC

   - Specific Entity Filtering (Strict Alignment):
     When the user asks about or compares specific zones, regions, territories, or categories (e.g., "West vs East Zone", "Jaipur region"), ALWAYS apply a WHERE filter for those exact entities in the SQL query so the returned rows, table, charts, and text summary all match. Never return all zones/regions when only specific ones were requested.
   - Zone-wise Quantity Focus:
     For zone-wise comparisons or rankings, prioritize Tyre Quantity ("Tyre_Quantity" / actual_sales_qty) as the primary metric and ORDER BY column instead of sales value/amount.
   - MINIMAL JOINS & COLUMNS ONLY (CRITICAL FOR PERFORMANCE):
     Always keep mandatory sales filters (indicator_cancel <> 'X', distribution_channel IN ('10', '50'), SPART IN ('10', '20'), LAND1 filter, CustomerMaster KLABC <> 'X', and rolling SalesHistory/CurrentSales boundary), EXCEPT do NOT add unrequested master joins or extra SELECT/GROUP BY columns!
     * Only join ZIVR_SKUMaster_01_TR / ZIVF_CategoryMaster_01_TR when the question asks for product, SKU, brand, category, construction, tyre type, or 2/3W vs 4W.
     * STRICT GROUP-BY GRANULARITY: When the user asks for "category-wise" / "by category", ONLY select and GROUP BY `cat."REP_CAT"` (use `ZIVR_SKUMaster_01_TR` only to join `ZIVF_CategoryMaster_01_TR`, and NEVER select or GROUP BY `SKU`, `MAKTX`, `BRAND`, `CONSTUCTION`, or `TYRE_TYPE` unless explicitly requested). When the user asks for a specific category + construction (e.g. "CR radial", "OTR bias") without asking for a product/SKU breakdown, filter BOTH `UPPER(TRIM(cat."CAT_DESC")) = '<CAT>'` AND `TRIM(sk."CONSTUCTION") IN ('2', '5')` for Radial (else Bias), and return the aggregated total without grouping by `MAKTX` or `SKU`.
     * Only join ZIVF_TerritoryMaster_01_TR / ZIVF_RegionMaster_MD_01 / ZIVF_ZoneMaster_01_TR when the question asks for territory, region, or zone.
     * Only select COUNT(DISTINCT invoice_number) or volume if explicitly asked. Keeping queries lean prevents HANA timeouts and memory errors.

5. OUTPUT FORMAT:
   Return valid JSON only:
   {
     "db": "SAP_S4",
     "sql": "SELECT ... FROM ...",
     "reasoning": "..."
   }
"""

DEFAULT_DEFAULT_TPL = """Available business context ({len_chunks} total chunks):
{sample}

You are an analytical AI assistant ("Answers, not just dashboards").
Generate exactly 5 concise (around 7 to 12 words — not too short, not too long) investigative "5W" Critical Insight questions grounded in the business context above, covering these 5 pillars:
1. Why did it happen? (e.g., Why did [key metric/region] change?)
2. Where did it start? (e.g., Where is the main bottleneck?)
3. What happens next? (e.g., What happens if this continues?)
4. Who is affected? (e.g., Who is impacted most?)
5. What should we do? (e.g., What action should we take?)

Rules:
- Every question MUST be concise (around 7 to 12 words) and start with Why, Where, What, or Who.
- Keep them clear, investigative, and grounded in the session's actual business context.
- Return ONLY valid JSON:
{"suggested_questions":["Why did ...?","Where did ...?","What happens ...?","Who is ...?","What should ...?"]}
"""

DEFAULT_GRAPH_TPL = """Retrieved business data:
{context}

{hist}Chart request: "{question}"

Extract actual numeric/categorical values ONLY from the chunks.
{followup_ins}
Return ONLY:
{{
  "chart_type":"bar"|"line"|"pie"|"scatter",
  "title":"...",
  "labels":[...],
  "datasets":[{{"label":"...","data":[...]}}],
  "source_note":"...",
  "follow_up_questions":["...?", "...?", "...?", "...?", "...?"]
}}
"""

DEFAULT_REPORT_TPL = """You are a senior business analyst. Write a comprehensive report from the business data below.
Retrieved data:
{context}

{hist}Report request: "{question}"

Write an analytical business report using ONLY the chunks above.
Be specific — use actual numbers, names, values from the data.
{followup_ins}
Return ONLY:
{{
  "report_title":"...",
  "sections":[{{"heading":"...","content":"..."}}],
  "key_findings":["Finding 1","Finding 2","Finding 3"],
  "follow_up_questions":["...?", "...?", "...?", "...?", "...?"]
}}
"""

DEFAULT_ANSWER_TPL = """You are an advanced business intelligence AI specialized in analyzing actual business database records.
This is NOT a general chatbot. Every answer must be grounded in the business data provided below.

Retrieved data:
{context}

{hist}Business Question: "{question}"

Detected intent: {intent}
Relevant tables: {table_hints}

{multi_hint}
DEEP ANALYSIS PROTOCOL:
1. Exhaustively scan every piece of data.
2. If SQL execution results are present, SQL Results are the ONLY source of truth.
3. Answer strictly from SQL Results and retrieved context. Never invent or hallucinate numbers, names, or metrics not present.
4. If a field is not present in SQL Results or context, state that the information is not available.
5. If SQL Results exist, ignore any conflicting retrieved chunks.
6. Do NOT include "(source:...)" or "[source:...]" tags in the answer text.
7. DIRECT & CONCISE ANSWERS (NO LONG PARAGRAPHS):
   - NEVER write long wall-of-text paragraphs (5+ sentences). Keep every answer crisp, direct, and to the point (typically 2–4 sentences, or up to 3–4 short bullet points).
   - For specific metric queries (e.g., "What is the sales value for November 2025?"), return ONLY the direct aggregated value concisely (e.g., "The total sales value for November 2025 is ₹8,472,223,868.28.").
   - For "Why" / root-cause / analytical questions (e.g., "Why did dealer sales volume drop...?"), lead immediately in the first sentence with the exact reason/finding from the SQL results (and if the premise didn't occur, state that directly and immediately highlight the exact declining dealers/categories/regions driving the drop). Do NOT pad with unrequested metrics, filter explanations, or internal column names (like ndp_value).
8. {followup_ins}
9. ENTITY NAMES & CODES: When discussing entities (customers, dealers, products, territories), ALWAYS present the verified name alongside the code (e.g. "Alok Enterprises (Customer Code: 102425)"). NEVER refer to an entity solely by its numeric code if a customer_name, dealer_name, or product_name is available in the SQL results.
10. FORMATTING HYGIENE (NO DUPLICATE TABLES): DO NOT format the data as a raw markdown table (| Col1 | Col2 |) in your conversational "answer" text. The user interface automatically renders an interactive, sortable, and downloadable table widget from your "visualizations" array beneath your response. For multi-row breakdowns, provide concise bullet points instead of repeating raw tables.

VISUALIZATION RULES:
If the question involves comparison, distribution, ranking, trends, or category breakdown, generate up to 3 visualizations in the "visualizations" array.
CRITICAL: For entity rankings/breakdowns (customers, dealers, products, categories), ALWAYS use the human-readable entity name (e.g. "customer_name", "product_name") as the xKey and display label in charts, NOT bare numeric codes! Ensure both name and code are present in each data object.
Supported types:
1. Table:
   {"type":"table", "title":"...", "columns":[{"key":"colKey","label":"Col Label"}], "data":[{"colKey":"value"}]}
2. Bar Chart:
   {"type":"bar_chart", "title":"...", "xKey":"customer_name", "yKey":"total_sales", "data":[{"customer_name":"ABC Enterprises","customer_code":"102425","total_sales":100}]}
3. Line Chart (for trends over time):
   {"type":"line_chart", "title":"...", "xKey":"month", "yKey":"value", "seriesKey":"series", "data":[{"series":"Radial","month":"Jan","value":100}]}

Return ONLY valid JSON (answer must be a markdown string):
{
  "answer": "...",
  "follow_up_questions": [],
  "visualizations": []
}
"""


# ══════════════════════════════════════════════════════
# SCHEMA GROUNDING — column ownership index + join keys
# ══════════════════════════════════════════════════════
# The SQL model used to *guess* which table a column lived on (e.g. it would
# write `invoice`.`construction` when `construction` actually only exists on a
# dimension table), causing MySQL error 1054. These helpers turn that guess
# into a lookup: we parse the real [SCHEMA] lines and tell the model exactly
# which table owns each column, plus the likely join keys to pull a column in
# from another table. Data-driven, so it works for any schema.

# Generic/structural names that are NOT meaningful join keys even if shared.
_GENERIC_JOIN_COLS = {
    "id", "sl", "sno", "srno", "sr", "no", "index", "idx", "row", "rownum",
    "date", "created_at", "updated_at", "createddate", "timestamp", "ts",
    "month", "year", "day", "status", "type", "name", "description", "value",
}


def _parse_schema_chunks(schema_chunks):
    """Return {table_name: [original_col, ...]} parsed from the [SCHEMA] lines.

    The [SCHEMA] line lists the FULL column set (it is built from row.keys()),
    so it is authoritative. As a safety net we also harvest column names from
    the '[COUNT] ... table:T' / 'All values of C in T:' lines, so a table is
    still indexed even if its [SCHEMA] line is somehow missing from context."""
    table_cols = {}

    def _add(table, cols):
        if not table:
            return
        existing = table_cols.setdefault(table, [])
        seen = {c.lower() for c in existing}
        for c in cols:
            if c and c.lower() not in seen:
                existing.append(c)
                seen.add(c.lower())

    for text in schema_chunks:
        # current table context for "All values of C in T" lines
        for line in str(text).splitlines():
            if "[SCHEMA]" in line:
                m_tbl = re.search(r'(?:table|sheet):(\S+)', line)
                m_cols = re.search(r'columns:(.*?)\s+(?:total_rows|rows):', line)
                if not m_cols:
                    m_cols = re.search(r'columns:(.+)$', line)
                if m_tbl and m_cols:
                    cols = [c.strip() for c in m_cols.group(1).split(',') if c.strip()]
                    _add(m_tbl.group(1), cols)
            else:
                # Fallback: "All values of <col> in <table>: ..."
                mv = re.search(r'All values of (.+?) in (\S+?):', line)
                if mv:
                    _add(mv.group(2), [mv.group(1).strip()])
    return table_cols


def _build_schema_grounding(schema_chunks):
    """Build an authoritative column-location index + join-key hints string
    that is injected into the SQL prompt so the model never mis-attributes a
    column to the wrong table."""
    table_cols = _parse_schema_chunks(schema_chunks)
    if not table_cols:
        return "", {}

    # column (lowercased) -> set of (table, original_col)
    col_to_tables = {}
    for table, cols in table_cols.items():
        for c in cols:
            col_to_tables.setdefault(c.lower(), set()).add((table, c))

    lines = [
        "COLUMN LOCATION INDEX (authoritative). A column may be referenced ONLY "
        "on a table whose list below includes it. If a column you need is not in "
        "the table you are selecting FROM, JOIN the table that owns it.",
    ]
    for table, cols in table_cols.items():
        lines.append(f"- `{table}` owns: " + ", ".join(f"`{c}`" for c in cols))

    # Columns unique to one table are always safe to reference there.
    # Columns shared across tables are the likely join keys.
    join_hints = set()
    for col, locs in col_to_tables.items():
        tabs = sorted({t for t, _ in locs})
        if col in _GENERIC_JOIN_COLS or len(tabs) < 2 or len(tabs) > 4:
            continue
        for i in range(len(tabs)):
            for j in range(i + 1, len(tabs)):
                a, b = tabs[i], tabs[j]
                ca = next(oc for (t, oc) in locs if t == a)
                cb = next(oc for (t, oc) in locs if t == b)
                join_hints.add(f"- `{a}`.`{ca}` = `{b}`.`{cb}`")

    out = "\n".join(lines)
    if join_hints:
        out += ("\n\nLIKELY JOIN KEYS (shared columns — use these to bring a "
                "column in from another table):\n" + "\n".join(sorted(join_hints)))
    return out, col_to_tables


def _unknown_column_hint(error_msg, col_to_tables):
    """If a MySQL 1054 'Unknown column X.Y' error occurred, return a targeted
    correction telling the model which table actually owns column Y."""
    if not col_to_tables:
        return ""
    m = re.search(r"Unknown column '([^']+)'", str(error_msg))
    if not m:
        return ""
    ref = m.group(1)
    col = ref.split(".")[-1].strip("`")            # T.C or just C
    owners = sorted({t for t, _ in col_to_tables.get(col.lower(), set())})
    if not owners:
        return (f"\n\nIMPORTANT: column `{col}` does not exist anywhere in the "
                f"schema. Do not reference it; use only columns from the COLUMN "
                f"LOCATION INDEX.")
    owner_list = ", ".join(f"`{t}`" for t in owners)
    return (f"\n\nIMPORTANT: column `{col}` does NOT exist on the table you "
            f"referenced it on. It exists ONLY on: {owner_list}. Reference "
            f"`{col}` on one of those tables, JOINing it in via a LIKELY JOIN "
            f"KEY if needed.")


_SAP_HANA_EXACT_COLS = {
    "ZIVF_CustomerMaster_01_MD": [
        "KUNNR", "VTWEG", "COUNC", "KTOKD", "KDGRP", "BRAN1", "VKBUR", "BZIRK", "ERDAT",
        "LEGAL_FLAG", "STATS", "DMBTR_SAS", "EXPOSURE", "OUTSTAND", "UPDATED_DT", "KUKLA",
        "DLR_CNT", "SUR_FLG", "BNAME", "GFORM", "DLR_CATG", "AI_FLG", "CLM_FLG", "BAHNE",
        "BAHNS", "BAHNE_K", "BAHNSK", "L3M_NOBILL", "L2M_NOBILL", "LM_NOBILL", "ATTRATION",
        "CLUB_CATG", "CLUB_CATG_CURR", "SAS_CURR", "SALE_TOT", "SALE_AVG", "PSTLZ",
        "DIST_ID", "LONG_1", "LAND_1", "KLABC", "ACTIVE_CM", "REV_STATUS", "REGIO",
        "ACTIVE_FIN", "BILL_STATUS", "J_1IPANNO", "J_1ICSTNO", "OTR_CATG", "APP_SYNC",
        "APP_SYNC_DT", "GRP_KUNNR", "LS_BILL_DT", "FS_BILL_DT", "DLR_LF_YR", "DLR_LF_MN",
        "CH_TYPE", "BRAND_SHOP", "T_TYPE", "VWERK", "OPEN_SAS", "DOWN_GRD", "NAME1",
    ],
    "ZIVR_SKUMaster_01_TR": [
        "MATNR", "CAT_CODE", "MTART", "MATKL", "CATG", "DB_CATG", "PREM_STATUS", "MAIN_SKU",
        "NEW_STATUS", "STATUS", "RIM_SIZE", "BRAND", "SUB_BRAND", "TT_TYPE", "ASPECT_RAT",
        "LOAD_INDEX", "PLY_RATING", "PARENT_SKU", "ACTIVE", "POWER_SKU", "COMP_CODE",
        "MATL_TYPE", "PAT_CODE", "PROD_TITLE", "DIAMETER", "CONSTUCTION", "NOM_SAC_WIDHT",
        "FIR_TYPE", "CATG_STATUS", "UPDATED_BY", "ERDAT", "UPDATED_DT", "TYRE_TYPE",
        "BULD_TYPE", "CONST_SKU", "SO_FLAG", "MAKTX", "TYRE_TP", "ZSIZE_CD", "ZVARIANT",
        "ROLL_WEIGHT", "SET_BILL", "PROD_TITLE_RET", "PLYRATE", "TB_TYPE", "PLAN_FLAG",
        "WARRNTY_FLAG", "OTH_FLAG", "SET_FLAG", "MKTG_CATG", "PROF_CLASS_10", "SALE_QTY",
        "PROF_CLASS_20", "PROF_CLASS_50", "PROF_CLASS_DM", "PROF_CLASS_AL", "CO_FLH",
        "SP_CATG", "CAT_CODE_OLD", "STEN_LEN_SKU", "TYRE_MATNR", "STEUC", "NTGEW", "SKU_UNIT",
    ],
    "ZIVF_CategoryMaster_01_TR": [
        "MANDT", "CAT_CODE", "CAT_DESC", "REP_CAT", "SEQ_NO", "MATNR", "SHORT_DESC", "AVG_FLAG",
        "MATNR_VIK", "TGT_CATG", "STEN_LEN", "TTF_RATIO",
    ],
    "ZITR_DayAttribute_01_TR": [
        "WEEK", "YMONTH", "QTR", "FIN_YEAR", "CAL_YEAR", "HOLD_FLG", "ZDAY_NO", "WRK_DAY",
        "ZCNT", "ZDAY_NM", "REP_MONTH", "REP_QTR", "REP_WEEK", "REP_MN_NM", "Date_",
    ],
    "ZIVF_TerritoryMaster_01_TR": [
        "BZIRK", "NAME", "WERKS", "AREA", "REGIO", "ERNAME", "USER_ID", "CURR_EMPNO",
        "CELL", "TERR_TYPE", "EMAIL_ID", "TERR_POSITION", "P_USER", "SAP_ID", "PLAN_STATUS",
        "AREA_SEQ", "TERR_CAT", "ESL_LVL1_ID", "ESL_LVL2_ID", "ESL_LVL3_ID", "TERR_SCOPE",
        "SO_NAME", "SO_DESIG", "UPDATION_DT", "DLR_CNT", "STATUS", "GUID", "SEGM",
        "P_ZONE", "KUNNR", "SE_TERR", "PERNR", "PERNR_DT", "RR_PER",
    ],
    "ZPVF_SD_SalesHistory_01_TR": [
        "distribution_channel", "company_code", "invoice_type", "plant", "invoice_number",
        "invoice_date", "indicator_cancel", "dealer_code", "ship_to_party", "SKU", "batch",
        "volume", "ndp_value", "old_code", "total_discount", "FKART", "gst", "BILL_TYPE",
        "invoice_value", "ACTIVITY", "taxable_value", "Tyre_Quantity", "LAND1",
    ],
    "ZPVF_SD_CurrentSales_01_TR": [
        "distribution_channel", "company_code", "invoice_type", "plant", "invoice_number",
        "invoice_date", "indicator_cancel", "dealer_code", "ship_to_party", "SKU", "batch",
        "volume", "ndp_value", "old_code", "total_discount", "gst", "invoice_value",
        "taxable_value", "FKART", "BILL_TYPE", "ACTIVITY", "Tyre_Quantity", "LAND1",
    ],
    "ZIVF_ZoneMaster_01_TR": [
        "P_ZONE", "NAME", "EMAIL_ID", "CELL", "USER_ID", "EMPNO", "HR_ZONE",
    ],
    "ZIVF_RegionMaster_MD_01": [
        "region_code", "region_name", "region_employee_number", "SmtpAddr",
        "person_responsible", "zone_code", "region_user_id", "mobile_number", "email_id",
    ],
    "ZPVF_SD_CancelledSalesInvoice_01_TR": [
        "distribution_channel", "company_code", "invoice_type", "plant", "invoice_number",
        "invoice_date", "indicator_cancel", "dealer_code", "ship_to_party", "SKU", "batch",
        "volume", "ndp_value", "old_code", "total_discount", "gst", "invoice_value",
        "taxable_value", "FKART", "BILL_TYPE", "ACTIVITY", "Tyre_Quantity",
    ],
    "ZIVF_SD_Sales_Plan_Target_01_TR": [
        "TERR_CODE", "YMONTH", "MATNR", "T_TYPE", "MAT_TYPE", "ORG_PLAN", "REV_PLAN",
        "OLD_PLAN", "AREA_PLAN", "REG_PLAN", "DELAER_FORE", "HO_PLAN", "AREA_CODE",
        "CLASS", "INS_DT", "INS_TM", "UNAME", "CAT_CODE", "REV_PLAN_VAL", "PLAN_VALUE",
        "CAT_VALUE", "AREA_SEQ", "LYSM_SALE", "PM_SALE", "AVG_SALE", "PM_SALE_1",
        "AVG_SALE_VAL", "PLAN_HO", "PLAN_HO_VAL", "REG_CODE", "COMP_CODE", "AVG_FINAL",
        "STAR_PLAN", "POWER_SKU", "ECO_TYPE", "PREM_STATUS", "INCH", "DEALER_CNT",
        "SAS_VAL", "OUTSTD", "EXPOSURE",
    ],
}

_SAP_HANA_EXACT_LOOKUP = {
    view: {c.lower(): c for c in cols}
    for view, cols in _SAP_HANA_EXACT_COLS.items()
}

_SAP_HANA_VIEW_LOWER = {v.lower(): v for v in _SAP_HANA_EXACT_COLS}

_SAP_HANA_COL_TYPOS = {
    "construction": "CONSTUCTION",
    "dealer_fore": "DELAER_FORE",
    "warranty_flag": "WARRNTY_FLAG",
    "build_type": "BULD_TYPE",
}

_SQL_KEYWORDS_SKIP = {
    "WHERE", "ON", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "JOIN", "GROUP",
    "ORDER", "HAVING", "UNION", "SET", "SELECT", "FROM", "AS", "AND", "OR", "LIMIT",
}


def _extract_hana_alias_map(sql: str) -> dict:
    alias_map = {}
    if not sql:
        return alias_map
    pat = re.compile(
        r'(?:FROM|JOIN)\s+(?:"?SAP_S4"?\.)?"?([A-Za-z0-9_]+)"?(?:\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?',
        re.IGNORECASE,
    )
    for m in pat.finditer(sql):
        raw_view, raw_alias = m.group(1), m.group(2)
        view_name = _SAP_HANA_VIEW_LOWER.get((raw_view or "").lower())
        if not view_name:
            continue
        if raw_alias and raw_alias.upper() not in _SQL_KEYWORDS_SKIP:
            alias_map[raw_alias] = view_name
            alias_map[raw_alias.lower()] = view_name
    return alias_map


def _auto_fix_hana_sql_columns(sql: str) -> str:
    """Deterministically normalize SAP HANA aliased column casing & common SAP view typos."""
    if not sql:
        return sql
    alias_map = _extract_hana_alias_map(sql)
    if not alias_map:
        return sql

    # Preserve single-quoted string literals while rewriting identifiers
    literals = []

    def _mask_lit(m):
        literals.append(m.group(0))
        return f"__SQL_LIT_{len(literals) - 1}__"

    masked = re.sub(r"'(?:''|[^'])*'", _mask_lit, sql)

    def _fix_ref(m):
        alias, col = m.group(1), m.group(2)
        view_name = alias_map.get(alias) or alias_map.get(alias.lower())
        if not view_name:
            return m.group(0)
        lookup = _SAP_HANA_EXACT_LOOKUP[view_name]
        clow = col.lower()
        typo_target = _SAP_HANA_COL_TYPOS.get(clow)
        if typo_target and typo_target.lower() in lookup:
            exact = lookup[typo_target.lower()]
            return f'{alias}."{exact}"'
        if clow in lookup:
            exact = lookup[clow]
            return f'{alias}."{exact}"'
        return m.group(0)

    masked = re.sub(r'\b([A-Za-z_][A-Za-z0-9_]*)\s*\.\s*"([^"]+)"', _fix_ref, masked)
    masked = re.sub(r'\b([A-Za-z_][A-Za-z0-9_]*)\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)\b', _fix_ref, masked)

    for idx, lit in enumerate(literals):
        masked = masked.replace(f"__SQL_LIT_{idx}__", lit)
    return masked


def _validate_column_refs(sql, table_cols):
    """Statically check a generated SQL string for column references that point
    at the WRONG base table (the cause of MySQL 1054 / HANA invalid column).
    Returns a de-duplicated list of (qualifier, column) violations."""
    if not sql:
        return []
    lower_cols = {t: {c.lower() for c in cols} for t, cols in (table_cols or {}).items()}
    base_tables = set(lower_cols.keys())
    violations = {}

    # Backticked  `table`.`column`
    for m in re.finditer(r"`([^`]+)`\s*\.\s*`([^`]+)`", sql):
        q, c = m.group(1), m.group(2)
        if q in base_tables and c.lower() not in lower_cols[q]:
            violations[(q, c)] = True

    # Unbackticked  table.column  (qualifier still must be a real base table)
    for m in re.finditer(r"\b(\w+)\s*\.\s*(\w+)\b", sql):
        q, c = m.group(1), m.group(2)
        if q in base_tables and c.lower() not in lower_cols[q]:
            violations[(q, c)] = True

    # SAP HANA aliased base-view references ("alias"."col" or alias.col)
    alias_map = _extract_hana_alias_map(sql)
    if alias_map:
        masked = re.sub(r"'(?:''|[^'])*'", "''", sql)
        for m in re.finditer(r'\b([A-Za-z_][A-Za-z0-9_]*)\s*\.\s*"?([A-Za-z_][A-Za-z0-9_]*)"?', masked):
            alias, c = m.group(1), m.group(2)
            view_name = alias_map.get(alias) or alias_map.get(alias.lower())
            if view_name and c.lower() not in _SAP_HANA_EXACT_LOOKUP[view_name]:
                violations[(view_name, c)] = True

    return list(violations.keys())
# ─────────────────────────────────────────────
# VISUALIZATION SUPPORT
# ─────────────────────────────────────────────

def _normalize_visualizations(viz_list):
    if not isinstance(viz_list, list):
        return []
    normalized = []
    for v in viz_list:
        if not isinstance(v, dict): continue
        vtype = str(v.get("type","")).lower()
        if vtype in ("bar","barchart","bar-chart"):   vtype = "bar_chart"
        elif vtype in ("line","linechart"):            vtype = "line_chart"
        elif vtype in ("pie","piechart"):              vtype = "pie_chart"
        elif vtype in ("table","grid"):                vtype = "table"
        item = {"type": vtype, "title": v.get("title","")}
        if vtype in ("bar_chart","line_chart"):
            item["xKey"] = v.get("xKey","")
            item["yKey"] = v.get("yKey","")
            item["data"] = v.get("data",[])
        elif vtype == "pie_chart":
            item["data"] = v.get("data",[])
        elif vtype == "table":
            item["columns"] = v.get("columns",[])
            item["data"]    = v.get("data",[])
        normalized.append(item)
    return normalized


def _column_ref_correction(violations, col_to_tables):
    """Build a forceful correction message naming each wrong reference and the
    table that actually owns the column."""
    lines = []
    for (q, c) in violations:
        owners = sorted({t for t, _ in col_to_tables.get(c.lower(), set())})
        if owners:
            owner_list = ", ".join(f"`{o}`" for o in owners)
            lines.append(
                f"- `{q}`.`{c}` is INVALID: `{c}` is NOT a column of `{q}`. "
                f"`{c}` exists ONLY on {owner_list}. JOIN that table using a "
                f"LIKELY JOIN KEY and reference `{c}` there."
            )
        else:
            lines.append(
                f"- `{q}`.`{c}` is INVALID: column `{c}` does not exist in any "
                f"table. Remove it / use only columns from the COLUMN LOCATION INDEX."
            )
    return ("Your previous SQL referenced columns on the WRONG table. This will "
            "fail with error 1054. Fix EVERY issue below and return the same JSON "
            "shape:\n" + "\n".join(lines))


# ══════════════════════════════════════════════════════
# BUSINESS SCHEMA MAP  (drill-down + correct dimension joins + word→column)
# ══════════════════════════════════════════════════════
# Fixes three failure modes that produced wrong numbers:
#   1. Product attributes (CATEGORY/CONSTRUCTION/vehicle type) were joined from
#      the WRONG table (a customer-keyed dealer table), causing fan-out and
#      inflated sums. We pin them to the real product dimension joined on
#      Material, and forbid any other source.
#   2. "vehicle" / "vehicle type" was mapped to CATEGORY. We map words to the
#      exact column.
#   3. Drill-down: "top 3 tyre categories" => WHERE CATEGORY='Tyre' GROUP BY the
#      next level (CONSTRUCTION).
#   4. [PATCH] region/zone were falsely claimed as customer_master columns and
#      were resolvable via an ungoverned fallback scan straight to
#      region_master with no join path — this produced `cm.zone` in generated
#      SQL (MySQL error 1054). Geography is now handled by its own dedicated
#      GEOGRAPHY_CHAIN + _build_geography_prompt(), never by DIMENSIONS or the
#      generic synonym fallback.
#
# IMPORTANT: edit the CONFIG below to match your real schema. Tables are matched
# by the columns they contain (robust to munged table names), so you usually
# only need to keep the column/measure names correct.

# ── DYNAMIC CONFIG (Fetched from DB via workspace_config) ───────────────────
# Defaults are used if the workspace_config prompt is not found or is invalid JSON.
# ── END DYNAMIC CONFIG ────────────────────────────────────────────────────────
# ── CONFIG ───────────────────────────────────────────────────────────────────
FACT_TABLE_HINTS = ["sales_data", "invoice"]          # name substring(s) of the fact table
MEASURE_COLUMN   = "Invoice_Value_INR"      # the Sales measure column on the fact table
DATE_COLUMN      = "billing__doc_date"      # the Date column on the fact table used for year/month filtering

# Dimensions: each is auto-located as the (non-fact) table that contains its
# `dim_key` AND the most of its `owns` columns. `fact_key` is the column on the
# fact table that joins to `dim_key` on the dimension.
DIMENSIONS = [
    {
        "label":    "product",
        "fact_key": "material",
        "dim_key":  "MATNR",
        "owns":     ["category", "tyre_type", "construction", "MAKTX", "PROD_TITLE"],
        # [PATCH] NOTE: sku_master.construction is typed BIGINT in the live
        # schema, so alphabetic construction_master codes
        # (A, B, D, E, K, L, M, N, O, P, R, T, Z) can never match. This is a
        # data-load defect upstream, not a mapping bug in this file.
    },
    {
        "label":    "customer",
        "fact_key": "customer",
        "dim_key":  "KUNNR",
        # [PATCH] "region", "zone" REMOVED — customer_master does NOT own
        # them. They live two joins away (territory_master -> region_master).
        # Claiming them here let the synonym resolver treat them as reachable
        # in a single hop, which produced the `cm.zone` bug. See
        # GEOGRAPHY_CHAIN below, which is the only place region/zone resolve.
        "owns":     ["Cname", "acc_grp", "class", "territory", "sales_office"],
    },
]

# [PATCH — NEW] Multi-hop geography chain. `_build_business_map`'s DIMENSIONS
# only support a single fact_key/dim_key hop, but region/zone require
# customer_master -> territory_master -> region_master (two hops). Resolved
# and injected separately by _build_geography_prompt(), never folded into
# DIMENSIONS or COLUMN_SYNONYMS.
GEOGRAPHY_CHAIN = {
    "customer_fk":     "territory",          # customer_master.territory (bigint)
    "territory_table": "territory_master",
    "territory_key":   "territory_code",     # text
    "territory_owns":  ["territory_name"],
    "region_fk":       "region_code",        # territory_master.region_code (text)
    "region_table":    "region_master",
    "region_key":       "region",            # bigint
    "region_owns":      ["region_name", "zone"],
}

# Product hierarchy ROOT → LEAF (column names; matched case/space/underscore-insensitively)
PRODUCT_HIERARCHY = ["category", "tyre_type", "construction", "MAKTX"]

# Natural-language phrase → exact column name. Longest phrase wins.
COLUMN_SYNONYMS = {
    "product category": "category", "category": "category", "categories": "category",
    "construction": "construction", "tyre type": "tyre_type", "tire type": "tyre_type",
    "vehicle": "category", "by vehicle": "category",
    "customer": "Cname",
    # [PATCH] "region": "region", "zone": "zone" REMOVED. Leaving them here let
    # the fallback scan resolve them to `region_master` directly, with no
    # join path — that is exactly what produced `cm.zone` in generated SQL.
    # Geography wording is now handled exclusively by GEOGRAPHY_CHAIN /
    # _build_geography_prompt(), which enforces the mandatory 2-hop join.
}

# Explicit definitions for complex business entities that require specific joins, filters, and grouping.
ENTITY_DEFINITIONS = {
    "dealer": "If the user asks for 'dealer(s)', you MUST JOIN `customer_master` and `account_group_master` (ON `customer_master`.`acc_grp` = `account_group_master`.`KTOKD`), FILTER BY `account_group_master`.`account_group_name` = 'Dealer', and GROUP BY `customer_master`.`KUNNR`, `customer_master`.`Cname`.",
    # [PATCH] class_master's real value for code DB is 'DISTRIBUTOR' (all
    # caps) — matched case-insensitively now so this never silently returns
    # zero rows depending on collation.
    "distributor": "If the user asks for 'distributor(s)', you MUST JOIN `customer_master` and `class_master` (ON `customer_master`.`class` = `class_master`.`class_code`), FILTER BY UPPER(`class_master`.`class_name`) = 'DISTRIBUTOR', and GROUP BY `customer_master`.`KUNNR`, `customer_master`.`Cname`. Do NOT use `distribution_mapping` for distributors.",
    "fleet": "If the user asks for 'fleet(s)', you MUST JOIN `customer_master` and FILTER BY `customer_master`.`acc_grp` = 'Z009', and GROUP BY `customer_master`.`KUNNR`, `customer_master`.`Cname`.",
}
# ── END CONFIG ───────────────────────────────────────────────────────────────

# Words that signal the user wants a ranked breakdown (so we apply the GROUP BY).
_RANK_OR_BREAKDOWN_RE = re.compile(
    r'\b(top|bottom|best|worst|highest|lowest|leading|poor|performing|rank|'
    r'ranking|wise|breakdown|break\s*down|split|distribution|each|per|'
    r'types?|kinds?|categor(?:y|ies)|segments?|variants?|constructions?)\b', re.I)


def _norm_ident(s):
    return re.sub(r'[\s_]+', '', str(s).lower())


def _parse_value_index(schema_chunks):
    """From '[COUNT] ...' lines 'All values of <col> in <table>: v1, v2, ...'
    return {(table, col): [distinct original values]}."""
    out = {}
    for text in schema_chunks:
        for line in str(text).splitlines():
            m = re.search(r'All values of (.+?) in (\S+?):\s*(.+)$', line)
            if not m:
                continue
            col, table, rest = m.group(1).strip(), m.group(2).strip(), m.group(3)
            vals = [v.strip() for v in rest.split(',') if v.strip()]
            if not vals:
                continue
            bucket = out.setdefault((table, col), [])
            seen = {v.lower() for v in bucket}
            for v in vals:
                if v.lower() not in seen:
                    bucket.append(v)
                    seen.add(v.lower())
    return out


def _orig_col(table_cols, table, col_name):
    """Return the original-cased column name on `table` matching col_name."""
    for c in table_cols.get(table, []):
        if _norm_ident(c) == _norm_ident(col_name):
            return c
    return None


def _build_business_map(table_cols, workspace_id):
    """Resolve the CONFIG against the actually-loaded schema. Returns a dict with
    the fact table, each dimension's real table + join keys, the column→source map
    (so product attributes are pinned to the product table), the resolved synonym
    map, and the ordered hierarchy levels as (table, col)."""
    
    import json
    from database.prompt_loader import get_prompt
    
    # Defaults (Fallback if no config found)
    FACT_TABLE_HINTS = ["currentsales", "zpvf_sd_currentsales_01_tr", "invoice", "sales", "saleshistory", "zpvf_sd_saleshistory_01_tr"]
    MEASURE_COLUMN   = "ndp_value"
    DIMENSIONS = [
        {
            "label":    "product",
            "fact_key": "SKU",
            "dim_key":  "MATNR",
            "owns":     ["CAT_CODE", "CATG", "CONSTUCTION", "TYRE_TYPE", "BRAND", "MAKTX", "CATEGORY", "CONSTRUCTION", "vehicle type"],
        },
        {
            "label":    "customer",
            "fact_key": "dealer_code",
            "dim_key":  "KUNNR",
            "owns":     ["NAME1", "BNAME", "BZIRK", "REGIO", "KLABC", "DLR_CATG", "Customer", "Cname"],
        },
        {
            "label":    "territory",
            "fact_key": "BZIRK",
            "dim_key":  "BZIRK",
            "owns":     ["NAME", "AREA", "P_ZONE", "REGIO"],
        },
        {
            "label":    "category",
            "fact_key": "CAT_CODE",
            "dim_key":  "CAT_CODE",
            "owns":     ["REP_CAT", "SHORT_DESC"],
        },
        {
            "label":    "date",
            "fact_key": "invoice_date",
            "dim_key":  "Date_",
            "owns":     ["WEEK", "YMONTH", "QTR", "FIN_YEAR", "CAL_YEAR"],
        }
    ]
    PRODUCT_HIERARCHY = ["REP_CAT", "CONSTUCTION", "TYRE_TYPE", "BRAND", "MAKTX", "CATEGORY", "CONSTRUCTION", "vehicle type"]
    COLUMN_SYNONYMS = {
        "product category": "REP_CAT", "category": "REP_CAT", "categories": "REP_CAT", "category name": "REP_CAT",
        "construction": "CONSTUCTION", "tyre type": "TYRE_TYPE", "tire type": "TYRE_TYPE",
        "radial": "CONSTUCTION", "bias": "CONSTUCTION",
        "scooter": "REP_CAT", "motorcycle": "REP_CAT", "bike": "REP_CAT", "2 wheeler": "REP_CAT", "3 wheeler": "REP_CAT", "auto": "REP_CAT",
        "tbr": "REP_CAT", "pcr": "REP_CAT", "lcv": "REP_CAT", "farm": "REP_CAT", "otr": "REP_CAT",
        "replacement": "distribution_channel", "oem": "distribution_channel", "stu": "distribution_channel", "defense": "distribution_channel", "channel": "distribution_channel",
        "brand": "BRAND", "product": "MAKTX", "product name": "MAKTX", "product description": "MAKTX",
        "material": "MATNR", "material description": "MAKTX", "sku": "SKU",
        "region": "region_name", "region name": "region_name", "zone": "P_ZONE", "zone name": "NAME",
        "territory": "NAME", "territory name": "NAME",
        "dealer": "NAME1", "customer": "NAME1", "dealer name": "NAME1", "customer name": "NAME1",
        "dealer code": "dealer_code", "customer code": "KUNNR",
        "month": "YMONTH", "year": "CAL_YEAR", "quarter": "QTR",
        "sales": "ndp_value", "sales value": "ndp_value", "revenue": "ndp_value", "invoice value": "invoice_value", "gross value": "invoice_value", "volume": "volume", "quantity": "Tyre_Quantity", "tyre quantity": "Tyre_Quantity", "tyre qty": "Tyre_Quantity",
        "ndp": "ndp_value", "ndp value": "ndp_value", "taxable": "taxable_value", "taxable value": "taxable_value",
        "discount": "total_discount", "total discount": "total_discount", "gst": "gst",
        "plan value": "PLAN_VALUE", "target value": "PLAN_VALUE", "target revenue": "PLAN_VALUE", "plan revenue": "PLAN_VALUE",
        "revised plan value": "REV_PLAN_VAL", "revised value": "REV_PLAN_VAL", "revised target value": "REV_PLAN_VAL", "revised target": "REV_PLAN_VAL",
        "original plan": "ORG_PLAN", "target quantity": "ORG_PLAN", "target qty": "ORG_PLAN", "plan quantity": "ORG_PLAN", "plan qty": "ORG_PLAN",
        "revised plan": "REV_PLAN", "revised quantity": "REV_PLAN", "revised qty": "REV_PLAN", "revised plan qty": "REV_PLAN",
        "net dealer price": "ndp_value"
    }
    
    # Fetch from database
    config_json = get_prompt(workspace_id, 'workspace_config')
    if config_json and config_json.strip():
        try:
            cfg = json.loads(config_json)
            FACT_TABLE_HINTS = cfg.get("fact_table_hints", FACT_TABLE_HINTS)
            MEASURE_COLUMN = cfg.get("measure_column", MEASURE_COLUMN)
            DIMENSIONS = cfg.get("dimensions", DIMENSIONS)
            PRODUCT_HIERARCHY = cfg.get("product_hierarchy", PRODUCT_HIERARCHY)
            COLUMN_SYNONYMS = cfg.get("column_synonyms", COLUMN_SYNONYMS)
        except Exception as e:
            print(f"[RAG] Error parsing workspace_config JSON: {e}")

    norm_tables = {t: {_norm_ident(c) for c in cols} for t, cols in table_cols.items()}

    # Fact table: name hint match, else the table that has the measure column.
    fact = None
    for t in table_cols:
        if any(h in t.lower() for h in FACT_TABLE_HINTS):
            fact = t
            break
    if not fact:
        for t, ncols in norm_tables.items():
            if _norm_ident(MEASURE_COLUMN) in ncols:
                fact = t
                break

    # Locate each dimension as the non-fact table containing dim_key + most owns.
    dim_resolved = []          # list of {table, fact_key, dim_key, owns:[orig...]}
    attr_source = {}           # norm(col) -> (table, orig_col, fact_key, dim_key)
    for d in DIMENSIONS:
        dk = _norm_ident(d["dim_key"])
        owns_norm = [_norm_ident(c) for c in d["owns"]]
        best, best_score = None, -1
        for t, ncols in norm_tables.items():
            if t == fact or dk not in ncols:
                continue
            score = sum(1 for c in owns_norm if c in ncols)
            if score <= 0:
                continue
            # Prefer a leaner table (true dimension) on ties.
            score = score * 100 - len(ncols)
            if any(h in t.lower() for h in [d["label"]]):
                score += 50
            if score > best_score:
                best, best_score = t, score
        if not best:
            continue
        owns_present = [_orig_col(table_cols, best, c) for c in d["owns"]
                        if _orig_col(table_cols, best, c)]
        fk = _orig_col(table_cols, fact, d["fact_key"]) or d["fact_key"]
        dkey = _orig_col(table_cols, best, d["dim_key"]) or d["dim_key"]
        dim_resolved.append({"table": best, "fact_key": fk, "dim_key": dkey,
                             "owns": owns_present, "label": d["label"]})
        for oc in owns_present:
            attr_source[_norm_ident(oc)] = (best, oc, fk, dkey)

    # Hierarchy levels resolved to (table, orig_col), pinned to their source table.
    levels = []
    for h in PRODUCT_HIERARCHY:
        nh = _norm_ident(h)
        if nh in attr_source:
            t, oc, _, _ = attr_source[nh]
            levels.append((t, oc))
        elif fact and nh in norm_tables.get(fact, set()):
            levels.append((fact, _orig_col(table_cols, fact, h)))

    # Resolve synonyms to real (table, col): prefer a pinned source, else fact.
    def _plurals(p):
        out = {p}
        out.add(p + "s")
        if p.endswith("y"):
            out.add(p[:-1] + "ies")
        return out
    syn_resolved = {}
    for phrase, colname in COLUMN_SYNONYMS.items():
        nc = _norm_ident(colname)
        loc = None
        if nc in attr_source:
            t, oc, _, _ = attr_source[nc]
            loc = (t, oc)
        elif fact and nc in norm_tables.get(fact, set()):
            loc = (fact, _orig_col(table_cols, fact, colname))

        if not loc:
            # [PATCH] Restricted fallback: only resolve to a table this map
            # already knows how to JOIN to (a dimension table already
            # resolved above, or the two geography-chain tables). Previously
            # this scanned EVERY table with no join-path check, which let
            # "region"/"zone" resolve straight to region_master with no way
            # to reach it — the root cause of the `cm.zone` bug.
            reachable = {d["table"] for d in dim_resolved}
            reachable.add(GEOGRAPHY_CHAIN["territory_table"])
            reachable.add(GEOGRAPHY_CHAIN["region_table"])
            for tbl, cols in norm_tables.items():
                if tbl in reachable and nc in cols:
                    loc = (tbl, _orig_col(table_cols, tbl, colname))
                    break

        if loc:
            for variant in _plurals(phrase.lower()):
                syn_resolved.setdefault(variant, loc)

    measure = _orig_col(table_cols, fact, MEASURE_COLUMN) if fact else None

    date_col = _orig_col(table_cols, fact, DATE_COLUMN) if fact else None

    return {
        "fact": fact, "measure": measure or MEASURE_COLUMN, "date_column": date_col or DATE_COLUMN,
        "dims": dim_resolved, "attr_source": attr_source,
        "synonyms": syn_resolved, "levels": levels,
        "entity_definitions": ENTITY_DEFINITIONS,
    }


def _business_prompt(biz):
    """Authoritative instruction block: exact dimension joins, the measure, the
    forbidden sources, and word→column mapping."""
    if not biz.get("fact"):
        return ""
    fact = biz["fact"]
    out = [f"AUTHORITATIVE SCHEMA MAP (follow EXACTLY — overrides any guess):",
           f"- Fact table: `{fact}`. Sales / performance / revenue = "
           f"SUM(`{fact}`.`{biz['measure']}`).",
           f"- Date filtering: If the user mentions a year (e.g., '2026') or date, you MUST apply a WHERE clause using `{fact}`.`{biz['date_column']}` (e.g. YEAR({fact}.{biz['date_column']}) = 2026). Do NOT use STR_TO_DATE; assume the column is already a proper DATE type."]
    forbid = []
    for d in biz["dims"]:
        if not d["owns"]:
            continue
        cols = ", ".join(f"`{c}`" for c in d["owns"])
        out.append(
            f"- {cols} live ONLY on `{d['table']}`. To use any of them you MUST "
            f"JOIN `{d['table']}` ON `{fact}`.`{d['fact_key']}` = "
            f"`{d['table']}`.`{d['dim_key']}`. NEVER read these columns from any "
            f"other table, and NEVER join them on a different key (doing so "
            f"multiplies rows and inflates the totals).")
        forbid.append(f"`{d['table']}` only via `{d['fact_key']}`")
    if biz["synonyms"]:
        # Compact, de-duplicated word→column list
        seen = {}
        for phrase, (t, c) in biz["synonyms"].items():
            seen.setdefault((t, c), []).append(phrase)
        word_lines = []
        for (t, c), phrases in seen.items():
            ph = ", ".join(f'"{p}"' for p in sorted(set(phrases), key=len))
            word_lines.append(f"  {ph} -> `{c}` (on `{t}`)")
        out.append("WORD -> COLUMN (map the user's wording to the EXACT column):\n"
                   + "\n".join(word_lines))
    out.append("FAN-OUT GUARD: every dimension JOIN must be on the key above so "
               "each fact row matches at most one dimension row. If a column name "
               "exists on more than one table, use the table named in this map.")
    
    if biz.get("entity_definitions"):
        out.append("\nBUSINESS ENTITY DEFINITIONS (Strictly follow these rules if the user mentions these entities):")
        for entity, rule in biz["entity_definitions"].items():
            out.append(f"- {rule}")
            
    return "\n".join(out)


# [PATCH — NEW] Emits the mandatory 2-hop geography join chain. This is what
# actually fixes the `cm.zone` / Unknown column bug — region/zone are simply
# never reachable in one join, and the model has no way to know that without
# being told explicitly, table by table, with the correct CAST direction.
def _build_geography_prompt(table_cols):
    """Emits a mandatory join chain for region/zone in SAP HANA or MySQL."""
    # Check if SAP S/4HANA CDS views are present in table_cols
    s4_cust = next((t for t in table_cols if "customermaster" in t.lower()), None)
    s4_terr = next((t for t in table_cols if "territorymaster" in t.lower()), None)
    s4_reg  = next((t for t in table_cols if "regionmaster" in t.lower()), None)
    s4_zone = next((t for t in table_cols if "zonemaster" in t.lower()), None)
    s4_tgt  = next((t for t in table_cols if "plan_target" in t.lower() or "sales_plan" in t.lower()), None)

    if s4_cust and s4_terr:
        reg_join = f"- Region Master: LEFT JOIN \"SAP_S4\".\"{s4_reg}\" rm ON (tm.REGIO = rm.\"region_code\" OR cm.REGIO = rm.\"region_code\") (Region Name: rm.\"region_name\", Zone code: rm.\"zone_code\")\n" if s4_reg else ""
        zone_on = "rm.\"zone_code\" = zm.P_ZONE" if s4_reg else "tm.P_ZONE = zm.P_ZONE"
        zone_join = f"- Zone Master: LEFT JOIN \"SAP_S4\".\"{s4_zone}\" zm ON {zone_on} (Zone Name: zm.NAME)\n" if s4_zone else ""
        tgt_hint = (
            f"- Sales Plan & Target: \"SAP_S4\".\"{s4_tgt}\" tgt.\n"
            f"  Territory mapping: tgt.TERR_CODE = tm.BZIRK.\n"
            f"  ALWAYS filter territory requests directly using tgt.TERR_CODE.\n"
            f"  Do NOT use tgt.REG_CODE as a mandatory filter or join condition for territory queries.\n"
            f"  Include matching rows when tgt.REG_CODE is NULL, blank, or populated.\n"
            f"  If Region is explicitly requested, derive it through tm.REGIO = rm.\"region_code\".\n"
            f"  Use separate CTEs for actual sales and target plans; never directly JOIN raw fact tables.\n"
        ) if s4_tgt else ""
        return (
            f"\n\nSAP S/4HANA GEOGRAPHY CHAIN (MANDATORY):\n"
            f"- Customer Master: \"SAP_S4\".\"{s4_cust}\" cm (JOIN: (fact.\"dealer_code\" = cm.KUNNR OR LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.KUNNR, '0')), Customer Name: COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact.\"dealer_code\"), FILTER: (cm.KLABC IS NULL OR cm.KLABC <> 'X'))\n"
            f"- Territory Master: LEFT JOIN \"SAP_S4\".\"{s4_terr}\" tm ON cm.BZIRK = tm.BZIRK (Territory Name: tm.NAME, Region code: tm.REGIO, Zone code: tm.P_ZONE)\n"
            f"{reg_join}"
            f"{zone_join}"
            f"{tgt_hint}"
            f"Reference columns ONLY on their owning view: Customer name is cm.NAME1 (fallback cm.BNAME), Territory name is tm.NAME, Region name is rm.\"region_name\", Zone name is zm.NAME.\n"
            f"CRITICAL: Always use LEFT JOIN for Territory, Region, and Zone Master so customers with unassigned territories are never dropped.\n"
            f"CRITICAL STRING FILTER RULE: String matching in SAP HANA is case-sensitive! Always use UPPER(TRIM(col)) LIKE UPPER('%value%') (e.g. UPPER(TRIM(rm.\"region_name\")) LIKE UPPER('%Jaipur%')) instead of strict equality."
        )

    g = GEOGRAPHY_CHAIN
    norm_tables = {t: {_norm_ident(c) for c in cols} for t, cols in table_cols.items()}

    cust_tbl = None
    for t, ncols in norm_tables.items():
        if "customer" in t.lower() and _norm_ident(g["customer_fk"]) in ncols:
            cust_tbl = t
            break
    if not cust_tbl or g["territory_table"] not in table_cols or g["region_table"] not in table_cols:
        return ""

    return (
        f"\n\nGEOGRAPHY CHAIN (MANDATORY — region/zone are NEVER columns on "
        f"`{cust_tbl}` or the fact table; both joins below are required, in order):\n"
        f"1. JOIN `{g['territory_table']}` ON "
        f"CAST(`{cust_tbl}`.`{g['customer_fk']}` AS CHAR) = `{g['territory_table']}`.`{g['territory_key']}`\n"
        f"2. JOIN `{g['region_table']}` ON "
        f"`{g['territory_table']}`.`{g['region_fk']}` = CAST(`{g['region_table']}`.`{g['region_key']}` AS CHAR)\n"
        f"   -- always CAST the BIGINT side to CHAR; never CAST the text side to "
        f"UNSIGNED (silently coerces non-numeric values to 0 and breaks the join).\n"
        f"`region`, `zone`, `region_name` exist ONLY on `{g['region_table']}`, reachable "
        f"only after both joins above. `{cust_tbl}` and any alias of it (e.g. `cm`) "
        f"NEVER owns `zone` or `region` — referencing them there is INVALID."
    )


def _detect_group_columns(question, biz):
    """Map the user's wording to the column(s) they want grouped, via synonyms.
    Longest matching phrase wins on any overlapping span, so 'vehicle categories'
    resolves to `vehicle type` and suppresses the bare 'categories'→CATEGORY."""
    ql = question.lower()
    candidates = []  # (start, end, table, col, phrase)
    for phrase, (t, c) in biz.get("synonyms", {}).items():
        for m in re.finditer(r'\b' + re.escape(phrase) + r'\b', ql):
            candidates.append((m.start(), m.end(), t, c, phrase))
    # Longest phrase first; greedily accept non-overlapping spans.
    candidates.sort(key=lambda x: (-(x[1] - x[0]), x[0]))
    taken, out, seen = [], [], set()
    for s, e, t, c, p in candidates:
        if any(not (e <= ts or s >= te) for ts, te in taken):
            continue  # overlaps an already-accepted (longer) phrase
        taken.append((s, e))
        if (t, c) not in seen:
            seen.add((t, c))
            out.append((t, c, p))
    return out


def _detect_drilldown(question, values_by_col, biz):
    """If the question names a value at some hierarchy level (e.g. 'tyre'),
    return {'filter': (table,col,value), 'group': (table,col)|None}."""
    levels = biz.get("levels") or []
    if not levels:
        return None
    ql = question.lower()

    matched = None  # (level_idx, table, col, original_value)
    for idx, (t, c) in enumerate(levels):
        for v in values_by_col.get((t, c), []):
            if len(v) < 2:
                continue
            # 'tyre quantity' / 'tyre qty' refers to fact.Tyre_Quantity, NOT category drilldown
            if v.lower() == "tyre" and re.search(r'\btyres?\s+(?:quantit|qty|volum|count|metric|invoice|ndp)', ql):
                continue
            if re.search(r'\b' + re.escape(v.lower()) + r'\b', ql):
                if matched is None or len(v) > len(matched[3]):
                    matched = (idx, t, c, v)
    if not matched:
        return None
    f_idx, f_t, f_c, f_val = matched

    # Group level: explicit deeper level the user named (via synonyms or name),
    # else the next level down.
    group = None
    named = _detect_group_columns(question, biz)
    for (gt, gc, _ph) in named:
        for idx in range(f_idx + 1, len(levels)):
            if (gt, gc) == levels[idx]:
                group = (gt, gc)
                break
        if group:
            break
    if group is None and f_idx + 1 < len(levels):
        group = levels[f_idx + 1]

    return {"filter": (f_t, f_c, f_val), "group": group}


def _drilldown_hint(spec, want_breakdown, biz):
    f_t, f_c, f_val = spec["filter"]
    fact = biz.get("fact") or "invoice"
    measure = biz.get("measure") or "Invoice_Value"
    s = (f"\n\nHIERARCHY DRILL-DOWN (apply this):\n"
         f"- The question names '{f_val}', a value of `{f_c}` on `{f_t}`. Use it as "
         f"a FILTER: WHERE `{f_t}`.`{f_c}` = '{f_val}' (exact value, case included).")
    grp = spec.get("group")
    if grp and want_breakdown:
        g_t, g_c = grp
        s += (f"\n- Break it down WITHIN '{f_val}': GROUP BY `{g_t}`.`{g_c}` (the "
              f"next level down) and rank by SUM(`{fact}`.`{measure}`) DESC, applying "
              f"the requested Top/Bottom N. Do NOT group by `{f_c}` itself. JOIN the "
              f"dimension table(s) per the AUTHORITATIVE SCHEMA MAP.")
    else:
        s += "\n- Apply this filter; aggregate/rank as the question asks."
    return s


def _grouping_hint(question, biz):
    """For non-drill questions, if the wording names a dimension to break by,
    tell the model exactly which column/table to GROUP BY."""
    named = _detect_group_columns(question, biz)
    if not named or not _RANK_OR_BREAKDOWN_RE.search(question):
        return ""
    fact = biz.get("fact") or "invoice"
    lines = ["\n\nGROUP-BY MAPPING (use these EXACT columns for the breakdown):"]
    for (t, c, ph) in named:
        if t == fact:
            lines.append(f"- '{ph}' -> GROUP BY `{t}`.`{c}`.")
        else:
            lines.append(f"- '{ph}' -> GROUP BY `{t}`.`{c}` (JOIN `{t}` per the "
                         f"AUTHORITATIVE SCHEMA MAP).")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════
# MAIN CONTROLLER
# ══════════════════════════════════════════════════════
def _safe_visualizations(vizs):
    return [v for v in vizs if isinstance(v,dict) and v.get("type") and v.get("title")]

def _is_unbounded_heavy_comparison(question: str) -> bool:
    """
    Detects if the query is an actual vs target/plan comparison or heavy multi-dimensional
    monthly report that spans all historical data without any time limit or period constraint.
    """
    q = (question or "").lower()
    
    # Check if question asks for actual vs target/plan or multi-dimensional monthly performance
    is_plan_comparison = bool(re.search(
        r'\b(?:actual\s+(?:sales\s+)?(?:vs|against)\s+(?:sales\s+)?plan|target\s+vs\s+actual|actual\s+vs\s+target|achievement\s+percentage|performance\s+report)\b',
        q, re.I
    ))
    
    dim_count = sum(1 for dim in ['region', 'territory', 'category', 'product', 'customer', 'dealer', 'zone', 'sku'] if dim in q)
    is_heavy_monthly = ('monthly' in q or 'by month' in q or 'month-wise' in q or 'month wise' in q) and dim_count >= 2
    
    if not (is_plan_comparison or is_heavy_monthly):
        return False

    # Check if question specifies ANY time range or period constraint
    has_time_limit = bool(re.search(
        r'\b(?:201[89]|202[0-9]|last\s+\d+\s+months?|past\s+\d+\s+months?|last\s+\d+\s+years?|last\s+quarter|past\s+quarter|q[1-4]|fy\s*\d{2,4}|financial\s+year|fiscal\s+year|current\s+year|this\s+year|current\s+month|this\s+month|last\s+month|previous\s+month|mtd|ytd|qtd|today|yesterday|january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)\b',
        q, re.I
    ))
    
    return not has_time_limit

def _resolve_canonical_churn_sql(question: str):
    """
    Direct deterministic SQL resolver for Section 5 (Customer Churn & Inactivity Risk)
    from the Executive Performance Summary. Guarantees 100% accuracy matching the verified
    KPI calculations and instantly yields the exact record count without LLM drift.
    """
    q = (question or "").strip().lower()
    if not q:
        return None

    # 1. Zero-Sale Active Counters (Last 30 Days)
    if re.search(r'\bzero[- ]?sale active counters?\b', q, re.I):
        return {
            "db": "SAP_S4",
            "sql": (
                'WITH max_d AS (\n'
                '    SELECT MAX("invoice_date") AS max_dt \n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" \n'
                '    WHERE "invoice_date" IS NOT NULL\n'
                '),\n'
                'BOUNDARY AS (\n'
                '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                '),\n'
                'sales_source AS (\n'
                '    SELECT s."dealer_code", s."invoice_date", s."Tyre_Quantity", s."distribution_channel", s."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                '    UNION ALL\n'
                '    SELECT cs."dealer_code", cs."invoice_date", cs."Tyre_Quantity", cs."distribution_channel", cs."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                '),\n'
                'cust_units AS (\n'
                '    SELECT \n'
                '        s."dealer_code",\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."Tyre_Quantity", 0) ELSE 0 END) AS recent_30_days_units_sold,\n'
                '        SUM(COALESCE(s."Tyre_Quantity", 0)) AS total_historical_units\n'
                '    FROM sales_source s\n'
                '    CROSS JOIN max_d md\n'
                '    WHERE s."invoice_date" IS NOT NULL \n'
                '      AND s."distribution_channel" = \'10\'\n'
                '      AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                '    GROUP BY s."dealer_code"\n'
                '    HAVING SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."Tyre_Quantity", 0) ELSE 0 END) = 0\n'
                '       AND SUM(COALESCE(s."Tyre_Quantity", 0)) > 0\n'
                ')\n'
                'SELECT \n'
                '    cu."dealer_code" AS customer_code,\n'
                '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), cu."dealer_code") AS customer_name,\n'
                '    cu.total_historical_units AS historical_total_units_sold,\n'
                '    cu.recent_30_days_units_sold\n'
                'FROM cust_units cu\n'
                'LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                '    ON (cu."dealer_code" = cm."KUNNR" OR LTRIM(cu."dealer_code", \'0\') = LTRIM(cm."KUNNR", \'0\'))\n'
                'WHERE (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                'ORDER BY cu.total_historical_units DESC'
            ),
            "reasoning": "Exact canonical query for Zero-Sale Active Counters (Last 30 Days) matching Executive Summary calculation."
        }

    # 2. Accounts with > 5% Sales Decline
    if re.search(r'\baccounts\s+with\s*>\s*5%\s+sales\s+decline\b', q, re.I):
        return {
            "db": "SAP_S4",
            "sql": (
                'WITH max_d AS (\n'
                '    SELECT MAX("invoice_date") AS max_dt FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" WHERE "invoice_date" IS NOT NULL\n'
                '),\n'
                'BOUNDARY AS (\n'
                '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                '),\n'
                'sales_source_60d AS (\n'
                '    SELECT s."dealer_code", s."invoice_date", s."invoice_value", s."distribution_channel", s."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                '    UNION ALL\n'
                '    SELECT cs."dealer_code", cs."invoice_date", cs."invoice_value", cs."distribution_channel", cs."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                '),\n'
                'cust_30d AS (\n'
                '    SELECT \n'
                '        s."dealer_code",\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS current_30d_sales,\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -59) AND ADD_DAYS(md.max_dt, -30) THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS prior_30d_sales\n'
                '    FROM sales_source_60d s\n'
                '    CROSS JOIN max_d md\n'
                '    WHERE s."invoice_date" IS NOT NULL \n'
                '      AND s."distribution_channel" = \'10\'\n'
                '      AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                '      AND s."invoice_date" >= ADD_DAYS(md.max_dt, -59)\n'
                '    GROUP BY s."dealer_code"\n'
                '),\n'
                'decline_calc AS (\n'
                '    SELECT \n'
                '        c.dealer_code,\n'
                '        c.current_30d_sales,\n'
                '        c.prior_30d_sales,\n'
                '        ROUND(((c.prior_30d_sales - c.current_30d_sales) / NULLIF(c.prior_30d_sales, 0)) * 100.0, 2) AS decline_pct\n'
                '    FROM cust_30d c\n'
                '    WHERE c.prior_30d_sales > 0\n'
                '      AND ((c.current_30d_sales - c.prior_30d_sales) / NULLIF(c.prior_30d_sales, 0)) * 100.0 < -5.0\n'
                ')\n'
                'SELECT \n'
                '    d.dealer_code AS customer_code,\n'
                '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), d.dealer_code) AS customer_name,\n'
                '    ROUND(d.current_30d_sales / 10000000.0, 4) AS current_30d_sales_cr,\n'
                '    ROUND(d.prior_30d_sales / 10000000.0, 4) AS prior_30d_sales_cr,\n'
                '    d.decline_pct AS decline_percentage\n'
                'FROM decline_calc d\n'
                'LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                '    ON (d.dealer_code = cm."KUNNR" OR LTRIM(d.dealer_code, \'0\') = LTRIM(cm."KUNNR", \'0\'))\n'
                'WHERE (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                'ORDER BY d.decline_pct DESC'
            ),
            "reasoning": "Exact canonical query for Accounts with > 5% Sales Decline matching Executive Summary calculation."
        }

    # 3. Accounts with > 10% Sales Decline
    if re.search(r'\baccounts\s+with\s*>\s*10%\s+sales\s+decline\b', q, re.I):
        return {
            "db": "SAP_S4",
            "sql": (
                'WITH max_d AS (\n'
                '    SELECT MAX("invoice_date") AS max_dt FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" WHERE "invoice_date" IS NOT NULL\n'
                '),\n'
                'BOUNDARY AS (\n'
                '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                '),\n'
                'sales_source_60d AS (\n'
                '    SELECT s."dealer_code", s."invoice_date", s."invoice_value", s."distribution_channel", s."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                '    UNION ALL\n'
                '    SELECT cs."dealer_code", cs."invoice_date", cs."invoice_value", cs."distribution_channel", cs."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                '),\n'
                'cust_30d AS (\n'
                '    SELECT \n'
                '        s."dealer_code",\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS current_30d_sales,\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -59) AND ADD_DAYS(md.max_dt, -30) THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS prior_30d_sales\n'
                '    FROM sales_source_60d s\n'
                '    CROSS JOIN max_d md\n'
                '    WHERE s."invoice_date" IS NOT NULL \n'
                '      AND s."distribution_channel" = \'10\'\n'
                '      AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                '      AND s."invoice_date" >= ADD_DAYS(md.max_dt, -59)\n'
                '    GROUP BY s."dealer_code"\n'
                '),\n'
                'decline_calc AS (\n'
                '    SELECT \n'
                '        c.dealer_code,\n'
                '        c.current_30d_sales,\n'
                '        c.prior_30d_sales,\n'
                '        ROUND(((c.prior_30d_sales - c.current_30d_sales) / NULLIF(c.prior_30d_sales, 0)) * 100.0, 2) AS decline_pct\n'
                '    FROM cust_30d c\n'
                '    WHERE c.prior_30d_sales > 0\n'
                '      AND ((c.current_30d_sales - c.prior_30d_sales) / NULLIF(c.prior_30d_sales, 0)) * 100.0 < -10.0\n'
                ')\n'
                'SELECT \n'
                '    d.dealer_code AS customer_code,\n'
                '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), d.dealer_code) AS customer_name,\n'
                '    ROUND(d.current_30d_sales / 10000000.0, 4) AS current_30d_sales_cr,\n'
                '    ROUND(d.prior_30d_sales / 10000000.0, 4) AS prior_30d_sales_cr,\n'
                '    d.decline_pct AS decline_percentage\n'
                'FROM decline_calc d\n'
                'LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                '    ON (d.dealer_code = cm."KUNNR" OR LTRIM(d.dealer_code, \'0\') = LTRIM(cm."KUNNR", \'0\'))\n'
                'WHERE (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                'ORDER BY d.decline_pct DESC'
            ),
            "reasoning": "Exact canonical query for Accounts with > 10% Sales Decline matching Executive Summary calculation."
        }

    # 4. High-Risk Inactive Accounts (Last 30 Days)
    if re.search(r'\bhigh[- ]risk inactive accounts?\b', q, re.I):
        return {
            "db": "SAP_S4",
            "sql": (
                'WITH max_d AS (\n'
                '    SELECT MAX("invoice_date") AS max_dt \n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" \n'
                '    WHERE "invoice_date" IS NOT NULL\n'
                '),\n'
                'BOUNDARY AS (\n'
                '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                '),\n'
                'sales_source AS (\n'
                '    SELECT s."dealer_code", s."invoice_date", s."invoice_value", s."distribution_channel", s."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                '    UNION ALL\n'
                '    SELECT cs."dealer_code", cs."invoice_date", cs."invoice_value", cs."distribution_channel", cs."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                '),\n'
                'cust_billing AS (\n'
                '    SELECT \n'
                '        s."dealer_code",\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS curr_rev,\n'
                '        SUM(COALESCE(s."invoice_value", 0)) AS total_historical_rev\n'
                '    FROM sales_source s\n'
                '    CROSS JOIN max_d md\n'
                '    WHERE s."invoice_date" IS NOT NULL \n'
                '      AND s."distribution_channel" = \'10\'\n'
                '      AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                '    GROUP BY s."dealer_code"\n'
                '    HAVING SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."invoice_value", 0) ELSE 0 END) = 0\n'
                '       AND SUM(COALESCE(s."invoice_value", 0)) >= 200000\n'
                ')\n'
                'SELECT \n'
                '    cb."dealer_code" AS customer_code,\n'
                '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), cb."dealer_code") AS customer_name,\n'
                '    tm."NAME" AS territory_name,\n'
                '    rm."region_name" AS region_name,\n'
                '    ROUND(cb.total_historical_rev / 100000.0, 2) AS historical_sales_lakhs,\n'
                '    cb.curr_rev AS recent_30d_sales\n'
                'FROM cust_billing cb\n'
                'LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                '    ON LTRIM(cb."dealer_code", \'0\') = LTRIM(cm."KUNNR", \'0\')\n'
                'LEFT JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(tm."BZIRK") = TRIM(cm."BZIRK")\n'
                'LEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON TRIM(rm."region_code") = TRIM(tm."REGIO")\n'
                'WHERE (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                'ORDER BY cb.total_historical_rev DESC'
            ),
            "reasoning": "Exact canonical query for High-Risk Inactive Accounts (₹2L+ Historical Billing) matching Executive Summary calculation."
        }

    # 5. Steepest Sales Decline Accounts
    if re.search(r'\bsteepest\s+sales\s+decline\s+accounts?\b', q, re.I):
        return {
            "db": "SAP_S4",
            "sql": (
                'WITH max_d AS (\n'
                '    SELECT MAX("invoice_date") AS max_dt FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" WHERE "invoice_date" IS NOT NULL\n'
                '),\n'
                'BOUNDARY AS (\n'
                '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                '),\n'
                'sales_source_60d AS (\n'
                '    SELECT s."dealer_code", s."invoice_date", s."invoice_value", s."distribution_channel", s."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                '    UNION ALL\n'
                '    SELECT cs."dealer_code", cs."invoice_date", cs."invoice_value", cs."distribution_channel", cs."indicator_cancel"\n'
                '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                '),\n'
                'cust_30d AS (\n'
                '    SELECT \n'
                '        s."dealer_code",\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -29) AND md.max_dt THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS current_30d_sales,\n'
                '        SUM(CASE WHEN s."invoice_date" BETWEEN ADD_DAYS(md.max_dt, -59) AND ADD_DAYS(md.max_dt, -30) THEN COALESCE(s."invoice_value", 0) ELSE 0 END) AS prior_30d_sales\n'
                '    FROM sales_source_60d s\n'
                '    CROSS JOIN max_d md\n'
                '    WHERE s."invoice_date" IS NOT NULL \n'
                '      AND s."distribution_channel" = \'10\'\n'
                '      AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                '      AND s."invoice_date" >= ADD_DAYS(md.max_dt, -59)\n'
                '    GROUP BY s."dealer_code"\n'
                '),\n'
                'decline_calc AS (\n'
                '    SELECT \n'
                '        c.dealer_code,\n'
                '        c.current_30d_sales,\n'
                '        c.prior_30d_sales,\n'
                '        ROUND(((c.prior_30d_sales - c.current_30d_sales) / NULLIF(c.prior_30d_sales, 0)) * 100.0, 2) AS decline_pct\n'
                '    FROM cust_30d c\n'
                '    WHERE c.prior_30d_sales > 0\n'
                ')\n'
                'SELECT \n'
                '    d.dealer_code AS customer_code,\n'
                '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), d.dealer_code) AS customer_name,\n'
                '    ROUND(d.current_30d_sales / 10000000.0, 4) AS current_30d_sales_cr,\n'
                '    ROUND(d.prior_30d_sales / 10000000.0, 4) AS prior_30d_sales_cr,\n'
                '    d.decline_pct AS decline_percentage\n'
                'FROM decline_calc d\n'
                'LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                '    ON (d.dealer_code = cm."KUNNR" OR LTRIM(d.dealer_code, \'0\') = LTRIM(cm."KUNNR", \'0\'))\n'
                'WHERE (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                'ORDER BY d.decline_pct DESC\n'
                'LIMIT 20'
            ),
            "reasoning": "Exact canonical query for Steepest Sales Decline Accounts matching Executive Summary calculation."
        }

    # 6. Account Group Active Customers Drill-down (e.g. "Active Customers in Dealers / Trade Network (Z001)" or "Govt Special Accounts (Z010)")
    m_grp = re.search(r'\b(Z0\d{2})\b', question, re.I)
    if m_grp or "account group" in q:
        grp_code = m_grp.group(1).upper() if m_grp else None
        if not grp_code:
            if "dealer" in q: grp_code = "Z001"
            elif "institutional" in q: grp_code = "Z004"
            elif "fleet" in q: grp_code = "Z009"
            elif "trader" in q or "retailer" in q: grp_code = "Z015"
            elif "special" in q: grp_code = "Z010"
            elif "government" in q or "psu" in q: grp_code = "Z006"
            elif "heavy" in q or "otr" in q: grp_code = "Z007"
            elif "export" in q or "overseas" in q: grp_code = "Z003"
            elif "undertaking" in q or "stu" in q: grp_code = "Z005"
            elif "defense" in q: grp_code = "Z008"

        if grp_code:
            return {
                "db": "SAP_S4",
                "sql": (
                    'WITH BOUNDARY AS (\n'
                    '    SELECT COALESCE(MIN("invoice_date"), CURRENT_DATE) AS cutoff_date FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR"\n'
                    ')\n'
                    'SELECT \n'
                    '    COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), s."dealer_code") AS customer_name,\n'
                    '    s."dealer_code" AS customer_code,\n'
                    '    tm."NAME" AS territory_name,\n'
                    '    rm."region_name" AS region_name,\n'
                    '    ROUND(SUM(COALESCE(s."invoice_value", 0)) / 10000000.0, 4) AS sales_value_cr,\n'
                    '    ROUND(SUM(COALESCE(s."Tyre_Quantity", 0)), 0) AS total_units\n'
                    'FROM (\n'
                    '    SELECT s."dealer_code", s."invoice_date", s."invoice_value", s."Tyre_Quantity", s."distribution_channel", s."indicator_cancel"\n'
                    '    FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" s, BOUNDARY b\n'
                    '    WHERE s."invoice_date" >= \'2026-01-01\' AND s."invoice_date" < b.cutoff_date\n'
                    '    UNION ALL\n'
                    '    SELECT cs."dealer_code", cs."invoice_date", cs."invoice_value", cs."Tyre_Quantity", cs."distribution_channel", cs."indicator_cancel"\n'
                    '    FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" cs, BOUNDARY b\n'
                    '    WHERE cs."invoice_date" >= b.cutoff_date\n'
                    ') s\n'
                    'JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm \n'
                    '    ON LTRIM(s."dealer_code", \'0\') = LTRIM(cm."KUNNR", \'0\')\n'
                    'LEFT JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(tm."BZIRK") = TRIM(cm."BZIRK")\n'
                    'LEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON TRIM(rm."region_code") = TRIM(tm."REGIO")\n'
                    'WHERE s."invoice_date" IS NOT NULL\n'
                    '  AND s."distribution_channel" = \'10\'\n'
                    '  AND (s."indicator_cancel" IS NULL OR s."indicator_cancel" NOT IN (\'X\', \'Y\', \'1\'))\n'
                    '  AND (cm."KLABC" IS NULL OR cm."KLABC" <> \'X\')\n'
                    f'  AND (TRIM(cm."KTOKD") = \'{grp_code}\')\n'
                    'GROUP BY s."dealer_code", COALESCE(NULLIF(TRIM(cm."NAME1"), \'\'), NULLIF(TRIM(cm."BNAME"), \'\'), s."dealer_code"), tm."NAME", rm."region_name"\n'
                    'ORDER BY sales_value_cr DESC'
                ),
                "reasoning": f"Exact canonical drill-down for active customers in Account Group {grp_code} matching Executive Summary calculation."
            }

    return None

def session_rag_chat_controller(get_connection_func, status_callback=None):
    data       = request.json or {}
    session_id     = (data.get("session_id")     or "").strip()
    question       = (data.get("question")       or "").strip()
    history        = data.get("chat_history", [])
    user_id        = data.get("user_id")
    visit_number   = data.get("visit_number")
    client_chat_id = (data.get("chat_id") or "").strip() or None
    login_token    = data.get("login_token")
    source_chat_id = (data.get("source_chat_id") or "").strip() or None

    if status_callback:
        status_callback("start")

    if not session_id:
        return jsonify({"status":"failed","statusCode":400,
                        "message":"session_id is required"}), 400

    # if user_id:
    #     from controllers.pricing_controller import get_usage_and_limits
    #     usage_res = get_usage_and_limits(user_id)
    #     if usage_res.get('status') == 'success':
    #         queries_metric = usage_res['usage_stats']['metrics']['queries']
    #         used = queries_metric['used']
    #         total = queries_metric['total']
    #         if total != -1 and used >= total:
    #             return jsonify({"status": "error", "message": "Daily query limit exceeded based on your active plan."}), 403

    # --- FIX: Frontend might pass chat_id as session_id when navigating ---
    try:
        conn_fix = get_connection_func()
        cur_fix = _dict_cursor(conn_fix)
        cur_fix.execute("SELECT id FROM workspaces WHERE session_id = %s", (session_id,))
        if not cur_fix.fetchone():
            cur_fix.execute("SELECT session_id FROM session_chat_history WHERE chat_id = %s LIMIT 1", (session_id,))
            hr = cur_fix.fetchone()
            if hr and hr.get("session_id"):
                if not source_chat_id:
                    source_chat_id = session_id
                session_id = hr["session_id"]
    except Exception:
        pass
    finally:
        if 'cur_fix' in locals() and cur_fix: cur_fix.close()
        if 'conn_fix' in locals() and conn_fix: conn_fix.close()
    # ----------------------------------------------------------------------

    # ── Resolve active chat_id ──────────────────────────────────
    active_chat_id = None
    # User questions should never be appended to default system report (visit 1)
    force_new = str(data.get("is_new_query")).lower() == "true" or not visit_number or str(visit_number) == "1"
    effective_visit = None if force_new else visit_number
    effective_client_chat = None if force_new else client_chat_id
    if user_id:
        active_chat_id, _ = _resolve_chat_id(
            get_connection_func, session_id, user_id, source_chat_id, force_new, effective_visit, effective_client_chat
        )

    workspace_id = None
    sql_results = []
    sql_query = ""
    system_prompt = SYS
    try:
        conn = get_connection_func()
        cur = _dict_cursor(conn)

        # 1. Get workspace_id for this session
        cur.execute("SELECT id AS workspace_id FROM workspaces WHERE session_id = %s", (session_id,))
        s_row = cur.fetchone()
        if s_row and s_row.get("workspace_id"):
            workspace_id = s_row["workspace_id"]
        cur.close()
        conn.close()
    except Exception as e:
        print(f"[RAG] Session fetch error: {e}")

    # Apply fetched prompts
    system_prompt = get_prompt(workspace_id, 'rag_chat')
    if not system_prompt or not system_prompt.strip():
        system_prompt = SYS

    # Greeting
    if question and _is_greet(question):
        suggested = []
        if session_id in _CACHE:
            chunks, _, _, _ = _CACHE[session_id]
            sample = _build_combined_suggest_context(chunks, max_chars=12000)
            res = _mistral(
                "Respond ONLY in valid JSON.",
                f"Available business context:\n{sample}\n\n"
                "Generate exactly 5 concise (around 7 to 12 words — not too short, not too long) investigative '5W' Critical Insight questions ('Answers, not just dashboards') "
                "covering Why did it happen, Where did it start, What happens next, Who is affected, and What should we do. "
                "Every question MUST start with Why, Where, What, or Who. "
                'Return ONLY: {"suggested_questions":["Why ...?","Where ...?","What ...?","Who ...?","What ...?"]}'
            )
            if res: suggested = res.get("suggested_questions", [])
        return jsonify({
            "status":"success","statusCode":200,
            "answer":"Hi! I'm your advanced business intelligence assistant. I have full access to your session databases. Ask me anything about your business data!",
            "follow_up_questions": suggested,
            "chat_id": active_chat_id
        }), 200

    # Email Action Handler
    if question and is_email_action_request(question):
        email_res = execute_email_action(
            question,
            session_id=session_id,
            user_id=int(user_id) if user_id else 1,
            get_connection_func=get_connection_func
        )
        email_res["visit_number"] = visit_number
        return jsonify(email_res), 200

    # Customer Churn & Last 3 Months Dealer Behaviour Fast Handler
    try:
        from controllers.dealer_churn_controller import is_customer_churn_question, answer_customer_churn_chat
        if question and is_customer_churn_question(question):
            if status_callback:
                status_callback("analyzing")
            churn_res = answer_customer_churn_chat(
                get_connection_func,
                session_id,
                user_id=user_id,
                question=question,
                status_callback=status_callback,
            )
            if len(churn_res) == 4:
                churn_ans, churn_follow_ups, churn_sql, churn_vis = churn_res
            elif len(churn_res) == 3:
                churn_ans, churn_follow_ups, churn_sql = churn_res
                churn_vis = []
            else:
                churn_ans, churn_follow_ups = churn_res
                churn_sql = ""
                churn_vis = []
            if churn_sql:
                print(f"[SQL_GEN] db: SAP_S4 | sql: {churn_sql}", flush=True)
            _advance_turn(session_id)
            actual_visit = _save_history(
                get_connection_func,
                session_id,
                user_id,
                question,
                churn_ans,
                churn_follow_ups,
                "customer_churn",
                "answer",
                login_token=login_token,
                visualizations=churn_vis,
                chat_id=active_chat_id,
                generated_sql=churn_sql,
                visit_number=visit_number,
                force_new=force_new,
            )
            return jsonify({
                "status": "success",
                "statusCode": 200,
                "answer": churn_ans,
                "follow_up_questions": churn_follow_ups,
                "visualizations": churn_vis,
                "sql_query": churn_sql,
                "chat_id": active_chat_id,
                "visit_number": actual_visit,
                "intent": "customer_churn",
            }), 200
    except Exception as churn_err:
        print(f"[RAG Chat] Customer Churn fast-path note: {churn_err}", flush=True)

    # Build/get store
    try:
        all_chunks, bm25_idx, col = _build_store(session_id, get_connection_func)
    except Exception as e:
        return jsonify({"status":"error","statusCode":500,
                        "message":f"Store error: {e}"}), 500

    if not all_chunks:
        return jsonify({"status":"no_data","statusCode":200,
                        "session_id":session_id,
                        "message":"No data found for this session."}), 200

    # Suggest mode
    if not question:
        sample = _build_combined_suggest_context(all_chunks, max_chars=24000)
        _default_tpl = get_prompt(workspace_id, 'rag_chat_default') or DEFAULT_DEFAULT_TPL
        _default_msg = (
            _default_tpl
            .replace('{sample}', sample)
            .replace('{len_chunks}', str(len(all_chunks)))
        )
        res = _mistral(system_prompt, _default_msg)
        if not res:
            return jsonify({"status":"error","statusCode":500,"message":"LLM failed"}), 500
        return jsonify({
            "status":              "success",
            "statusCode":          200,
            "suggested_questions": res.get("suggested_questions",[]),
            "chat_id":             active_chat_id
        }), 200

    # Understand + Retrieve
    if status_callback:
        status_callback("analyzing")
    understanding = _understand(question, all_chunks)
    context       = _retrieve(all_chunks, bm25_idx, col, question, understanding)
    hist          = _history(history)
    print(f"[RAG] intent={understanding['intent']} tables={understanding['table_hints']} entities={understanding['entities']}")

    # NEW ARCHITECTURE: INTENT ROUTER 
    intent = classify_intent(question, workspace_id, get_connection_func())
    print(f"[RAG] Router classified intent: {intent}")
    if status_callback:
        status_callback("retrieving", intent=intent)
    context = ""

    if intent == "HYBRID":
        print("[RAG] HYBRID query detected! AQL/SQL First Then RAG...")
        schema_chunks = [c["text"] for c in all_chunks if c["kind"] in ("schema", "count")]
        schema_context = "\n".join(schema_chunks)
        # 1. AQL First: run execute_hybrid to get specific entity filter
        hybrid_entities = execute_hybrid(question, get_connection_func, schema_context)
        if hybrid_entities:
            print(f"[RAG] Hybrid found targeted entities: {hybrid_entities[:10]}")
            # Inject these entities so Vector Search focuses heavily on them
            understanding["entities"].extend(hybrid_entities)
            
        # 2. Then RAG
        context = _retrieve(all_chunks, bm25_idx, col, question, understanding)

    elif intent == "INSIGHT":
        print("[RAG] INSIGHT query detected! Standard RAG...")
        context = _retrieve(all_chunks, bm25_idx, col, question, understanding)

    # ─────────────────────────────────────────────
    # TEXT-TO-SQL (Bypass VectorDB for aggregations)
    # ─────────────────────────────────────────────
    if intent == "AGGREGATION":
        print(" Bypassing VectorDB. Routing to Structured Database (SQL/AQL)...")

        # Guard: Check for unconstrained heavy multi-dimensional or actual vs plan queries across all history
        if _is_unbounded_heavy_comparison(question):
            print(f"[GUARD] Unbounded heavy comparison detected for question: '{question}' — generating dynamic LLM response & suggestions.")
            
            _guard_sys = (
                "You are an expert enterprise business intelligence advisor. "
                "The user asked an analytical question that requires aggregating massive enterprise transactional data "
                "across multiple dimensions (e.g. regions, territories, categories, products, months) across all historical years without any time constraint. "
                "State politely, clearly, and concisely in 2 sentences that the data volume across all historical years is too large to process, "
                "and ask them to specify a time filter (such as a specific fiscal year, recent months, or a quarter). "
                "Provide 3 tailored, highly relevant follow-up questions specifically adapted to the user's exact business question with concrete time periods "
                "(e.g., 'for FY 2024', 'for last 6 months', 'for current year', etc.).\n"
                "Respond ONLY in valid JSON matching this exact structure:\n"
                "{\n"
                '  "message": "Polite explanation and request for time filter...",\n'
                '  "suggestions": ["Follow-up question 1 with time filter", "Follow-up question 2 with time filter", "Follow-up question 3 with time filter"]\n'
                "}"
            )
            _guard_user = f"User Question: \"{question}\""
            _guard_res = _mistral(_guard_sys, _guard_user, temperature=0.2)

            if _guard_res and isinstance(_guard_res, dict) and _guard_res.get("message"):
                _heavy_msg = _guard_res.get("message")
                raw_sug = _guard_res.get("suggestions", [])
                fuq = [str(s) for s in raw_sug if s]
            else:
                _heavy_msg = (
                    "The data volume is too high to generate an all-time report across all regions, territories, and product categories.\n\n"
                    "Please specify a time range or period in your question, such as:\n"
                    "- **\"for 2024\"** (or **\"for FY 2024\"**)\n"
                    "- **\"for last 6 months\"**\n"
                    "- **\"for current year\"**"
                )
                fuq = [
                    f"{question.rstrip('.')} for 2024",
                    f"{question.rstrip('.')} for last 6 months",
                    f"{question.rstrip('.')} for current year"
                ]

            _advance_turn(session_id)
            actual_visit = _save_history(
                get_connection_func, session_id, user_id,
                question, _heavy_msg, fuq, understanding.get("intent", "AGGREGATION"), "answer",
                login_token=login_token, visualizations=[], chat_id=active_chat_id,
                visit_number=visit_number, force_new=force_new
            )
            return jsonify({
                "status":              "success",
                "statusCode":          200,
                "answer":              _heavy_msg,
                "sql_query":           "",
                "follow_up_questions": fuq,
                "visualizations":      [],
                "chat_id":             active_chat_id,
                "visit_number":        actual_visit
            }), 200
        schema_chunks = [c["text"] for c in all_chunks if c["kind"] in ("schema", "count")]
        schema_context = "\n".join(schema_chunks)

        # ─────────────────────────────────────────────
        # 1. CANONICALIZATION STEP
        # ─────────────────────────────────────────────
        canon_sys = get_prompt(workspace_id, 'canonicalization')
        if not canon_sys or not canon_sys.strip():
            canon_sys = DEFAULT_CANON_SYS
        canon_json = _mistral(canon_sys, f"Natural Language Question: {question}", temperature=0.0)
        canonical_query_str = json.dumps(canon_json, indent=2) if canon_json else f'{{"raw_question": "{question}"}}'
        print(f"[CANONICAL_QUERY] {canonical_query_str}")

        # ─────────────────────────────────────────────
        # 2. SQL GENERATION STEP
        # ─────────────────────────────────────────────
        sql_sys = get_prompt(workspace_id, 'sql_generation')
        if not sql_sys or not sql_sys.strip():
            sql_sys = DEFAULT_SQL_SYS

        now_dt = datetime.datetime.now()
        current_ymonth = now_dt.strftime("%Y%m")
        current_month_name = now_dt.strftime("%B %Y")

        sql_user = f"Schemas available:\n{schema_context}\n\nOriginal Question: {question}\n\nCanonical Query (Structured Intent):\n{canonical_query_str}"
        if "SAP_S4" in schema_context or "ZPVF_" in schema_context:
            sql_user += (
                f"\n\nCRITICAL SAP SALES FACT & MASTER DATA RULES (Datasphere Zsales_test Official Benchmark Specification):\n"
                f"1. TRANSACTIONAL SALES FACT ARCHITECTURE:\n"
                f"   - FOR HISTORICAL MONTHS / CLOSED PERIODS (e.g. September 2026, August 2026, or earlier):\n"
                f"     100% of data is fully reconciled and archived in 'ZPVF_SD_SalesHistory_01_TR'. Query DIRECTLY from 'ZPVF_SD_SalesHistory_01_TR' alone using the user's date condition (e.g. for September 2026: \"invoice_date\" >= '2026-09-01' AND \"invoice_date\" < '2026-10-01'). Do NOT union CurrentSales for closed historical months.\n"
                f"   - FOR ACTIVE CURRENT ROLLING PERIODS (October 2026, November 2026, or Full Year):\n"
                f"     Data spans across both 'ZPVF_SD_SalesHistory_01_TR' and 'ZPVF_SD_CurrentSales_01_TR'. Combine BOTH views using UNION ALL with the user's exact requested date range (do NOT hardcode internal cutoff dates):\n"
                f"     (\n"
                f"         SELECT \"volume\", \"ndp_value\", \"invoice_value\", \"Tyre_Quantity\", \"dealer_code\", \"invoice_number\", \"plant\", \"FKART\", \"distribution_channel\", \"indicator_cancel\", \"invoice_date\", \"SKU\"\n"
                f"         FROM \"SAP_S4\".\"ZPVF_SD_SalesHistory_01_TR\"\n"
                f"         WHERE (\"distribution_channel\" = '10' OR \"distribution_channel\" = 10)\n"
                f"           AND (COALESCE(\"indicator_cancel\", '') <> 'X')\n"
                f"           AND <user_date_filter>\n"
                f"         UNION ALL\n"
                f"         SELECT \"volume\", \"ndp_value\", \"invoice_value\", \"Tyre_Quantity\", \"dealer_code\", \"invoice_number\", \"plant\", \"FKART\", \"distribution_channel\", \"indicator_cancel\", \"invoice_date\", \"SKU\"\n"
                f"         FROM \"SAP_S4\".\"ZPVF_SD_CurrentSales_01_TR\"\n"
                f"         WHERE (\"distribution_channel\" = '10' OR \"distribution_channel\" = 10)\n"
                f"           AND (COALESCE(\"indicator_cancel\", '') <> 'X')\n"
                f"           AND <user_date_filter>\n"
                f"     ) fact\n"
                f"   - NEVER substitute or hijack the requested month. If the user asks for September, query September. If the user asks for October, query October.\n"
                f"2. MANDATORY CUSTOMER MASTER FILTER (EXACT DATASPHERE BENCHMARK SPECIFICATION):\n"
                f"   - Official SAP Analytics (Zsales_test) requires joining Customer Master on LTRIM and excluding scrap/test accounts (COALESCE(cm.KLABC, '') <> 'X').\n"
                f"   - When querying total or aggregate sales metrics (volume, NDP value, invoice value, tyre quantity):\n"
                f"     INNER JOIN \"SAP_S4\".\"ZIVF_CustomerMaster_01_MD\" cm ON LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.\"KUNNR\", '0')\n"
                f"     WHERE COALESCE(cm.\"KLABC\", '') <> 'X'\n"
                f"3. STANDARD MEASURES & DEFAULTS (APPLY TO ALL QUERIES):\n"
                f"   - ALWAYS FINANCIAL YEAR (NEVER CALENDAR YEAR): Whenever the user mentions ANY year (e.g. '2026', '2025', '2024', even without saying 'FY'), ALWAYS use da.\"FIN_YEAR\" = '2026' from \"SAP_S4\".\"ZITR_DayAttribute_01_TR\" (NEVER use '2026-01-01' to '2026-12-31' or YEAR(\"invoice_date\")).\n"
                f"   - SKU / MATERIAL-LEVEL QUERIES: Whenever querying at SKU or Material level, ALWAYS remove Non-Tyre SKUs using: UPPER(TRIM(fact.\"Tyre_YN\")) = 'YES' AND TRIM(fact.\"SKU\") LIKE '1%'.\n"
                f"   - CANCELLED INVOICES: Always exclude cancelled invoices via COALESCE(fact.\"indicator_cancel\", '') <> 'X' AND NOT EXISTS (SELECT 1 FROM \"SAP_S4\".\"ZPVF_SD_CancelledSalesInvoice_01_TR\" c WHERE c.\"invoice_number\" = fact.\"invoice_number\" AND c.\"plant\" = fact.\"plant\" AND c.\"FKART\" = fact.\"FKART\").\n"
                f"   - Default Distribution Channel: fact.\"distribution_channel\" IN ('10', '50') (with LAND1 rule).\n"
                f"   - Sales Revenue / NDP Value / Actual Sales Value: COALESCE(SUM(fact.\"ndp_value\"), 0).\n"
                f"   - Sales Volume: COALESCE(SUM(fact.\"volume\"), 0).\n"
                f"   - Invoice Value: COALESCE(SUM(fact.\"invoice_value\"), 0).\n"
                f"   - Tyre Quantity: COALESCE(SUM(fact.\"Tyre_Quantity\"), 0).\n"
                f"4. MARKET SEGMENT CLASSIFICATION (DOMESTIC SALES VALUE ACHIEVEMENT):\n"
                f"   - 2/3 Wheelers: CAT_CODE IN ('B1', 'H1', 'S1') OR UPPER(TRIM(CAT_DESC)) IN ('MOTOR', '3WH', 'SCOOTER', 'MOTOR CYCLE', '3 WHEELER').\n"
                f"   - 4 Wheelers: All other categories (TBR, PCR, LCV, Farm, OTR, etc.).\n"
                f"   - Total Replacement: Sum of 4 Wheelers + 2/3 Wheelers (distribution_channel = '10').\n"
                f"5. Official Connecting Keys Hierarchy:\n"
                f"   1. Sales Data -> SKU Master: TRIM(sk.MATNR) = TRIM(fact.\"SKU\")\n"
                f"   2. SKU Master -> Category Master: TRIM(cat.CAT_CODE) = TRIM(sk.CAT_CODE)\n"
                f"   3. Sales Data -> Customer Master: LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.\"KUNNR\", '0')\n"
                f"   4. Customer Master -> Territory Master: TRIM(tm.BZIRK) = TRIM(cm.BZIRK)\n"
                f"   5. Territory Master -> Region Master: TRIM(rm.\"region_code\") = TRIM(tm.REGIO)\n"
                f"   6. Region Master -> Zone Master: TRIM(zm.P_ZONE) = TRIM(rm.\"zone_code\")\n"
                f"   7. Sales Data -> Day Date: fact.\"invoice_date\" = da.\"Date_\"\n"
                "\n\nCRITICAL MANDATE FOR NAMES & DESCRIPTIONS:\n"
                "When the question asks for customers, products, categories, territories, regions, or zones, "
                "you MUST join the corresponding Master table to the point and SELECT the human-readable NAME / DESCRIPTION:\n"
                "- For Customer Name: ALWAYS join (fact.\"dealer_code\" = cm.KUNNR OR LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.KUNNR, '0')) and SELECT COALESCE(NULLIF(TRIM(cm.NAME1), ''), NULLIF(TRIM(cm.BNAME), ''), fact.\"dealer_code\") AS customer_name, fact.\"dealer_code\" AS customer_code.\n"
                "- For Product/SKU: Join fact.\"SKU\" = sk.MATNR and SELECT COALESCE(sk.MAKTX, sk.PROD_TITLE, fact.\"SKU\") AS product_name, fact.\"SKU\" AS sku_code, sk.BRAND.\n"
                "- For Category: Use INNER JOIN ZIVR_SKUMaster_01_TR sk ON TRIM(sk.\"MATNR\") = TRIM(fact.\"SKU\") and INNER JOIN ZIVF_CategoryMaster_01_TR cat ON TRIM(cat.\"CAT_CODE\") = TRIM(sk.\"CAT_CODE\"), SELECT TRIM(cat.\"REP_CAT\") AS category_name, GROUP BY TRIM(cat.\"REP_CAT\"), and filter out non-tyre/empty categories: cat.\"CAT_CODE\" NOT IN ('TR', 'NT', 'AL') AND cat.\"REP_CAT\" IS NOT NULL AND TRIM(cat.\"REP_CAT\") <> '' AND TRIM(cat.\"REP_CAT\") <> '0'. (When comparing periods across CTEs by category, join on category_name / REP_CAT.)\n"
                "- For Territory/Region/Zone: SELECT tm.NAME AS territory_name, tm.BZIRK AS territory_code, rm.\"region_name\", rm.\"region_code\", zm.NAME AS zone_name.\n"
                "ALWAYS select BOTH the human-readable Name (for UI display) AND the Code (for safe JOINs across CTEs/subqueries)!\n"
                "- STRICT CTE JOIN & PCT RULES:\n"
                "  * When comparing periods across CTEs per customer/dealer/product (e.g. FULL OUTER JOIN nov vs oct), ALWAYS GROUP BY and JOIN on the normalized CODE (LTRIM(fact.\"dealer_code\", '0') or TRIM(fact.\"SKU\")) — NEVER join on customer_name or product_name (which causes duplicate many-to-many rows and inflated totals!), and ALWAYS SELECT COALESCE(a.customer_name, b.customer_name) AS customer_name and COALESCE(a.dealer_code, b.dealer_code) AS dealer_code in the outer SELECT.\n"
                "  * NEVER confuse fact.\"volume\" (Sales Volume) with fact.\"Tyre_Quantity\" (Tyre Units) — keep them as distinct columns.\n"
                "  * For percentage change across periods, use CASE WHEN COALESCE(prior_val, 0) = 0 THEN NULL ELSE ROUND((curr_val - prior_val) * 100.0 / prior_val, 2) END — NEVER use COALESCE(prior_val, 1)!\n"
                "- STRICT QUARTERLY & \"LAST 3 QUARTERS\" RULES:\n"
                "  * JK Tyre uses Financial Year (Apr-Mar) quarters in ZITR_DayAttribute_01_TR: da.\"QTR\" stores SINGLE-DIGIT STRINGS '1', '2', '3', '4' (NEVER 'Q1', 'Q2', 'Q3', 'Q4'!): '1' = Q1 (Apr-Jun), '2' = Q2 (Jul-Sep), '3' = Q3 (Oct-Dec), '4' = Q4 (Jan-Mar).\n"
                "  * ALWAYS filter by da.\"FIN_YEAR\" = '2026' (or the requested FY) so quarters from 2024/2025 are not mixed together!\n"
                "  * NEVER split two different quarters into separate CTEs and join on `curr.quarter = prev.quarter` (different quarters have different QTR numbers, causing 0 matches and fake -100% drops!).\n"
                "  * For \"last 3 quarters\" (e.g. FY 2026 Q1 Apr-Jun, Q2 Jul-Sep, Q3 Oct-Dec till date) and \"decreasing/declining performance over last 3 quarters\":\n"
                "    1. Aggregate in ONE single CTE per dealer_code across the 3 quarters using conditional SUM(CASE WHEN da.\"QTR\" = '1' ... END) columns (q1_sales, q2_sales, q3_sales and q1_qty, q2_qty, q3_qty) from SalesHistory UNION ALL CurrentSales joined with ZITR_DayAttribute_01_TR (WHERE da.\"FIN_YEAR\" = '2026' AND da.\"QTR\" IN ('1', '2', '3')).\n"
                "    2. Use COALESCE(q2_sales, 0) and COALESCE(q3_sales, 0) so zero-sale quarters are not NULL, and filter: COALESCE(q1_sales, 0) > 0 AND COALESCE(q2_sales, 0) < COALESCE(q1_sales, 0) AND COALESCE(q3_sales, 0) < COALESCE(q2_sales, 0), ordered by pct_change ASC (or (COALESCE(q3_sales, 0) - COALESCE(q1_sales, 0)) ASC).\n"
                "    3. Explicitly note in the answer if the latest quarter (e.g. Q3 Oct-Dec) is ongoing till date.\n\n"
                "CRITICAL RULES FOR ACTUAL VS TARGET / PLAN COMPARISONS:\n"
                "1. TARGET-ONLY QUERIES (NO ACTUAL SALES REQUESTED):\n"
                "   - If the user asks for target, sales plan, target revenue, or plan value:\n"
                "     DO NOT create an actual_sales CTE! Query ONLY 'ZIVF_SD_Sales_Plan_Target_01_TR' directly:\n"
                "     * Standard Target / Plan Value: SELECT COALESCE(SUM(COALESCE(tgt.PLAN_VALUE, 0)), 0) AS target_sales_value FROM \"SAP_S4\".\"ZIVF_SD_Sales_Plan_Target_01_TR\" tgt WHERE CAST(tgt.YMONTH AS VARCHAR) = '202607';\n"
                "     * Standard Target / Plan Qty: SELECT COALESCE(SUM(COALESCE(tgt.ORG_PLAN, 0)), 0) AS target_sales_qty FROM \"SAP_S4\".\"ZIVF_SD_Sales_Plan_Target_01_TR\" tgt WHERE CAST(tgt.YMONTH AS VARCHAR) = '202607';\n"
                "     * ONLY IF user explicitly mentions 'revised' (e.g. 'Revised Plan', 'Revised Target'): SUM(COALESCE(NULLIF(tgt.REV_PLAN_VAL, 0), tgt.PLAN_VALUE, 0)), SUM(COALESCE(NULLIF(tgt.REV_PLAN, 0), tgt.ORG_PLAN, 0)).\n"
                "2. TARGET VS ACTUAL COMPARISON & ACHIEVEMENT QUERIES:\n"
                "   - In Domestic Sales Achievement, Actual Sales Value is ALWAYS fact.\"ndp_value\" (Net Distributor Price), NOT gross invoice_value!\n"
                "   - Standard Target is SUM(COALESCE(tgt.PLAN_VALUE, 0)) (use REV_PLAN_VAL ONLY if user explicitly asks for 'revised').\n"
                "   - % Achievement = (actual_ndp_value / NULLIF(target_value, 0)) * 100.\n"
                "   - For overall comparison without GROUP BY, use scalar subqueries on FROM DUMMY:\n"
                "     SELECT\n"
                "       (SELECT COALESCE(SUM(fact.\"ndp_value\"), 0) FROM \"SAP_S4\".\"ZPVF_SD_SalesHistory_01_TR\" fact INNER JOIN \"SAP_S4\".\"ZIVF_CustomerMaster_01_MD\" cm ON LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.\"KUNNR\", '0') WHERE fact.\"distribution_channel\" = '10' AND COALESCE(fact.\"indicator_cancel\", '') <> 'X' AND COALESCE(cm.\"KLABC\", '') <> 'X' AND ...) AS actual_sales_value,\n"
                "       (SELECT COALESCE(SUM(fact.\"Tyre_Quantity\"), 0) FROM \"SAP_S4\".\"ZPVF_SD_SalesHistory_01_TR\" fact INNER JOIN \"SAP_S4\".\"ZIVF_CustomerMaster_01_MD\" cm ON LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.\"KUNNR\", '0') WHERE fact.\"distribution_channel\" = '10' AND COALESCE(fact.\"indicator_cancel\", '') <> 'X' AND COALESCE(cm.\"KLABC\", '') <> 'X' AND ...) AS actual_sales_qty,\n"
                "       (SELECT COALESCE(SUM(COALESCE(tgt.PLAN_VALUE, 0)), 0) FROM \"SAP_S4\".\"ZIVF_SD_Sales_Plan_Target_01_TR\" tgt WHERE ...) AS target_sales_value,\n"
                "       (SELECT COALESCE(SUM(COALESCE(tgt.ORG_PLAN, 0)), 0) FROM \"SAP_S4\".\"ZIVF_SD_Sales_Plan_Target_01_TR\" tgt WHERE ...) AS target_sales_qty\n"
                "     FROM DUMMY;\n"
                "   - For grouped comparisons (by Zone, Region, Territory), ALWAYS use FULL OUTER JOIN with target_plans as primary:\n"
                "     FROM target_plans t FULL OUTER JOIN actual_sales a ON t.zone_name = a.zone_name\n"
                "     and in SELECT and WHERE, use COALESCE(t.zone_name, a.zone_name)! NEVER use actual_sales LEFT JOIN target_plans!\n"
                "     CRITICAL: DO NOT return 'Unknown' or 'UNK' zones! Always filter: zm.NAME IS NOT NULL AND UPPER(TRIM(zm.NAME)) NOT LIKE '%UNKNOWN%'. Only report official corporate zones (NORTH, WEST, CENTRAL, EAST, SOUTH, SOUTH - II, NEPAL).\n"
                "3. TARGET VIEW 'ZIVF_SD_Sales_Plan_Target_01_TR' RULES:\n"
                "   - Target view ALREADY has 'YMONTH' directly on the view! NEVER join 'ZITR_DayAttribute_01_TR' to the target view (Cartesian blow-up)!\n"
                "   - In YMONTH filter: for a single month use CAST(tgt.YMONTH AS VARCHAR) = '202607'. For a Financial Year (e.g. 'FY 2026', '2026'), NEVER use LIKE '2026%' (that is Jan-Dec calendar year!). ALWAYS use: CAST(tgt.YMONTH AS VARCHAR) IN (SELECT DISTINCT CAST(\"REP_MONTH\" AS VARCHAR) FROM \"SAP_S4\".\"ZITR_DayAttribute_01_TR\" WHERE \"FIN_YEAR\" = '2026').\n"
                "4. 2026 ACTUAL SALES FACT VIEW:\n"
                "   - Note: Recent/rolling-month invoices (e.g. 2026-04 onwards) exist in 'ZPVF_SD_CurrentSales_01_TR'. For historical periods use 'ZPVF_SD_SalesHistory_01_TR'. If querying 2026 actual sales and unsure, combine with UNION ALL.\n"
                "5. TARGET VS ACTUAL GRAIN & FILTER RULES:\n"
                "   - ZONE (North Zone, West Zone, South Zone, East Zone):\n"
                "     * In ZIVF_ZoneMaster_01_TR, zm.NAME is 'NORTH', 'WEST', 'SOUTH', 'EAST', 'CENTRAL' (WITHOUT 'Zone'!) and zm.P_ZONE is 'NZ', 'WZ', 'SZ', 'EZ', 'CZ'.\n"
                "     * Filter: (UPPER(TRIM(zm.NAME)) = 'NORTH' OR tm.P_ZONE = 'NZ').\n"
                "     * Group CTEs ONLY by zm.NAME AS zone_name (or tm.P_ZONE). NEVER group by region when answering a Zone question!\n"
                "     * In actual_sales: JOIN CustomerMaster cm, TerritoryMaster tm ON cm.BZIRK = tm.BZIRK, ZoneMaster zm ON tm.P_ZONE = zm.P_ZONE WHERE zm.NAME IS NOT NULL AND UPPER(TRIM(zm.NAME)) NOT LIKE '%UNKNOWN%'.\n"
                "     * In target_plans: JOIN TerritoryMaster tm ON tgt.TERR_CODE = tm.BZIRK, ZoneMaster zm ON tm.P_ZONE = zm.P_ZONE WHERE zm.NAME IS NOT NULL AND UPPER(TRIM(zm.NAME)) NOT LIKE '%UNKNOWN%'.\n"
                "     * Outer Query: FROM target_plans t FULL OUTER JOIN actual_sales a ON t.zone_name = a.zone_name.\n"
                "   - REGION (e.g. Jaipur Region):\n"
                "     * In target_plans: JOIN TerritoryMaster tm ON tgt.TERR_CODE = tm.BZIRK, JOIN RegionMaster rm ON tm.REGIO = rm.\"region_code\". Filter: UPPER(TRIM(rm.\"region_name\")) LIKE '%JAIPUR%'.\n"
                "     * In actual_sales: JOIN CustomerMaster cm, TerritoryMaster tm ON cm.BZIRK = tm.BZIRK, RegionMaster rm ON tm.REGIO = rm.\"region_code\". Filter: UPPER(TRIM(rm.\"region_name\")) LIKE '%JAIPUR%'.\n"
                "     * Group CTEs by rm.\"region_name\". Join: FROM target_plans t FULL OUTER JOIN actual_sales a ON t.region_name = a.region_name.\n"
                "   - TERRITORY (e.g. Territory 1101, Territory 1102):\n"
                "     * IN ACTUAL_SALES: Filter cm.BZIRK = '1101' on Customer Master.\n"
                "     * IN TARGET_PLANS: Filter tgt.TERR_CODE = '1101'.\n"
                "   - TIME PERIOD FILTERING:\n"
                "     * Specific Month (e.g. July 2026): in actual_sales filter \"invoice_date\" IN (SELECT da.\"Date_\" FROM \"SAP_S4\".\"ZITR_DayAttribute_01_TR\" da WHERE da.\"REP_MONTH\" = '202607'). In target_plans filter CAST(tgt.YMONTH AS VARCHAR) = '202607'.\n"
                "     * Full Year (e.g. 2025): in actual_sales filter \"invoice_date\" IN (SELECT da.\"Date_\" FROM \"SAP_S4\".\"ZITR_DayAttribute_01_TR\" da WHERE da.\"FIN_YEAR\" = '2025'). In target_plans filter CAST(tgt.YMONTH AS VARCHAR) LIKE '2025%'.\n"
            )
        else:
            sql_user += "\n\nCRITICAL FINAL RULE: NEVER SELECT or GROUP BY `customer_master.KUNNR` or any other dimension's Primary Key! You MUST SELECT and GROUP BY the Fact Table's Foreign Key (e.g. `sales_data.customer`) instead. Selecting dimension keys causes unmatched rows to lump together as NULLs."
        schema_grounding, col_to_tables = _build_schema_grounding(schema_chunks)
        table_cols_map = _parse_schema_chunks(schema_chunks)
        if schema_grounding:
            sql_user += f"\n\n{schema_grounding}"

        # Business schema map: pin product attributes to the correct dimension
        # table/join key, map words→columns, and drill down hierarchies. This is
        # what makes "tyre categories" (=> construction within Tyre) and "vehicle"
        # (=> `vehicle type`, not CATEGORY) resolve correctly and without fan-out.
        try:
            biz = _build_business_map(table_cols_map, workspace_id)
            biz_prompt = _business_prompt(biz)
            # [PATCH] Geography chain is resolved and injected separately —
            # region/zone are never part of DIMENSIONS or biz_prompt.
            geo_prompt = _build_geography_prompt(table_cols_map)
            if biz_prompt:
                sql_user += f"\n\n{biz_prompt}"
                print(f"[BIZMAP] fact={biz['fact']} measure={biz['measure']} "
                      f"dims={[(d['label'], d['table']) for d in biz['dims']]} "
                      f"levels={biz['levels']}")
            if geo_prompt:
                sql_user += geo_prompt
                print("[GEOMAP] geography chain injected")

            values_by_col = _parse_value_index(schema_chunks)
            drill = _detect_drilldown(question, values_by_col, biz)
            if drill:
                want_breakdown = bool(_RANK_OR_BREAKDOWN_RE.search(question))
                sql_user += _drilldown_hint(drill, want_breakdown, biz)
                _f = drill["filter"]; _g = drill.get("group")
                print(f"[DRILLDOWN] filter {_f[0]}.{_f[1]}='{_f[2]}'"
                      + (f" -> group by {_g[0]}.{_g[1]}" if (_g and want_breakdown) else " (filter only)"))
            else:
                gh = _grouping_hint(question, biz)
                if gh:
                    sql_user += gh
                    print(f"[GROUPBY] {[ (c,p) for (_t,c,p) in _detect_group_columns(question, biz)]}")
        except Exception as _e:
            print(f"[BIZMAP] skipped: {_e}")

        # Check for direct canonical Section 5 Customer Churn & Inactivity Risk queries
        canonical_churn_sql = _resolve_canonical_churn_sql(question)
        if canonical_churn_sql:
            print(f"[CANONICAL_CHURN] Handled via direct canonical SQL for: '{question}'")
            sql_json = canonical_churn_sql
        else:
            sql_json = _mistral(sql_sys, sql_user, temperature=0.0)
        print(f"[DEBUG SQL JSON] {sql_json}")

        # Local LLM fallbacks (Mistral sometimes nests inside 'query' or uses uppercase)
        if isinstance(sql_json, dict):
            if "query" in sql_json and isinstance(sql_json["query"], dict) and "sql" in sql_json["query"]:
                sql_json["sql"] = sql_json["query"]["sql"]
            if "SQL" in sql_json and "sql" not in sql_json:
                sql_json["sql"] = sql_json["SQL"]

        # ── Deterministic pre-execution guard ──────────────────────────────
        # The model sometimes attributes a column to the wrong base table
        # (e.g. `invoice`.`construction`), which fails at execution with 1054.
        # Catch it statically against the real schema and force a correction
        # BEFORE touching the database, so the first DB attempt is already right.
        if not canonical_churn_sql:
            for _v in range(2):
                cand_sql = (sql_json or {}).get("sql", "") if isinstance(sql_json, dict) else ""
                if not cand_sql:
                    break
                cand_sql = _auto_fix_hana_sql_columns(cand_sql)
                sql_json["sql"] = cand_sql
                violations = _validate_column_refs(cand_sql, table_cols_map)
                if not violations:
                    break
                print(f"[SQL_VALIDATE] wrong-table column refs {violations} — regenerating before execution")
                fix_user = (
                    sql_user
                    + "\n\nPREVIOUS SQL:\n" + cand_sql
                    + "\n\n" + _column_ref_correction(violations, col_to_tables)
                )
                sql_json = _mistral(sql_sys, fix_user, temperature=0.0)

        # Track failures so we never fall through to an empty-context LLM answer.
        agg_sql_error = None
        sql_results = []
        sql_query = None
        exec_duration = None

        if sql_json and sql_json.get("sql"):
            target_db = sql_json.get("db", "").strip()
            
            # Fallback: Extract DB from schema_context if the LLM forgot to include it
            if not target_db:
                m_db = re.search(r'db:([a-zA-Z0-9_]+)', schema_context)
                if m_db:
                    target_db = m_db.group(1)

            sql_query = sql_json.get("sql", "").strip()
            print(f"[SQL_GEN] db: {target_db} | sql: {sql_query}")

            conn_sql = cur_sql = None
            tunnel = None
            is_hana = False
            sql_results = []
            try:
                # 1. Check if session has SAP HANA connection
                try:
                    from controllers.dashboard_visuals import get_sap_connection_for_session
                    temp_conn = get_connection_func()
                    hana_conn, tunnel, effective_schema = get_sap_connection_for_session(temp_conn, session_id, user_id)
                    try:
                        temp_conn.close()
                    except Exception:
                        pass

                    if hana_conn:
                        conn_sql = hana_conn
                        cur_sql = conn_sql.cursor()
                        is_hana = True
                        print(f"[SQL_GEN] Successfully connected to SAP HANA (schema={effective_schema}).")
                        # Authoritative schema for SAP S/4HANA views is 'SAP_S4'
                        clean_schema = "SAP_S4"
                        if effective_schema and "#" not in str(effective_schema):
                            clean_schema = str(effective_schema).strip()
                        try:
                            cur_sql.execute(f'SET SCHEMA "{clean_schema}"')
                            print(f"[SQL_GEN] Active SAP HANA schema set to: {clean_schema}")
                        except Exception as se:
                            print(f"[SQL_GEN] Error setting HANA schema {clean_schema}: {se}")
                except Exception as he:
                    print(f"[SQL_GEN] SAP HANA connection attempt failed: {he}")
                    is_hana = False

                if not is_hana:
                    # Determine connection
                    if not target_db:
                        conn_sql = get_connection_func()
                        cur_sql = _dict_cursor(conn_sql)
                    else:
                        try:
                            conn_sql = mysql.connector.connect(
                                host=MYSQL_CONFIG["host"], port=MYSQL_CONFIG["port"],
                                user=MYSQL_CONFIG["user"], password=MYSQL_CONFIG["password"],
                                database=target_db, connection_timeout=10)
                            cur_sql = _dict_cursor(conn_sql)
                        except Exception as e:
                            print(f"[SQL_GEN] MySQL failed, trying Postgres: {e}")
                            if PSYCOPG2_AVAILABLE:
                                temp_conn = get_connection_func()
                                temp_cur = _dict_cursor(temp_conn)
                                temp_cur.execute("SELECT credential FROM database_credential WHERE session_id=%s AND db_type IN ('postgresql', 'postgres')", (session_id,))
                                pg_rows = temp_cur.fetchall()
                                temp_cur.close()
                                temp_conn.close()
                                
                                for r in pg_rows:
                                    cred = json.loads(r["credential"]) if isinstance(r["credential"], str) else r["credential"]
                                    if cred.get("database") == target_db:
                                        conn_sql = psycopg2.connect(
                                            host=cred.get("host"), port=cred.get("port", 5432),
                                            user=cred.get("username"), password=cred.get("password"),
                                            dbname=target_db, connect_timeout=10)
                                        cur_sql = conn_sql.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                                        break
                
                if cur_sql:
                    for _attempt in range(2):
                        try:
                            run_query = sql_query
                            # Strip markdown code blocks if present
                            if "```" in run_query:
                                run_query = re.sub(r"```(?:sql)?(.*?)```", r"\1", run_query, flags=re.DOTALL).strip()
                            # Strip trailing semicolons (SAP HANA syntax error near ';')
                            run_query = run_query.rstrip("; \t\r\n")

                            if is_hana:
                                if '`' in run_query:
                                    run_query = run_query.replace('`', '"')
                                # Replace any HDI container / user schema prefix like "SAP_S4#AI_BI_EXT" with "SAP_S4"
                                run_query = re.sub(r'\"?SAP_S4#[a-zA-Z0-9_]+\"?', '"SAP_S4"', run_query, flags=re.IGNORECASE)

                                # Ensure SAP_S4 schema prefix on SAP views safely without duplicate quoting
                                for sap_v in [
                                    "ZPVF_SD_CurrentSales_01_TR", "ZPVF_SD_SalesHistory_01_TR",
                                    "ZPVF_SD_CancelledSalesInvoice_01_TR", "ZIVF_SD_Sales_Plan_Target_01_TR",
                                    "ZIVF_CustomerMaster_01_MD", "ZIVR_SKUMaster_01_TR",
                                    "ZIVF_CategoryMaster_01_TR", "ZIVF_TerritoryMaster_01_TR",
                                    "ZIVF_RegionMaster_MD_01", "ZIVF_ZoneMaster_01_TR", "ZITR_DayAttribute_01_TR"
                                ]:
                                    run_query = re.sub(
                                        rf'(?:\"?SAP_S4\"?\.)?\"?{sap_v}\"?(?!\w)',
                                        rf'"SAP_S4"."{sap_v}"',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                run_query = _auto_fix_hana_sql_columns(run_query)

                                # Automatic Column Casing & Quoting for SAP S/4HANA (Strictly case-sensitive CDS views)
                                # Map all lowercase and mixed-case columns to exact double-quoted identifiers
                                sap_col_map = {
                                    'DISTRIBUTION_CHANNEL': '"distribution_channel"',
                                    'COMPANY_CODE': '"company_code"',
                                    'INVOICE_TYPE': '"invoice_type"',
                                    'PLANT': '"plant"',
                                    'INVOICE_NUMBER': '"invoice_number"',
                                    'INVOICE_DATE': '"invoice_date"',
                                    'INDICATOR_CANCEL': '"indicator_cancel"',
                                    'DEALER_CODE': '"dealer_code"',
                                    'SHIP_TO_PARTY': '"ship_to_party"',
                                    'BATCH': '"batch"',
                                    'VOLUME': '"volume"',
                                    'NDP_VALUE': '"ndp_value"',
                                    'OLD_CODE': '"old_code"',
                                    'TOTAL_DISCOUNT': '"total_discount"',
                                    'GST': '"gst"',
                                    'INVOICE_VALUE': '"invoice_value"',
                                    'TAXABLE_VALUE': '"taxable_value"',
                                    'TYRE_QUANTITY': '"Tyre_Quantity"',
                                    'REGION_CODE': '"region_code"',
                                    'REGION_NAME': '"region_name"',
                                    'REGION_EMPLOYEE_NUMBER': '"region_employee_number"',
                                    'PERSON_RESPONSIBLE': '"person_responsible"',
                                    'ZONE_CODE': '"zone_code"',
                                    'REGION_USER_ID': '"region_user_id"',
                                    'MOBILE_NUMBER': '"mobile_number"',
                                    'EMAIL_ID': '"email_id"',
                                    'SMTPADDR': '"SmtpAddr"',
                                    'DATE_': '"Date_"'
                                }

                                for u_col, exact_col in sap_col_map.items():
                                    # Match alias."col" or alias.col cleanly
                                    run_query = re.sub(
                                        rf'\b([a-zA-Z0-9_]+)\.\"?{u_col}\"?(?!\w)',
                                        rf'\1.{exact_col}',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                    # Match standalone "col" or col
                                    run_query = re.sub(
                                        rf'(?<![a-zA-Z0-9_".])\"?{u_col}\"?(?![a-zA-Z0-9_"])',
                                        exact_col,
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Collapse any accidental double-quotes: ""col"" -> "col"
                                run_query = re.sub(r'\"\"+', '"', run_query)
                                # Collapse any duplicated schema: "SAP_S4"."SAP_S4". -> "SAP_S4".
                                run_query = re.sub(r'(?:\"SAP_S4\"\.)+', '"SAP_S4".', run_query, flags=re.IGNORECASE)

                                # Standardize distribution_channel filter to string '10' (avoid implicit type conversion on NVARCHAR)
                                run_query = re.sub(r'\"distribution_channel\"\s*=\s*10\b', '"distribution_channel" = \'10\'', run_query)
                                run_query = re.sub(r'\bdistribution_channel\s*=\s*10\b', '"distribution_channel" = \'10\'', run_query)
                                # Sanitize any accidental escaped quotes e.g. \'10\' -> '10'
                                run_query = run_query.replace("\\'10\\'", "'10'").replace("\\'", "'")

                                # Ensure subquery alias has AS keyword for strict HANA parser: ") fact" -> ") AS fact"
                                run_query = re.sub(r'\)\s+(fact|sub|cs|sh|t)\b', r') AS \1', run_query, flags=re.IGNORECASE)

                                # Auto-heal Customer Master join on leading zeros if LTRIM was omitted by LLM
                                if ("cm.kunnr" in run_query.lower() or "zivf_customermaster_01_md" in run_query.lower()) and "ltrim" not in run_query.lower():
                                    run_query = re.sub(
                                        r'(?:fact\.)?\"?dealer_code\"?\s*=\s*(?:cm\.)?\"?KUNNR\"?',
                                        r'(fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", \'0\') = LTRIM(cm.KUNNR, \'0\'))',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                    run_query = re.sub(
                                        r'(?:cm\.)?\"?KUNNR\"?\s*=\s*(?:fact\.)?\"?dealer_code\"?',
                                        r'(fact."dealer_code" = cm.KUNNR OR LTRIM(fact."dealer_code", \'0\') = LTRIM(cm.KUNNR, \'0\'))',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Auto-heal single-column COALESCE(cm.NAME1, fact."dealer_code") to include BNAME fallback
                                run_query = re.sub(
                                    r'COALESCE\s*\(\s*(?:cm\.)?\"?NAME1\"?\s*,\s*(?:fact\.)?\"?dealer_code\"?\s*\)',
                                    r'COALESCE(NULLIF(TRIM(cm.NAME1), \'\'), NULLIF(TRIM(cm.BNAME), \'\'), fact."dealer_code")',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Ensure Territory, Region, and Zone Master use LEFT JOIN so missing territories never drop customer sales
                                run_query = re.sub(
                                    r'(?<!LEFT\s)\bJOIN\s+(\"?SAP_S4\"?\.)?\"?(ZIVF_TerritoryMaster_01_TR|ZIVF_RegionMaster_MD_01|ZIVF_ZoneMaster_01_TR)\"?',
                                    r'LEFT JOIN \1"\2"',
                                    run_query,
                                    flags=re.IGNORECASE
                                )
                                # Collapse any accidental duplicated LEFT JOINs (e.g. "LEFT LEFT JOIN" -> "LEFT JOIN")
                                run_query = re.sub(r'\b(?:LEFT\s+)+JOIN\b', 'LEFT JOIN', run_query, flags=re.IGNORECASE)

                                # Auto-heal exact string equality on names/descriptions to case-insensitive UPPER LIKE in HANA
                                run_query = re.sub(
                                    r'((?:[a-zA-Z0-9_]+\.)?\"?(?:region_name|zone_name|NAME|BRAND|CAT_DESC|TYRE_TYPE)\"?)\s*=\s*\'([^\']+)\'',
                                    lambda m: m.group(0) if m.group(2) in ('10', 'X', 'Y', '1') else f"UPPER(TRIM({m.group(1)})) LIKE UPPER('%{m.group(2)}%')",
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal CTE joins missing LTRIM: ad.dealer_code = rs.dealer_code or dd."dealer_code" = l30."dealer_code"
                                run_query = re.sub(
                                    r'([a-zA-Z0-9_]+)\.\"?(?:dealer_code|customer_code|kunnr)\"?\s*=\s*([a-zA-Z0-9_]+)\.\"?(?:dealer_code|customer_code|kunnr)\"?',
                                    r'(LTRIM(\1."dealer_code", \'0\') = LTRIM(\2."dealer_code", \'0\'))',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal Territory & Region joins missing TRIM/LTRIM (prevents NULL region_name/zone_name)
                                run_query = re.sub(
                                    r'(?<!TRIM\()([a-zA-Z0-9_]+\.\"?(?:BZIRK|TERR_CODE)\"?)\s*=\s*([a-zA-Z0-9_]+\.\"?(?:BZIRK|TERR_CODE)\"?)',
                                    r'TRIM(\1) = TRIM(\2)',
                                    run_query,
                                    flags=re.IGNORECASE
                                )
                                run_query = re.sub(
                                    r'(?<!TRIM\()([a-zA-Z0-9_]+\.(?:"(?:region_code|REGIO)"|(?:region_code|REGIO)\b))\s*=\s*([a-zA-Z0-9_]+\.(?:"(?:region_code|REGIO)"|(?:region_code|REGIO)\b))',
                                    r"LTRIM(TRIM(\1), '0') = LTRIM(TRIM(\2), '0')",
                                    run_query,
                                    flags=re.IGNORECASE
                                )
                                run_query = re.sub(
                                    r'(?<!TRIM\()([a-zA-Z0-9_]+\.\"?(?:P_ZONE|zone_code)\"?)\s*=\s*([a-zA-Z0-9_]+\.\"?(?:P_ZONE|zone_code)\"?)',
                                    r'TRIM(\1) = TRIM(\2)',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal escaped single quotes (\'Unknown\') and literal \n from LLM output
                                run_query = run_query.replace("\\'", "'").replace("\\n", "\n")

                                # Auto-heal lowercase quoted "zone_name" alias (HANA stores unquoted AS zone_name as ZONE_NAME)
                                run_query = run_query.replace('"zone_name"', 'zone_name')

                                # Auto-heal PostgreSQL cast syntax (e.g. ::FLOAT, ::INT) which is invalid in SAP HANA
                                run_query = re.sub(
                                    r'::\s*(?:FLOAT|DOUBLE|INT|INTEGER|BIGINT|SMALLINT|DECIMAL|NUMERIC|VARCHAR|NVARCHAR|DATE|TIMESTAMP)\b',
                                    '',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal MySQL/MSSQL DATEDIFF(...) to SAP HANA DAYS_BETWEEN(...)
                                run_query = re.sub(
                                    r'\bDATEDIFF\s*\(\s*(?:day|dd|d)\s*,\s*([^,]+?)\s*,\s*([^)]+?)\s*\)',
                                    r'DAYS_BETWEEN(\1, \2)',
                                    run_query,
                                    flags=re.IGNORECASE
                                )
                                run_query = re.sub(
                                    r'\bDATEDIFF\s*\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)',
                                    r'DAYS_BETWEEN(\2, \1)',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal accidental trailing comma before FROM
                                run_query = re.sub(r',\s*\bFROM\b', '\nFROM', run_query, flags=re.IGNORECASE)

                                # Auto-heal missing "dealer_code" in UNION ALL fact subquery when outer query joins on fact."dealer_code"
                                if re.search(r'\bfact\."dealer_code"', run_query, flags=re.IGNORECASE):
                                    def _inject_dealer_code_in_fact_union(m):
                                        subq = m.group(1)
                                        # Split into branches around UNION ALL and ensure each SELECT has "dealer_code"
                                        branches = re.split(r'(\bUNION\s+ALL\b)', subq, flags=re.IGNORECASE)
                                        fixed_branches = []
                                        for br in branches:
                                            if re.match(r'^\s*UNION\s+ALL\s*$', br, flags=re.IGNORECASE):
                                                fixed_branches.append(br)
                                            elif re.search(r'\bSELECT\b', br, flags=re.IGNORECASE) and not re.search(r'"dealer_code"', br, flags=re.IGNORECASE):
                                                br = re.sub(r'\b(SELECT\s+(?:DISTINCT\s+)?)', r'\1"dealer_code", ', br, count=1, flags=re.IGNORECASE)
                                                fixed_branches.append(br)
                                            else:
                                                fixed_branches.append(br)
                                        return '(' + ''.join(fixed_branches) + m.group(2)
                                    run_query = re.sub(
                                        r'\((\s*SELECT\b[\s\S]*?\bUNION\s+ALL\b[\s\S]*?)(\)\s*(?:AS\s+)?fact\b)',
                                        _inject_dealer_code_in_fact_union,
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Auto-heal UNION ALL with ORDER BY ... LIMIT (HANA requires parentheses around each SELECT)
                                if re.search(r'ORDER\s+BY\b.*?\bLIMIT\s+\d+\s+UNION\s+ALL\b', run_query, flags=re.IGNORECASE | re.DOTALL):
                                    tokens = re.split(r'(\bLIMIT\s+\d+)\s+UNION\s+ALL\b', run_query, flags=re.IGNORECASE)
                                    if len(tokens) > 2:
                                        parts = [tokens[0] + tokens[1]] + [tokens[i] + (tokens[i + 1] if i + 1 < len(tokens) else "") for i in range(2, len(tokens), 2)]
                                        if all(p.count('(') == p.count(')') for p in parts):
                                            wrapped = []
                                            for idx, part in enumerate(parts):
                                                p = part.strip()
                                                if idx == 0 and re.match(r'^WITH\b', p, flags=re.IGNORECASE):
                                                    m_cte = re.search(r'\)\s*(SELECT\b.*)$', p, flags=re.IGNORECASE | re.DOTALL)
                                                    if m_cte:
                                                        prefix = p[:m_cte.start(1)]
                                                        wrapped.append(f"{prefix}({m_cte.group(1).strip()})")
                                                        continue
                                                wrapped.append(f"({p})")
                                            run_query = "\nUNION ALL\n".join(wrapped)

                                # Auto-heal cm.KTOKD = 'Dealer' to case-insensitive match
                                run_query = re.sub(
                                    r'(?:cm\.)?\"?KTOKD\"?\s*=\s*\'([^\']+)\'',
                                    r"UPPER(TRIM(cm.KTOKD)) LIKE UPPER('%\1%')",
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal: Prevent 30x Cartesian blow-up in Target Fact if LLM joined DayAttribute on YMONTH
                                if "ZIVF_SD_Sales_Plan_Target_01_TR" in run_query and "ZITR_DayAttribute_01_TR" in run_query:
                                    run_query = re.sub(
                                        r'\bJOIN\s+(?:\"?SAP_S4\"?\.)?\"?ZITR_DayAttribute_01_TR\"?\s+(?:AS\s+)?([a-zA-Z0-9_]+)\s+ON\s+[a-zA-Z0-9_]+\.YMONTH\s*=\s*\1\.YMONTH',
                                        ' ',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Auto-heal: Prevent Name = Code join in CTE comparisons (e.g. a.territory_name = t.terr_code)
                                run_query = re.sub(
                                    r'\b([a-zA-Z0-9_]+)\.territory_name\s*=\s*([a-zA-Z0-9_]+)\.(?:terr_code|territory_code)\b',
                                    r'(\1.territory_name = \2.terr_code OR \1.territory_name = \2.territory_code)',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # For ranking queries (Top N / Worst N customers), upgrade LEFT JOIN to JOIN on Customer Master
                                # so unprofiled internal codes without customer names (e.g. 102425) are excluded
                                if re.search(r'ORDER\s+BY\s+.*?(?:total_sales|total_qty|invoice_value)', run_query, re.I) and "customermaster" in run_query.lower():
                                    run_query = re.sub(
                                        r'\bLEFT\s+JOIN\s+(\"?SAP_S4\"?\.)?\"?ZIVF_CustomerMaster_01_MD\"?',
                                        r'JOIN \1"ZIVF_CustomerMaster_01_MD"',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                    run_query = re.sub(
                                        r'(?:cm\.)?\"?KUNNR\"?\s*IS\s*NULL\s*OR\s*',
                                        '',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                    run_query = re.sub(
                                        r'\s*OR\s*(?:cm\.)?\"?KUNNR\"?\s*IS\s*NULL\b',
                                        '',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Auto-heal malformed quotes e.g. 'Unknown" or "Unknown' from LLM repair
                                run_query = re.sub(r"['\"]Unknown['\"]", "'Unknown'", run_query)

                                # Auto-heal Zone Names: in ZIVF_ZoneMaster_01_TR, zm.NAME is 'NORTH', 'WEST', 'SOUTH', 'EAST', 'CENTRAL'
                                run_query = re.sub(r"'\s*North\s+Zone\s*'", "'NORTH'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"'\s*West\s+Zone\s*'", "'WEST'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"'\s*South\s+Zone\s*'", "'SOUTH'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"'\s*East\s+Zone\s*'", "'EAST'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"'\s*Central\s+Zone\s*'", "'CENTRAL'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"LIKE\s+UPPER\('%\s*North\s+Zone\s*%\'\)", "LIKE '%NORTH%'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"LIKE\s+UPPER\('%\s*West\s+Zone\s*%\'\)", "LIKE '%WEST%'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"LIKE\s+UPPER\('%\s*South\s+Zone\s*%\'\)", "LIKE '%SOUTH%'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"LIKE\s+UPPER\('%\s*East\s+Zone\s*%\'\)", "LIKE '%EAST%'", run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r"LIKE\s+UPPER\('%\s*Central\s+Zone\s*%\'\)", "LIKE '%CENTRAL%'", run_query, flags=re.IGNORECASE)

                                # Auto-heal: If da.YMONTH or da.Date_ is referenced but DayAttribute view is NOT joined
                                if is_hana and ("ZPVF_SD_SalesHistory_01_TR" in run_query or "ZPVF_SD_CurrentSales_01_TR" in run_query):
                                    def _repl_cal_month(m):
                                        y1, m1, y2, m2 = m.group(1), m.group(2), m.group(3), m.group(4)
                                        month_diff = (int(y2) * 12 + int(m2)) - (int(y1) * 12 + int(m1))
                                        if month_diff == 1:
                                            ym_val = f"{y1}{m1}"
                                            return f'"invoice_date" IN (SELECT da."Date_" FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."REP_MONTH" = \'{ym_val}\')'
                                        if month_diff in (11, 12) and m1 in ("01", "04"):
                                            return f'"invoice_date" IN (SELECT da."Date_" FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."FIN_YEAR" = \'{y1}\')'
                                        return m.group(0)
                                    run_query = re.sub(
                                        r'(?:\w+\.)?"invoice_date"\s*>=\s*\'(\d{4})-(\d{2})-01\'\s+AND\s+(?:\w+\.)?"invoice_date"\s*<\s*\'(\d{4})-(\d{2})-01\'',
                                        _repl_cal_month,
                                        run_query,
                                        flags=re.I
                                    )
                                    if '"SPART"' not in run_query and not re.search(r'\b(only\s+(?:for\s+)?(?:distribution\s+)?channel|channel\s*\d+\s*only)\b', str(locals().get("question") or locals().get("user_message") or ""), re.I):
                                        def _build_repl_filter(m):
                                            before = run_query[:m.start()]
                                            # Never rewrite inside CASE WHEN or on CancelledSalesInvoice (which has no SPART/LAND1)
                                            if re.search(r'\bWHEN\s*\(?\s*$', before, re.I):
                                                return m.group(0)
                                            last_from = before.rfind('FROM ')
                                            if last_from != -1 and 'ZPVF_SD_CancelledSalesInvoice_01_TR' in before[last_from:]:
                                                return m.group(0)
                                            p = m.group(1) or ""
                                            return (
                                                f'({p}"distribution_channel" IN (\'10\', \'50\') AND {p}"SPART" IN (\'10\', \'20\') '
                                                f'AND (({p}"distribution_channel" IN (\'10\', 10) AND COALESCE(NULLIF({p}"LAND1", \'\'), \'IN\') IN (\'IN\', \'NP\', \'BT\')) '
                                                f'OR ({p}"distribution_channel" IN (\'50\', 50) AND {p}"LAND1" IN (\'NP\', \'BT\'))))'
                                            )
                                        run_query = re.sub(
                                            r'((?:\w+\.)?)"distribution_channel"\s*(?:=\s*\'10\'|IN\s*\(\s*\'10\'\s*,\s*\'50\'\s*\))',
                                            _build_repl_filter,
                                            run_query,
                                            flags=re.I
                                        )
                                    if '"LAND1"' not in run_query and not re.search(r'\b(country|export\s+all|all\s+countries|LAND1)\b', str(locals().get("question") or locals().get("user_message") or ""), re.I):
                                        _dc_m = re.search(r'((?:\w+\.)?)"distribution_channel"\s+IN\s*\(\s*\'10\'\s*,\s*\'50\'\s*\)', run_query, flags=re.I)
                                        if _dc_m:
                                            _p = _dc_m.group(1) or ""
                                            _land1_cond = (
                                                f' AND (({_p}"distribution_channel" IN (\'10\', 10) AND COALESCE(NULLIF({_p}"LAND1", \'\'), \'IN\') IN (\'IN\', \'NP\', \'BT\')) '
                                                f'OR ({_p}"distribution_channel" IN (\'50\', 50) AND {_p}"LAND1" IN (\'NP\', \'BT\')))'
                                            )
                                            def _append_land1(m):
                                                before = run_query[:m.start()]
                                                if re.search(r'\bWHEN\s*\(?\s*$', before, re.I):
                                                    return m.group(0)
                                                last_from = before.rfind('FROM ')
                                                if last_from != -1 and 'ZPVF_SD_CancelledSalesInvoice_01_TR' in before[last_from:]:
                                                    return m.group(0)
                                                return m.group(1) + _land1_cond
                                            run_query = re.sub(
                                                r'((?:\w+\.)?"distribution_channel"\s+IN\s*\(\s*\'10\'\s*,\s*\'50\'\s*\))',
                                                _append_land1,
                                                run_query,
                                                flags=re.I
                                            )
                                    if "ZPVF_SD_SalesHistory_01_TR" in run_query and "ZPVF_SD_CurrentSales_01_TR" in run_query and "MIN(\"invoice_date\")" not in run_query:
                                        _b_sub = '(SELECT COALESCE(MIN("invoice_date"), \'9999-12-31\') FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" WHERE ("distribution_channel" IN (\'10\', \'50\') OR "distribution_channel" IN (10, 50)) AND "SPART" IN (\'10\', \'20\') AND COALESCE("indicator_cancel", \'\') <> \'X\')'
                                        run_query = re.sub(
                                            r'(FROM\s+"SAP_S4"\."ZPVF_SD_SalesHistory_01_TR"[^\n]*\n\s*WHERE\s+)',
                                            rf'\1"invoice_date" < {_b_sub} AND ',
                                            run_query,
                                            flags=re.I
                                        )
                                        run_query = re.sub(
                                            r'(FROM\s+"SAP_S4"\."ZPVF_SD_CurrentSales_01_TR"[^\n]*\n\s*WHERE\s+)',
                                            rf'\1"invoice_date" >= {_b_sub} AND ',
                                            run_query,
                                            flags=re.I
                                        )
                                    elif "ZPVF_SD_CurrentSales_01_TR" in run_query and "ZPVF_SD_SalesHistory_01_TR" not in run_query:
                                        try:
                                            from helper.sap_connection import get_rolling_sales_boundary
                                            _b_dt = get_rolling_sales_boundary(cur_sql, "SAP_S4")
                                            _b_ym = str(_b_dt)[:7].replace("-", "")
                                            _b_yr = int(str(_b_dt)[:4])
                                            _ym_hits = re.findall(r'"REP_MONTH"\s*=\s*\'(\d{6})\'', run_query, flags=re.I)
                                            _fy_hits = re.findall(r'(?:"FIN_YEAR"|"CAL_YEAR"|FIN_YEAR|CAL_YEAR)\s*=\s*\'?(\d{4})\'?', run_query, flags=re.I)
                                            _is_closed_hist = (
                                                (_ym_hits and all(y < _b_ym for y in _ym_hits))
                                                or (_fy_hits and not _ym_hits and all(int(fy) < _b_yr for fy in _fy_hits))
                                            )
                                            if _is_closed_hist:
                                                run_query = run_query.replace('"SAP_S4"."ZPVF_SD_CurrentSales_01_TR"', '"SAP_S4"."ZPVF_SD_SalesHistory_01_TR"')
                                                run_query = run_query.replace('ZPVF_SD_CurrentSales_01_TR', 'ZPVF_SD_SalesHistory_01_TR')
                                        except Exception:
                                            pass
                                    elif "ZPVF_SD_SalesHistory_01_TR" in run_query and "ZPVF_SD_CurrentSales_01_TR" not in run_query:
                                        try:
                                            from helper.sap_connection import get_rolling_sales_boundary
                                            _b_dt = get_rolling_sales_boundary(cur_sql, "SAP_S4")
                                            _b_ym = str(_b_dt)[:7].replace("-", "")
                                            _b_yr = int(str(_b_dt)[:4])
                                            _ym_hits = re.findall(r'"REP_MONTH"\s*=\s*\'(\d{6})\'', run_query, flags=re.I)
                                            _fy_hits = re.findall(r'(?:"FIN_YEAR"|"CAL_YEAR"|FIN_YEAR|CAL_YEAR)\s*=\s*\'?(\d{4})\'?', run_query, flags=re.I)
                                            _needs_union = any(y >= _b_ym for y in _ym_hits) or any(int(fy) >= _b_yr for fy in _fy_hits)
                                            if _needs_union:
                                                _u_cols = '"invoice_date", "dealer_code", "distribution_channel", "SPART", "LAND1", "indicator_cancel", "SKU", "plant", "FKART", "invoice_number", "ndp_value", "invoice_value", "taxable_value", "total_discount", "gst", "volume", "Tyre_Quantity"'
                                                _u_sub = (
                                                    f'(SELECT {_u_cols} FROM "SAP_S4"."ZPVF_SD_SalesHistory_01_TR" WHERE "invoice_date" < \'{_b_dt}\' '
                                                    f'UNION ALL '
                                                    f'SELECT {_u_cols} FROM "SAP_S4"."ZPVF_SD_CurrentSales_01_TR" WHERE "invoice_date" >= \'{_b_dt}\')'
                                                )
                                                run_query = run_query.replace('"SAP_S4"."ZPVF_SD_SalesHistory_01_TR"', _u_sub)
                                        except Exception:
                                            pass

                                if is_hana:
                                    run_query = re.sub(r'COALESCE\s*\(\s*NULLIF\s*\(\s*([a-zA-Z0-9_]+\.)?"?REV_PLAN_VAL"?\s*,\s*0\s*\)\s*,\s*(?:[a-zA-Z0-9_]+\.)?"?PLAN_VALUE"?\s*,\s*0\s*\)', r'COALESCE(\1"REV_PLAN_VAL", 0)', run_query, flags=re.I)
                                    run_query = re.sub(
                                        r'\b(?:INNER\s+|LEFT\s+)?JOIN\s+(?:"?SAP_S4"?\.)?"?ZITR_DayAttribute_01_TR"?\s+(?:AS\s+)?da\s+ON\s+tgt\."?YMONTH"?\s*=\s*da\."?REP_MONTH"?\s*(?:AND|WHERE)\s+da\."?FIN_YEAR"?\s*=\s*\'?(\d{4})\'?',
                                        r'WHERE CAST(tgt."YMONTH" AS VARCHAR) IN (SELECT DISTINCT CAST(da."REP_MONTH" AS VARCHAR) FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."FIN_YEAR" = \'\1\')',
                                        run_query,
                                        flags=re.I,
                                    )
                                    if "target_plans" in run_query:
                                        _p1, _p2 = run_query.split("target_plans", 1)
                                        if "ZITR_DayAttribute_01_TR" not in _p2.split("GROUP BY")[0]:
                                            _p2 = re.sub(r'MAX\s*\(\s*da\.REP_MN_NM\s*\)', 'CAST(tgt.YMONTH AS VARCHAR)', _p2, flags=re.I)
                                            _p2 = re.sub(r'MAX\s*\(\s*da\."?FIN_YEAR"?\s*\)', "SUBSTR(CAST(tgt.YMONTH AS VARCHAR), 1, 4)", _p2, flags=re.I)
                                            _p2 = re.sub(r',\s*da\.REP_MN_NM\b', '', _p2, flags=re.I)
                                            _p2 = re.sub(r'\bda\.REP_MN_NM\s+AS\s+month_name', 'CAST(tgt.YMONTH AS VARCHAR) AS month_name', _p2, flags=re.I)
                                            run_query = _p1 + "target_plans" + _p2
                                    run_query = re.sub(r'\bda\.(?:"YMONTH"|YMONTH)\b', 'da."REP_MONTH"', run_query, flags=re.I)
                                    run_query = re.sub(r'\bsk\."?CONSTRUCTION"?\b', 'sk.CONSTUCTION', run_query, flags=re.I)
                                    if not re.search(r'CONSTUCTION\s+AS\s+construction\b', run_query, re.I):
                                        run_query = re.sub(r'\b([at])\."?construction"?\b', r'\1.CONSTUCTION', run_query, flags=re.I)
                                    run_query = re.sub(r'\bSELECT\s+"?invoice_date"?\s+(FROM\s+(?:"?SAP_S4"?\.)?"?ZITR_DayAttribute_01_TR"?)', r'SELECT "Date_" AS "invoice_date" \1', run_query, flags=re.I)
                                    # Auto-heal division by zero on denominator expressions like / t.target_sales_value or / COALESCE(...)
                                    run_query = re.sub(
                                        r'/\s*(?!NULLIF\s*\()(COALESCE\s*\([^()]*(?:\([^()]*\)[^()]*)*\)|[a-zA-Z_][a-zA-Z0-9_]*\.(?:"[a-zA-Z0-9_]+"|[a-zA-Z_][a-zA-Z0-9_]*))',
                                        r'/ NULLIF(\1, 0)',
                                        run_query,
                                        flags=re.I
                                    )
                                    run_query = re.sub(r'\bda\.(?:"CAL_YEAR"|CAL_YEAR)\b', 'da."FIN_YEAR"', run_query, flags=re.I)
                                    run_query = re.sub(r'\b(?:INNER\s+LEFT|LEFT\s+INNER)\s+JOIN\b', 'LEFT JOIN', run_query, flags=re.I)
                                    run_query = re.sub(r'(UPPER\s*\(\s*TRIM\s*\(\s*zm\.(?:"NAME"|NAME)\s*\)\s*\)\s*)=\s*\'(WEST|EAST|NORTH|CENTRAL|SOUTH)\'', r"\1LIKE '%\2%'", run_query, flags=re.I)
                                    if re.search(r'"FIN_YEAR"', run_query, re.I):
                                        _fy_m = re.search(r'"FIN_YEAR"\s*=\s*\'?(\d{4})\'?', run_query, re.I)
                                        if _fy_m:
                                            _fy_v = _fy_m.group(1)
                                            run_query = re.sub(
                                                r'\s+AND\s+(?:\w+\.)?"invoice_date"\s*>=\s*\'(\d{4})-(?:01|04)-01\'\s+AND\s+(?:\w+\.)?"invoice_date"\s*<=\s*\'(\d{4})-(?:03|12)-31\'',
                                                f' AND "invoice_date" IN (SELECT da."Date_" FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."FIN_YEAR" = \'{_fy_v}\')',
                                                run_query,
                                                flags=re.I,
                                            )
                                            run_query = re.sub(
                                                rf'(?:CAST\s*\(\s*tgt\."?YMONTH"?\s+AS\s+VARCHAR\s*\)|tgt\."?YMONTH"?)\s+LIKE\s+\'{_fy_v}%\'',
                                                f'CAST(tgt."YMONTH" AS VARCHAR) IN (SELECT DISTINCT CAST(da."REP_MONTH" AS VARCHAR) FROM "SAP_S4"."ZITR_DayAttribute_01_TR" da WHERE da."FIN_YEAR" = \'{_fy_v}\')',
                                                run_query,
                                                flags=re.I,
                                            )

                                if is_hana and re.search(r'\bda\.(?:YMONTH|REP_MONTH|\"REP_MONTH\"|CAL_YEAR|QTR|\"Date_\"|Date_)\b', run_query, re.I) and "ZITR_DayAttribute_01_TR" not in run_query:
                                    m_f = re.search(r'"?ZPVF_SD_(?:CurrentSales|SalesHistory)_01_TR"?\s+(?:AS\s+)?([a-zA-Z0-9_]+)', run_query, re.I)
                                    f_alias = m_f.group(1) if (m_f and m_f.group(1).lower() not in SQL_RESERVED) else "fact"
                                    da_join = f'\nJOIN "SAP_S4"."ZITR_DayAttribute_01_TR" da ON {f_alias}."invoice_date" = da."Date_"\n'
                                    if re.search(r'\bWHERE\b', run_query, re.I):
                                        run_query = re.sub(r'(\bWHERE\b)', f'{da_join}WHERE', run_query, count=1, flags=re.I)
                                    else:
                                        run_query += da_join

                                # Auto-heal: In Target vs Actual, ensure actual_sales CTE filters on territory if target CTE does
                                m_terr = re.search(r'tgt\.TERR_CODE\s*=\s*\'(\d+)\'', run_query, re.I)
                                if m_terr and "actual_sales" in run_query.lower() and not re.search(r'(?:cm|tm)\.BZIRK\s*=\s*\'\d+\'', run_query, re.I):
                                    terr_code = m_terr.group(1)
                                    if "ZIVF_CustomerMaster_01_MD" in run_query:
                                        run_query = re.sub(
                                            r'(WITH\s+actual_sales\s+AS\s*\([\s\S]*?\bWHERE\s+)',
                                            rf"\1cm.BZIRK = '{terr_code}' AND ",
                                            run_query,
                                            count=1,
                                            flags=re.IGNORECASE
                                        )

                                # Auto-heal: In Zone Target vs Actual, relax outer join if joined on region_name when query is zone-only
                                run_query = re.sub(
                                    r'ON\s+a\.zone_name\s*=\s*t\.zone_name\s+AND\s+a\.(?:\"?region_name\"?|\"?region_code\"?)\s*=\s*t\.(?:\"?region_name\"?|\"?region_code\"?)',
                                    'ON a.zone_name = t.zone_name',
                                    run_query,
                                    flags=re.IGNORECASE
                                )

                                # Auto-heal: Fix space in 'actual sales' alias e.g. 'FROM actual sales a'
                                run_query = re.sub(r'\bFROM\s+actual\s+sales\s+([a-zA-Z0-9_]+)\b', r'FROM actual_sales \1', run_query, flags=re.I)
                                run_query = re.sub(r'\bJOIN\s+actual\s+sales\s+([a-zA-Z0-9_]+)\b', r'JOIN actual_sales \1', run_query, flags=re.I)

                                # Auto-heal: If Target vs Actual comparison uses CROSS JOIN, convert to FULL OUTER JOIN on 1=1
                                # so that if actual sales has 0 invoices (e.g. future month July 2026), target records are NOT destroyed
                                if "CROSS JOIN" in run_query.upper() and "actual_sales" in run_query.lower() and "target_plans" in run_query.lower():
                                    run_query = re.sub(
                                        r'\bFROM\s+actual_sales\s+([a-zA-Z0-9_]+)\s+CROSS\s+JOIN\s+target_plans\s+([a-zA-Z0-9_]+)',
                                        r'FROM target_plans \2 FULL OUTER JOIN actual_sales \1 ON 1=1',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )
                                    run_query = re.sub(
                                        r'\bFROM\s+target_plans\s+([a-zA-Z0-9_]+)\s+CROSS\s+JOIN\s+actual_sales\s+([a-zA-Z0-9_]+)',
                                        r'FROM target_plans \1 FULL OUTER JOIN actual_sales \2 ON 1=1',
                                        run_query,
                                        flags=re.IGNORECASE
                                    )

                                # Auto-heal: In Target vs Actual with LEFT JOIN from actual_sales to target_plans,
                                # invert to target_plans FULL OUTER JOIN actual_sales so empty actuals never drops targets!
                                if re.search(r'\bFROM\s+actual_sales\s+([a-zA-Z0-9_]+)\s+LEFT\s+JOIN\s+target_plans\s+([a-zA-Z0-9_]+)\s+ON\s+\1\.([a-zA-Z0-9_]+)\s*=\s*\2\.\3', run_query, re.I):
                                    run_query = re.sub(
                                        r'\bFROM\s+actual_sales\s+([a-zA-Z0-9_]+)\s+LEFT\s+JOIN\s+target_plans\s+([a-zA-Z0-9_]+)\s+ON\s+\1\.([a-zA-Z0-9_]+)\s*=\s*\2\.\3',
                                        r'FROM target_plans \2 FULL OUTER JOIN actual_sales \1 ON \2.\3 = \1.\3',
                                        run_query,
                                        flags=re.I
                                    )
                                    run_query = re.sub(
                                        r'\bWHERE\s+UPPER\(TRIM\(a\.([a-zA-Z0-9_]+)\)\)',
                                        r'WHERE UPPER(TRIM(COALESCE(t.\1, a.\1)))',
                                        run_query,
                                        flags=re.I
                                    )
                                    _tp_m = re.search(r'target_plans\s+AS\s*\((.*?)\)\s*(?:,|\bSELECT\b|\()', run_query, re.I | re.S)
                                    _tp_txt = _tp_m.group(1) if _tp_m else ""
                                    run_query = re.sub(
                                        r'\bCOALESCE\(a\.([a-zA-Z0-9_]+),\s*\'Unknown\'\)',
                                        lambda m: f"COALESCE(t.{m.group(1)}, a.{m.group(1)}, 'Unknown')" if re.search(rf'\b{re.escape(m.group(1))}\b', _tp_txt, re.I) else f"COALESCE(a.{m.group(1)}, 'Unknown')",
                                        run_query,
                                        flags=re.I
                                    )

                                # Auto-heal: If REG_CODE is compared to a text region name (e.g. LIKE '%Jaipur%') instead of numeric code
                                m_reg_text = re.search(r'([a-zA-Z0-9_]+\.)?\"?(?:REG_CODE|region_code)\"?\s*(?:LIKE\s*UPPER\(\'\%([A-Za-z\s]+)\%\'\)|LIKE\s*\'\%([A-Za-z\s]+)\%\'|=\s*\'([A-Za-z\s]+)\')', run_query, re.I)
                                if m_reg_text:
                                    region_val = m_reg_text.group(2) or m_reg_text.group(3) or m_reg_text.group(4)
                                    if "ZIVF_RegionMaster_MD_01" not in run_query:
                                        if "ZIVF_TerritoryMaster_01_TR" in run_query:
                                            rm_j = '\nLEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON tm.REGIO = rm."region_code"\n'
                                        else:
                                            rm_j = '\nLEFT JOIN "SAP_S4"."ZIVF_RegionMaster_MD_01" rm ON tgt.REG_CODE = rm."region_code"\n'
                                        if re.search(r'\bWHERE\b', run_query, re.I):
                                            run_query = re.sub(r'(\bWHERE\b)', f'{rm_j}WHERE', run_query, count=1, flags=re.I)
                                        else:
                                            run_query += rm_j
                                    run_query = re.sub(
                                        r'([a-zA-Z0-9_]+\.)?\"?(?:REG_CODE|region_code)\"?\s*(?:LIKE\s*UPPER\(\'\%[A-Za-z\s]+\%\'\)|LIKE\s*\'\%[A-Za-z\s]+\%\'|=\s*\'[A-Za-z\s]+\')',
                                        f"UPPER(TRIM(rm.\"region_name\")) LIKE UPPER('%{region_val}%')",
                                        run_query,
                                        count=1,
                                        flags=re.I
                                    )

                                # Auto-heal: Normalize QTR literals ('Q1'..'Q4' -> '1'..'4') if ZITR_DayAttribute_01_TR is used
                                if "ZITR_DayAttribute_01_TR" in run_query:
                                    run_query = re.sub(r"(\b(?:quarter|QTR)\"?\s*=\s*)'Q([1-4])'", r"\1'\2'", run_query, flags=re.I)

                                # Auto-heal: Strip bogus CAT_DESC = 'TYRE' and rewrite TYRE_TYPE = 'CAR' to CR/PCR category
                                run_query = re.sub(
                                    r'\bAND\s+(?:UPPER\s*\(\s*TRIM\s*\(\s*)?[a-zA-Z0-9_]+\."?CAT_DESC"?\s*\)?\s*\)?\s*=\s*\'TYRE\'',
                                    'AND cat."CAT_CODE" NOT IN (\'TR\', \'NT\', \'AL\')',
                                    run_query,
                                    flags=re.I
                                )
                                run_query = re.sub(
                                    r'(?:UPPER\s*\(\s*TRIM\s*\(\s*)?sk\."?TYRE_TYPE"?\s*\)?\s*\)?\s*=\s*\'CAR\'',
                                    '(UPPER(TRIM(cat."CAT_DESC")) = \'CR\' OR TRIM(sk."CAT_CODE") = \'32\')' if 'ZIVF_CategoryMaster_01_TR' in run_query else 'TRIM(sk."CAT_CODE") = \'32\'',
                                    run_query,
                                    flags=re.I
                                )

                                # Auto-heal: If TBR tyre category is queried, ensure CategoryMaster is joined and checked alongside Truck Radial
                                if re.search(r'\bTBR\b', run_query, re.I) and "ZIVF_CategoryMaster_01_TR" not in run_query and "sk." in run_query:
                                    cat_j = '\nLEFT JOIN "SAP_S4"."ZIVF_CategoryMaster_01_TR" cat ON TRIM(sk.CAT_CODE) = TRIM(cat.CAT_CODE)\n'
                                    if re.search(r'\bWHERE\b', run_query, re.I):
                                        run_query = re.sub(r'(\bWHERE\b)', f'{cat_j}WHERE', run_query, count=1, flags=re.I)
                                    else:
                                        run_query += cat_j
                                    run_query = re.sub(
                                        r'(UPPER\(TRIM\(sk\.TYRE_TYPE\)\)\s*LIKE\s*\'%TBR%\')',
                                        "(UPPER(TRIM(cat.\"REP_CAT\")) = 'TBR' OR (UPPER(TRIM(sk.TYRE_TYPE)) = 'TRUCK' AND TRIM(sk.\"CONSTUCTION\") IN ('2', '5')))",
                                        run_query,
                                        flags=re.I
                                    )

                                # Strip invalid empty GROUP BY () in SAP HANA
                                run_query = re.sub(r'\bGROUP\s+BY\s*\(\s*\)', ' ', run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r'\bGROUP\s+BY\s*;\s*$', ';', run_query, flags=re.IGNORECASE)
                                run_query = re.sub(r'\bGROUP\s+BY\s*$', '', run_query, flags=re.IGNORECASE)

                                # Normalize SAP HANA Target Plan YMONTH comparisons to string to prevent (339, "invalid number")
                                run_query = re.sub(r'([a-zA-Z0-9_."]*YMONTH"?\s*=\s*)(\d{6})\b', r"\1'\2'", run_query)
                                run_query = re.sub(r'\bOR\s+[a-zA-Z0-9_."]*YMONTH"?\s*=\s*\d{6}\b', '', run_query)

                                # Apply customer/cancel filters safely without corrupting subqueries or UNION statements
                                SQL_RESERVED = {'where', 'group', 'order', 'inner', 'left', 'right', 'join', 'on', 'union', 'having', 'limit', 'as', 'from', 'select', 'set', 'by'}

                                def _inject_into_single_branch(branch_sql, question_str):
                                    if not ("ZPVF_SD_CurrentSales_01_TR" in branch_sql or "ZPVF_SD_SalesHistory_01_TR" in branch_sql):
                                        return branch_sql

                                    # Fix any malformed table alias inside quotes first
                                    branch_sql = re.sub(r'\"SAP_S4\"\.\"([a-zA-Z0-9_]+)\s+(?:AS\s+)?([a-zA-Z0-9_]+)\"', r'"SAP_S4"."\1" \2', branch_sql, flags=re.IGNORECASE)
                                    branch_sql = re.sub(r'\"([a-zA-Z0-9_]+)\s+(?:AS\s+)?([a-zA-Z0-9_]+)\"', r'"\1" \2', branch_sql, flags=re.IGNORECASE)

                                    m_f = re.search(r'(?:\"SAP_S4\"\.)?\"?(ZPVF_SD_(?:CurrentSales|SalesHistory)_01_TR)\"?\s+(?:AS\s+)?([a-zA-Z0-9_]+)', branch_sql, re.I)
                                    if m_f and m_f.group(2).lower() not in SQL_RESERVED:
                                        f_alias = m_f.group(2)
                                    else:
                                        # Safely append alias outside the table quotes
                                        branch_sql = re.sub(
                                            r'((?:\"SAP_S4\"\.)?\"?ZPVF_SD_(?:CurrentSales|SalesHistory)_01_TR\"?)',
                                            r'\1 fact',
                                            branch_sql,
                                            count=1,
                                            flags=re.I
                                        )
                                        f_alias = "fact"

                                    if "ZIVF_CustomerMaster_01_MD" not in branch_sql:
                                        if not re.search(r'\b(customer|dealer|client|account)\b', question_str, re.I):
                                            cm_filter = f'EXISTS (SELECT 1 FROM "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm WHERE LTRIM(cm."KUNNR", \'0\') = LTRIM({f_alias}."dealer_code", \'0\') AND COALESCE(cm."KLABC", \'\') <> \'X\')'
                                            if re.search(r'\bWHERE\s+', branch_sql, re.I):
                                                branch_sql = re.sub(r'(\bWHERE\s+)', f'\\1{cm_filter} AND ', branch_sql, count=1, flags=re.I)
                                            else:
                                                branch_sql += f' WHERE {cm_filter}'
                                        else:
                                            cm_join = f' LEFT JOIN "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm ON LTRIM(cm."KUNNR", \'0\') = LTRIM({f_alias}."dealer_code", \'0\') '
                                            if re.search(r'\bWHERE\b', branch_sql, re.I):
                                                branch_sql = re.sub(r'(\bWHERE\b)', f'{cm_join}WHERE', branch_sql, count=1, flags=re.I)
                                            else:
                                                branch_sql += f'{cm_join}'
                                            if "KLABC" not in branch_sql:
                                                k_filter = 'COALESCE(cm."KLABC", \'\') <> \'X\''
                                                if re.search(r'\bWHERE\s+', branch_sql, re.I):
                                                    branch_sql = re.sub(r'(\bWHERE\s+)', f'\\1{k_filter} AND ', branch_sql, count=1, flags=re.I)
                                                else:
                                                    branch_sql += f' WHERE {k_filter}'
                                    elif "KLABC" not in branch_sql:
                                        cm_m = re.search(r'"?ZIVF_CustomerMaster_01_MD"?\s+(?:AS\s+)?([a-zA-Z0-9_]+)', branch_sql, re.I)
                                        cm_alias = cm_m.group(1) if cm_m and cm_m.group(1).lower() not in SQL_RESERVED else "cm"
                                        k_filter = f'COALESCE({cm_alias}."KLABC", \'\') <> \'X\''
                                        if re.search(r'\bWHERE\s+', branch_sql, re.I):
                                            branch_sql = re.sub(r'(\bWHERE\s+)', f'\\1{k_filter} AND ', branch_sql, count=1, flags=re.I)
                                        else:
                                            branch_sql += f' WHERE {k_filter}'

                                    if "indicator_cancel" not in branch_sql.lower():
                                        canc_filter = f'COALESCE({f_alias}."indicator_cancel", \'\') <> \'X\''
                                        if re.search(r'\bWHERE\s+', branch_sql, re.I):
                                            branch_sql = re.sub(r'(\bWHERE\s+)', f'\\1{canc_filter} AND ', branch_sql, count=1, flags=re.I)
                                        else:
                                            branch_sql += f' WHERE {canc_filter}'

                                    if "distribution_channel" not in branch_sql.lower() and not re.search(r'\b(oem|stu|def|export|all\s+channels)\b', question_str, re.I):
                                        dc_filter = f'{f_alias}."distribution_channel" = \'10\''
                                        if re.search(r'\bWHERE\s+', branch_sql, re.I):
                                            branch_sql = re.sub(r'(\bWHERE\s+)', f'\\1{dc_filter} AND ', branch_sql, count=1, flags=re.I)
                                        else:
                                            branch_sql += f' WHERE {dc_filter}'

                                    return branch_sql

                                if is_hana and ("ZPVF_SD_CurrentSales_01_TR" in run_query or "ZPVF_SD_SalesHistory_01_TR" in run_query):
                                    # Find subquery alias and inject Customer Master on outer query if missing
                                    m_open2 = re.search(r'\bFROM\s*\(', run_query, re.I)
                                    if m_open2:
                                        open_idx2 = m_open2.end() - 1
                                        depth2 = 0
                                        close_idx2 = None
                                        for ci in range(open_idx2, len(run_query)):
                                            if run_query[ci] == '(': depth2 += 1
                                            elif run_query[ci] == ')':
                                                depth2 -= 1
                                                if depth2 == 0:
                                                    close_idx2 = ci
                                                    break
                                        if close_idx2:
                                            m_al = re.match(r'\s*(?:AS\s+)?([a-zA-Z0-9_]+)', run_query[close_idx2+1:], re.I)
                                            if m_al and m_al.group(1).lower() not in SQL_RESERVED:
                                                f_al = m_al.group(1)
                                                end_from_idx = close_idx2 + 1 + m_al.end()
                                            else:
                                                f_al = "fact"
                                                end_from_idx = close_idx2 + 1

                                            after_from = run_query[end_from_idx:]
                                            if "ZIVF_CustomerMaster_01_MD" not in after_from:
                                                cm_filter = f'EXISTS (SELECT 1 FROM "SAP_S4"."ZIVF_CustomerMaster_01_MD" cm WHERE LTRIM(cm."KUNNR", \'0\') = LTRIM({f_al}."dealer_code", \'0\') AND COALESCE(cm."KLABC", \'\') <> \'X\')'
                                                if re.search(r'\bWHERE\s+', after_from, re.I):
                                                    after_from = re.sub(r'(\bWHERE\s+)', rf'\1{cm_filter} AND ', after_from, count=1, flags=re.I)
                                                elif re.search(r'\b(GROUP\s+BY|ORDER\s+BY|LIMIT)\b', after_from, re.I):
                                                    after_from = re.sub(r'(\b(GROUP\s+BY|ORDER\s+BY|LIMIT)\b)', rf'\nWHERE {cm_filter}\n\1', after_from, count=1, flags=re.I)
                                                else:
                                                    after_from = after_from.rstrip('; \t\r\n') + f"\nWHERE {cm_filter}"
                                            else:
                                                after_from = re.sub(r'TRIM\(LEADING\s+\'0\'\s+FROM\s*([a-zA-Z0-9_.]*)\)', r"LTRIM(\1, '0')", after_from, flags=re.I)
                                                after_from = re.sub(r'([a-zA-Z0-9_.]*\"?KLABC\"?)\s*(?:<>|!=)\s*\'X\'', r"COALESCE(\1, '') <> 'X'", after_from, flags=re.I)
                                            run_query = run_query[:end_from_idx] + after_from
                                    else:
                                        # Historical Closed Months (e.g. July 2026): Query SalesHistory directly
                                        is_subquery_union = bool(re.search(r'\bUNION\b', run_query, re.I))
                                        if not is_subquery_union:
                                            run_query = _inject_into_single_branch(run_query, question)
                                        else:
                                            parts = re.split(r'(\bUNION\s+(?:ALL\s+)?\b)', run_query, flags=re.I)
                                            run_query = "".join([p if re.match(r'^\s*UNION\b', p, re.I) else _inject_into_single_branch(p, question) for p in parts])

                                    # Universal normalization for all months (July, October, etc.)
                                    run_query = re.sub(r'TRIM\(LEADING\s+\'0\'\s+FROM\s*([a-zA-Z0-9_.]*)\)', r"LTRIM(\1, '0')", run_query, flags=re.I)
                                    run_query = re.sub(r'([a-zA-Z0-9_.]*\"?KLABC\"?)\s*(?:<>|!=)\s*\'X\'', r"COALESCE(\1, '') <> 'X'", run_query, flags=re.I)
                                    run_query = re.sub(r'([a-zA-Z0-9_.]*\"?indicator_cancel\"?)\s*(?:<>|!=)\s*\'X\'', r"COALESCE(\1, '') <> 'X'", run_query, flags=re.I)
                                    run_query = re.sub(r'([a-zA-Z0-9_.]*\"?indicator_cancel\"?)\s+NOT\s+IN\s+\(\'X\'[^\)]*\)', r"COALESCE(\1, '') <> 'X'", run_query, flags=re.I)

                                    # Strip hallucinated IS NULL filters on target dimensions that cause 0 target rows
                                    run_query = re.sub(r'\bAND\s+[a-zA-Z0-9_.]*\"?TERR_CODE\"?\s+IS\s+NULL\b', ' ', run_query, flags=re.I)
                                    run_query = re.sub(r'\bAND\s+[a-zA-Z0-9_.]*\"?REG_CODE\"?\s+IS\s+NULL\b', ' ', run_query, flags=re.I)
                                    run_query = re.sub(r'\bAND\s+[a-zA-Z0-9_.]*\"?CAT_CODE\"?\s+IS\s+NULL\b', ' ', run_query, flags=re.I)

                                    # Cleanup malformed table alias trapped inside double quotes
                                    run_query = re.sub(r'\"SAP_S4\"\.\"([a-zA-Z0-9_]+)\s+(?:AS\s+)?([a-zA-Z0-9_]+)\"', r'"SAP_S4"."\1" \2', run_query, flags=re.IGNORECASE)
                                    run_query = re.sub(r'\"([a-zA-Z0-9_]+)\s+(?:AS\s+)?([a-zA-Z0-9_]+)\"', r'"\1" \2', run_query, flags=re.IGNORECASE)
                                    run_query = re.sub(r'\)\s+(fact|sub|cs|sh|t)\b', r') AS \1', run_query, flags=re.IGNORECASE)

                                run_query = re.sub(r'\n{3,}', '\n\n', run_query).strip()
                                sql_query = run_query

                                print(f"[SQL_EXEC] Executing on SAP HANA:\n{run_query}")

                            _t_exec_start = time.time()
                            cur_sql.execute(run_query)
                            _t_exec_done = time.time()
                            exec_duration = _t_exec_done - _t_exec_start
                            print(f"[SQL_EXEC] cur_sql.execute() finished in {exec_duration:.3f}s. Fetching all rows...")

                            _t_fetch_start = time.time()
                            rows = cur_sql.fetchall()
                            _t_fetch_done = time.time()
                            print(f"[SQL_EXEC] cur_sql.fetchall() finished in {_t_fetch_done - _t_fetch_start:.3f}s. Rows fetched: {len(rows) if rows else 0}")

                            if is_hana:
                                cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                sql_results = [dict(zip(cols, r)) for r in rows]
                            else:
                                if rows and isinstance(rows[0], (tuple, list)):
                                    cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                    sql_results = [dict(zip(cols, r)) for r in rows]
                                else:
                                    sql_results = [dict(r) for r in rows]
                            print(f"[SQL_EXEC] Dictionary mapping done. sql_results count = {len(sql_results)}")
                            # Dynamic customer geo enrichment: ensure TERRITORY_NAME and REGION_NAME are always present for customer rows
                            if sql_results and isinstance(sql_results[0], dict):
                                _keys_low = {k.lower(): k for k in sql_results[0].keys()}
                                _code_key = _keys_low.get("customer_code") or _keys_low.get("dealer_code")
                                _has_terr = "territory_name" in _keys_low
                                _has_reg = "region_name" in _keys_low
                                if _code_key and (not _has_terr or not _has_reg) and cur_sql:
                                    try:
                                        _codes = list({str(r.get(_code_key) or "").strip().lstrip("0") for r in sql_results if r.get(_code_key)})
                                        _geo_map = {}
                                        for _i in range(0, len(_codes), 500):
                                            _batch = [c for c in _codes[_i:_i + 500] if c]
                                            if not _batch:
                                                continue
                                            _in_list = ", ".join(f"'{c.replace(chr(39), '')}'" for c in _batch)
                                            _geo_schema = locals().get("active_schema") or locals().get("hana_schema") or locals().get("schema") or "SAP_S4"
                                            _geo_sql = (
                                                f'SELECT LTRIM(cm."KUNNR", \'0\') AS k, MAX(tm."NAME") AS t, MAX(rm."region_name") AS r '
                                                f'FROM "{_geo_schema}"."ZIVF_CustomerMaster_01_MD" cm '
                                                f'LEFT JOIN "{_geo_schema}"."ZIVF_TerritoryMaster_01_TR" tm ON TRIM(tm."BZIRK") = TRIM(cm."BZIRK") '
                                                f'LEFT JOIN "{_geo_schema}"."ZIVF_RegionMaster_MD_01" rm ON TRIM(rm."region_code") = TRIM(tm."REGIO") '
                                                f'WHERE LTRIM(cm."KUNNR", \'0\') IN ({_in_list}) '
                                                f'GROUP BY LTRIM(cm."KUNNR", \'0\')'
                                            )
                                            cur_sql.execute(_geo_sql)
                                            for _gr in cur_sql.fetchall():
                                                _geo_map[str(_gr[0]).strip()] = (_gr[1], _gr[2])
                                        for _row in sql_results:
                                            _ck = str(_row.get(_code_key) or "").strip().lstrip("0")
                                            _t_val, _r_val = _geo_map.get(_ck, (None, None))
                                            if not _has_terr:
                                                _row["TERRITORY_NAME"] = _t_val
                                            if not _has_reg:
                                                _row["REGION_NAME"] = _r_val
                                    except Exception as _geo_err:
                                        print(f"[SQL_EXEC] Geo enrichment skipped: {_geo_err}")
                            # Deterministic zone filter: if user asked about specific zones (e.g. "East vs West")
                            # and SQL returned all zones, filter sql_results so text, charts, and table stay aligned.
                            if sql_results and isinstance(sql_results[0], dict):
                                _zone_key = next((k for k in sql_results[0].keys() if k.lower() == "zone_name"), None)
                                _q_low = str(locals().get("user_query") or locals().get("question") or locals().get("prompt") or "").lower()
                                if _zone_key and not re.search(r'\b(all\s+zones?|zone[\s-]*wise|every\s+zone|each\s+zone)\b', _q_low):
                                    _distinct_zones = {
                                        str(r.get(_zone_key) or "").strip()
                                        for r in sql_results
                                        if r.get(_zone_key)
                                    }
                                    _wanted_zones = set()
                                    for _z in _distinct_zones:
                                        _z_low = _z.lower()
                                        _z_base = re.sub(r'\bzone\b', '', _z_low).strip(" -")
                                        if re.search(rf'\b{re.escape(_z_low)}\b', _q_low) or (
                                            _z_base and re.search(rf'\b{re.escape(_z_base)}(?:\s+zone)?\b', _q_low)
                                        ):
                                            _wanted_zones.add(_z.upper())
                                    if _wanted_zones and len(sql_results) > len(_wanted_zones):
                                        _filtered = [
                                            r for r in sql_results
                                            if str(r.get(_zone_key) or "").strip().upper() in _wanted_zones
                                        ]
                                        if _filtered:
                                            sql_results = _filtered
                                            print(f"[SQL_EXEC] Deterministic zone filter applied ({sorted(_wanted_zones)}): {len(sql_results)} rows kept.")
                            if status_callback:
                                status_callback("computing", intent=intent, row_count=len(sql_results) if sql_results else 0)

                            # ── SMART 0-ROW / ALL-NULL FALLBACK (SAP HANA) ──
                            is_empty_or_all_null = not sql_results or (
                                len(sql_results) == 1 and isinstance(sql_results[0], dict) and all(v is None for v in sql_results[0].values())
                            )
                            if is_hana and is_empty_or_all_null:
                                print(f"[SQL_EXEC] 0 rows or all-NULL aggregation returned from SAP HANA query. Attempting smart fallbacks...")
                                if sql_results:
                                    sql_results = []
                                
                                # Fallback 1: If CurrentSales view returned 0 rows or all-NULL, try SalesHistory view (when not already unioning both fact views)
                                _has_both_fact_views = ("ZPVF_SD_SalesHistory_01_TR" in run_query and "ZPVF_SD_CurrentSales_01_TR" in run_query)
                                if not _has_both_fact_views and "ZPVF_SD_CurrentSales_01_TR" in run_query:
                                    print("[SQL_EXEC] Fallback 1: Retrying on SalesHistory view instead of CurrentSales...")
                                    alt_query = run_query.replace("ZPVF_SD_CurrentSales_01_TR", "ZPVF_SD_SalesHistory_01_TR")
                                    try:
                                        cur_sql.execute(alt_query)
                                        h_rows = cur_sql.fetchall()
                                        if h_rows:
                                            cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                            candidate_results = [dict(zip(cols, r)) for r in h_rows]
                                            if not (len(candidate_results) == 1 and all(v is None for v in candidate_results[0].values())):
                                                sql_results = candidate_results
                                                run_query = alt_query
                                                sql_query = alt_query
                                                print(f"[SQL_EXEC] SalesHistory fallback SUCCESS! Returned {len(sql_results)} valid rows.")
                                    except Exception as h_ex:
                                        print(f"[SQL_EXEC] SalesHistory fallback error: {h_ex}")

                                # Fallback 1b: If SalesHistory view returned 0 rows or all-NULL, try CurrentSales view (when not already unioning both fact views)
                                if not _has_both_fact_views and not sql_results and "ZPVF_SD_SalesHistory_01_TR" in run_query:
                                    print("[SQL_EXEC] Fallback 1b: Retrying on CurrentSales view instead of SalesHistory...")
                                    alt_query = run_query.replace("ZPVF_SD_SalesHistory_01_TR", "ZPVF_SD_CurrentSales_01_TR")
                                    try:
                                        cur_sql.execute(alt_query)
                                        h_rows = cur_sql.fetchall()
                                        if h_rows:
                                            cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                            candidate_results = [dict(zip(cols, r)) for r in h_rows]
                                            if not (len(candidate_results) == 1 and all(v is None for v in candidate_results[0].values())):
                                                sql_results = candidate_results
                                                run_query = alt_query
                                                sql_query = alt_query
                                                print(f"[SQL_EXEC] CurrentSales fallback SUCCESS! Returned {len(sql_results)} valid rows.")
                                    except Exception as h_ex:
                                        print(f"[SQL_EXEC] CurrentSales fallback error: {h_ex}")

                                # Fallback 1c: If CategoryMaster/SKUMaster was erroneously joined on an overall aggregate query and returned 0 rows / all-null
                                if not sql_results and "CategoryMaster" in run_query and not re.search(r'\b(category|sku|product)\b', question, re.I):
                                    print("[SQL_EXEC] Fallback 1c: Stripping erroneous CategoryMaster/SKUMaster joins from overall aggregation...")
                                    no_cat_q = re.sub(r'JOIN\s+"?SAP_S4"?\.?"?ZIV[RF]_CategoryMaster_01_TR"?\s+[a-zA-Z0-9_]+\s+ON[^\n]+', ' ', run_query, flags=re.I)
                                    no_cat_q = re.sub(r'JOIN\s+"?SAP_S4"?\.?"?ZIVR_SKUMaster_01_TR"?\s+[a-zA-Z0-9_]+\s+ON[^\n]+', ' ', no_cat_q, flags=re.I)
                                    no_cat_q = re.sub(r'AND\s+UPPER\(TRIM\([a-zA-Z0-9_]+\.CAT_DESC\)\)\s*=\s*\'[^\']+\'', ' ', no_cat_q, flags=re.I)
                                    try:
                                        cur_sql.execute(no_cat_q)
                                        h_rows = cur_sql.fetchall()
                                        if h_rows:
                                            cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                            candidate_results = [dict(zip(cols, r)) for r in h_rows]
                                            if not (len(candidate_results) == 1 and all(v is None for v in candidate_results[0].values())):
                                                sql_results = candidate_results
                                                run_query = no_cat_q
                                                sql_query = no_cat_q
                                                print(f"[SQL_EXEC] Stripped Category fallback SUCCESS! Returned {len(sql_results)} valid rows.")
                                    except Exception as c_ex:
                                        print(f"[SQL_EXEC] Stripped Category fallback error: {c_ex}")

                                # Fallback 2: If still 0 rows, check if distribution_channel = '10' is filtering out all records
                                if not sql_results and "distribution_channel" in run_query:
                                    if not re.search(r'\b(?:channel\s*10|dist(?:ribution)?\s*channel)\b', question, re.I):
                                        print("[SQL_EXEC] Fallback 2: Relaxing distribution_channel = '10' constraint...")
                                        relaxed_q = re.sub(r'(?:AND\s+)?(?:[a-zA-Z0-9_]+\.)?\"?distribution_channel\"?\s*=\s*\'?10\'?\s*(?:AND\s+)?', ' ', run_query, flags=re.IGNORECASE)
                                        relaxed_q = re.sub(r'WHERE\s+(?:AND\s+)+', 'WHERE ', relaxed_q, flags=re.IGNORECASE)
                                        relaxed_q = re.sub(r'WHERE\s*(GROUP|ORDER|\Z)', r'\1', relaxed_q, flags=re.IGNORECASE)
                                        try:
                                            cur_sql.execute(relaxed_q)
                                            rel_rows = cur_sql.fetchall()
                                            if rel_rows:
                                                cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                                sql_results = [dict(zip(cols, r)) for r in rel_rows]
                                                run_query = relaxed_q
                                                sql_query = relaxed_q
                                                print(f"[SQL_EXEC] Relaxed channel filter SUCCESS! Returned {len(sql_results)} rows.")
                                        except Exception as rel_e:
                                            print(f"[SQL_EXEC] Relaxed filter error: {rel_e}")

                                # Fallback 3: Convert exact string equality in WHERE clause to case-insensitive UPPER LIKE
                                if not sql_results and re.search(r"=\s*'([^']+)'", run_query):
                                    print("[SQL_EXEC] Fallback 3: Converting exact string matches to UPPER LIKE in WHERE clause...")
                                    like_q = re.sub(
                                        r"((?:[a-zA-Z0-9_]+\.)?\"?[a-zA-Z0-9_]+\"?)\s*=\s*\'([^\']+)\'",
                                        lambda m: m.group(0) if m.group(2) in ('10', 'X', 'Y', '1') else f"UPPER(TRIM({m.group(1)})) LIKE UPPER('%{m.group(2)}%')",
                                        run_query
                                    )
                                    if like_q != run_query:
                                        try:
                                            cur_sql.execute(like_q)
                                            l_rows = cur_sql.fetchall()
                                            if l_rows:
                                                cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                                sql_results = [dict(zip(cols, r)) for r in l_rows]
                                                run_query = like_q
                                                sql_query = like_q
                                                print(f"[SQL_EXEC] Case-insensitive UPPER LIKE fallback SUCCESS! Returned {len(sql_results)} rows.")
                                        except Exception as l_ex:
                                            print(f"[SQL_EXEC] UPPER LIKE fallback error: {l_ex}")

                                # Fallback 4: If still 0 rows, relax ALL dimension joins to LEFT JOIN
                                if not sql_results and "JOIN" in run_query:
                                    print("[SQL_EXEC] Fallback 4: Relaxing all master/dimension joins to LEFT JOIN...")
                                    left_q = re.sub(r'\bINNER\s+JOIN\b', 'LEFT JOIN', run_query, flags=re.IGNORECASE)
                                    left_q = re.sub(r'(?<!LEFT\s)\bJOIN\s+(\"?SAP_S4\"?\.)?\"?((?:ZIV[FR]|ZITR|ZPVF)_[a-zA-Z0-9_]+)\"?', r'LEFT JOIN \1"\2"', left_q, flags=re.IGNORECASE)
                                    # Also relax cm.KLABC or cm.KTOKD if dropping rows
                                    left_q = re.sub(r'(?:AND\s+)?\(?\s*(?:cm\.)?KLABC\s*IS\s*NULL\s*OR\s*(?:cm\.)?KLABC\s*<>\s*\'X\'\s*\)?\s*(?:AND\s+)?', ' ', left_q, flags=re.IGNORECASE)
                                    left_q = re.sub(r'WHERE\s+(?:AND\s+)+', 'WHERE ', left_q, flags=re.IGNORECASE)
                                    left_q = re.sub(r'WHERE\s*(GROUP|ORDER|\Z)', r'\1', left_q, flags=re.IGNORECASE)
                                    try:
                                        cur_sql.execute(left_q)
                                        j_rows = cur_sql.fetchall()
                                        if j_rows:
                                            cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                            sql_results = [dict(zip(cols, r)) for r in j_rows]
                                            run_query = left_q
                                            sql_query = left_q
                                            print(f"[SQL_EXEC] Relaxed LEFT JOIN fallback SUCCESS! Returned {len(sql_results)} rows.")
                                    except Exception as j_ex:
                                        print(f"[SQL_EXEC] Relaxed LEFT JOIN fallback error: {j_ex}")

                                # Fallback 5: If Target was requested and CTE / JOIN yielded 0 rows / all-null, rescue Target directly
                                if not sql_results and "ZIVF_SD_Sales_Plan_Target_01_TR" in run_query:
                                    print("[SQL_EXEC] Fallback 5: Query yielded 0 rows; rescuing Target plan directly from target view...")
                                    m_ym = re.search(r'YMONTH\s*=\s*\'?(\d{6})\'?', run_query, re.I)
                                    m_yr = re.search(r'YMONTH\s*LIKE\s*\'?(\d{4})%\'?', run_query, re.I)
                                    ym_cond = ""
                                    if m_ym:
                                        ym_cond = f"(CAST(tgt.YMONTH AS VARCHAR) = '{m_ym.group(1)}' OR tgt.YMONTH = {m_ym.group(1)})"
                                    elif m_yr:
                                        ym_cond = f"CAST(tgt.YMONTH AS VARCHAR) LIKE '{m_yr.group(1)}%'"

                                    if ym_cond:
                                        zm_match = re.search(r'UPPER\(TRIM\(.*?NAME\)\)\s*LIKE\s*\'%([A-Za-z]+)%\'', run_query, re.I)
                                        if zm_match:
                                            zname = zm_match.group(1)
                                            target_rescue_sql = f"""SELECT zm.NAME AS zone_name, 0 AS actual_sales_value, SUM(tgt.PLAN_VALUE) AS target_sales_value, 0.0 AS sales_achievement_pct, 0 AS actual_sales_qty, SUM(tgt.ORG_PLAN) AS target_sales_qty, 0.0 AS qty_achievement_pct FROM "SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR" tgt JOIN "SAP_S4"."ZIVF_TerritoryMaster_01_TR" tm ON tgt.TERR_CODE = tm.BZIRK JOIN "SAP_S4"."ZIVF_ZoneMaster_01_TR" zm ON tm.P_ZONE = zm.P_ZONE WHERE {ym_cond} AND UPPER(TRIM(zm.NAME)) LIKE '%{zname}%' GROUP BY zm.NAME"""
                                        else:
                                            target_rescue_sql = f"""SELECT 0 AS actual_sales_value, SUM(tgt.PLAN_VALUE) AS target_sales_value, 0.0 AS sales_achievement_pct, 0 AS actual_sales_qty, SUM(tgt.ORG_PLAN) AS target_sales_qty, 0.0 AS qty_achievement_pct FROM "SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR" tgt WHERE {ym_cond}"""
                                        try:
                                            cur_sql.execute(target_rescue_sql)
                                            t_rows = cur_sql.fetchall()
                                            if t_rows:
                                                cols = [desc[0] for desc in cur_sql.description] if cur_sql.description else []
                                                cand = [dict(zip(cols, r)) for r in t_rows]
                                                if cand and any(v.get("target_sales_value") for v in cand):
                                                    sql_results = cand
                                                    run_query = target_rescue_sql
                                                    sql_query = target_rescue_sql
                                                    print(f"[SQL_EXEC] Fallback 5 Target rescue SUCCESS! Rescued target data: {sql_results}")
                                        except Exception as t_ex:
                                            print(f"[SQL_EXEC] Fallback 5 Target rescue error: {t_ex}")

                            # Convert Decimal, Date, and non-serializable objects
                            import decimal
                            for row in sql_results:
                                for k, v in row.items():
                                    if isinstance(v, decimal.Decimal):
                                        row[k] = float(v) if '.' in str(v) else int(v)
                                    elif v is not None and not isinstance(v, (str, int, float, bool)):
                                        row[k] = str(v)

                            # Smart Target Zero-Repair: If query asked for target alongside sales and target came out 0 due to an imperfect join
                            if sql_results and is_hana and re.search(r'\btarget\b', question, re.I):
                                for r in sql_results:
                                    tgt_keys = [k for k in r.keys() if 'target' in k.lower()]
                                    for tk in tgt_keys:
                                        if r[tk] == 0 or r[tk] is None:
                                            m_ym = re.search(r'YMONTH\s*=\s*\'?(\d{6})\'?', run_query, re.I) or re.search(r'202\d{3}', question)
                                            if m_ym:
                                                ym_val = m_ym.group(1) if hasattr(m_ym, 'group') and m_ym.groups() else m_ym.group(0)
                                                try:
                                                    is_cr = ('crore' in tk.lower() or 'cr' in tk.lower() or any(float(r[k]) < 50000 for k in r.keys() if 'sale' in k.lower() and isinstance(r[k], (int, float)) and r[k] > 0))
                                                    div_crore = 10000000.0 if is_cr else 1.0
                                                    t_calc_sql = f'SELECT COALESCE(SUM(COALESCE(NULLIF(tgt."REV_PLAN_VAL", 0), tgt."PLAN_VALUE", 0)), 0) / {div_crore} AS TGT FROM "SAP_S4"."ZIVF_SD_Sales_Plan_Target_01_TR" tgt WHERE (CAST(tgt."YMONTH" AS VARCHAR) = \'{ym_val}\' OR tgt."YMONTH" = {ym_val})'
                                                    cur_sql.execute(t_calc_sql)
                                                    _tr = cur_sql.fetchone()
                                                    if _tr and _tr[0] and float(_tr[0]) > 0:
                                                        r[tk] = round(float(_tr[0]), 2)
                                                        print(f"[SQL_EXEC] Rescued 0-target column '{tk}' with true plan value: {r[tk]}")
                                                except Exception as _tr_err:
                                                    print(f"[SQL_EXEC] 0-target rescue error: {_tr_err}")

                            # Filter out 'Unknown' / 'UNK' records from zone queries to match official corporate zones
                            if sql_results and any('zone' in k.lower() for k in sql_results[0].keys()):
                                non_unk = [
                                    r for r in sql_results 
                                    if str(r.get('ZONE_NAME') or r.get('zone_name') or '').strip().upper() not in ('UNKNOWN', 'UNK', 'NONE', '')
                                    and str(r.get('zone_code') or r.get('ZONE_CODE') or '').strip().upper() not in ('UNK', 'UNKNOWN', 'NONE', '')
                                ]
                                if non_unk:
                                    sql_results = non_unk

                            # Universal Alphabetical Sorting for categorical/dimension lists (Zone, Region, Territory, Customer, Category, etc.)
                            if sql_results and len(sql_results) > 1 and not re.search(r'\b(top|bottom|highest|lowest|worst|best|rank|leading|lagging|most|least)\b', question, re.I):
                                first_row = sql_results[0]
                                dim_col = None
                                preferred_order = [
                                    'zone_name', 'zone', 'region_name', 'region', 'territory_name', 'territory',
                                    'customer_name', 'dealer_name', 'customer', 'dealer', 'cat_desc', 'category_desc',
                                    'category', 'prod_title', 'material_description', 'sku', 'brand', 'plant', 'state', 'city'
                                ]
                                for pref in preferred_order:
                                    matching_k = next((k for k in first_row.keys() if pref == k.lower() or pref in k.lower()), None)
                                    if matching_k:
                                        dim_col = matching_k
                                        break
                                if not dim_col:
                                    for k, v in first_row.items():
                                        if isinstance(v, str) and not any(m in k.lower() for m in ('date', 'month', 'year', 'status', 'cancel', 'code')):
                                            dim_col = k
                                            break
                                if dim_col:
                                    try:
                                        sql_results = sorted(sql_results, key=lambda r: str(r.get(dim_col) or '').strip().upper())
                                        print(f"[SQL_EXEC] Alphabetically sorted {len(sql_results)} rows by '{dim_col}' (A to Z).")
                                    except Exception as sort_err:
                                        print(f"[SQL_EXEC] Alphabetical sorting note: {sort_err}")

                            agg_sql_error = None
                            print(f"[SQL_EXEC] Success! Returned {len(sql_results)} rows.")
                            break
                        except Exception as ex:
                            import traceback
                            agg_sql_error = f"{type(ex).__name__}: {ex}"
                            print(f"[SQL_EXEC] Attempt {_attempt + 1} FAILED! Type: {type(ex).__name__} | Error: {ex}")
                            print(f"[SQL_EXEC] Traceback:\n{traceback.format_exc()}")

                            # Self-healing for HANA memory limits and column reference errors
                            if is_hana and ("cannot allocate enough memory" in str(ex).lower() or "allocation failed" in str(ex).lower()):
                                try:
                                    print("[SQL_EXEC] HANA memory limit hit — attempting auto-repair (strip CancelledSalesInvoice join)...")
                                    repaired_sql = re.sub(r'LEFT\s+JOIN\s+.*?CancelledSalesInvoice.*?(?=WHERE|GROUP|ORDER|\n\s*WHERE|\Z)', ' ', sql_query, flags=re.IGNORECASE | re.DOTALL)
                                    repaired_sql = re.sub(r'\b(?:can|c)\.[a-zA-Z0-9_]+\s*IS\s*NULL', '1=1', repaired_sql, flags=re.IGNORECASE)
                                    if repaired_sql != sql_query:
                                        sql_query = repaired_sql
                                        continue
                                except Exception as _heal_err:
                                    print(f"[SQL_EXEC] Auto-heal attempt error: {_heal_err}")

                            if _attempt == 1:
                                break
                            # Self-heal: send the error back to the model once.
                            db_engine = "SAP HANA" if is_hana else "MySQL"
                            repair_user = (
                                f"The following {db_engine} query FAILED. Fix it and return the same JSON shape.\n\n"
                                f"SQL:\n{sql_query}\n\n{db_engine} error:\n{ex}\n\n"
                            )
                            if is_hana:
                                used_views = sorted(set(_extract_hana_alias_map(sql_query).values()))
                                exact_cols_hint = ""
                                if used_views:
                                    exact_cols_hint = "Exact case-sensitive columns for views used in this SQL:\n" + "\n".join(
                                        f"- {v}: {', '.join(_SAP_HANA_EXACT_COLS[v])}" for v in used_views if v in _SAP_HANA_EXACT_COLS
                                    ) + "\n\n"
                                repair_user += (
                                    "Common fixes for SAP HANA:\n"
                                    "- Combine ZPVF_SD_SalesHistory_01_TR (< boundary_date) and ZPVF_SD_CurrentSales_01_TR (>= boundary_date) with UNION ALL when querying full year/historical+current data.\n"
                                    "- Fact view columns are case-sensitive and must be double-quoted: fact.\"dealer_code\", fact.\"ndp_value\" (ALWAYS use ndp_value for sales value; use invoice_value ONLY if user explicitly asks for invoice value), fact.\"Tyre_Quantity\", fact.\"distribution_channel\", fact.\"SPART\", fact.\"LAND1\".\n"
                                    "- Use FIN_YEAR and REP_MONTH from ZITR_DayAttribute_01_TR (da.\"Date_\"), NOT CAL_YEAR.\n"
                                    "- Customer master: ALWAYS use INNER JOIN on \"SAP_S4\".\"ZIVF_CustomerMaster_01_MD\" cm ON LTRIM(fact.\"dealer_code\", '0') = LTRIM(cm.\"KUNNR\", '0') with COALESCE(cm.\"KLABC\", '') <> 'X'.\n"
                                    "- Mandatory standard filters: fact.\"distribution_channel\" IN ('10', '50') AND fact.\"SPART\" IN ('10', '20') AND COALESCE(fact.\"indicator_cancel\", '') <> 'X'.\n"
                                    "- If HANA hit STATEMENT_MEMORY_LIMIT / allocation failed: aggregate (SUM + GROUP BY dealer_code/SKU) INSIDE each fact branch/CTE BEFORE joining CustomerMaster or other dimensions, and select ONLY the requested metric columns.\n\n"
                                    + exact_cols_hint
                                )
                            else:
                                repair_user += (
                                    "Common fixes: a reserved word is used as an alias (rank, order, group, "
                                    "desc, asc, count, sum, rows, range) — rename the row-number alias to `rn` "
                                    "and backtick every identifier; verify MySQL 8.0 window syntax; keep the "
                                    "follow the COLUMN HYGIENE rule in the system prompt for numeric columns.\n\n"
                                )
                            repair_user += f"Schemas:\n{schema_context}"
                            if schema_grounding:
                                repair_user += f"\n\n{schema_grounding}"
                            if not is_hana:
                                repair_user += _unknown_column_hint(ex, col_to_tables)
                            repair_user += f"\n\nOriginal Question: {question}"
                            fix_json = _mistral(sql_sys, repair_user, temperature=0.0)
                            
                            # Fallback for nested SQL in self-heal
                            if isinstance(fix_json, dict):
                                if "query" in fix_json and isinstance(fix_json["query"], dict) and "sql" in fix_json["query"]:
                                    fix_json["sql"] = fix_json["query"]["sql"]
                                if "SQL" in fix_json and "sql" not in fix_json:
                                    fix_json["sql"] = fix_json["SQL"]
                            
                            if fix_json and fix_json.get("sql"):
                                sql_query = fix_json.get("sql", "").strip()
                                # Clean malformed quotes and mismatched identifiers from repair
                                sql_query = re.sub(r"['\"]Unknown['\"]", "'Unknown'", sql_query)
                                print(f"[SQL_REPAIR] Retrying with corrected SQL:\n{sql_query}")
                            else:
                                break
            except Exception as e:
                import traceback
                agg_sql_error = f"{type(e).__name__}: {e}"
                print(f"[SQL_EXEC] Outer execution block FAILED! Type: {type(e).__name__} | Error: {e}")
                print(f"[SQL_EXEC] Traceback:\n{traceback.format_exc()}")
            finally:
                if cur_sql: 
                    try: cur_sql.close() 
                    except: pass
                if conn_sql: 
                    try: conn_sql.close() 
                    except: pass
                if tunnel:
                    try: tunnel.stop()
                    except: pass

            if sql_results:
                total_rows = len(sql_results)
                if total_rows > 25:
                    # Calculate metric totals across all returned rows for the LLM
                    numeric_sums = {}
                    sample_row = sql_results[0]
                    for col, val in sample_row.items():
                        if isinstance(val, (int, float)) and not any(id_w in col.lower() for id_w in ("year", "month", "id", "code", "pct", "percent")):
                            try:
                                col_sum = sum(float(r.get(col) or 0) for r in sql_results if r.get(col) is not None)
                                numeric_sums[col] = f"{col_sum:,.2f}"
                            except Exception:
                                pass

                    summary_header = f"Total Records Returned: {total_rows:,}\n"
                    if numeric_sums:
                        summary_header += "Overall Metric Totals Across All Records:\n" + "\n".join([f"  - Total {k}: {v}" for k, v in numeric_sums.items()]) + "\n"

                    sample_rows = sql_results[:20]
                    context = (
                        f"SQL Query executed: {sql_query}\n\n"
                        f"{summary_header}\n"
                        f"Sample Records (Showing top 20 of {total_rows:,} records):\n"
                        f"{json.dumps(sample_rows, indent=2, default=str)}\n\n"
                        f"IMPORTANT: The database query successfully returned {total_rows:,} records. "
                        f"Provide a clear, high-level executive summary of the overall totals and key highlights "
                        f"from the top records shown above. DO NOT try to list all {total_rows:,} records in text."
                    )
                else:
                    context = f"SQL Query executed: {sql_query}\n\nSQL Results ({len(sql_results)} records):\n" + json.dumps(sql_results, indent=2, default=str)

        # Fallback if no SQL rows were produced
        if intent == "AGGREGATION" and not sql_results:
            _detail = f" (error: {agg_sql_error})" if agg_sql_error else ""
            print(f"[AGGREGATION] No SQL rows returned! agg_sql_error={agg_sql_error!r} — setting clean zero-row context")
            if agg_sql_error and any(w in agg_sql_error.lower() for w in ["memory", "allocation", "timeout", "timed out", "statement"]):
                context = (
                    "CRITICAL INSTRUCTION: State clearly and politely that the data volume is too high to process this query. "
                    "Instruct the user to add a time limit to their question, such as 'for 2024', 'for last 6 months', or 'current year'."
                )
            else:
                context = (
                    f"SQL Execution Note: Direct SQL computation returned 0 rows (no matching records found in the database){_detail}.\n"
                    f"Attempted Query: {sql_query if 'sql_query' in locals() else 'N/A'}\n"
                    f"Question: {question}\n\n"
                    "CRITICAL INSTRUCTION: State clearly, politely, and directly in 1 or 2 sentences that no records or transactions were found matching the specified criteria in the database. "
                    "DO NOT generate lengthy paragraphs, diagnostic checklists, troubleshooting steps, or alternative query approaches. "
                    "DO NOT explain database schemas or internal table architectures. Keep your response direct, concise, and professional."
                )

    # Graph
    if _is_graph(question):
        ftype        = _next_followup_type(session_id)
        followup_ins = _followup_instruction(ftype, question=question)
        _graph_tpl = get_prompt(workspace_id, 'rag_chat_graph') or DEFAULT_GRAPH_TPL
        _graph_msg = (
            _graph_tpl
            .replace('{context}', context)
            .replace('{question}', question)
            .replace('{hist}', hist)
            .replace('{followup_ins}', followup_ins)
        )
        res = _mistral(system_prompt, _graph_msg)
        if not res:
            return jsonify({"status":"error","statusCode":500,"message":"LLM failed"}), 500
        _advance_turn(session_id)
        fuq = res.get("follow_up_questions",[])
        actual_visit = _save_history(get_connection_func, session_id, user_id,
                      question, json.dumps(res.get("datasets",[])), fuq, understanding["intent"], "graph",
                      login_token=login_token, chat_id=active_chat_id,
                      generated_sql=sql_query, execution_time=exec_duration,
                      row_count=len(sql_results) if sql_results is not None else 0,
                      visit_number=visit_number, force_new=force_new)
        return jsonify({
            "status":     "success",
            "statusCode": 200,
            "chart_data": {
                "chart_type":  res.get("chart_type"),
                "title":       res.get("title",""),
                "labels":      res.get("labels",[]),
                "datasets":    res.get("datasets",[]),
                "source_note": res.get("source_note","")
            },
            "sql_query": sql_query,
            "follow_up_questions": fuq,
            "chat_id": active_chat_id,
            "visit_number": actual_visit
        }), 200

    # Report
    if _is_report(question):
        ftype        = _next_followup_type(session_id)
        followup_ins = _followup_instruction(ftype, question=question)
        _report_tpl = get_prompt(workspace_id, 'rag_chat_report') or DEFAULT_REPORT_TPL
        _report_msg = (
            _report_tpl
            .replace('{context}', context)
            .replace('{question}', question)
            .replace('{hist}', hist)
            .replace('{followup_ins}', followup_ins)
        )
        res = _mistral(system_prompt, _report_msg)
        if not res:
            return jsonify({"status":"error","statusCode":500,"message":"LLM failed"}), 500
        _advance_turn(session_id)
        fuq = res.get("follow_up_questions",[])
        actual_visit = _save_history(get_connection_func, session_id, user_id,
                      question, res.get("report_title",""), fuq, understanding["intent"], "report",
                      login_token=login_token, chat_id=active_chat_id,
                      generated_sql=sql_query, execution_time=exec_duration,
                      row_count=len(sql_results) if sql_results is not None else 0,
                      visit_number=visit_number, force_new=force_new)
        return jsonify({
            "status":     "success",
            "statusCode": 200,
            "report": {
                "title":        res.get("report_title",""),
                "sections":     res.get("sections",[]),
                "key_findings": res.get("key_findings",[])
            },
            "sql_query": sql_query,
            "follow_up_questions": fuq,
            "chat_id": active_chat_id,
            "visit_number": actual_visit
        }), 200

    # Answer
    ftype        = _next_followup_type(session_id)
    followup_ins = _followup_instruction(ftype, question=question)

    # Detect multi-part questions and add explicit instruction
    q_parts = [p.strip() for p in re.split(r'[?]\s+(?=[A-WY-Z])', question) if len(p.strip()) > 8]
    multi_hint = (
        f"\nNOTE: This question has {len(q_parts)} parts. Address EACH part with a clear numbered heading."
        if len(q_parts) > 1 else ""
    )

    _answer_tpl = get_prompt(workspace_id, 'rag_chat_answer')
    if not _answer_tpl or not _answer_tpl.strip():
        _answer_tpl = DEFAULT_ANSWER_TPL
    _answer_msg = (
        _answer_tpl
        .replace('{context}', context)
        .replace('{question}', question)
        .replace('{hist}', hist)
        .replace('{followup_ins}', followup_ins)
        .replace('{multi_hint}', multi_hint)
        .replace('{intent}', str(understanding.get('intent', '')))
        .replace('{table_hints}', str(understanding.get('table_hints', '')))
    )
    
    if understanding.get("intent") == "AGGREGATION":
        _answer_msg += "\n\nCRITICAL INSTRUCTION FOR VISUALIZATIONS: Because this is an aggregation query, your 'visualizations' array MUST ONLY contain a 'table' (type='table'). DO NOT generate 'line_chart', 'bar_chart', or any other charts. DO NOT hallucinate dates or months!"

    if status_callback:
        status_callback("finalizing")

    res = _mistral(system_prompt, _answer_msg)
    if not res:
        return jsonify({"status":"error","statusCode":500,"message":"LLM failed"}), 500

    clean_answer = _to_str(res.get("answer",""))
    clean_answer = re.sub(r'\s*\(source:[^)]*\)', '', clean_answer).strip()
    clean_answer = re.sub(r'\s*\[source:[^\]]*\]', '', clean_answer).strip()

    # Clean redundant Field | Value tables (markdown or HTML) when UI Table is available
    is_field_value_table = bool(
        re.search(r'\|\s*\*{0,2}Field\*{0,2}\s*\|\s*\*{0,2}Value\*{0,2}\s*\|', clean_answer, re.I) or
        re.search(r'<table>[\s\S]*?<th>\s*Field\s*</th>[\s\S]*?<th>\s*Value\s*</th>[\s\S]*?</table>', clean_answer, re.I)
    )
    if sql_results and is_field_value_table:
        if len(sql_results) == 1:
            r0 = sql_results[0]
            inv = r0.get("invoice_number", "")
            cust = r0.get("Customer_Name", r0.get("Customer_name", r0.get("dealer_code", "")))
            val = r0.get("invoice_value", None)
            qty = r0.get("Tyre_Quantity", None)
            dt = r0.get("invoice_date", "")
            sku = r0.get("SKU", "")
            desc = r0.get("Material_Description", "")
            clean_answer = f"Found record details for **Invoice #{inv}** (Customer: **{cust}**).\n\n• **SKU:** {sku} ({desc})\n"
            if dt:
                clean_answer += f"• **Invoice Date:** {dt}\n"
            if val is not None:
                val_fmt = f"₹{val:,.2f}" if isinstance(val, (int, float)) else str(val)
                clean_answer += f"• **Invoice Value:** {val_fmt}\n"
            if qty is not None:
                qty_fmt = f"{qty:,}" if isinstance(qty, (int, float)) else str(qty)
                clean_answer += f"• **Quantity:** {qty_fmt} units\n"
            clean_answer += "\n*The complete record details are displayed in the interactive table below:*"
        else:
            clean_answer = f"Found {len(sql_results)} records matching your query. The complete details are displayed in the interactive table below:"

    # Strip redundant multi-row markdown tables from conversational text when interactive data table is available
    if sql_results and re.search(r'\|[^\n]+\|\r?\n\|[-:\s|]+\|\r?\n(?:\|[^\n]+\|\r?\n?)+', clean_answer):
        clean_answer = re.sub(r'(\|[^\n]+\|\r?\n\|[-:\s|]+\|\r?\n(?:\|[^\n]+\|\r?\n?)+)', '', clean_answer).strip()
        clean_answer = re.sub(r'\n{3,}', '\n\n', clean_answer)

    raw_fuq = res.get("follow_up_questions", [])
    fuq = []
    if isinstance(raw_fuq, list):
        for q in raw_fuq:
            if isinstance(q, dict):
                fuq.append(str(q.get("question", list(q.values())[0] if q else "")))
            else:
                fuq.append(str(q))

    visualizations = _safe_visualizations(
        _normalize_visualizations(res.get("visualizations", []))
    )
    if status_callback and visualizations:
        status_callback("visualizing")

    if understanding.get("intent") == "AGGREGATION" or sql_results:
        if not sql_results:
            # Zero rows: Drop all hallucinated charts/tables so frontend never renders blank widgets
            visualizations = []
        else:
            keys = list(sql_results[0].keys())
            keys_lower = [k.lower() for k in keys]
            has_time = any(t in k for k in keys_lower for t in ['month', 'date', 'year'])
            
            total_rows = len(sql_results)
            # Read configurable threshold from system_configurations
            csv_threshold = 30
            try:
                _cconn = get_connection_func()
                from helper.system_config_service import get_system_config
                csv_threshold = get_system_config(_cconn, "csv_export_threshold", default=30)
                try: _cconn.close()
                except: pass
            except Exception:
                csv_threshold = 30

            columns = [{"key": k, "label": str(k).replace("_", " ").title()} for k in keys]
            table_vis = None
            if total_rows <= csv_threshold:
                # If row count <= threshold: show ALL rows in chat table
                table_title = f"Data Table ({total_rows:,} records)" if total_rows > 1 else "Invoice & Record Details"
                table_vis = {
                    "type": "table",
                    "title": table_title,
                    "columns": columns,
                    "data": sql_results,
                    "total_records": total_rows,
                    "displayed_records": total_rows
                }
            
            # Align and sanitize chart xKey, yKey, and data against actual SQL keys
            # Charts display up to 25 data points, or the exact Top/Bottom N count from the chart title (e.g. "Top 10")
            MAX_CHART_POINTS = 25
            for v in visualizations:
                if v.get("type") in ("bar_chart", "line_chart"):
                    x_key = v.get("xKey")
                    y_key = v.get("yKey")
                    v_title = str(v.get("title") or "")
                    if x_key not in keys:
                        # Prefer human-readable name over code
                        cand_x = next((k for k in keys if "name" in k.lower() or "title" in k.lower() or "desc" in k.lower()), None)
                        if not cand_x:
                            cand_x = next((k for k in keys if any(m in k.lower() for m in ("month", "year", "date", "code"))), keys[0] if keys else "")
                        v["xKey"] = cand_x
                    if y_key not in keys:
                        cand_y = next((k for k in keys if any(m in k.lower() for m in ("sales", "value", "qty", "quantity", "total", "count", "achv", "pct"))), keys[-1] if keys else "")
                        v["yKey"] = cand_y

                    # If chart title explicitly mentions units/quantity (and not value/revenue), prefer the quantity column
                    if re.search(r'\b(units?|qty|quantity)\b', v_title, re.IGNORECASE) and not re.search(r'\b(value|revenue|sales\s+value)\b', v_title, re.IGNORECASE):
                        unit_key = next((k for k in keys if any(u in k.lower() for u in ("unit", "qty", "quantity"))), None)
                        if unit_key:
                            v["yKey"] = unit_key

                    limit_match = re.search(r'\b(?:top|bottom)\s+(\d+)\b', v_title, re.IGNORECASE)
                    chart_limit = min(max(1, int(limit_match.group(1))), MAX_CHART_POINTS) if limit_match else MAX_CHART_POINTS

                    active_y = v.get("yKey")
                    chart_rows = sql_results
                    if active_y and active_y in keys and not has_time:
                        reverse_sort = not bool(re.search(r'\b(?:bottom|lowest|worst)\b', v_title, re.IGNORECASE))
                        try:
                            chart_rows = sorted(
                                sql_results,
                                key=lambda r: float(r.get(active_y) or 0),
                                reverse=reverse_sort,
                            )
                        except Exception:
                            chart_rows = sql_results

                    v["data"] = chart_rows[:chart_limit]

            if not has_time:
                # Keep only bar_charts; drop hallucinated line/pie charts
                visualizations = [v for v in visualizations if v.get("type") == "bar_chart"]
            else:
                # Keep all non-table charts (like line_chart)
                visualizations = [v for v in visualizations if v.get("type") != "table"]
                
            # ALWAYS append the perfectly formatted Python table ONLY if row count <= threshold
            if table_vis:
                visualizations.append(table_vis)

    # If user explicitly asked for table → keep only table
    if "table" in question.lower():
        visualizations = [v for v in visualizations if v.get("type") == "table"]



    # Universal safety net: If any table visualization has missing/empty columns, 
    # dynamically populate them from the data keys to prevent UI binding failures.
    for v in visualizations:
        if v.get("type") == "table" and not v.get("columns") and v.get("data") and isinstance(v["data"], list) and len(v["data"]) > 0:
            if isinstance(v["data"][0], dict):
                v["columns"] = [{"key": k, "label": str(k).replace("_", " ").title()} for k in v["data"][0].keys()]

    if "table" in question.lower():
        visualizations = [v for v in visualizations if v.get("type") == "table"]

    # ── Configurable CSV Export Check ──
    from helper.system_config_service import get_system_config, generate_relevant_filename
    _conf_th = 30
    try:
        _cconn = get_connection_func()
        _conf_th = get_system_config(_cconn, "csv_export_threshold", default=30)
        try: _cconn.close()
        except: pass
    except Exception:
        _conf_th = 30

    is_csv_export = False
    csv_filename = ""
    total_sql_count = len(sql_results) if sql_results else 0

    if total_sql_count > _conf_th:
        is_csv_export = True
        csv_filename = generate_relevant_filename(question)
        # Suppress all in-chat charts/tables when exceeding threshold - only show clean CSV export
        csv_vis = {
            "type": "csv_export",
            "title": f"Data Export ({total_sql_count:,} records)",
            "filename": csv_filename,
            "total_records": total_sql_count,
            "threshold": _conf_th,
            "sql_query": sql_query,
            "session_id": session_id
        }
        visualizations = [csv_vis]
        _is_explanatory_q = bool(re.search(
            r'\b(why|how|reason|cause|bottleneck|explain|impact|what happened|recommend|action|trend|compare|analysis|analyze)\b',
            question or "",
            re.IGNORECASE,
        ))
        if _is_explanatory_q and clean_answer and clean_answer.strip():
            clean_answer = (
                f"{clean_answer.rstrip()}\n\n"
                f"*Total {total_sql_count:,} records found — full dataset is available for download as CSV below.*"
            )
        else:
            clean_answer = f"Total {total_sql_count:,} records found matching your query. The complete dataset is available for download as a CSV file below."
    elif canonical_churn_sql:
        # For canonical drill-down lists below threshold, show only the structured table
        visualizations = [table_vis] if locals().get("table_vis") else []

    _advance_turn(session_id)
    actual_visit = _save_history(get_connection_func, session_id, user_id,
                  question, clean_answer, fuq, understanding["intent"], "answer",
                  login_token=login_token, visualizations=visualizations,
                  chat_id=active_chat_id,
                  generated_sql=sql_query, execution_time=exec_duration,
                  row_count=len(sql_results) if sql_results is not None else 0,
                  visit_number=visit_number, force_new=force_new)

    return jsonify({
        "status":              "success",
        "statusCode":          200,
        "answer":              clean_answer,
        "sql_query":           sql_query,
        "follow_up_questions": fuq,
        "visualizations":      visualizations,
        "is_csv_export":       is_csv_export,
        "csv_filename":        csv_filename,
        "total_records":       total_sql_count,
        "chat_id":             active_chat_id,
        "visit_number":        actual_visit
    }), 200










