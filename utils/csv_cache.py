# utils/csv_cache.py
import csv
import hashlib
import io
import re
import threading
import time

_CSV_CACHE = {}
_CSV_CACHE_LOCK = threading.Lock()
_CSV_CACHE_TTL = 259200  # 3 days
_CSV_CACHE_MAX = 50


def _make_key(session_id: str, sql_query: str) -> str:
    cleaned = re.sub(r"^```(?:sql)?\s*", "", (sql_query or "").strip(), flags=re.IGNORECASE)
    cleaned = re.sub(r"\s*```$", "", cleaned).strip().rstrip("; \t\n\r")
    raw = f"{(session_id or '').strip()}::{cleaned}"
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def cache_csv_content(session_id: str, sql_query: str, csv_content: str, row_count: int = 0) -> None:
    """Store an already-formatted CSV string in cache for 3 days."""
    if not sql_query or not csv_content:
        return
    try:
        key = _make_key(session_id, sql_query)
        now = time.time()
        with _CSV_CACHE_LOCK:
            expired = [k for k, v in _CSV_CACHE.items() if now - v["ts"] > _CSV_CACHE_TTL]
            for k in expired:
                _CSV_CACHE.pop(k, None)
            if len(_CSV_CACHE) >= _CSV_CACHE_MAX:
                oldest = min(_CSV_CACHE.items(), key=lambda item: item[1]["ts"])[0]
                _CSV_CACHE.pop(oldest, None)
            _CSV_CACHE[key] = {"csv": csv_content, "ts": now, "rows": row_count}
        print(f"[CSV Cache] Cached {row_count} rows (key={key[:8]})", flush=True)
    except Exception as e:
        print(f"[CSV Cache] Store error: {e}", flush=True)


def cache_csv_rows(session_id: str, sql_query: str, rows: list) -> None:
    """Serialize SQL result dicts into UTF-8 BOM CSV and cache for 30 minutes."""
    if not sql_query or not rows or not isinstance(rows, list):
        return
    try:
        first = rows[0]
        if not isinstance(first, dict):
            return
        cols = list(first.keys())
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(cols)
        for r in rows:
            if isinstance(r, dict):
                writer.writerow([str(r.get(c)) if r.get(c) is not None else "" for c in cols])
        csv_content = "\ufeff" + output.getvalue()
        output.close()

        key = _make_key(session_id, sql_query)
        now = time.time()
        with _CSV_CACHE_LOCK:
            # Evict expired or oldest entries if over limit
            expired = [k for k, v in _CSV_CACHE.items() if now - v["ts"] > _CSV_CACHE_TTL]
            for k in expired:
                _CSV_CACHE.pop(k, None)
            if len(_CSV_CACHE) >= _CSV_CACHE_MAX:
                oldest = min(_CSV_CACHE.items(), key=lambda item: item[1]["ts"])[0]
                _CSV_CACHE.pop(oldest, None)
            _CSV_CACHE[key] = {"csv": csv_content, "ts": now, "rows": len(rows)}
        print(f"[CSV Cache] Cached {len(rows)} rows (key={key[:8]})", flush=True)
    except Exception as e:
        print(f"[CSV Cache] Store error: {e}", flush=True)


def get_cached_csv(session_id: str, sql_query: str):
    """Return cached CSV string if fresh (<30 min), else None."""
    if not sql_query:
        return None
    key = _make_key(session_id, sql_query)
    now = time.time()
    with _CSV_CACHE_LOCK:
        entry = _CSV_CACHE.get(key)
        if not entry:
            return None
        if now - entry["ts"] > _CSV_CACHE_TTL:
            _CSV_CACHE.pop(key, None)
            return None
        print(f"[CSV Cache] HIT! Serving {entry['rows']} rows instantly (key={key[:8]})", flush=True)
        return entry["csv"]
