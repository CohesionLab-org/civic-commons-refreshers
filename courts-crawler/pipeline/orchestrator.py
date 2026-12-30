#!/usr/bin/env python3
"""Self-running, resumable National Courts (instante.justice.md) catalog + PDF mirror orchestrator.

ONE process, ONE shared global rate limiter (>= MIN_INTERVAL seconds between ANY two HTTP
requests to instante.justice.md, persisted across restarts), User-Agent CivicCommons-Moldova/1.0.

Stage 1: catalog listing discovery (resumes instante-catalog/slices_state.json written by the
         standalone crawler; appends to instante-catalog/catalog.jsonl).
Stage 2: download PDFs for catalog UUIDs NOT present in archived_uuids, extract text with the
         proven %%EOF-aware PyMuPDF extractor (extract_instante_parquet.process_one).
Packing: every --shard-size newly extracted PDFs (or --flush) -> verified Zstd Parquet shard
         incremental_shards/instante_inc_YYYYMMDD_NNNN.parquet -> upload to private
         iondopomoha/moldova-legal-archive -> verify remote LFS sha256 -> mark uploaded ->
         evict temporary raw PDFs only after verified upload.

Backoff on 403/429/5xx/challenge: 10m -> 30m -> 2h -> 6h (then stays at 6h). Never hammers.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import importlib.util
import json
import os
import shutil
import signal
import sqlite3
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

COURTS_DIR = Path(os.environ.get("COURTS_DIR") or Path(__file__).resolve().parents[1])  # portable: defaults to this folder
PIPE_DIR = COURTS_DIR / "pipeline"
CATALOG_DIR = COURTS_DIR / "instante-catalog"
CATALOG_JSONL = CATALOG_DIR / "catalog.jsonl"
SLICES_STATE_JSON = CATALOG_DIR / "slices_state.json"
LEGACY_STATUS_JSON = CATALOG_DIR / "status.json"
PILOT_PARQUET = COURTS_DIR / "instante-pilot" / "jc_chisinau_penal_2025.parquet"
ARCHIVED_TXT = COURTS_DIR / "archived_national_court_uuids.txt"
EXPORT_DIR = COURTS_DIR / "parquet_export_20261227"
EXPORT_NC_DIRS = ["national_courts_direct", "national_courts_mirror_private"]

DB_PATH = PIPE_DIR / "pipeline_state.sqlite"
PDF_DIR = PIPE_DIR / "pdf_tmp"
SHARD_DIR = PIPE_DIR / "shards"
TEXT_DIR = PIPE_DIR / "text_tmp"
LOG_PATH = PIPE_DIR / "orchestrator.log"
PID_PATH = PIPE_DIR / "orchestrator.pid"
STATUS_PATH = PIPE_DIR / "status.json"
LOCK_PATH = PIPE_DIR / "orchestrator.lock"
STOP_PATH = PIPE_DIR / "STOP"

BASE = "https://instante.justice.md/ro/hotaririle-instantei"
PDF_BASE = "https://instante.justice.md/pigd_integration/pdf/"
UA = "CivicCommons-Moldova/1.0"
MIN_INTERVAL = 10.5
ITEMS_PER_PAGE = 50
BACKOFF_REFUSAL = [600, 1800, 7200, 21600]      # 10m, 30m, 2h, 6h
BACKOFF_TRANSIENT = [60, 300, 600, 1800, 3600]  # timeouts / connection errors
MAX_DOC_ATTEMPTS = 6
HF_REPO = "iondopomoha/moldova-legal-archive"
HF_PREFIX = "incremental_shards"
DISK_RESERVE_BYTES = 5 * 1024**3

COURTS = [
    ("3", "Judecătoria Chișinău"), ("2", "Curtea de Apel Centru"), ("10", "Judecătoria Bălți"),
    ("13", "Judecătoria Orhei"), ("9", "Curtea de Apel Nord"), ("11", "Judecătoria Drochia"),
    ("7", "Judecătoria Căuşeni"), ("5", "Judecătoria Hînceşti"), ("12", "Judecătoria Edineț"),
    ("20", "Judecătoria Cahul"), ("14", "Judecătoria Soroca"), ("15", "Judecătoria Ungheni"),
    ("6", "Judecătoria Străşeni"), ("17", "Curtea de apel Sud, sediul Cahul"),
    ("21", "Judecătoria Comrat"), ("4", "Judecătoria Criuleni"), ("22", "Judecătoria Cimișlia"),
    ("19", "Curtea de apel Sud, sediul Comrat"),
]
TIPS = [("1", "Civil"), ("2", "Contravențional"), ("3", "Penal")]
YEARS = list(range(2026, 2009, -1))

# Reuse the proven extractor (%%EOF-aware PyMuPDF with pdftotext fallback).
_spec = importlib.util.spec_from_file_location("extract_instante_parquet", COURTS_DIR / "extract_instante_parquet.py")
extractor = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(extractor)  # type: ignore[union-attr]

_cspec = importlib.util.spec_from_file_location("crawl_instante_catalog", COURTS_DIR / "crawl_instante_catalog.py")
crawler = importlib.util.module_from_spec(_cspec)
_cspec.loader.exec_module(crawler)  # type: ignore[union-attr]

SHARD_SCHEMA = pa.schema(list(extractor.SCHEMA) + [
    ("uuid_upper", pa.string()),
    ("court", pa.string()),
    ("case_type", pa.string()),
    ("pdf_url", pa.string()),
    ("downloaded_at", pa.string()),
    ("shard_id", pa.string()),
])

STOP = False


def _sig(_s: int, _f: Any) -> None:
    global STOP
    STOP = True


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def log(msg: str) -> None:
    line = f"[{now_iso()}] {msg}"
    print(line, flush=True)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def atomic_json(path: Path, data: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


# ---------------------------------------------------------------- DB
def connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH, timeout=60)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=60000")
    return con


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS archived_uuids (
  uuid_upper TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  added_at TEXT
);
CREATE TABLE IF NOT EXISTS catalog_docs (
  uuid_upper TEXT PRIMARY KEY,
  pdf_url TEXT, court TEXT, case_type TEXT, case_number TEXT, doc_date TEXT, title TEXT,
  slice_id TEXT, discovered_at TEXT,
  pdf_status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  shard_id TEXT,
  instance TEXT, numar TEXT, denumire TEXT, data_pronuntarii TEXT, data_inregistrarii TEXT,
  data_publicarii TEXT, tip TEXT, tematica TEXT, judecator TEXT,
  pdf_sha256 TEXT, pdf_bytes INTEGER, page_count INTEGER, char_count INTEGER,
  extract_status TEXT, extract_engine TEXT, has_trailing_bytes INTEGER,
  downloaded_at TEXT, updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_catalog_status ON catalog_docs(pdf_status);
CREATE TABLE IF NOT EXISTS extracted_text (
  uuid_upper TEXT PRIMARY KEY,
  row_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slices (
  slice_id TEXT PRIMARY KEY,
  ord INTEGER NOT NULL,
  instance_code TEXT, instance_label TEXT, tip_code TEXT, tip_label TEXT, year INTEGER,
  status TEXT NOT NULL DEFAULT 'pending',
  next_page INTEGER NOT NULL DEFAULT 0,
  expected_total INTEGER,
  rows_written INTEGER NOT NULL DEFAULT 0,
  empty_streak INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS shards (
  shard_id TEXT PRIMARY KEY,
  path TEXT, rows INTEGER, bytes INTEGER, sha256 TEXT,
  status TEXT NOT NULL,
  remote_path TEXT, remote_sha256 TEXT,
  upload_attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at TEXT, uploaded_at TEXT
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, kind TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS ingest_sources (
  path TEXT PRIMARY KEY, size INTEGER, mtime REAL, rows_added INTEGER, ingested_at TEXT
);
"""


def meta_get(con: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    r = con.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return r[0] if r else default


def meta_set(con: sqlite3.Connection, key: str, value: Any) -> None:
    con.execute("INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)))


def event(con: sqlite3.Connection, kind: str, detail: str) -> None:
    con.execute("INSERT INTO events(at,kind,detail) VALUES(?,?,?)", (now_iso(), kind, detail[:1000]))


def init_db(con: sqlite3.Connection) -> None:
    con.executescript(SCHEMA_SQL)
    n = con.execute("SELECT COUNT(*) FROM slices").fetchone()[0]
    if n == 0:
        order = 0
        for y in YEARS:
            for ic, il in COURTS:
                for tc, tl in TIPS:
                    con.execute(
                        "INSERT INTO slices(slice_id,ord,instance_code,instance_label,tip_code,tip_label,year) VALUES(?,?,?,?,?,?,?)",
                        (f"inst-{ic}-tip-{tc}-{y}", order, ic, il, tc, tl, y))
                    order += 1
    con.commit()
    seed_pilot(con)
    import_legacy_slices(con)


def seed_pilot(con: sqlite3.Connection) -> None:
    if not PILOT_PARQUET.exists():
        return
    st = PILOT_PARQUET.stat()
    prev = con.execute("SELECT size,mtime FROM ingest_sources WHERE path=?", (str(PILOT_PARQUET),)).fetchone()
    if prev and prev[0] == st.st_size and abs(prev[1] - st.st_mtime) < 1e-6:
        return
    t = pq.read_table(PILOT_PARQUET, columns=["pdf_uuid", "extract_status"])
    rows = [(u.strip().upper(), "pilot:jc_chisinau_penal_2025", now_iso())
            for u, s in zip(t.column(0).to_pylist(), t.column(1).to_pylist())
            if u and (s is None or s == "ok")]
    before = con.total_changes
    con.executemany("INSERT OR IGNORE INTO archived_uuids(uuid_upper,source,added_at) VALUES(?,?,?)", rows)
    added = con.total_changes - before
    con.execute("INSERT OR REPLACE INTO ingest_sources VALUES(?,?,?,?,?)",
                (str(PILOT_PARQUET), st.st_size, st.st_mtime, added, now_iso()))
    con.commit()
    log(f"SEED pilot archived_uuids rows={len(rows)} added={added}")


def import_legacy_slices(con: sqlite3.Connection) -> None:
    """Adopt progress from the standalone crawler's slices_state.json (never moves backwards)."""
    if not SLICES_STATE_JSON.exists():
        return
    try:
        legacy = json.loads(SLICES_STATE_JSON.read_text(encoding="utf-8"))
    except Exception:
        return
    changed = 0
    for sid, st in legacy.items():
        cur = con.execute("SELECT status,next_page,rows_written FROM slices WHERE slice_id=?", (sid,)).fetchone()
        if cur is None:
            continue
        l_status = st.get("status", "pending")
        l_next = int(st.get("next_page", 0) or 0)
        c_done = cur["status"] in ("done", "zero")
        l_done = l_status in ("done", "zero")
        if c_done and not l_done:
            continue
        if not l_done and not c_done and l_next <= int(cur["next_page"]):
            continue
        if l_done and c_done:
            continue
        con.execute(
            "UPDATE slices SET status=?, next_page=?, expected_total=COALESCE(?,expected_total), rows_written=MAX(rows_written,?), updated_at=? WHERE slice_id=?",
            (l_status if l_status != "error" else "in_progress", l_next, st.get("expected_total"),
             int(st.get("rows_written", 0) or 0), now_iso(), sid))
        changed += 1
    if changed:
        con.commit()
        log(f"IMPORT legacy slices_state adopted={changed}")


def parquet_complete(p: Path) -> bool:
    try:
        with open(p, "rb") as f:
            if f.read(4) != b"PAR1":
                return False
            f.seek(-4, 2)
            return f.read(4) == b"PAR1"
    except OSError:
        return False


def ingest_archived(con: sqlite3.Connection) -> int:
    """Auto-ingest archived UUID lists whenever present/updated. Returns newly added count."""
    added_total = 0
    candidates: list[tuple[Path, str]] = []
    if ARCHIVED_TXT.exists():
        candidates.append((ARCHIVED_TXT, "archived_national_court_uuids.txt"))
    for d in EXPORT_NC_DIRS:
        dd = EXPORT_DIR / d
        if dd.is_dir():
            for p in sorted(dd.glob("*.parquet")):
                candidates.append((p, f"parquet_export_20261227/{d}/{p.name}"))
    for p, src in candidates:
        try:
            st = p.stat()
        except OSError:
            continue
        prev = con.execute("SELECT size,mtime FROM ingest_sources WHERE path=?", (str(p),)).fetchone()
        if prev and prev[0] == st.st_size and abs(prev[1] - st.st_mtime) < 1e-6:
            continue
        # skip files modified in the last 20s (may still be copying)
        if time.time() - st.st_mtime < 20:
            continue
        uuids: list[str] = []
        try:
            if p.suffix == ".parquet":
                if not parquet_complete(p):
                    continue
                pf = pq.ParquetFile(p)
                col = "uuid_upper" if "uuid_upper" in pf.schema_arrow.names else "source_id"
                for b in pf.iter_batches(columns=[col], batch_size=50000):
                    uuids.extend(x.strip().upper() for x in b.column(0).to_pylist() if x)
            else:
                with open(p, encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip().split(",")[0].strip().strip('"').upper()
                        if s and s not in ("UUID", "UUID_UPPER", "SOURCE_ID", "PDF_UUID"):
                            uuids.append(s)
        except Exception as e:
            log(f"INGEST skip {src}: {type(e).__name__}: {str(e)[:120]}")
            continue
        before = con.total_changes
        con.executemany("INSERT OR IGNORE INTO archived_uuids(uuid_upper,source,added_at) VALUES(?,?,?)",
                        [(u, src, now_iso()) for u in uuids])
        added = con.total_changes - before
        con.execute("INSERT OR REPLACE INTO ingest_sources VALUES(?,?,?,?,?)",
                    (str(p), st.st_size, st.st_mtime, added, now_iso()))
        con.commit()
        added_total += added
        log(f"INGEST {src} uuids={len(uuids)} new={added}")
    if added_total:
        mark_archived(con)
    return added_total


def mark_archived(con: sqlite3.Connection) -> None:
    """Rows not yet downloaded that turn out to be archived are skipped."""
    con.execute("""UPDATE catalog_docs SET pdf_status='archived', updated_at=?
                   WHERE pdf_status IN ('pending','retry')
                     AND uuid_upper IN (SELECT uuid_upper FROM archived_uuids)""", (now_iso(),))
    con.commit()


def sync_catalog(con: sqlite3.Connection) -> int:
    """Incrementally sync catalog.jsonl -> catalog_docs. Only non-archived UUIDs are queued."""
    if not CATALOG_JSONL.exists():
        return 0
    size = CATALOG_JSONL.stat().st_size
    offset = int(meta_get(con, "catalog_offset", "0") or 0)
    if size < offset:  # file replaced/truncated -> full rescan (INSERT OR IGNORE keeps state)
        offset = 0
    if size == offset:
        return 0
    new = 0
    with open(CATALOG_JSONL, "rb") as f:
        f.seek(offset)
        while True:
            pos = f.tell()
            line = f.readline()
            if not line:
                break
            if not line.endswith(b"\n"):
                f.seek(pos)  # partial line still being written
                break
            offset = f.tell()
            s = line.strip()
            if not s:
                continue
            try:
                r = json.loads(s)
            except json.JSONDecodeError:
                continue
            uid = str(r.get("pdf_uuid") or "").strip().upper()
            if not uid:
                continue
            archived = con.execute("SELECT 1 FROM archived_uuids WHERE uuid_upper=?", (uid,)).fetchone()
            cur = con.execute(
                """INSERT OR IGNORE INTO catalog_docs(uuid_upper,pdf_url,court,case_type,case_number,doc_date,title,
                   slice_id,discovered_at,pdf_status,instance,numar,denumire,data_pronuntarii,data_inregistrarii,
                   data_publicarii,tip,tematica,judecator,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (uid, r.get("pdf_href") or f"{PDF_BASE}{uid}", r.get("instance") or r.get("instance_label"),
                 r.get("tip") or r.get("tip_label"), r.get("numar"), r.get("data_pronuntarii"), r.get("denumire"),
                 r.get("slice_id"), r.get("fetched_at"), "archived" if archived else "pending",
                 r.get("instance"), r.get("numar"), r.get("denumire"), r.get("data_pronuntarii"),
                 r.get("data_inregistrarii"), r.get("data_publicarii"), r.get("tip"), r.get("tematica"),
                 r.get("judecator"), now_iso()))
            new += cur.rowcount
    meta_set(con, "catalog_offset", offset)
    con.commit()
    return new


# ---------------------------------------------------------------- HTTP (single global limiter)
class Http:
    def __init__(self, con: sqlite3.Connection, interval: float):
        self.con = con
        self.interval = max(MIN_INTERVAL, interval)

    def wait_slot(self) -> bool:
        """Sleep until the shared limiter allows the next request. Returns False if stop requested."""
        while not STOP:
            last = float(meta_get(self.con, "last_request_epoch", "0") or 0)
            backoff_until = float(meta_get(self.con, "backoff_until_epoch", "0") or 0)
            now = time.time()
            target = max(last + self.interval, backoff_until)
            if now >= target:
                return True
            time.sleep(min(5.0, target - now))
        return False

    def get(self, url: str, accept: str, timeout: int = 120) -> tuple[int, bytes, dict[str, str], str | None]:
        meta_set(self.con, "last_request_epoch", time.time())
        self.con.execute("UPDATE meta SET value=CAST(value AS INTEGER)+1 WHERE key='http_requests_total'")
        if self.con.execute("SELECT 1 FROM meta WHERE key='http_requests_total'").fetchone() is None:
            meta_set(self.con, "http_requests_total", 1)
        self.con.commit()
        log(f"HTTP GET t={time.time():.3f} {url[:160]}")
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
        return self._read_with_deadline(req, timeout)

    def _read_with_deadline(self, req: urllib.request.Request, timeout: float) -> tuple[int, bytes, dict[str, str], str | None]:
        """Bound the entire request, including DNS, connection and a slowly arriving body."""
        if threading.current_thread() is not threading.main_thread():
            raise RuntimeError("court HTTP requests must run in the main thread")
        if signal.getitimer(signal.ITIMER_REAL) != (0.0, 0.0):
            raise RuntimeError("cannot set court HTTP deadline while another alarm is active")
        response_state: dict[str, Any] = {}

        class RequestDeadline(BaseException):
            pass

        def expired(_s: int, _f: Any) -> None:
            raise RequestDeadline()

        previous = signal.signal(signal.SIGALRM, expired)
        try:
            signal.setitimer(signal.ITIMER_REAL, max(0.001, timeout * 1.5))
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return resp.status, resp.read(), {k.lower(): v for k, v in resp.headers.items()}, None
            except urllib.error.HTTPError as e:
                response_state["error"] = (e.code, {k.lower(): v for k, v in (e.headers.items() if e.headers else [])})
                body = b""
                try:
                    body = e.read()
                except Exception:
                    pass
                return e.code, body, {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}, None
            except Exception as e:
                return 0, b"", {}, f"{type(e).__name__}: {str(e)[:160]}"
        except RequestDeadline:
            if "error" in response_state:
                code, headers = response_state["error"]
                return code, b"", headers, None
            return 0, b"", {}, f"TimeoutError: court request exceeded total deadline of {timeout * 1.5:g}s"
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)


def is_challenge(body: bytes, headers: dict[str, str]) -> bool:
    low = body[:20000].decode("utf-8", errors="replace").lower()
    return ("cf-chl" in low or "just a moment" in low or "captcha" in low
            or ("cloudflare" in headers.get("server", "") and "challenge" in low))


def register_outcome(con: sqlite3.Connection, kind: str, detail: str) -> float:
    """kind: ok | refusal | transient. Applies persisted backoff. Returns seconds to back off."""
    if kind == "ok":
        meta_set(con, "refusal_streak", 0)
        meta_set(con, "transient_streak", 0)
        con.commit()
        return 0.0
    key = "refusal_streak" if kind == "refusal" else "transient_streak"
    streak = int(meta_get(con, key, "0") or 0) + 1
    meta_set(con, key, streak)
    sched = BACKOFF_REFUSAL if kind == "refusal" else BACKOFF_TRANSIENT
    delay = sched[min(streak - 1, len(sched) - 1)]
    meta_set(con, "backoff_until_epoch", time.time() + delay)
    meta_set(con, "backoff_reason", f"{kind}: {detail}; streak={streak}; sleep={delay}s")
    con.execute("INSERT INTO events(at,kind,detail) VALUES(?,?,?)", (now_iso(), f"http_{kind}", f"{detail}; backoff {delay}s"))
    if kind == "refusal":
        con.execute("INSERT INTO meta(key,value) VALUES('refusal_total','1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1")
    else:
        con.execute("INSERT INTO meta(key,value) VALUES('transient_total','1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1")
    con.commit()
    log(f"BACKOFF {kind} {detail} streak={streak} sleep={delay}s")
    return float(delay)


# ---------------------------------------------------------------- Stage 1
def catalog_pending(con: sqlite3.Connection) -> bool:
    return con.execute("SELECT 1 FROM slices WHERE status NOT IN ('done','zero') LIMIT 1").fetchone() is not None


def stage1_step(con: sqlite3.Connection, http: Http) -> str:
    s = con.execute("SELECT * FROM slices WHERE status NOT IN ('done','zero') ORDER BY ord LIMIT 1").fetchone()
    if s is None:
        return "catalog_done"
    sid = s["slice_id"]
    page = int(s["next_page"])
    if not http.wait_slot():
        return "stopped"
    url = crawler.list_url(s["instance_code"], s["tip_code"], int(s["year"]), page)
    code, body, headers, err = http.get(url, "text/html")
    if err is not None:
        register_outcome(con, "transient", f"catalog {sid} p={page} {err}")
        return "transient"
    text = body.decode("utf-8", errors="replace")
    if code in (403, 429) or code >= 500 or (code == 200 and is_challenge(body, headers)):
        register_outcome(con, "refusal", f"catalog {sid} p={page} HTTP {code}")
        return "refusal"
    if code != 200:
        # unexpected 4xx: record and move on to next slice to avoid a loop
        con.execute("UPDATE slices SET status='error', last_error=?, updated_at=? WHERE slice_id=?",
                    (f"HTTP {code}", now_iso(), sid))
        con.commit()
        log(f"CATALOG {sid} p={page} unexpected HTTP {code}; slice marked error")
        return "error"
    register_outcome(con, "ok", "")
    total, rows, is_empty_view = crawler.parse_rows(text, s["instance_code"], s["instance_label"], s["tip_code"],
                                                    s["tip_label"], int(s["year"]), page, sid)
    expected = s["expected_total"] if s["expected_total"] is not None else total
    if page == 0 and (total == 0 or (total is None and is_empty_view)):
        con.execute("UPDATE slices SET status='zero', expected_total=0, updated_at=? WHERE slice_id=?", (now_iso(), sid))
        con.commit()
        write_legacy_slices(con)
        log(f"CATALOG {sid} -> zero results")
        return "ok"
    new = 0
    if rows:
        with open(CATALOG_JSONL, "a", encoding="utf-8") as out:
            for rec in rows:
                uid = rec["pdf_uuid"] or ""
                key = uid or f"NOUUID:{sid}:{rec['numar']}:{rec['data_pronuntarii']}"
                if con.execute("SELECT 1 FROM catalog_seen WHERE k=?", (key,)).fetchone():
                    continue
                con.execute("INSERT INTO catalog_seen(k) VALUES(?)", (key,))
                out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                new += 1
            out.flush()
            os.fsync(out.fileno())
    empty_streak = 0 if rows else int(s["empty_streak"]) + 1
    done = False
    if empty_streak >= 2:
        done = True
    elif expected is not None:
        max_page = max(0, (int(expected) + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE - 1)
        done = page >= max_page
    elif len(rows) < ITEMS_PER_PAGE:
        done = True
    con.execute("""UPDATE slices SET status=?, next_page=?, expected_total=?, rows_written=rows_written+?,
                   empty_streak=?, updated_at=? WHERE slice_id=?""",
                ("done" if done else "in_progress", page + 1, expected, new, empty_streak, now_iso(), sid))
    con.commit()
    sync_catalog(con)
    write_legacy_slices(con)
    log(f"CATALOG {sid} p={page} rows={len(rows)} new={new} expected={expected}{' DONE' if done else ''}")
    return "ok"


def ensure_seen(con: sqlite3.Connection) -> None:
    con.execute("CREATE TABLE IF NOT EXISTS catalog_seen (k TEXT PRIMARY KEY)")
    if con.execute("SELECT COUNT(*) FROM catalog_seen").fetchone()[0] == 0 and CATALOG_JSONL.exists():
        batch = []
        with open(CATALOG_JSONL, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                batch.append((r.get("pdf_uuid") or f"NOUUID:{r.get('slice_id')}:{r.get('numar')}:{r.get('data_pronuntarii')}",))
        con.executemany("INSERT OR IGNORE INTO catalog_seen(k) VALUES(?)", batch)
        con.commit()


def write_legacy_slices(con: sqlite3.Connection) -> None:
    """Mirror slice progress back to instante-catalog/slices_state.json (compatible format)."""
    out = {}
    for r in con.execute("SELECT * FROM slices WHERE status!='pending' ORDER BY ord"):
        out[r["slice_id"]] = {"status": r["status"], "next_page": r["next_page"], "expected_total": r["expected_total"],
                              "rows_written": r["rows_written"], "updated_at": r["updated_at"]}
    try:
        atomic_json(SLICES_STATE_JSON, out)
    except OSError:
        pass


# ---------------------------------------------------------------- Stage 2
def pdf_queue_count(con: sqlite3.Connection) -> int:
    return con.execute("""SELECT COUNT(*) FROM catalog_docs c WHERE c.pdf_status IN ('pending','retry')
                          AND NOT EXISTS (SELECT 1 FROM archived_uuids a WHERE a.uuid_upper=c.uuid_upper)""").fetchone()[0]


def next_pdf(con: sqlite3.Connection) -> sqlite3.Row | None:
    return con.execute("""SELECT * FROM catalog_docs c WHERE c.pdf_status IN ('pending','retry')
                          AND NOT EXISTS (SELECT 1 FROM archived_uuids a WHERE a.uuid_upper=c.uuid_upper)
                          ORDER BY c.discovered_at DESC, c.rowid DESC LIMIT 1""").fetchone()


def stage2_step(con: sqlite3.Connection, http: Http) -> str:
    d = next_pdf(con)
    if d is None:
        return "queue_empty"
    uid = d["uuid_upper"]
    free = shutil.disk_usage(PIPE_DIR).free
    if free < DISK_RESERVE_BYTES:
        log(f"DISK LOW free={free/1024**3:.2f} GiB; pausing PDF downloads")
        time.sleep(60)
        return "disk_low"
    if not http.wait_slot():
        return "stopped"
    url = d["pdf_url"] or f"{PDF_BASE}{uid}"
    code, body, headers, err = http.get(url, "application/pdf")
    attempts = int(d["attempts"]) + 1
    if err is not None:
        register_outcome(con, "transient", f"pdf {uid} {err}")
        con.execute("UPDATE catalog_docs SET attempts=?, last_error=?, updated_at=? WHERE uuid_upper=?",
                    (attempts, err, now_iso(), uid))
        con.commit()
        return "transient"
    if code in (403, 429) or code >= 500 or (code == 200 and is_challenge(body, headers) and body[:5] != b"%PDF-"):
        register_outcome(con, "refusal", f"pdf {uid} HTTP {code}")
        con.execute("UPDATE catalog_docs SET last_error=?, updated_at=? WHERE uuid_upper=?",
                    (f"HTTP {code} refusal", now_iso(), uid))
        con.commit()
        return "refusal"
    register_outcome(con, "ok", "")
    if code == 404 or code == 410:
        con.execute("UPDATE catalog_docs SET pdf_status='missing_404', attempts=?, last_error=?, updated_at=? WHERE uuid_upper=?",
                    (attempts, f"HTTP {code}", now_iso(), uid))
        con.commit()
        log(f"PDF {uid} HTTP {code} -> missing_404")
        return "missing"
    if code != 200 or body[:5] != b"%PDF-":
        status = "failed" if attempts >= MAX_DOC_ATTEMPTS else "retry"
        con.execute("UPDATE catalog_docs SET pdf_status=?, attempts=?, last_error=?, updated_at=? WHERE uuid_upper=?",
                    (status, attempts, f"HTTP {code} header={body[:16]!r}", now_iso(), uid))
        con.commit()
        log(f"PDF {uid} HTTP {code} invalid body -> {status}")
        return "invalid"
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    pdf_path = PDF_DIR / f"{uid}.pdf"
    tmp = pdf_path.with_suffix(".part")
    tmp.write_bytes(body)
    os.replace(tmp, pdf_path)
    meta = {k: d[k] for k in ("slice_id", "instance", "numar", "denumire", "data_pronuntarii", "data_inregistrarii",
                              "data_publicarii", "tip", "tematica", "judecator")}
    meta["pdf_uuid"] = uid
    meta["pdf_href"] = url
    row = extractor.process_one((meta, str(PDF_DIR)))
    row["uuid_upper"] = uid
    row["court"] = d["court"]
    row["case_type"] = d["case_type"]
    row["pdf_url"] = url
    row["downloaded_at"] = now_iso()
    ok = row["extract_status"] == "ok" and (row["char_count"] or 0) > 0
    if ok:
        status = "extracted"
    elif attempts >= MAX_DOC_ATTEMPTS:
        status = "extract_failed"
    else:
        status = "retry"
    if status == "retry":
        pdf_path.unlink(missing_ok=True)
    else:
        con.execute("INSERT OR REPLACE INTO extracted_text(uuid_upper,row_json) VALUES(?,?)",
                    (uid, json.dumps(row, ensure_ascii=False)))
    con.execute("""UPDATE catalog_docs SET pdf_status=?, attempts=?, last_error=?, pdf_sha256=?, pdf_bytes=?, page_count=?,
                   char_count=?, extract_status=?, extract_engine=?, has_trailing_bytes=?, downloaded_at=?, updated_at=?
                   WHERE uuid_upper=?""",
                (status, attempts, row.get("extract_error"), row.get("pdf_sha256"), row.get("pdf_bytes"),
                 row.get("page_count"), row.get("char_count"), row.get("extract_status"), row.get("extract_engine"),
                 1 if row.get("has_trailing_bytes") else 0, row["downloaded_at"], now_iso(), uid))
    con.commit()
    log(f"PDF {uid} HTTP {code} bytes={len(body)} extract={row['extract_status']} engine={row['extract_engine']} "
        f"pages={row['page_count']} chars={row['char_count']} trailing_sig={row['has_trailing_bytes']} -> {status}")
    return "ok" if ok else "extract_problem"


# ---------------------------------------------------------------- shards + upload
def next_shard_id(con: sqlite3.Connection) -> str:
    day = datetime.now().strftime("%Y%m%d")
    n = con.execute("SELECT COUNT(*) FROM shards WHERE shard_id LIKE ?", (f"instante_inc_{day}_%",)).fetchone()[0]
    while True:
        n += 1
        sid = f"instante_inc_{day}_{n:04d}"
        if not con.execute("SELECT 1 FROM shards WHERE shard_id=?", (sid,)).fetchone() and not (SHARD_DIR / f"{sid}.parquet").exists():
            return sid


def pack_shard(con: sqlite3.Connection, shard_size: int, flush: bool) -> str | None:
    rows = con.execute("SELECT uuid_upper FROM catalog_docs WHERE pdf_status IN ('extracted','extract_failed') ORDER BY downloaded_at").fetchall()
    n = len(rows)
    if n == 0 or (n < shard_size and not flush):
        return None
    take = rows if flush else rows[:shard_size]
    ids = [r[0] for r in take]
    recs = []
    for uid in ids:
        t = con.execute("SELECT row_json FROM extracted_text WHERE uuid_upper=?", (uid,)).fetchone()
        if t is None:
            continue
        rec = json.loads(t[0])
        recs.append(rec)
    if not recs:
        return None
    SHARD_DIR.mkdir(parents=True, exist_ok=True)
    sid = next_shard_id(con)
    for rec in recs:
        rec["shard_id"] = sid
    cols = {f.name: [r.get(f.name) for r in recs] for f in SHARD_SCHEMA}
    table = pa.Table.from_pydict(cols, schema=SHARD_SCHEMA)
    path = SHARD_DIR / f"{sid}.parquet"
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd", compression_level=9)
    # verify: readable, row count, uuid set, zstd codec
    pf = pq.ParquetFile(tmp)
    back = pq.read_table(tmp, columns=["uuid_upper", "char_count", "pdf_sha256"])
    codecs = {pf.metadata.row_group(i).column(j).compression for i in range(pf.metadata.num_row_groups)
              for j in range(pf.metadata.num_columns)}
    if pf.metadata.num_rows != len(recs) or set(back.column(0).to_pylist()) != {r["uuid_upper"] for r in recs} or codecs != {"ZSTD"}:
        tmp.unlink(missing_ok=True)
        raise RuntimeError(f"shard verification failed for {sid}")
    os.replace(tmp, path)
    digest = sha256_file(path)
    (SHARD_DIR / f"{sid}.sha256").write_text(f"{digest}  {path.name}\n")
    con.execute("INSERT INTO shards(shard_id,path,rows,bytes,sha256,status,remote_path,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (sid, str(path), len(recs), path.stat().st_size, digest, "packed", f"{HF_PREFIX}/{path.name}", now_iso()))
    con.executemany("UPDATE catalog_docs SET pdf_status='packed', shard_id=?, updated_at=? WHERE uuid_upper=?",
                    [(sid, now_iso(), r["uuid_upper"]) for r in recs])
    con.commit()
    log(f"SHARD packed {sid} rows={len(recs)} bytes={path.stat().st_size} sha256={digest[:16]} verified=True")
    return sid


def upload_pending_shards(con: sqlite3.Connection) -> None:
    pend = con.execute("SELECT * FROM shards WHERE status IN ('packed','upload_failed') ORDER BY created_at").fetchall()
    if not pend:
        return
    token = os.environ.get("HF_TOKEN_IONDOPOMOHA")
    if not token:
        log("UPLOAD skipped: HF_TOKEN_IONDOPOMOHA not set")
        return
    from huggingface_hub import HfApi
    api = HfApi(token=token)
    for s in pend:
        path = Path(s["path"])
        remote = s["remote_path"]
        try:
            if not path.exists():
                raise FileNotFoundError(str(path))
            local_sha = sha256_file(path)
            if local_sha != s["sha256"]:
                raise RuntimeError("local shard sha256 changed since packing")
            api.upload_file(path_or_fileobj=str(path), path_in_repo=remote, repo_id=HF_REPO, repo_type="dataset",
                            commit_message=f"incremental shard {s['shard_id']} ({s['rows']} docs)")
            info = api.get_paths_info(HF_REPO, [remote], repo_type="dataset")
            if not info:
                raise RuntimeError("remote path not found after upload")
            ri = info[0]
            remote_sha = getattr(getattr(ri, "lfs", None), "sha256", None)
            remote_size = getattr(ri, "size", None)
            if remote_sha:
                ok = remote_sha == local_sha
            else:
                ok = remote_size == path.stat().st_size
            if not ok:
                raise RuntimeError(f"remote verify mismatch sha={remote_sha} size={remote_size}")
            con.execute("UPDATE shards SET status='uploaded', remote_sha256=?, uploaded_at=?, upload_attempts=upload_attempts+1, last_error=NULL WHERE shard_id=?",
                        (remote_sha or f"size:{remote_size}", now_iso(), s["shard_id"]))
            uids = [r[0] for r in con.execute("SELECT uuid_upper FROM catalog_docs WHERE shard_id=?", (s["shard_id"],))]
            con.execute("UPDATE catalog_docs SET pdf_status='uploaded', updated_at=? WHERE shard_id=?", (now_iso(), s["shard_id"]))
            con.executemany("DELETE FROM extracted_text WHERE uuid_upper=?", [(u,) for u in uids])
            con.commit()
            evicted = 0
            for u in uids:
                p = PDF_DIR / f"{u}.pdf"
                if p.exists():
                    p.unlink()
                    evicted += 1
            log(f"UPLOAD verified {remote} rows={s['rows']} remote_sha256={remote_sha} evicted_pdfs={evicted}")
        except Exception as e:
            con.execute("UPDATE shards SET status='upload_failed', upload_attempts=upload_attempts+1, last_error=? WHERE shard_id=?",
                        (f"{type(e).__name__}: {str(e)[:300]}", s["shard_id"]))
            event(con, "upload_failed", f"{s['shard_id']}: {e}")
            con.commit()
            log(f"UPLOAD failed {s['shard_id']}: {type(e).__name__}: {str(e)[:200]} (will retry later)")


# ---------------------------------------------------------------- status
def write_status(con: sqlite3.Connection, state: str, phase: str = "", started_at: str = "") -> None:
    q = lambda sql: con.execute(sql).fetchone()[0]
    data = {
        "state": state, "phase": phase, "pid": os.getpid(), "started_at": started_at, "updated_at": now_iso(),
        "slices_total": q("SELECT COUNT(*) FROM slices"),
        "slices_done": q("SELECT COUNT(*) FROM slices WHERE status IN ('done','zero')"),
        "archived_uuids": q("SELECT COUNT(*) FROM archived_uuids"),
        "catalog_docs": q("SELECT COUNT(*) FROM catalog_docs"),
        "backoff_until_epoch": float(meta_get(con, "backoff_until_epoch", "0") or 0),
        "backoff_reason": meta_get(con, "backoff_reason", ""),
    }
    atomic_json(STATUS_PATH, data)


# ---------------------------------------------------------------- main loop
def legacy_crawler_alive() -> int | None:
    try:
        pid = int((CATALOG_DIR / "crawler.pid").read_text().strip())
    except Exception:
        return None
    try:
        cmd = Path(f"/proc/{pid}/cmdline").read_bytes().decode(errors="replace")
    except Exception:
        return None
    return pid if "crawl_instante_catalog.py" in cmd else None


def run(args: argparse.Namespace) -> int:
    for d in (PIPE_DIR, PDF_DIR, SHARD_DIR):
        d.mkdir(parents=True, exist_ok=True)
    lock_f = open(LOCK_PATH, "w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another orchestrator holds the lock; exiting", flush=True)
        return 2
    legacy = legacy_crawler_alive()
    if legacy:
        print(f"standalone crawler PID {legacy} is still running; refusing to start (single-client rule)", flush=True)
        return 3
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    PID_PATH.write_text(str(os.getpid()))
    started_at = now_iso()
    con = connect()
    init_db(con)
    ensure_seen(con)
    ingest_archived(con)
    sync_catalog(con)
    mark_archived(con)
    http = Http(con, args.interval)
    log(f"START pid={os.getpid()} interval={http.interval}s smoke={args.smoke} flush={args.flush}")

    if args.flush and not args.smoke:
        pack_shard(con, args.shard_size, flush=True)
        upload_pending_shards(con)
        return 0

    smoke_done = 0
    last_maint = 0.0
    last_upload_try = 0.0
    turn = meta_get(con, "next_turn", "pdf")
    pdf_done_session = 0
    try:
        while not STOP and not STOP_PATH.exists():
            if time.time() - last_maint > 30:
                ingest_archived(con)
                sync_catalog(con)
                last_maint = time.time()
                n_ext = con.execute("SELECT COUNT(*) FROM catalog_docs WHERE pdf_status IN ('extracted','extract_failed')").fetchone()[0]
                if n_ext >= args.shard_size:
                    pack_shard(con, args.shard_size, flush=False)
                if time.time() - last_upload_try > 600 or n_ext >= args.shard_size:
                    upload_pending_shards(con)
                    last_upload_try = time.time()
                write_status(con, "running", turn, started_at)

            cat = catalog_pending(con)
            pdfs = pdf_queue_count(con)
            if args.smoke:
                if smoke_done >= args.smoke or pdfs == 0:
                    break
                res = stage2_step(con, http)
                if res == "ok":
                    smoke_done += 1
                continue

            if not cat and not pdfs:
                write_status(con, "idle", "waiting", started_at)
                # nothing to fetch: still pack/upload remainders periodically
                for _ in range(12):
                    if STOP or STOP_PATH.exists():
                        break
                    time.sleep(5)
                n_ext = con.execute("SELECT COUNT(*) FROM catalog_docs WHERE pdf_status IN ('extracted','extract_failed')").fetchone()[0]
                if n_ext and time.time() - float(meta_get(con, "last_idle_flush", "0") or 0) > 6 * 3600:
                    pack_shard(con, args.shard_size, flush=True)
                    meta_set(con, "last_idle_flush", time.time())
                    con.commit()
                upload_pending_shards(con)
                last_maint = 0
                continue

            if cat and pdfs:
                choice = turn
            elif pdfs:
                choice = "pdf"
            else:
                choice = "catalog"
            if choice == "pdf":
                stage2_step(con, http)
                pdf_done_session += 1
                turn = "catalog"
            else:
                stage1_step(con, http)
                turn = "pdf"
            meta_set(con, "next_turn", turn)
            con.commit()
    except Exception as e:
        log(f"CRASH {type(e).__name__}: {e}\n{traceback.format_exc()}")
        event(con, "crash", f"{type(e).__name__}: {e}")
        con.commit()
        write_status(con, "crashed", "", started_at)
        return 1
    finally:
        if args.smoke:
            sid = pack_shard(con, args.shard_size, flush=True)
            if sid and not args.no_upload:
                upload_pending_shards(con)
        write_legacy_slices(con)
        log(f"EXIT smoke_done={smoke_done} pdf_steps={pdf_done_session}")
        if not args.smoke:
            write_status(con, "stopped", "", started_at)
        try:
            if PID_PATH.read_text().strip() == str(os.getpid()):
                PID_PATH.unlink()
        except Exception:
            pass
    return 0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=MIN_INTERVAL)
    ap.add_argument("--shard-size", type=int, default=500)
    ap.add_argument("--smoke", type=int, default=0, help="download+extract N missing PDFs, pack shard, exit")
    ap.add_argument("--flush", action="store_true", help="pack remaining extracted PDFs into a shard and upload, then exit")
    ap.add_argument("--no-upload", action="store_true")
    ap.add_argument("--init-only", action="store_true")
    args = ap.parse_args()
    if args.init_only:
        con = connect()
        init_db(con)
        ensure_seen(con)
        ingest_archived(con)
        sync_catalog(con)
        mark_archived(con)
        for r in con.execute("SELECT pdf_status, COUNT(*) FROM catalog_docs GROUP BY pdf_status"):
            print(dict(r))
        print("archived", con.execute("SELECT COUNT(*) FROM archived_uuids").fetchone()[0])
        print("slices", [dict(r) for r in con.execute("SELECT slice_id,status,next_page,expected_total,rows_written FROM slices WHERE status!='pending'")])
        return
    sys.exit(run(args))


if __name__ == "__main__":
    main()
