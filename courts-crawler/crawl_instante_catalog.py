#!/usr/bin/env python3
"""Stage 1 Full instante.justice.md Metadata/UUID Catalog Crawler (unattended, resumable).

Strictly honors robots.txt Crawl-delay: 10 (default 10.1s minimum interval).
No Cloudflare/captcha bypass: records refusals and pauses cleanly on consecutive blocks.
Iterates newest years first (2026 -> 2010) across all 18 leaf courts x 3 case types.

Writes to --out-dir (default /workspace/civic-commons/courts/instante-catalog):
  - catalog.jsonl                      (append-only metadata + pdf_uuid rows)
  - slices_state.json                  (atomic per-slice resume checkpoint)
  - status.json                        (live telemetry & PID)
  - instante_catalog_checkpoint.parquet (periodic Zstd Parquet snapshot)
  - MANIFEST.sha256                    (updated on each Parquet checkpoint)
"""
from __future__ import annotations

import argparse
import hashlib
import html as html_lib
import json
import os
import re
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

BASE = "https://instante.justice.md/ro/hotaririle-instantei"
PDF_BASE = "https://instante.justice.md/pigd_integration/pdf/"
UA = "Mozilla/5.0 (compatible; CivicCommons-Moldova/1.0; +https://cohesionlab.org; polite metadata catalog)"
ITEMS_PER_PAGE = 50

COURTS: list[tuple[str, str]] = [
    ("3", "Judecătoria Chișinău"),
    ("2", "Curtea de Apel Centru"),
    ("10", "Judecătoria Bălți"),
    ("13", "Judecătoria Orhei"),
    ("9", "Curtea de Apel Nord"),
    ("11", "Judecătoria Drochia"),
    ("7", "Judecătoria Căuşeni"),
    ("5", "Judecătoria Hînceşti"),
    ("12", "Judecătoria Edineț"),
    ("20", "Judecătoria Cahul"),
    ("14", "Judecătoria Soroca"),
    ("15", "Judecătoria Ungheni"),
    ("6", "Judecătoria Străşeni"),
    ("17", "Curtea de apel Sud, sediul Cahul"),
    ("21", "Judecătoria Comrat"),
    ("4", "Judecătoria Criuleni"),
    ("22", "Judecătoria Cimișlia"),
    ("19", "Curtea de apel Sud, sediul Comrat"),
]

TIPS: list[tuple[str, str]] = [
    ("1", "Civil"),
    ("2", "Contravențional"),
    ("3", "Penal"),
]

YEARS: list[int] = list(range(2026, 2009, -1))  # 2026 -> 2010

CATALOG_SCHEMA = pa.schema([
    ("slice_id", pa.string()),
    ("instance_code", pa.string()),
    ("instance_label", pa.string()),
    ("tip_code", pa.string()),
    ("tip_label", pa.string()),
    ("year", pa.int32()),
    ("instance", pa.string()),
    ("numar", pa.string()),
    ("denumire", pa.string()),
    ("data_pronuntarii", pa.string()),
    ("data_inregistrarii", pa.string()),
    ("data_publicarii", pa.string()),
    ("tip", pa.string()),
    ("tematica", pa.string()),
    ("judecator", pa.string()),
    ("pdf_uuid", pa.string()),
    ("pdf_href", pa.string()),
    ("page", pa.int32()),
    ("fetched_at", pa.string()),
])

STOP_REQUESTED = False


def _handle_signal(signum: int, _frame: Any) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def atomic_write_json(path: Path, data: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def list_url(inst: str, tip: str, year: int, page: int) -> str:
    q = {
        "Instance": inst,
        "Tipul_dosarului": tip,
        "date": f"{year}-01-01 TO {year}-12-31",
        "items_per_page": str(ITEMS_PER_PAGE),
    }
    if page > 0:
        q["page"] = str(page)
    return BASE + "?" + urllib.parse.urlencode(q)


def fetch_once(url: str, timeout: int = 90) -> tuple[int, str, dict[str, str]]:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, body, headers
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace") if e.fp else ""
        headers = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
        return e.code, body, headers


def is_refusal(code: int, body: str, headers: dict[str, str]) -> bool:
    if code in (403, 429, 503):
        return True
    low = body.lower()
    cf = (
        ("cf-ray" in headers)
        or ("cloudflare" in headers.get("server", "").lower())
        or ("captcha" in low)
        or ("cf-chl" in low)
        or ("just a moment" in low)
    )
    return code == 200 and cf and "rezultate" not in low


def parse_rows(
    html: str,
    inst_code: str,
    inst_label: str,
    tip_code: str,
    tip_label: str,
    year: int,
    page: int,
    slice_id: str,
) -> tuple[int | None, list[dict[str, Any]], bool]:
    m = re.search(r"Rezultate:\s*<b>([\d\s\u00a0\.,]+)</b>", html)
    total = int(re.sub(r"[^\d]", "", m.group(1))) if m else None
    tb = re.search(r"<tbody>(.*?)</tbody>", html, re.S | re.I)
    body = tb.group(1) if tb else ""
    rows: list[dict[str, Any]] = []
    fetched = now_iso()

    for tr in re.findall(r"<tr\b[^>]*>(.*?)</tr>", body, re.S | re.I):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
        if len(tds) < 5:
            continue
        clean = [html_lib.unescape(re.sub(r"<[^>]+>", "", t)) for t in tds]
        clean = [re.sub(r"\s+", " ", c).strip() for c in clean]
        pdf_m = re.search(r"pigd_integration/pdf/([A-Fa-f0-9\-]+)", tr)
        uuid = pdf_m.group(1).upper() if pdf_m else ""
        while len(clean) < 9:
            clean.append("")
        rows.append({
            "slice_id": slice_id,
            "instance_code": inst_code,
            "instance_label": inst_label,
            "tip_code": tip_code,
            "tip_label": tip_label,
            "year": year,
            "instance": clean[0],
            "numar": clean[1],
            "denumire": clean[2],
            "data_pronuntarii": clean[3],
            "data_inregistrarii": clean[4],
            "data_publicarii": clean[5],
            "tip": clean[6],
            "tematica": clean[7],
            "judecator": clean[8],
            "pdf_uuid": uuid,
            "pdf_href": f"{PDF_BASE}{uuid}" if uuid else "",
            "page": page,
            "fetched_at": fetched,
        })

    is_empty_view = (not rows) and (
        "view-empty" in html or "view-hotaririle-instantei" in html
    )
    return total, rows, is_empty_view


def build_parquet_checkpoint(jsonl_path: Path, pq_path: Path, manifest_path: Path) -> tuple[int, float]:
    if not jsonl_path.exists():
        return 0, 0.0
    tmp_pq = pq_path.with_suffix(".parquet.tmp")
    total_rows = 0
    batch: dict[str, list[Any]] = {f.name: [] for f in CATALOG_SCHEMA}
    BATCH_SIZE = 10000

    with pq.ParquetWriter(tmp_pq, CATALOG_SCHEMA, compression="zstd", compression_level=6) as writer:
        with open(jsonl_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                for field in CATALOG_SCHEMA:
                    val = rec.get(field.name)
                    if field.name in ("year", "page") and val is not None:
                        val = int(val)
                    batch[field.name].append(val)
                total_rows += 1
                if len(batch["slice_id"]) >= BATCH_SIZE:
                    writer.write_table(pa.table(batch, schema=CATALOG_SCHEMA))
                    batch = {f.name: [] for f in CATALOG_SCHEMA}
        if batch["slice_id"]:
            writer.write_table(pa.table(batch, schema=CATALOG_SCHEMA))

    os.replace(tmp_pq, pq_path)
    mb = round(pq_path.stat().st_size / (1024 * 1024), 3)
    digest = sha256_file(pq_path)
    manifest_path.write_text(f"{digest}  {pq_path.name}\n", encoding="utf-8")
    return total_rows, mb


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", type=Path, default=Path("/workspace/civic-commons/courts/instante-catalog"))
    ap.add_argument("--delay", type=float, default=10.1, help="Minimum seconds between HTTP requests (>=10.0)")
    ap.add_argument("--checkpoint-every", type=int, default=25, help="Rebuild Parquet checkpoint every N pages")
    ap.add_argument("--test-slice", type=str, default="", help="Optional single slice 'inst:tip:year' e.g. '17:3:2026'")
    ap.add_argument("--max-pages", type=int, default=0, help="Optional cap on total HTTP pages fetched (0=unlimited)")
    args = ap.parse_args()

    delay = max(10.0, args.delay)
    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    jsonl_path = out_dir / "catalog.jsonl"
    state_path = out_dir / "slices_state.json"
    status_path = out_dir / "status.json"
    pq_path = out_dir / "instante_catalog_checkpoint.parquet"
    manifest_path = out_dir / "MANIFEST.sha256"

    # Load existing slice state
    slices_state: dict[str, dict[str, Any]] = {}
    if state_path.exists():
        try:
            slices_state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            slices_state = {}

    # Load existing seen keys from catalog.jsonl for exact deduplication on resume
    seen_keys: set[str] = set()
    total_rows = 0
    if jsonl_path.exists():
        with open(jsonl_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                total_rows += 1
                uid = rec.get("pdf_uuid") or f"NOUUID:{rec.get('slice_id')}:{rec.get('numar')}:{rec.get('data_pronuntarii')}"
                seen_keys.add(uid)

    # Build slice list: newest years first (2026 -> 2010)
    court_map = dict(COURTS)
    tip_map = dict(TIPS)
    if args.test_slice:
        ic, tc, yr = args.test_slice.split(":")
        all_slices = [(ic, court_map.get(ic, ic), tc, tip_map.get(tc, tc), int(yr))]
    else:
        all_slices = [
            (ic, il, tc, tl, y)
            for y in YEARS
            for (ic, il) in COURTS
            for (tc, tl) in TIPS
        ]

    started_at = now_iso()
    pages_fetched_session = 0
    errors_session = 0
    consecutive_refusals = 0
    last_req_ts: float | None = None
    last_pq_at: str | None = None
    pq_rows = 0
    pq_mb = 0.0

    def update_status(state_label: str, current_slice: str | None = None, note: str = "") -> None:
        done_cnt = sum(1 for v in slices_state.values() if v.get("status") in ("done", "zero"))
        atomic_write_json(status_path, {
            "state": state_label,
            "pid": os.getpid(),
            "started_at": started_at,
            "updated_at": now_iso(),
            "crawl_delay_sec": delay,
            "current_slice": current_slice,
            "slices_total": len(all_slices),
            "slices_completed": done_cnt,
            "total_rows_jsonl": total_rows,
            "total_unique_keys": len(seen_keys),
            "pages_fetched_session": pages_fetched_session,
            "errors_session": errors_session,
            "consecutive_refusals": consecutive_refusals,
            "last_parquet_checkpoint_at": last_pq_at,
            "parquet_rows": pq_rows,
            "parquet_mb": pq_mb,
            "note": note,
        })

    print(
        f"[{now_iso()}] START pid={os.getpid()} slices={len(all_slices)} existing_rows={total_rows} delay={delay}s",
        flush=True,
    )
    update_status("running")

    for (ic, il, tc, tl, year) in all_slices:
        if STOP_REQUESTED:
            break
        if args.max_pages and pages_fetched_session >= args.max_pages:
            break

        slice_id = f"inst-{ic}-tip-{tc}-{year}"
        st = slices_state.get(slice_id, {})
        if st.get("status") in ("done", "zero"):
            continue

        page = int(st.get("next_page", 0))
        expected_total: int | None = st.get("expected_total")
        slice_rows = int(st.get("rows_written", 0))
        empty_streak = 0

        print(f"[{now_iso()}] SLICE {slice_id} ({il} | {tl} | {year}) start_page={page}", flush=True)

        while not STOP_REQUESTED:
            if args.max_pages and pages_fetched_session >= args.max_pages:
                break

            # Enforce strict Crawl-delay >= 10s
            if last_req_ts is not None:
                wait = delay - (time.monotonic() - last_req_ts)
                if wait > 0:
                    time.sleep(wait)

            url = list_url(ic, tc, year, page)
            code = 0
            body = ""
            headers: dict[str, str] = {}
            fetch_ok = False
            refused = False

            for attempt in range(1, 6):
                last_req_ts = time.monotonic()
                try:
                    code, body, headers = fetch_once(url, timeout=90)
                except Exception as e:
                    errors_session += 1
                    backoff = min(240, 15 * (2 ** (attempt - 1)))
                    print(
                        f"[{now_iso()}] WARN {slice_id} p={page} attempt={attempt}/5 err={type(e).__name__}: {str(e)[:120]}; sleep {backoff}s",
                        flush=True,
                    )
                    time.sleep(backoff)
                    continue

                if is_refusal(code, body, headers):
                    refused = True
                    consecutive_refusals += 1
                    errors_session += 1
                    backoff = min(180, 30 * attempt)
                    print(
                        f"[{now_iso()}] REFUSAL {slice_id} p={page} HTTP {code} (consecutive={consecutive_refusals}); no bypass; sleep {backoff}s",
                        flush=True,
                    )
                    if consecutive_refusals >= 5:
                        break
                    time.sleep(backoff)
                    continue

                if code == 200:
                    fetch_ok = True
                    consecutive_refusals = 0
                    break
                else:
                    errors_session += 1
                    backoff = min(240, 15 * (2 ** (attempt - 1)))
                    print(
                        f"[{now_iso()}] WARN {slice_id} p={page} HTTP {code} attempt={attempt}/5; sleep {backoff}s",
                        flush=True,
                    )
                    time.sleep(backoff)

            if consecutive_refusals >= 5:
                update_status("paused_refusal", slice_id, "5 consecutive HTTP 403/429/503/CF refusals; stopped cleanly without bypass")
                print(f"[{now_iso()}] STOPPING: 5 consecutive refusals", flush=True)
                sys.exit(0)

            pages_fetched_session += 1

            if not fetch_ok:
                slices_state[slice_id] = {
                    "status": "error",
                    "next_page": page,
                    "expected_total": expected_total,
                    "rows_written": slice_rows,
                    "last_error": f"HTTP {code} after 5 attempts" if not refused else "refusal",
                    "updated_at": now_iso(),
                }
                atomic_write_json(state_path, slices_state)
                update_status("running", slice_id, f"slice {slice_id} page {page} failed after retries; advancing")
                break

            total, rows, is_empty_view = parse_rows(body, ic, il, tc, tl, year, page, slice_id)
            if expected_total is None and total is not None:
                expected_total = total

            if page == 0 and (total == 0 or (total is None and is_empty_view)):
                slices_state[slice_id] = {
                    "status": "zero",
                    "next_page": 0,
                    "expected_total": 0,
                    "rows_written": 0,
                    "updated_at": now_iso(),
                }
                atomic_write_json(state_path, slices_state)
                print(f"[{now_iso()}] SLICE {slice_id} -> zero results", flush=True)
                update_status("running", slice_id)
                break

            new_on_page = 0
            if rows:
                empty_streak = 0
                with open(jsonl_path, "a", encoding="utf-8") as out:
                    for rec in rows:
                        uid = rec["pdf_uuid"] or f"NOUUID:{slice_id}:{rec['numar']}:{rec['data_pronuntarii']}"
                        if uid in seen_keys:
                            continue
                        seen_keys.add(uid)
                        out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        new_on_page += 1
                        slice_rows += 1
                        total_rows += 1
            else:
                empty_streak += 1

            done_slice = False
            if empty_streak >= 2:
                done_slice = True
            elif expected_total is not None:
                max_page = max(0, (expected_total + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE - 1)
                if page >= max_page:
                    done_slice = True
            elif len(rows) < ITEMS_PER_PAGE:
                done_slice = True

            slices_state[slice_id] = {
                "status": "done" if done_slice else "in_progress",
                "next_page": page + 1,
                "expected_total": expected_total,
                "rows_written": slice_rows,
                "updated_at": now_iso(),
            }
            atomic_write_json(state_path, slices_state)

            print(
                f"[{now_iso()}] {slice_id} p={page} rows={len(rows)} new={new_on_page} total_expected={expected_total} total_jsonl={total_rows}",
                flush=True,
            )

            if pages_fetched_session % args.checkpoint_every == 0 or (done_slice and slice_rows > 0):
                pq_rows, pq_mb = build_parquet_checkpoint(jsonl_path, pq_path, manifest_path)
                last_pq_at = now_iso()
                print(
                    f"[{now_iso()}] CHECKPOINT parquet rows={pq_rows} size={pq_mb} MB",
                    flush=True,
                )

            update_status("running", slice_id)

            if done_slice:
                break
            page += 1

    # Final checkpoint on exit / stop / max-pages
    if total_rows > 0:
        pq_rows, pq_mb = build_parquet_checkpoint(jsonl_path, pq_path, manifest_path)
        last_pq_at = now_iso()
    final_state = "stopped_signal" if STOP_REQUESTED else ("max_pages_reached" if args.max_pages else "completed")
    update_status(final_state)
    print(f"[{now_iso()}] EXIT state={final_state} total_rows={total_rows} parquet_mb={pq_mb}", flush=True)


if __name__ == "__main__":
    main()
