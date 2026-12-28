#!/usr/bin/env python3
"""Weekly incremental refresher for icohesionlab/moldova-csj-decisions.

Uses the same public jqGrid endpoints as courts/run_csj_pipeline.py
(https://jurisprudenta.csj.md/<college>_grid.php, POST, sord=desc by id).
For each of the 5 colleges it reads page 1 (newest ids) and walks further pages only while
new ids keep appearing (max 3 pages per college). New rows are written as an incremental
Parquet shard with the exact csj_decisions.parquet schema and uploaded to
incremental/ on the HF dataset. Baseline csj_decisions.parquet is never rewritten.
"""
from __future__ import annotations

import argparse
import html
import json
import re
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (STATE, WORK, base_result, baseline_file, hf_download, hf_list, hf_upload, now_local,  # noqa: E402
                    polite_request, schema_compatible, stamp, write_json)

SOURCE = "csj"
REPO = "icohesionlab/moldova-csj-decisions"
BASE = "https://jurisprudenta.csj.md"
BASELINE_REPO_FILE = "csj_decisions.parquet"  # fetched from the public HF dataset into $CIVIC_BASELINE_DIR
SPACING = 4.0
MAX_PAGES = 3

GRIDS = [
    {"college": "col_civil", "endpoint": "col_civil_grid.php", "detail_pattern": "search_col_civil.php?id={id}",
     "fields": ["vezi", "nr_dosar", "data_examinare", "partile_dosar", "obiectul_litigiului", "problema_juridica", "procedura_examinare"]},
    {"college": "col_penal", "endpoint": "col_penal_grid.php", "detail_pattern": "search_col_penal.php?id={id}",
     "fields": ["vezi", "nr_dosar", "data_pronuntarii", "partile_dosar", "infractiunea", "problema_juridica", "procedura"]},
    {"college": "plen_penal", "endpoint": "plen_penal_grid.php", "detail_pattern": "search_plen_penal.php?id={id}",
     "fields": ["vezi", "nr_dosar", "data_pronuntarii", "partile_dosar", "infractiunea", "problema_juridica", "procedura"]},
    {"college": "plen_csj", "endpoint": "plen_csj_grid.php", "detail_pattern": "search_plen_csj.php?id={id}",
     "fields": ["vezi", "nr_dosar", "data", "obiectul_examinarii", "procedura"]},
    {"college": "cont_csm", "endpoint": "cont_csm_grid.php", "detail_pattern": "search_cont_csm.php?id={id}",
     "fields": ["vezi", "nr_dosar", "data", "partile_dosar", "hotarirea_csm_contestata"]},
]


def clean_str(val):
    if val is None:
        return None
    s = html.unescape(str(val)).strip()
    return s if s else None


def parse_year(date_str):
    if not date_str:
        return None
    m = re.search(r"(19\d{2}|20\d{2})", date_str)
    return int(m.group(1)) if m else None


def known_ids() -> tuple[dict[str, set[str]], object]:
    t = pq.read_table(baseline_file(REPO, BASELINE_REPO_FILE), columns=["college", "id"])
    known: dict[str, set[str]] = {}
    for c, i in zip(t.column("college").to_pylist(), t.column("id").to_pylist()):
        known.setdefault(c, set()).add(str(i))
    # include previously uploaded incremental shards (local copies + remote listing)
    for p in sorted((STATE / "csj").glob("csj_inc_*.parquet")):
        tt = pq.read_table(p, columns=["college", "id"])
        for c, i in zip(tt.column("college").to_pylist(), tt.column("id").to_pylist()):
            known.setdefault(c, set()).add(str(i))
    return known, pq.read_schema(baseline_file(REPO, BASELINE_REPO_FILE))


def remote_incremental() -> list[str]:
    return sorted(f for f in hf_list(REPO) if f.startswith("incremental/") and f.endswith(".parquet"))


def sync_remote_incremental(res: dict) -> None:
    local_dir = STATE / "csj"
    local_dir.mkdir(parents=True, exist_ok=True)
    for f in remote_incremental():
        name = Path(f).name
        if not (local_dir / name).exists():
            p = hf_download(REPO, f, WORK / "csj_remote")
            (local_dir / name).write_bytes(p.read_bytes())
            res["notes"].append(f"synced remote incremental shard {f}")


def grid_page(endpoint: str, page: int, rows: int = 100):
    return polite_request("POST", f"{BASE}/{endpoint}", data={
        "_search": "false", "nd": str(int(time.time() * 1000)), "rows": str(rows), "page": str(page),
        "sidx": "id", "sord": "desc"}, headers={
        "Content-Type": "application/x-www-form-urlencoded; charset=utf-8", "Accept": "application/json"},
        spacing=SPACING)


def run(dry_run: bool = False, max_new: int = 20) -> dict:
    res = base_result(SOURCE, REPO)
    (STATE / "csj").mkdir(parents=True, exist_ok=True)
    try:
        sync_remote_incremental(res)
    except Exception as e:
        res["notes"].append(f"could not list remote incremental shards: {type(e).__name__}: {e}")
    known, schema = known_ids()
    res["known_rows"] = sum(len(v) for v in known.values())

    new_rows: list[dict] = []
    per_college = {}
    statuses = []
    ok_colleges = 0
    fetched_at = now_local()
    for g in GRIDS:
        college = g["college"]
        info = {"http_status": None, "live_records": None, "known": len(known.get(college, set())), "new": 0, "pages": 0}
        page = 1
        failed = False
        while page <= MAX_PAGES:
            fr = grid_page(g["endpoint"], page)
            res["probes"].append({**fr.summary(), "what": f"{college} page {page}"})
            info["http_status"] = fr.status
            statuses.append(fr.status)
            if not fr.ok:
                info["error"] = fr.error or f"HTTP {fr.status}"
                failed = True
                break
            try:
                data = fr.json()
            except Exception as e:
                info["error"] = f"non-JSON response: {e}"
                failed = True
                break
            info["pages"] += 1
            info["live_records"] = int(data.get("records") or 0)
            rows = data.get("rows") or []
            new_on_page = 0
            for row in rows:
                rid = str(row.get("id", ""))
                if not rid or rid in known.setdefault(college, set()):
                    continue
                cell = row.get("cell") or []
                fmap = {fname: (cell[idx] if idx < len(cell) else "") for idx, fname in enumerate(g["fields"])}
                dec_date = clean_str(fmap.get("data_examinare") or fmap.get("data_pronuntarii") or fmap.get("data"))
                new_rows.append({
                    "college": college, "id": rid, "id_num": int(rid) if rid.isdigit() else None,
                    "nr_dosar": clean_str(fmap.get("nr_dosar")),
                    "decision_date": dec_date, "decision_year": parse_year(dec_date),
                    "partile_dosar": clean_str(fmap.get("partile_dosar")),
                    "obiect_or_infractiune": clean_str(fmap.get("obiectul_litigiului") or fmap.get("infractiunea")
                                                       or fmap.get("obiectul_examinarii") or fmap.get("hotarirea_csm_contestata")),
                    "problema_juridica": clean_str(fmap.get("problema_juridica")),
                    "procedura": clean_str(fmap.get("procedura_examinare") or fmap.get("procedura")),
                    "detail_url": f"{BASE}/{g['detail_pattern'].format(id=rid)}",
                    "source_grid": g["endpoint"],
                    "raw_fields_json": json.dumps(fmap, ensure_ascii=False),
                    "fetched_at": fetched_at,
                })
                known[college].add(rid)
                new_on_page += 1
                info["new"] += 1
            if new_on_page == 0 or len(rows) < 100:
                break
            page += 1
        if not failed:
            ok_colleges += 1
        per_college[college] = info
    res["per_college"] = per_college
    res["http_status"] = 200 if ok_colleges == len(GRIDS) else next((s for s in statuses if s != 200), None)
    res["reachable"] = ok_colleges > 0
    res["new_rows_found"] = len(new_rows)

    if ok_colleges == 0:
        res["status"] = "blocked" if any(s in (401, 403, 429) for s in statuses) else "error"
        res["error"] = "all CSJ grid probes failed: " + "; ".join(
            f"{c}={i.get('http_status')} {i.get('error', '')}" for c, i in per_college.items())
        return res

    capped = new_rows[:max_new] if max_new and len(new_rows) > max_new else new_rows
    if len(capped) < len(new_rows):
        res["notes"].append(f"capped at {max_new} of {len(new_rows)} new rows; remainder picked up next run")
        # do not mark capped-out rows as known: they were added to known above; rebuild not needed because
        # known is in-memory only.
    res["new_rows"] = len(capped)

    if not new_rows:
        res["schema_compatible"] = True
        res["status"] = "ok_no_new" if ok_colleges == len(GRIDS) else "partial"
        if ok_colleges != len(GRIDS):
            res["error"] = "some colleges failed: " + "; ".join(
                f"{c}={i.get('http_status')} {i.get('error')}" for c, i in per_college.items() if i.get("error"))
        return res

    tbl = pa.Table.from_pylist(capped, schema=schema)
    ok, why = schema_compatible(tbl.schema, schema)
    res["schema_compatible"] = ok
    out = WORK / "csj"
    out.mkdir(parents=True, exist_ok=True)
    shard = out / f"csj_inc_{stamp()}.parquet"
    pq.write_table(tbl, shard, compression="zstd", compression_level=9)
    res["shard"] = shard.name
    if dry_run:
        res["status"] = "dry_run"
        res["notes"].append("dry-run: shard written locally only, no HF upload")
        return res
    up = hf_upload(REPO, [(shard, f"incremental/{shard.name}")],
                   f"Weekly CSJ refresh: +{len(capped)} new decisions ({shard.name})")
    res["hf_commit"] = up["commit"]
    res["hf_commit_url"] = up["commit_url"]
    res["hf_verified"] = up["all_verified"]
    if not up["all_verified"]:
        res["status"] = "error"
        res["error"] = "HF upload SHA-256 verification failed"
        return res
    (STATE / "csj" / shard.name).write_bytes(shard.read_bytes())
    res["uploaded_rows"] = len(capped)
    res["status"] = "updated" if ok_colleges == len(GRIDS) else "partial_updated"
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--result", default=str(WORK / "result_csj.json"))
    a = ap.parse_args()
    try:
        r = run(a.dry_run, a.max_new)
    except Exception as e:
        r = base_result(SOURCE, REPO)
        r["error"] = f"{type(e).__name__}: {e}"
    write_json(Path(a.result), r)
    print(json.dumps(r, ensure_ascii=False, indent=2))
