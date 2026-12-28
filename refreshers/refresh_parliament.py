#!/usr/bin/env python3
"""Weekly incremental refresher for icohesionlab/moldova-parliament-wayback-text.

Only clean, non-bypassed public sources:
  * one polite GET to https://www.parlament.md/ and one to its RSS (https://www.parlament.md/rss.rss),
    recording the exact HTTP status (no Cloudflare bypass, no cookies);
  * Internet Archive Wayback CDX API for parlament.md PDF captures archived since the last snapshot
    (baseline snapshot: PDFs downloaded 2026-10-07/08 -> from=20261008).
If new PDF captures are found, up to --max-new are downloaded from Wayback (id_ raw mode), text is
extracted with PyMuPDF and written as part-inc-<stamp>.parquet with the exact baseline schema,
then uploaded to the HF dataset root (where the part-*.parquet shards live).
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import re
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (STATE, WORK, base_result, baseline_files, hf_download, hf_list, hf_upload, looks_like_challenge,  # noqa: E402
                    now_local, polite_request, schema_compatible, sha256_bytes, stamp, write_json)

SOURCE = "parliament"
REPO = "icohesionlab/moldova-parliament-wayback-text"
# Baseline shards part-00000..part-00030 are fetched from the public HF dataset into $CIVIC_BASELINE_DIR.
BASELINE_FROM = "20261008"
CDX = "https://web.archive.org/cdx/search/cdx"
ST = STATE / "parliament"


def norm_url(u: str) -> str:
    if not u:
        return ""
    p = urlparse(u.strip())
    host = p.netloc.lower().split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    path = unquote(p.path).replace("//", "/").lower()
    q = unquote(p.query).lower()
    return f"{host}{path}?{q}" if q else f"{host}{path}"


def known_urls() -> tuple[set[str], set[str], pa.Schema, int]:
    urls, shas, n = set(), set(), 0
    schema = None
    files = [str(p) for p in baseline_files(REPO, "part-", exclude_prefix="part-inc-")] + \
        sorted(str(p) for p in ST.glob("part-inc-*.parquet"))
    for f in files:
        if schema is None:
            schema = pq.read_schema(f)
        t = pq.read_table(f, columns=["source_url", "pdf_sha256"])
        urls.update(norm_url(u) for u in t.column("source_url").to_pylist())
        shas.update(s for s in t.column("pdf_sha256").to_pylist() if s)
        n += t.num_rows
    return urls, shas, schema, n


def run(dry_run: bool = False, max_new: int = 20) -> dict:
    res = base_result(SOURCE, REPO)
    ST.mkdir(parents=True, exist_ok=True)
    state = json.loads((ST / "state.json").read_text()) if (ST / "state.json").exists() else {}
    cdx_from = state.get("next_cdx_from", BASELINE_FROM)
    res["cdx_from"] = cdx_from

    # sync remote incremental shards
    try:
        for f in hf_list(REPO):
            if f.startswith("part-inc-") and f.endswith(".parquet") and not (ST / f).exists():
                p = hf_download(REPO, f, ST / "_remote")
                (ST / f).write_bytes(p.read_bytes())
    except Exception as e:
        res["notes"].append(f"could not list remote incremental shards: {type(e).__name__}: {e}")

    # 1) live parlament.md probes (single polite GET each, no bypass)
    live = {}
    for label, url in (("homepage", "https://www.parlament.md/"), ("rss", "https://www.parlament.md/rss.rss")):
        fr = polite_request("GET", url, spacing=5.0)
        chal = looks_like_challenge(fr)
        live[label] = {"http_status": fr.status, "bytes": len(fr.content), "error": fr.error,
                       "cloudflare_challenge": chal, "server": fr.headers.get("server")}
        res["probes"].append({**fr.summary(), "what": f"parlament.md {label}", "cloudflare_challenge": chal})
    res["parlament_live"] = live

    # 2) Wayback CDX: availability probe, then PDF captures since last snapshot
    fr = polite_request("GET", CDX, params={"url": "parlament.md/", "matchType": "domain", "limit": 1, "output": "json"},
                        timeout=(15, 60), spacing=5.0)
    res["probes"].append({**fr.summary(), "what": "wayback CDX availability (limit=1)"})
    cdx_avail = fr.status

    params = {"url": "parlament.md/", "matchType": "domain", "from": cdx_from,
              "filter": "mimetype:application/pdf", "collapse": "urlkey",
              "fl": "timestamp,original,statuscode,mimetype,digest,length", "limit": 5000}
    fr = polite_request("GET", CDX, params=params, timeout=(15, 90), spacing=5.0)
    res["probes"].append({**fr.summary(), "what": f"wayback CDX pdf captures from={cdx_from}"})
    res["cdx_http_status"] = fr.status
    res["http_status"] = fr.status
    if not fr.ok:
        res["reachable"] = cdx_avail == 200
        res["status"] = "source_unavailable"
        res["error"] = (f"Wayback CDX PDF query returned HTTP {fr.status}{' (' + fr.error + ')' if fr.error else ''}; "
                        f"CDX availability probe HTTP {cdx_avail}; parlament.md homepage HTTP {live['homepage']['http_status']}, "
                        f"RSS HTTP {live['rss']['http_status']} ({live['rss']['bytes']} bytes). No new PDFs checked.")
        return res
    res["reachable"] = True
    lines = [l for l in fr.text.splitlines() if l.strip()]
    captures = []
    for l in lines:
        parts = l.split(" ")
        if len(parts) >= 5 and parts[0] != "timestamp":
            captures.append({"timestamp": parts[0], "original": parts[1], "statuscode": parts[2],
                             "mimetype": parts[3], "digest": parts[4], "length": parts[5] if len(parts) > 5 else None})
    res["cdx_captures"] = len(captures)
    urls, shas, schema, n_known = known_urls()
    res["known_rows"] = n_known
    new = [c for c in captures if norm_url(c["original"]) not in urls and c["statuscode"] in ("200", "-")]
    res["new_rows_found"] = len(new)
    todo = new[:max_new] if max_new else new
    if len(todo) < len(new):
        res["notes"].append(f"capped at {max_new} of {len(new)} new captures; remainder next run")

    rows = []
    import pymupdf
    tmp = WORK / "parliament_pdf"
    tmp.mkdir(parents=True, exist_ok=True)
    for c in todo:
        wb = f"https://web.archive.org/web/{c['timestamp']}id_/{c['original']}"
        fp = polite_request("GET", wb, timeout=(15, 120), spacing=5.0)
        res["probes"].append({**fp.summary(), "what": "wayback pdf"})
        if not fp.ok or fp.content[:4] != b"%PDF":
            res["notes"].append(f"{c['original'][:100]}: Wayback HTTP {fp.status} {fp.error or ''} (not a PDF)")
            continue
        sha = sha256_bytes(fp.content)
        if sha in shas:
            res["notes"].append(f"{c['original'][:100]}: identical PDF already archived (sha256)")
            continue
        fname = Path(unquote(urlparse(c["original"]).path)).name or "document.pdf"
        status, err, text, pages, meta = "ok", None, "", None, {}
        try:
            doc = pymupdf.open(stream=fp.content, filetype="pdf")
            pages = len(doc)
            meta = doc.metadata or {}
            text = "\n".join(p.get_text() for p in doc)
            if len(text.strip()) < 20:
                status = "empty_or_scanned"
        except Exception as e:
            status, err = "error", f"{type(e).__name__}: {e}"
        ts = c["timestamp"]
        rows.append({
            "doc_id": f"wayback-inc-{ts[:4]}-{ts[4:6]}-{ts[6:8]}:{fname}",
            "source_batch": f"wayback-incremental-{datetime.now().strftime('%Y-%m-%d')}",
            "filename": fname, "source_url": c["original"], "wayback_url": wb,
            "downloaded_at": datetime.now().astimezone().strftime("%Y-%m-%dT%H:%M:%S%z"),
            "file_bytes": len(fp.content), "pdf_sha256": sha, "page_count": pages,
            "pdf_title": meta.get("title") or None, "pdf_author": meta.get("author") or None,
            "pdf_creation_date": meta.get("creationDate") or None,
            "char_count": len(text), "text": text, "extract_status": status, "error_msg": err,
        })
        shas.add(sha)
    res["new_rows"] = len(rows)

    if not rows:
        res["schema_compatible"] = True
        res["status"] = "ok_no_new"
        if not dry_run and len(new) == 0:
            state["next_cdx_from"] = datetime.now().strftime("%Y%m%d")
            state["last_checked"] = now_local()
            (ST / "state.json").write_text(json.dumps(state, indent=2))
        return res

    tbl = pa.Table.from_pylist(rows, schema=schema)
    ok, why = schema_compatible(tbl.schema, schema)
    res["schema_compatible"] = ok
    shard = WORK / "parliament" / f"part-inc-{stamp()}.parquet"
    shard.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(tbl, shard, compression="zstd", compression_level=9)
    res["shard"] = shard.name
    if dry_run:
        res["status"] = "dry_run"
        return res
    up = hf_upload(REPO, [(shard, shard.name)], f"Weekly Parliament Wayback refresh: +{len(rows)} PDFs")
    res["hf_commit"] = up["commit"]
    res["hf_commit_url"] = up["commit_url"]
    res["hf_verified"] = up["all_verified"]
    if not up["all_verified"]:
        res["status"] = "error"
        res["error"] = "HF upload SHA-256 verification failed"
        return res
    (ST / shard.name).write_bytes(shard.read_bytes())
    if len(todo) == len(new):
        state["next_cdx_from"] = datetime.now().strftime("%Y%m%d")
    state["last_checked"] = now_local()
    (ST / "state.json").write_text(json.dumps(state, indent=2))
    res["uploaded_rows"] = len(rows)
    res["status"] = "updated"
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--result", default=str(WORK / "result_parliament.json"))
    a = ap.parse_args()
    try:
        r = run(a.dry_run, a.max_new)
    except Exception as e:
        r = base_result(SOURCE, REPO)
        r["error"] = f"{type(e).__name__}: {e}"
    write_json(Path(a.result), r)
    print(json.dumps(r, ensure_ascii=False, indent=2))
