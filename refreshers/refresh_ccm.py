#!/usr/bin/env python3
"""Weekly incremental refresher for icohesionlab/moldova-constitutional-court.

Discovery: official public RSS feeds https://constcourt.md/rss_reg.php?reg=<tip> for the four
registers present in the published split (decizii, hotariri, avize, adrese). Items whose
MD-CC-<tip>-<docid> is not already archived are new. For each new item the detail page
ccdocview.php is fetched, the linked official PDF (public/ccdoc/...) is downloaded and its text
extracted with PyMuPDF (same extraction as the archived text: verified identical on MD-CC-avize-80).
New rows go to data/part-inc-<stamp>.parquet with the exact baseline schema.
"""
from __future__ import annotations

import argparse
import html as htmlmod
import json
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (STATE, WORK, base_result, baseline_file, count_idnp_like, hf_upload, now_utc_iso,  # noqa: E402
                    polite_request, schema_compatible, write_json)
from legal_common import baseline_and_incremental_ids, legal_row, pdf_text, save_raw, write_incremental  # noqa: E402

SOURCE = "ccm"
REPO = "icohesionlab/moldova-constitutional-court"
BASELINE_REPO_FILE = "data/part-00000.parquet"  # fetched from the public HF dataset into $CIVIC_BASELINE_DIR
TIPS = ["decizii", "hotariri", "avize", "adrese"]
SPACING = 3.0


def run(dry_run: bool = False, max_new: int = 20) -> dict:
    res = base_result(SOURCE, REPO)
    ids, schema, n_inc = baseline_and_incremental_ids(REPO, baseline_file(REPO, BASELINE_REPO_FILE), STATE / "ccm")
    res["known_rows"] = len(ids)
    res["known_incremental_rows"] = n_inc
    max_docid = {}
    for sid in ids:
        m = re.match(r"MD-CC-([a-z]+)-(\d+)$", sid or "")
        if m:
            max_docid[m.group(1)] = max(max_docid.get(m.group(1), 0), int(m.group(2)))
    res["latest_archived_docid"] = max_docid

    candidates = []
    ok_feeds = 0
    statuses = []
    per_tip = {}
    for tip in TIPS:
        url = f"https://constcourt.md/rss_reg.php?reg={tip}"
        fr = polite_request("GET", url, spacing=SPACING)
        res["probes"].append({**fr.summary(), "what": f"rss {tip}"})
        statuses.append(fr.status)
        info = {"http_status": fr.status, "items": 0, "new": 0}
        if fr.ok and "<rss" in fr.text[:500].lower():
            ok_feeds += 1
            items = re.findall(r"<item>(.*?)</item>", fr.text, re.S)
            info["items"] = len(items)
            for it in items:
                link = re.search(r"<link>(.*?)</link>", it, re.S)
                title = re.search(r"<title>(.*?)</title>", it, re.S)
                pub = re.search(r"<pubDate>(.*?)</pubDate>", it, re.S)
                if not link:
                    continue
                link = htmlmod.unescape(link.group(1).strip())
                m = re.search(r"tip=([a-z]+)&docid=(\d+)", link)
                if not m:
                    continue
                sid = f"MD-CC-{m.group(1)}-{m.group(2)}"
                if sid in ids:
                    continue
                t = title.group(1).strip() if title else None
                if t and t.startswith("<![CDATA["):
                    t = t[9:-3] if t.endswith("]]>") else t[9:]
                candidates.append({"source_id": sid, "tip": m.group(1), "docid": m.group(2),
                                   "title": htmlmod.unescape(t) if t else None,
                                   "date": pub.group(1).strip() if pub else None,
                                   "url": f"https://constcourt.md/ccdocview.php?tip={m.group(1)}&docid={m.group(2)}&l=ro"})
                info["new"] += 1
        else:
            info["error"] = fr.error or f"HTTP {fr.status} (not RSS)"
        per_tip[tip] = info
    res["per_tip"] = per_tip
    res["reachable"] = ok_feeds > 0
    res["http_status"] = 200 if ok_feeds == len(TIPS) else next((s for s in statuses if s != 200), None)
    if ok_feeds == 0:
        res["status"] = "blocked" if any(s in (401, 403, 429) for s in statuses) else "error"
        res["error"] = "all constcourt.md RSS probes failed: " + "; ".join(
            f"{t}={i['http_status']} {i.get('error', '')}" for t, i in per_tip.items())
        return res

    # de-dup candidates
    seen, uniq = set(), []
    for c in candidates:
        if c["source_id"] not in seen:
            seen.add(c["source_id"])
            uniq.append(c)
    res["new_rows_found"] = len(uniq)
    todo = uniq[:max_new] if max_new else uniq
    if len(todo) < len(uniq):
        res["notes"].append(f"capped at {max_new} of {len(uniq)} new items; remainder next run")

    rows = []
    for c in todo:
        fr = polite_request("GET", c["url"], spacing=SPACING)
        res["probes"].append({**fr.summary(), "what": f"detail {c['source_id']}"})
        if not fr.ok:
            res["notes"].append(f"{c['source_id']}: detail HTTP {fr.status} {fr.error or ''}")
            continue
        pdfs = [urljoin(c["url"], htmlmod.unescape(h)) for h in re.findall(r'href="([^"]+\.pdf)"', fr.text, re.I)]
        pdfs = [p for p in pdfs if "/rou.pdf" in p.lower()] or pdfs
        text, sha, raw = "", None, None
        if pdfs:
            fp = polite_request("GET", pdfs[0], spacing=SPACING)
            res["probes"].append({**fp.summary(), "what": f"pdf {c['source_id']}"})
            if fp.ok and fp.content[:4] == b"%PDF":
                text, pages, err = pdf_text(fp.content)
                sha, raw = save_raw("ccm", fp.content, "pdf")
                if err:
                    res["notes"].append(f"{c['source_id']}: pdf extract error {err}")
            else:
                res["notes"].append(f"{c['source_id']}: pdf HTTP {fp.status} {fp.error or ''}")
                continue
        else:
            res["notes"].append(f"{c['source_id']}: no PDF link on detail page; skipped")
            continue
        if not text.strip():
            res["notes"].append(f"{c['source_id']}: empty text; skipped")
            continue
        n_id = count_idnp_like(text)
        if n_id:
            res["notes"].append(f"{c['source_id']}: {n_id} IDNP-like 13-digit sequences present (review before public use)")
        rows.append(legal_row(source="MD/CurteaConstitutionala", source_id=c["source_id"], title=c["title"],
                              text=text, date=c["date"], url=c["url"], fetched_at=now_utc_iso(),
                              record_sha256=sha, raw_record=raw, split="constitutional_court"))
    res["new_rows"] = len(rows)

    if not uniq:
        res["schema_compatible"] = True
        res["status"] = "ok_no_new" if ok_feeds == len(TIPS) else "partial"
        if ok_feeds != len(TIPS):
            res["error"] = "some RSS feeds failed"
        return res
    if not rows:
        res["status"] = "error"
        res["error"] = "new items discovered but none could be fetched/extracted"
        return res

    shard = write_incremental(rows, schema, WORK / "ccm")
    import pyarrow.parquet as pq
    ok, why = schema_compatible(pq.read_schema(shard), schema)
    res["schema_compatible"] = ok
    res["shard"] = shard.name
    if dry_run:
        res["status"] = "dry_run"
        return res
    up = hf_upload(REPO, [(shard, f"data/{shard.name}")], f"Weekly Constitutional Court refresh: +{len(rows)} acts")
    res["hf_commit"] = up["commit"]
    res["hf_commit_url"] = up["commit_url"]
    res["hf_verified"] = up["all_verified"]
    if not up["all_verified"]:
        res["status"] = "error"
        res["error"] = "HF upload SHA-256 verification failed"
        return res
    (STATE / "ccm" / shard.name).write_bytes(shard.read_bytes())
    res["uploaded_rows"] = len(rows)
    res["status"] = "updated"
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--result", default=str(WORK / "result_ccm.json"))
    a = ap.parse_args()
    try:
        r = run(a.dry_run, a.max_new)
    except Exception as e:
        r = base_result(SOURCE, REPO)
        r["error"] = f"{type(e).__name__}: {e}"
    write_json(Path(a.result), r)
    print(json.dumps(r, ensure_ascii=False, indent=2))
