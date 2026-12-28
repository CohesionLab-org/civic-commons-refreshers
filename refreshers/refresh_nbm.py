#!/usr/bin/env python3
"""Weekly incremental refresher for icohesionlab/moldova-nbm-legal.

Discovery: official public list https://www.bnm.md/en/content/regulations-list (the English
regulations list; all 94 archived rows are linked from it). Links under /en/content/ that are not
already archived (by URL slug) and are not site boilerplate are new.
For each new item the content page is fetched; the attached PDF (/files/*.pdf) is downloaded and
its text extracted with PyMuPDF when present, otherwise the page body text is used.
source_id follows the archive convention MD-BNM-<slug[:~90]>.
New rows go to data/part-inc-<stamp>.parquet with the exact baseline schema.
"""
from __future__ import annotations

import argparse
import html as htmlmod
import json
import re
import sys
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (STATE, WORK, base_result, baseline_file, count_idnp_like, hf_upload, now_utc_iso,  # noqa: E402
                    polite_request, schema_compatible, write_json)
from legal_common import (baseline_and_incremental_ids, html_to_text, legal_row, pdf_text,  # noqa: E402
                          save_raw, write_incremental)

SOURCE = "nbm"
REPO = "icohesionlab/moldova-nbm-legal"
BASELINE_REPO_FILE = "data/part-00000.parquet"  # fetched from the public HF dataset into $CIVIC_BASELINE_DIR
LIST_URL = "https://www.bnm.md/en/content/regulations-list"
SPACING = 3.0
BOILERPLATE = {"regulations-list", "contacts", "terms-use",
               "terms-and-conditions-use-data-and-statistics-published-website-national-bank-moldova",
               "cookie-usage-policy-national-bank-moldovas-website-wwwbnmmd", "submission-petitions"}

MONTHS = {m: i for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july",
                                        "august", "september", "october", "november", "december"], 1)}


def slug_of(url: str) -> str:
    p = urlparse(url).path
    m = re.search(r"/content/([^/?#]+)", p)
    return unquote(m.group(1)).strip("/").lower() if m else p.strip("/").lower()


def infer_date(title: str, published: str | None) -> str | None:
    t = title or ""
    m = re.search(r"\b(\d{1,2})\s+(" + "|".join(MONTHS) + r")\s+(\d{4})\b", t, re.I)
    if m:
        return f"{m.group(3)}-{MONTHS[m.group(2).lower()]:02d}-{int(m.group(1)):02d}"
    m = re.search(r"\b(" + "|".join(MONTHS) + r")\s+(\d{1,2}),?\s+(\d{4})\b", t, re.I)
    if m:
        return f"{m.group(3)}-{MONTHS[m.group(1).lower()]:02d}-{int(m.group(2)):02d}"
    m = re.search(r"\b(\d{1,2})\.(\d{1,2})\.(\d{4})\b", t)
    if m:
        return f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}"
    if published:
        m = re.search(r"(\d{2})\.(\d{2})\.(\d{4})", published)
        if m:
            return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
    return None


def run(dry_run: bool = False, max_new: int = 20) -> dict:
    res = base_result(SOURCE, REPO)
    ids, schema, n_inc = baseline_and_incremental_ids(REPO, baseline_file(REPO, BASELINE_REPO_FILE), STATE / "nbm")
    import pyarrow.parquet as pq
    known_slugs = {slug_of(u) for u in pq.read_table(baseline_file(REPO, BASELINE_REPO_FILE), columns=["url"]).column("url").to_pylist() if u}
    for p in sorted((STATE / "nbm").glob("part-inc-*.parquet")):
        known_slugs |= {slug_of(u) for u in pq.read_table(p, columns=["url"]).column("url").to_pylist() if u}
    res["known_rows"] = len(ids)
    res["known_incremental_rows"] = n_inc

    fr = polite_request("GET", LIST_URL, spacing=SPACING)
    res["probes"].append({**fr.summary(), "what": "regulations-list"})
    res["http_status"] = fr.status
    if not fr.ok:
        res["reachable"] = False
        res["status"] = "blocked" if fr.status in (401, 403, 429) else "error"
        res["error"] = f"regulations-list HTTP {fr.status} {fr.error or ''}".strip()
        return res
    res["reachable"] = True
    i = fr.text.find("field-name-body")
    body = fr.text[i:] if i >= 0 else fr.text
    links = []
    for href, label in re.findall(r'href="((?:https?://(?:www\.)?bnm\.md)?/en/content/[^"#]+)"[^>]*>(.*?)</a>', body, re.S):
        slug = slug_of(href)
        if slug in BOILERPLATE:
            continue
        links.append((slug, urljoin("https://www.bnm.md", htmlmod.unescape(href)), html_to_text(label)))
    listed = {}
    for slug, url, label in links:
        listed.setdefault(slug, (url, label))
    res["listed_items"] = len(listed)
    res["archived_listed"] = len(known_slugs & set(listed))
    new = [(s, u, l) for s, (u, l) in listed.items() if s not in known_slugs]
    res["new_rows_found"] = len(new)
    res["new_items"] = [{"slug": s, "url": u, "label": l[:160]} for s, u, l in new]
    todo = new[:max_new] if max_new else new
    if len(todo) < len(new):
        res["notes"].append(f"capped at {max_new} of {len(new)} new items; remainder next run")

    rows = []
    for slug, url, label in todo:
        fp = polite_request("GET", url, spacing=SPACING)
        res["probes"].append({**fp.summary(), "what": f"page {slug[:60]}"})
        if not fp.ok:
            res["notes"].append(f"{slug}: page HTTP {fp.status} {fp.error or ''}")
            continue
        page = fp.text
        h1 = re.search(r'<h1 class="title">(.*?)</h1>', page, re.S)
        title = html_to_text(h1.group(1)) if h1 else (label or None)
        pub = re.search(r'<div class="published-date">\s*([^<]+?)\s*</div>', page)
        date = infer_date(title or "", pub.group(1) if pub else None)
        b = page.find("field-name-body")
        seg = page[b:] if b >= 0 else page
        end = seg.find("attached-files")
        seg = seg[:end] if end > 0 else seg[:200000]
        pdfs = [urljoin(url, htmlmod.unescape(h)) for h in re.findall(r'href="([^"]+\.pdf)"', seg, re.I)]
        text, sha, raw = "", None, None
        if pdfs:
            pd = polite_request("GET", pdfs[0], spacing=SPACING)
            res["probes"].append({**pd.summary(), "what": f"pdf {slug[:60]}"})
            if pd.ok and pd.content[:4] == b"%PDF":
                text, pages, err = pdf_text(pd.content)
                sha, raw = save_raw("nbm", pd.content, "pdf")
                if err:
                    res["notes"].append(f"{slug}: pdf extract error {err}")
            else:
                res["notes"].append(f"{slug}: pdf HTTP {pd.status} {pd.error or ''}; using page text")
        if not text.strip():
            text = html_to_text(seg)
            sha, raw = save_raw("nbm", fp.content, "html")
        if not text.strip():
            res["notes"].append(f"{slug}: empty text; skipped")
            continue
        n_id = count_idnp_like(text)
        if n_id:
            res["notes"].append(f"{slug}: {n_id} IDNP-like 13-digit sequences present (review before public use)")
        sid = ("MD-BNM-" + slug)[:97].rstrip("-")
        rows.append(legal_row(source="MD/BNM", source_id=sid, title=title, text=text, date=date, url=url,
                              fetched_at=now_utc_iso(), record_sha256=sha, raw_record=raw, split="nbm"))
    res["new_rows"] = len(rows)

    if not new:
        res["schema_compatible"] = True
        res["status"] = "ok_no_new"
        return res
    if not rows:
        res["status"] = "error"
        res["error"] = "new items discovered but none could be fetched/extracted"
        return res
    shard = write_incremental(rows, schema, WORK / "nbm")
    ok, why = schema_compatible(pq.read_schema(shard), schema)
    res["schema_compatible"] = ok
    res["shard"] = shard.name
    res["new_rows_preview"] = [{"source_id": r["source_id"], "date": r["date"], "title": (r["title"] or "")[:120],
                                "chars": len(r["text"])} for r in rows]
    if dry_run:
        res["status"] = "dry_run"
        return res
    up = hf_upload(REPO, [(shard, f"data/{shard.name}")], f"Weekly NBM refresh: +{len(rows)} legal acts")
    res["hf_commit"] = up["commit"]
    res["hf_commit_url"] = up["commit_url"]
    res["hf_verified"] = up["all_verified"]
    if not up["all_verified"]:
        res["status"] = "error"
        res["error"] = "HF upload SHA-256 verification failed"
        return res
    (STATE / "nbm" / shard.name).write_bytes(shard.read_bytes())
    res["uploaded_rows"] = len(rows)
    res["status"] = "updated"
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--result", default=str(WORK / "result_nbm.json"))
    a = ap.parse_args()
    try:
        r = run(a.dry_run, a.max_new)
    except Exception as e:
        r = base_result(SOURCE, REPO)
        r["error"] = f"{type(e).__name__}: {e}"
    write_json(Path(a.result), r)
    print(json.dumps(r, ensure_ascii=False, indent=2))
