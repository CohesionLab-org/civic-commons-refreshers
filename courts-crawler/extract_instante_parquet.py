#!/usr/bin/env python3
"""Reusable streaming PDF -> text + metadata Zstd Parquet extractor for instante.justice.md slices.

Uses PyMuPDF (fitz) with automatic handling of Moldovan PIGD PDFs that append
Base64 electronic signatures after %%EOF (which causes poppler pdftotext to fail).

Usage:
  python extract_instante_parquet.py \
    --inventory /path/to/inventory.jsonl \
    --pdf-dir /path/to/pdfs \
    --out-dir /workspace/civic-commons/courts/instante-pilot \
    --out-name jc_chisinau_penal_2025.parquet
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import fitz
import pyarrow as pa
import pyarrow.parquet as pq

# Silence MuPDF stderr warnings about trailing signature bytes after %%EOF
fitz.TOOLS.mupdf_display_errors(False)

SCHEMA = pa.schema([
    ("pdf_uuid", pa.string()),
    ("slice_id", pa.string()),
    ("instance", pa.string()),
    ("numar", pa.string()),
    ("denumire", pa.string()),
    ("data_pronuntarii", pa.string()),
    ("data_inregistrarii", pa.string()),
    ("data_publicarii", pa.string()),
    ("tip", pa.string()),
    ("tematica", pa.string()),
    ("judecator", pa.string()),
    ("pdf_href", pa.string()),
    ("pdf_bytes", pa.int64()),
    ("pdf_sha256", pa.string()),
    ("pdf_header_ok", pa.bool_()),
    ("has_trailing_bytes", pa.bool_()),
    ("page_count", pa.int32()),
    ("char_count", pa.int32()),
    ("extract_engine", pa.string()),
    ("extract_status", pa.string()),
    ("extract_error", pa.string()),
    ("text", pa.large_string()),
])


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def extract_with_fitz(raw_bytes: bytes) -> tuple[int, str]:
    doc = fitz.open(stream=raw_bytes, filetype="pdf")
    try:
        pages = len(doc)
        parts = [page.get_text("text") for page in doc]
        return pages, "\n".join(parts).strip()
    finally:
        doc.close()


def process_one(task: tuple[dict[str, Any], str]) -> dict[str, Any]:
    meta, pdf_dir_str = task
    uuid = str(meta.get("pdf_uuid") or "").strip().upper()
    pdf_path = Path(pdf_dir_str) / f"{uuid}.pdf"

    row = {
        "pdf_uuid": uuid,
        "slice_id": meta.get("slice_id") or None,
        "instance": meta.get("instance") or None,
        "numar": meta.get("numar") or None,
        "denumire": meta.get("denumire") or None,
        "data_pronuntarii": meta.get("data_pronuntarii") or None,
        "data_inregistrarii": meta.get("data_inregistrarii") or None,
        "data_publicarii": meta.get("data_publicarii") or None,
        "tip": meta.get("tip") or None,
        "tematica": meta.get("tematica") or None,
        "judecator": meta.get("judecator") or None,
        "pdf_href": meta.get("pdf_href") or None,
        "pdf_bytes": 0,
        "pdf_sha256": None,
        "pdf_header_ok": False,
        "has_trailing_bytes": False,
        "page_count": 0,
        "char_count": 0,
        "extract_engine": None,
        "extract_status": "missing_pdf",
        "extract_error": None,
        "text": None,
    }

    if not pdf_path.exists():
        row["extract_error"] = f"missing file {pdf_path.name}"
        return row

    try:
        raw_bytes = pdf_path.read_bytes()
    except OSError as e:
        row["extract_status"] = "read_error"
        row["extract_error"] = str(e)[:300]
        return row

    row["pdf_bytes"] = len(raw_bytes)
    row["pdf_sha256"] = hashlib.sha256(raw_bytes).hexdigest()
    header_ok = raw_bytes[:5] == b"%PDF-"
    row["pdf_header_ok"] = header_ok
    if not header_ok:
        row["extract_status"] = "invalid_header"
        row["extract_error"] = f"first bytes={raw_bytes[:16]!r}"
        return row

    eof_idx = raw_bytes.rfind(b"%%EOF")
    trailing = False
    trimmed_bytes = raw_bytes
    if eof_idx != -1:
        after_eof = raw_bytes[eof_idx + 5 :].strip()
        if len(after_eof) > 0:
            trailing = True
            trimmed_bytes = raw_bytes[: eof_idx + 5] + b"\n"
    row["has_trailing_bytes"] = trailing

    # Primary: PyMuPDF on trimmed bytes (fast, avoids xref warning on PIGD trailing signatures)
    try:
        pages, text_clean = extract_with_fitz(trimmed_bytes)
        row["page_count"] = pages
        row["char_count"] = len(text_clean)
        row["extract_engine"] = "pymupdf"
        row["extract_status"] = "ok" if text_clean else "empty_text"
        row["text"] = text_clean
        return row
    except Exception as e1:
        # Fallback: pdftotext on trimmed bytes via stdin
        try:
            proc = subprocess.run(
                ["pdftotext", "-enc", "UTF-8", "-", "-"],
                input=trimmed_bytes,
                capture_output=True,
                timeout=60,
            )
            if proc.returncode == 0:
                text_raw = proc.stdout.decode("utf-8", errors="replace")
                pages = text_raw.count("\x0c")
                text_clean = text_raw.replace("\x0c", "\n").strip()
                if pages == 0 and text_clean:
                    pages = 1
                row["page_count"] = pages
                row["char_count"] = len(text_clean)
                row["extract_engine"] = "pdftotext"
                row["extract_status"] = "ok" if text_clean else "empty_text"
                row["text"] = text_clean
                return row
            err2 = proc.stderr.decode("utf-8", errors="replace").strip()[:150]
        except Exception as e2:
            err2 = str(e2)[:150]
        row["extract_status"] = "extract_error"
        row["extract_error"] = f"pymupdf: {str(e1)[:140]} | pdftotext: {err2}"
        return row


def load_inventory(inv_path: Path, pdf_dir: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    if inv_path.exists():
        with open(inv_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                uid = str(rec.get("pdf_uuid") or "").strip().upper()
                if uid and uid not in seen:
                    seen.add(uid)
                    records.append(rec)
    for p in sorted(pdf_dir.glob("*.pdf")):
        uid = p.stem.upper()
        if uid not in seen:
            seen.add(uid)
            records.append({"pdf_uuid": uid})
    return records


def flush_batch(writer: pq.ParquetWriter, batch_rows: list[dict[str, Any]]) -> None:
    cols = {field.name: [r[field.name] for r in batch_rows] for field in SCHEMA}
    table = pa.table(cols, schema=SCHEMA)
    writer.write_table(table)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--inventory", required=True, type=Path)
    ap.add_argument("--pdf-dir", required=True, type=Path)
    ap.add_argument("--out-dir", required=True, type=Path)
    ap.add_argument("--out-name", default="instante_decisions.parquet")
    ap.add_argument("--workers", type=int, default=min(8, os.cpu_count() or 4))
    ap.add_argument("--batch-size", type=int, default=500)
    args = ap.parse_args()

    t0 = time.monotonic()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    records = load_inventory(args.inventory, args.pdf_dir)
    pq_path = args.out_dir / args.out_name

    status_counts: Counter[str] = Counter()
    engine_counts: Counter[str] = Counter()
    trailing_sig_count = 0
    total_pdf_bytes = 0
    total_pages = 0
    total_chars = 0
    rows_written = 0
    batch: list[dict[str, Any]] = []

    tasks = [(rec, str(args.pdf_dir)) for rec in records]
    with pq.ParquetWriter(pq_path, SCHEMA, compression="zstd", compression_level=9) as writer:
        with ProcessPoolExecutor(max_workers=args.workers) as pool:
            for row in pool.map(process_one, tasks, chunksize=16):
                status_counts[row["extract_status"]] += 1
                if row["extract_engine"]:
                    engine_counts[row["extract_engine"]] += 1
                if row["has_trailing_bytes"]:
                    trailing_sig_count += 1
                total_pdf_bytes += row["pdf_bytes"]
                total_pages += row["page_count"]
                total_chars += row["char_count"]
                batch.append(row)
                rows_written += 1
                if len(batch) >= args.batch_size:
                    flush_batch(writer, batch)
                    batch.clear()
                    print(f"  progress: {rows_written}/{len(records)} rows...", flush=True)
        if batch:
            flush_batch(writer, batch)
            batch.clear()

    elapsed = round(time.monotonic() - t0, 2)
    pq_bytes = pq_path.stat().st_size
    ok_count = status_counts.get("ok", 0)
    success_rate = round((ok_count / rows_written) * 100.0, 2) if rows_written else 0.0

    stats = {
        "out_file": args.out_name,
        "total_rows": rows_written,
        "ok_rows": ok_count,
        "extraction_success_rate_pct": success_rate,
        "status_counts": dict(status_counts),
        "engine_counts": dict(engine_counts),
        "pdfs_with_trailing_signature_bytes": trailing_sig_count,
        "total_source_pdf_bytes": total_pdf_bytes,
        "total_source_pdf_mb": round(total_pdf_bytes / (1024 * 1024), 2),
        "parquet_bytes": pq_bytes,
        "parquet_mb": round(pq_bytes / (1024 * 1024), 2),
        "compression_ratio_vs_pdfs": round(total_pdf_bytes / pq_bytes, 2) if pq_bytes else None,
        "total_pages_extracted": total_pages,
        "total_chars_extracted": total_chars,
        "avg_pages_per_ok_doc": round(total_pages / ok_count, 2) if ok_count else 0.0,
        "avg_chars_per_ok_doc": round(total_chars / ok_count, 1) if ok_count else 0.0,
        "elapsed_seconds": elapsed,
        "workers": args.workers,
        "generated_at": now_iso(),
    }

    stats_path = args.out_dir / "extraction_stats.json"
    stats_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    readme = f"""---
language:
- ro
license: other
pretty_name: Moldova Courts Pilot Full-Text Decisions (Judecătoria Chișinău — Penal 2025)
tags:
- moldova
- legal
- jurisprudence
- court-decisions
- civic-commons
- instante
size_categories:
- 1K<n<10K
---

# Moldova Courts Pilot Full-Text Dataset (Judecătoria Chișinău × Penal × 2025)

Full-text + metadata Parquet extraction of the completed pilot slice from [instante.justice.md](https://instante.justice.md) (`Instance=3`, `Tipul_dosarului=3`, `2025-01-01 TO 2025-12-31`).

## Summary

- **Rows:** {stats['total_rows']:,}
- **Text extraction success (`ok`):** {stats['ok_rows']:,} ({stats['extraction_success_rate_pct']}%)
- **Status breakdown:** `{json.dumps(stats['status_counts'])}`
- **Engine breakdown:** `{json.dumps(stats['engine_counts'])}`
- **PDFs with trailing PIGD electronic signature bytes after `%%EOF`:** {stats['pdfs_with_trailing_signature_bytes']:,}
- **Source PDFs size:** {stats['total_source_pdf_mb']} MB
- **Parquet size (Zstd L9):** {stats['parquet_mb']} MB ({stats['compression_ratio_vs_pdfs']}x smaller than raw PDFs)
- **Total pages extracted:** {stats['total_pages_extracted']:,} (avg {stats['avg_pages_per_ok_doc']} pages/doc)
- **Total characters extracted:** {stats['total_chars_extracted']:,} (avg {stats['avg_chars_per_ok_doc']} chars/doc)
- **Generated at:** {stats['generated_at']}
"""
    (args.out_dir / "README.md").write_text(readme, encoding="utf-8")

    manifest_lines = []
    for name in [args.out_name, "extraction_stats.json", "README.md"]:
        manifest_lines.append(f"{sha256_file(args.out_dir / name)}  {name}")
    (args.out_dir / "MANIFEST.sha256").write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")

    print("\n=== INSTANTE PILOT EXTRACTION COMPLETE ===")
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
