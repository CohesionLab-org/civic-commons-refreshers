#!/usr/bin/env python3
"""Shared logic for legal-document incremental shards (Constitutional Court, NBM).

Incremental shards reuse the exact Arrow schema of the published baseline shard
(data/part-00000.parquet). Archive-internal columns are filled honestly:
  _rowid/rowid     -> NULL (no archive.sqlite row id for newly refreshed documents)
  upstream_commit  -> 'weekly-incremental-refresh'
  record_sha256    -> SHA-256 of the fetched source document bytes (PDF or HTML)
  raw_record       -> 'refreshers/raw/<source>/<sha256>.<ext>' (kept locally under the refresh root)
"""
from __future__ import annotations

import re
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from common import STATE, hf_download, hf_list

from common import RAW  # $CIVIC_REFRESH_ROOT/raw


def legal_row(*, source: str, source_id: str, title: str | None, text: str, date: str | None, url: str,
              fetched_at: str, record_sha256: str, raw_record: str, split: str) -> dict:
    return {
        "_rowid": None, "rowid": None, "source": source, "source_id": source_id, "title": title,
        "text": text, "date": date, "url": url, "fetched_at": fetched_at,
        "upstream_commit": "weekly-incremental-refresh", "record_sha256": record_sha256,
        "raw_record": raw_record, "uuid_upper": source_id.upper(), "split": split,
        "reuse_tier": "direct_collected", "provenance_basis": "source",
        "provenance_kinds": None, "provenance_providers": None,
    }


def baseline_and_incremental_ids(repo: str, baseline: Path, state_dir: Path, id_col: str = "source_id") -> tuple[set[str], pa.Schema, int]:
    schema = pq.read_schema(baseline)
    ids = set(pq.read_table(baseline, columns=[id_col]).column(id_col).to_pylist())
    state_dir.mkdir(parents=True, exist_ok=True)
    remote = [f for f in hf_list(repo) if f.startswith("data/part-inc-") and f.endswith(".parquet")]
    for f in remote:
        name = Path(f).name
        if not (state_dir / name).exists():
            p = hf_download(repo, f, state_dir / "_remote")
            (state_dir / name).write_bytes(p.read_bytes())
    n_inc = 0
    for p in sorted(state_dir.glob("part-inc-*.parquet")):
        vals = pq.read_table(p, columns=[id_col]).column(id_col).to_pylist()
        ids.update(vals)
        n_inc += len(vals)
    return ids, schema, n_inc


def pdf_text(data: bytes) -> tuple[str, int, str | None]:
    import pymupdf
    try:
        doc = pymupdf.open(stream=data, filetype="pdf")
        text = "\n".join(p.get_text() for p in doc)
        return text, len(doc), None
    except Exception as e:
        return "", 0, f"{type(e).__name__}: {e}"


def html_to_text(fragment: str) -> str:
    import html as htmlmod
    s = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", fragment)
    s = re.sub(r"(?i)<br\s*/?>", "\n", s)
    s = re.sub(r"(?i)</(p|div|h\d|li|tr|table)>", "\n", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = htmlmod.unescape(s).replace("\xa0", " ")
    s = re.sub(r"[ \t]+", " ", s)
    s = re.sub(r"\n\s*\n+", "\n", s)
    return s.strip()


def save_raw(source: str, data: bytes, ext: str) -> tuple[str, str]:
    from common import sha256_bytes
    sha = sha256_bytes(data)
    d = RAW / source
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"{sha}.{ext}"
    if not p.exists():
        p.write_bytes(data)
    return sha, f"refreshers/raw/{source}/{sha}.{ext}"


def write_incremental(rows: list[dict], schema: pa.Schema, out_dir: Path, prefix: str = "part-inc") -> Path:
    from common import stamp
    out_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=schema)
    p = out_dir / f"{prefix}-{stamp()}.parquet"
    pq.write_table(tbl, p, compression="zstd", compression_level=9)
    return p
