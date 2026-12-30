#!/usr/bin/env python3
"""Save/restore the National Courts crawler state to/from the PRIVATE HF dataset.

Layout in iondopomoha/moldova-legal-archive:
  live/courts/LATEST.json                      pointer: {snapshot, created_at, run, counts, files{name: sha256}}
  live/courts/snapshots/<id>/state.tar.gz      pipeline_state.sqlite + shards/ + pdf_tmp/ + catalog files
  live/courts/snapshots/<id>/manifest.json

A snapshot is uploaded first; the pointer is updated only after the upload is verified.
Prints counts only (public logs).
"""
from __future__ import annotations
import hashlib, json, os, shutil, sqlite3, sys, tarfile, tempfile, time
from datetime import datetime, timezone
from pathlib import Path

REPO = "iondopomoha/moldova-legal-archive"
PREFIX = "live/courts"
ROOT = Path(os.environ.get("COURTS_DIR") or Path(__file__).resolve().parent)
PIPE = ROOT / "pipeline"
CAT = ROOT / "instante-catalog"
STATE_FILES = ["pipeline/pipeline_state.sqlite", "instante-catalog/catalog.jsonl", "instante-catalog/slices_state.json"]
STATE_DIRS = ["pipeline/shards", "pipeline/pdf_tmp"]

def api():
    from huggingface_hub import HfApi
    tok = os.environ.get("HF_TOKEN_IONDOPOMOHA")
    if not tok:
        sys.exit("HF_TOKEN_IONDOPOMOHA is not set")
    a = HfApi(token=tok)
    if not a.dataset_info(REPO).private:
        sys.exit("refusing: dataset is not private")
    return a

def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()

def counts() -> dict:
    db = PIPE / "pipeline_state.sqlite"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
    q = lambda s: c.execute(s).fetchone()[0]
    out = {
        "slices_total": q("SELECT COUNT(*) FROM slices"),
        "slices_done": q("SELECT COUNT(*) FROM slices WHERE status IN ('done','zero')"),
        "catalog_docs": q("SELECT COUNT(*) FROM catalog_docs"),
        "archived_uuids": q("SELECT COUNT(*) FROM archived_uuids"),
        "pdf_done": q("SELECT COUNT(*) FROM catalog_docs WHERE pdf_status IN ('extracted','uploaded','extract_failed')"),
        "shards_uploaded": q("SELECT COUNT(*) FROM shards WHERE status='uploaded'"),
    }
    c.close()
    return out

def latest(a):
    from huggingface_hub import hf_hub_download
    from huggingface_hub.utils import EntryNotFoundError
    try:
        p = hf_hub_download(REPO, f"{PREFIX}/LATEST.json", repo_type="dataset", token=os.environ["HF_TOKEN_IONDOPOMOHA"], force_download=True)
    except EntryNotFoundError:
        return None
    return json.loads(Path(p).read_text())

def save(run: str) -> None:
    if not (PIPE / "pipeline_state.sqlite").exists():
        sys.exit("no pipeline_state.sqlite present; refusing to save")
    a = api()
    db = PIPE / "pipeline_state.sqlite"
    c = sqlite3.connect(db, timeout=120)
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c.close()
    sid = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-{run}"
    tmp = Path(tempfile.mkdtemp())
    tar = tmp / "state.tar.gz"
    with tarfile.open(tar, "w:gz") as t:
        for rel in STATE_FILES:
            if (ROOT / rel).exists():
                t.add(ROOT / rel, arcname=rel)
        for d in STATE_DIRS:
            if (ROOT / d).is_dir():
                t.add(ROOT / d, arcname=d)
    cnt = counts()
    man = {"snapshot": sid, "created_at": datetime.now(timezone.utc).isoformat(), "run": run,
           "counts": cnt, "files": {"state.tar.gz": sha(tar)}, "bytes": tar.stat().st_size}
    (tmp / "manifest.json").write_text(json.dumps(man, indent=2))
    prev = latest(a)
    a.upload_folder(folder_path=str(tmp), path_in_repo=f"{PREFIX}/snapshots/{sid}", repo_id=REPO, repo_type="dataset",
                    commit_message=f"courts live state {sid}")
    from huggingface_hub import hf_hub_download
    chk = Path(hf_hub_download(REPO, f"{PREFIX}/snapshots/{sid}/state.tar.gz", repo_type="dataset",
                               token=os.environ["HF_TOKEN_IONDOPOMOHA"], force_download=True))
    if sha(chk) != man["files"]["state.tar.gz"]:
        sys.exit("uploaded snapshot checksum mismatch; pointer NOT updated")
    man["previous"] = prev["snapshot"] if prev else None
    (tmp / "LATEST.json").write_text(json.dumps(man, indent=2))
    a.upload_file(path_or_fileobj=str(tmp / "LATEST.json"), path_in_repo=f"{PREFIX}/LATEST.json", repo_id=REPO,
                  repo_type="dataset", commit_message=f"courts live pointer -> {sid}")
    print(f"SAVED snapshot={sid} bytes={man['bytes']} counts={json.dumps(cnt)}")

def restore() -> None:
    a = api()
    ptr = latest(a)
    if not ptr:
        sys.exit("no live/courts/LATEST.json pointer found; refusing to start from scratch")
    from huggingface_hub import hf_hub_download
    sid = ptr["snapshot"]
    tar = Path(hf_hub_download(REPO, f"{PREFIX}/snapshots/{sid}/state.tar.gz", repo_type="dataset",
                               token=os.environ["HF_TOKEN_IONDOPOMOHA"], force_download=True))
    if sha(tar) != ptr["files"]["state.tar.gz"]:
        sys.exit("snapshot checksum mismatch; refusing to restore")
    for rel in STATE_FILES + STATE_DIRS:
        p = ROOT / rel
        if p.is_dir(): shutil.rmtree(p)
        elif p.exists(): p.unlink()
    for suf in ("-wal", "-shm"):
        p = PIPE / f"pipeline_state.sqlite{suf}"
        if p.exists(): p.unlink()
    with tarfile.open(tar, "r:gz") as t:
        for m in t.getmembers():
            if m.name.startswith("/") or ".." in Path(m.name).parts:
                sys.exit("unsafe path in snapshot")
        t.extractall(ROOT)
    cnt = counts()
    print(f"RESTORED snapshot={sid} counts={json.dumps(cnt)}")
    if cnt != ptr["counts"]:
        print(f"NOTE pointer counts differ: {json.dumps(ptr['counts'])}")

def show() -> None:
    print(json.dumps(counts()))

if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "save": save(sys.argv[2] if len(sys.argv) > 2 else "manual")
    elif cmd == "restore": restore()
    elif cmd == "counts": show()
    else: sys.exit("usage: hf_state.py save [run] | restore | counts")
