#!/usr/bin/env python3
"""Shared helpers for the Civic Commons weekly incremental refreshers.

Politeness: User-Agent CivicCommons-Moldova/1.0, >= MIN_SPACING seconds between
requests to the same host, strict timeouts, no retries against 403/429 (recorded
as refusals), never any Cloudflare/captcha/MPass bypass, never browser cookies.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests

# Portable paths. Defaults live next to this file; override with environment variables
# (run_weekly_refresh.py --root / --baseline-dir set them for child processes):
#   CIVIC_REFRESH_ROOT   state/, work/, logs/, raw/, refresh_status*.json   (default: this directory)
#   CIVIC_BASELINE_DIR   cache of baseline shards downloaded from the public HF datasets
#                        (default: $CIVIC_REFRESH_ROOT/baselines)
HERE = Path(__file__).resolve().parent
ROOT = Path(os.environ.get("CIVIC_REFRESH_ROOT") or HERE).expanduser().resolve()
BASELINES = Path(os.environ.get("CIVIC_BASELINE_DIR") or (ROOT / "baselines")).expanduser().resolve()
STATE = ROOT / "state"
WORK = ROOT / "work"
LOGS = ROOT / "logs"
RAW = ROOT / "raw"
for _p in (STATE, WORK, LOGS):
    _p.mkdir(parents=True, exist_ok=True)

UA = "CivicCommons-Moldova/1.0"
TIMEOUT = (15, 60)  # (connect, read) seconds
MIN_SPACING = 3.0
REFUSAL_CODES = {401, 403, 429}

_last_request: dict[str, float] = {}
_session = requests.Session()
_session.headers.update({"User-Agent": UA})
# Never send cookies (no Mac cookies, no challenge cookies).
_session.cookies.clear()


def now_local() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def stamp() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


class FetchResult:
    def __init__(self, url: str, status: int | None, content: bytes, headers: dict, error: str | None, elapsed: float):
        self.url = url
        self.status = status
        self.content = content
        self.headers = headers
        self.error = error
        self.elapsed = elapsed

    @property
    def ok(self) -> bool:
        return self.status == 200 and self.error is None

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.content.decode("utf-8", errors="replace"))

    def summary(self) -> dict[str, Any]:
        return {"url": self.url, "http_status": self.status, "error": self.error,
                "bytes": len(self.content), "elapsed_s": round(self.elapsed, 1)}


def polite_request(method: str, url: str, *, data: dict | None = None, params: dict | None = None,
                   headers: dict | None = None, timeout: tuple | float = TIMEOUT,
                   max_bytes: int = 80 * 1024 * 1024, spacing: float = MIN_SPACING) -> FetchResult:
    host = urlparse(url).netloc
    wait = spacing - (time.time() - _last_request.get(host, 0.0))
    if wait > 0:
        time.sleep(wait)
    t0 = time.time()
    status = None
    try:
        with _session.request(method, url, data=data, params=params, headers=headers, timeout=timeout,
                              stream=True, allow_redirects=True) as resp:
            status = resp.status_code
            chunks, total = [], 0
            for chunk in resp.iter_content(64 * 1024):
                chunks.append(chunk)
                total += len(chunk)
                if total > max_bytes:
                    break
            content = b"".join(chunks)
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
        _last_request[host] = time.time()
        _session.cookies.clear()
        return FetchResult(url, status, content, hdrs, None, time.time() - t0)
    except requests.exceptions.Timeout as e:
        _last_request[host] = time.time()
        return FetchResult(url, status, b"", {}, f"timeout: {type(e).__name__}", time.time() - t0)
    except requests.exceptions.RequestException as e:
        _last_request[host] = time.time()
        return FetchResult(url, status, b"", {}, f"{type(e).__name__}: {str(e)[:200]}", time.time() - t0)


def looks_like_challenge(fr: FetchResult) -> bool:
    if fr.headers.get("cf-mitigated"):
        return True
    head = fr.content[:4000].lower()
    return b"cf-chl" in head or b"just a moment..." in head or b"captcha" in head and b"<form" in head


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def read_json(p: Path, default: Any = None) -> Any:
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json(p: Path, obj: Any) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, p)


PUBLIC_PREFIX = "icohesionlab/"


def _check_public_repo(repo: str) -> None:
    if not repo.startswith(PUBLIC_PREFIX):
        raise RuntimeError(f"{repo}: refreshers only read/publish public {PUBLIC_PREFIX}* datasets")


def hf_api(require_token: bool = True):
    """HF client. Reads of the public datasets work anonymously (dry-runs need no token);
    writes require HF_TOKEN."""
    from huggingface_hub import HfApi
    tok = os.environ.get("HF_TOKEN") or None
    if require_token and not tok:
        raise RuntimeError("HF_TOKEN not set")
    return HfApi(token=tok)


def hf_list(repo: str) -> list[str]:
    _check_public_repo(repo)
    return hf_api(require_token=False).list_repo_files(repo, repo_type="dataset")


def hf_download(repo: str, filename: str, dest_dir: Path) -> Path:
    from huggingface_hub import hf_hub_download
    _check_public_repo(repo)
    dest_dir.mkdir(parents=True, exist_ok=True)
    p = hf_hub_download(repo, filename, repo_type="dataset", token=os.environ.get("HF_TOKEN") or None,
                        local_dir=str(dest_dir))
    return Path(p)


def baseline_file(repo: str, filename: str) -> Path:
    """Local path of a published baseline file, downloaded once from the public HF dataset.

    Replaces the old hardcoded copies on the build box, so a fresh runner (GitHub Actions,
    a VM, a laptop) needs nothing but network access to huggingface.co.
    """
    dest = BASELINES / repo.split("/", 1)[1] / filename
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    p = hf_download(repo, filename, BASELINES / "_dl" / repo.replace("/", "__"))
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    tmp.write_bytes(Path(p).read_bytes())
    os.replace(tmp, dest)
    return dest


def baseline_files(repo: str, prefix: str, exclude_prefix: str | None = None) -> list[Path]:
    """All top-level baseline shards of a public dataset (e.g. part-00000..part-00030)."""
    names = sorted(f for f in hf_list(repo)
                   if "/" not in f and f.startswith(prefix) and f.endswith(".parquet")
                   and not (exclude_prefix and f.startswith(exclude_prefix)))
    if not names:
        raise RuntimeError(f"no baseline shards {prefix}*.parquet found in {repo}")
    return [baseline_file(repo, n) for n in names]


def hf_upload(repo: str, files: list[tuple[Path, str]], message: str) -> dict[str, Any]:
    """Upload files to a PUBLIC icohesionlab dataset and verify SHA-256 of each remote file."""
    from huggingface_hub import CommitOperationAdd
    _check_public_repo(repo)
    api = hf_api()
    info = api.dataset_info(repo)
    if info.private:
        raise RuntimeError(f"{repo} is private; refreshers only publish to public icohesionlab/* datasets")
    ops = [CommitOperationAdd(path_in_repo=dst, path_or_fileobj=str(src)) for src, dst in files]
    commit = api.create_commit(repo_id=repo, repo_type="dataset", operations=ops, commit_message=message)
    sha = commit.oid
    verified = {}
    infos = api.get_paths_info(repo, [dst for _, dst in files], repo_type="dataset", revision=sha)
    remote = {i.path: i for i in infos}
    for src, dst in files:
        local = sha256_file(src)
        ri = remote.get(dst)
        rsha = getattr(getattr(ri, "lfs", None), "sha256", None) if ri is not None else None
        if rsha is None and ri is not None:
            # Non-LFS file: compare git blob by downloading
            p = hf_download(repo, dst, WORK / "_verify" / repo.replace("/", "__"))
            rsha = sha256_file(p)
        verified[dst] = {"local_sha256": local, "remote_sha256": rsha, "match": rsha == local}
    ok = all(v["match"] for v in verified.values())
    return {"commit": sha, "commit_url": f"https://huggingface.co/datasets/{repo}/commit/{sha}",
            "verified": verified, "all_verified": ok}


def schema_compatible(new_schema, base_schema) -> tuple[bool, str]:
    a = [(f.name, str(f.type)) for f in new_schema]
    b = [(f.name, str(f.type)) for f in base_schema]
    return (a == b), ("match" if a == b else f"new={a} base={b}")


IDNP_RE = re.compile(r"(?<!\d)\d{13}(?!\d)")


def count_idnp_like(text: str) -> int:
    return len(IDNP_RE.findall(text or ""))


def base_result(source: str, repo: str) -> dict[str, Any]:
    return {
        "source": source,
        "repo": repo,
        "timestamp": now_local(),
        "status": "error",
        "reachable": None,
        "http_status": None,
        "probes": [],
        "new_rows": 0,
        "new_rows_found": 0,
        "uploaded_rows": 0,
        "hf_commit": None,
        "schema_compatible": None,
        "error": None,
        "notes": [],
    }
