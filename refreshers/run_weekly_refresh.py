#!/usr/bin/env python3
"""Unified weekly incremental refresher runner for the 5 public icohesionlab/* datasets.

  run_weekly_refresh.py                 # live run of all 5 sources
  run_weekly_refresh.py --dry-run       # probe + diff only; no HF uploads, state not advanced
  run_weekly_refresh.py --only ckan     # one source (ckan|csj|ccm|nbm|parliament)
  --max-new N                           # cap new documents fetched per source (default 20)
  --root DIR                            # state/work/logs/status directory (default: script directory)
  --baseline-dir DIR                    # baseline cache (default: <root>/baselines, downloaded from HF)
  --status-out FILE                     # also copy the status JSON here

Each refresher runs in its own subprocess with a hard timeout, so one source failing,
timing out or returning 403 never stops the others. Writes refresh_status.json.
Exit code 0 when every source is healthy; otherwise prints ALERT lines and exits 1.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

# Portable: the refresh root defaults to this script's directory and can be moved with
# --root or CIVIC_REFRESH_ROOT. Child refreshers use the same interpreter as this runner.
HERE = Path(__file__).resolve().parent
PY = os.environ.get("CIVIC_PYTHON") or sys.executable


def _resolve_root(cli_root: str | None) -> Path:
    return Path(cli_root or os.environ.get("CIVIC_REFRESH_ROOT") or HERE).expanduser().resolve()

SOURCES = {
    "ckan": ("refresh_ckan.py", "icohesionlab/moldova-ckan-shelf", 420),
    "csj": ("refresh_csj.py", "icohesionlab/moldova-csj-decisions", 300),
    "ccm": ("refresh_ccm.py", "icohesionlab/moldova-constitutional-court", 420),
    "nbm": ("refresh_nbm.py", "icohesionlab/moldova-nbm-legal", 420),
    "parliament": ("refresh_parliament.py", "icohesionlab/moldova-parliament-wayback-text", 420),
}
HEALTHY = {"ok_no_new", "ok_no_change", "updated", "partial_updated", "baseline_snapshot_uploaded", "dry_run"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", choices=sorted(SOURCES), action="append")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--root", help="directory for state/, work/, logs/, raw/ and refresh_status*.json "
                                   "(default: $CIVIC_REFRESH_ROOT or this script's directory)")
    ap.add_argument("--baseline-dir", help="cache directory for baseline shards downloaded from HF "
                                          "(default: $CIVIC_BASELINE_DIR or <root>/baselines)")
    ap.add_argument("--status-out", help="also copy the written status JSON to this path")
    a = ap.parse_args()

    global ROOT, STATUS, LOCK, WORK, LOGS
    ROOT = _resolve_root(a.root)
    os.environ["CIVIC_REFRESH_ROOT"] = str(ROOT)
    if a.baseline_dir:
        os.environ["CIVIC_BASELINE_DIR"] = str(Path(a.baseline_dir).expanduser().resolve())
    STATUS = ROOT / "refresh_status.json"
    LOCK = ROOT / ".run.lock"
    WORK = ROOT / "work"
    LOGS = ROOT / "logs"
    ROOT.mkdir(parents=True, exist_ok=True)

    lockf = open(LOCK, "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("ALERT another run_weekly_refresh.py is already running; exiting")
        return 1

    WORK.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    selected = a.only or list(SOURCES)
    started = datetime.now().astimezone()
    t0 = time.time()
    prev = {}
    if STATUS.exists():
        try:
            prev = json.loads(STATUS.read_text()).get("sources", {})
        except Exception:
            prev = {}
    results = dict(prev) if a.only else {}

    for name in selected:
        script, repo, timeout = SOURCES[name]
        result_path = WORK / f"result_{name}.json"
        if result_path.exists():
            result_path.unlink()
        cmd = [PY, str(HERE / script), "--max-new", str(a.max_new), "--result", str(result_path)]
        if a.dry_run:
            cmd.append("--dry-run")
        ts = time.time()
        print(f"== {name} ({repo}) start {datetime.now().strftime('%H:%M:%S')}", flush=True)
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=str(HERE))
            rc, out, err = p.returncode, p.stdout, p.stderr
        except subprocess.TimeoutExpired as e:
            rc, out, err = None, (e.stdout or b"").decode(errors="replace") if isinstance(e.stdout, bytes) else (e.stdout or ""), "timeout"
        (LOGS / f"{name}.log").write_text(f"$ {' '.join(cmd)}\n{out}\n--- stderr ---\n{err}\n", encoding="utf-8")
        r = None
        if result_path.exists():
            try:
                r = json.loads(result_path.read_text())
            except Exception:
                r = None
        if r is None:
            r = {"source": name, "repo": repo, "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
                 "status": "error", "new_rows": 0, "http_status": None, "hf_commit": None,
                 "error": f"refresher produced no result (exit={rc}); {err[-300:] if err else ''}".strip()}
        elif rc not in (0, None) and r.get("status") in HEALTHY:
            r["status"] = "error"
            r["error"] = f"refresher exited {rc}"
        if rc is None:
            r["status"] = "timeout"
            r["error"] = f"refresher exceeded {timeout}s hard timeout"
        r["elapsed_s"] = round(time.time() - ts, 1)
        r["dry_run"] = a.dry_run
        r["exit_code"] = rc
        results[name] = r
        print(f"   {name}: status={r.get('status')} http={r.get('http_status')} new_found={r.get('new_rows_found')} "
              f"new_rows={r.get('new_rows')} uploaded={r.get('uploaded_rows')} hf_commit={r.get('hf_commit')} "
              f"({r['elapsed_s']}s)", flush=True)

    alerts = []
    for name in SOURCES:
        r = results.get(name)
        if not r:
            continue
        if r.get("status") not in HEALTHY:
            alerts.append(f"ALERT {name} ({r.get('repo')}): status={r.get('status')} http={r.get('http_status')} "
                          f"error={r.get('error')}")
        elif r.get("status") in ("partial", "partial_updated"):
            alerts.append(f"ALERT {name}: partial — {r.get('error')}")
        if r.get("hf_commit") and r.get("hf_verified") is False:
            alerts.append(f"ALERT {name}: HF upload not SHA-256 verified")

    status_doc = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "started_at": started.isoformat(timespec="seconds"),
        "mode": "dry_run" if a.dry_run else "live",
        "selected": selected,
        "max_new_per_source": a.max_new,
        "elapsed_s": round(time.time() - t0, 1),
        "healthy": not alerts,
        "alerts": alerts,
        "sources": results,
    }
    if a.dry_run:
        (ROOT / "refresh_status.dry_run.json").write_text(json.dumps(status_doc, ensure_ascii=False, indent=2) + "\n")
    else:
        tmp = STATUS.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(status_doc, ensure_ascii=False, indent=2) + "\n")
        os.replace(tmp, STATUS)
        with open(LOGS / "history.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps({k: status_doc[k] for k in ("generated_at", "mode", "healthy", "elapsed_s")} | {
                "sources": {n: {k: r.get(k) for k in ("status", "http_status", "new_rows", "hf_commit")}
                            for n, r in results.items()}}, ensure_ascii=False) + "\n")

    print()
    print(f"{'source':<11} {'status':<26} {'http':<6} {'found':<6} {'rows':<5} {'uploaded':<8} hf_commit")
    for name in SOURCES:
        r = results.get(name)
        if not r:
            continue
        print(f"{name:<11} {str(r.get('status')):<26} {str(r.get('http_status')):<6} {str(r.get('new_rows_found')):<6} "
              f"{str(r.get('new_rows')):<5} {str(r.get('uploaded_rows')):<8} {r.get('hf_commit') or '-'}")
    for al in alerts:
        print(al)
    print(f"total {status_doc['elapsed_s']}s; status written to "
          f"{'refresh_status.dry_run.json' if a.dry_run else STATUS}")
    if a.status_out:
        src = ROOT / ("refresh_status.dry_run.json" if a.dry_run else "refresh_status.json")
        dst = Path(a.status_out).expanduser().resolve()
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    return 0 if not alerts else 1


if __name__ == "__main__":
    sys.exit(main())
