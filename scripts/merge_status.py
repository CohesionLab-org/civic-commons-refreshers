#!/usr/bin/env python3
"""Merge per-source status files (<source>.json) written by matrix jobs into one refresh_status.json.

Usage: merge_status.py <dir-with-source-json> <output.json>
Exit 0 when every reported source is healthy, 1 otherwise (so the workflow run shows red).
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

SOURCES = ["ckan", "csj", "ccm", "nbm", "parliament"]


def main() -> int:
    src_dir, out = Path(sys.argv[1]), Path(sys.argv[2])
    sources: dict = {}
    alerts: list[str] = []
    modes: set = set()
    selected: list[str] = []
    for name in SOURCES:
        p = src_dir / f"{name}.json"
        if not p.exists():
            continue
        doc = json.loads(p.read_text(encoding="utf-8"))
        modes.add(doc.get("mode"))
        selected.append(name)
        got = doc.get("sources") or {}
        if name in got:
            sources[name] = got[name]
        else:
            alerts.append(f"ALERT {name}: status file has no result for this source")
        alerts.extend(a for a in (doc.get("alerts") or []) if a not in alerts)
    merged = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "mode": modes.pop() if len(modes) == 1 else ("mixed" if modes else None),
        "runner": "github-actions",
        "selected": selected,
        "not_run": [s for s in SOURCES if s not in selected],
        "healthy": not alerts and bool(selected),
        "alerts": alerts,
        "sources": sources,
    }
    out.write_text(json.dumps(merged, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: merged[k] for k in ("mode", "selected", "not_run", "healthy", "alerts")}, indent=2))
    return 0 if merged["healthy"] else 1


if __name__ == "__main__":
    sys.exit(main())
