#!/usr/bin/env python3
"""Weekly incremental refresher for icohesionlab/moldova-ckan-shelf.

1. Calls the requested endpoint https://date.gov.md/ckan/api/3/action/package_list and records
   its exact HTTP status. If it does not return CKAN JSON, falls back to the portal API that the
   published shelf itself was built from (https://dataset.gov.md/api/3/action, see provenance_manifest).
2. Pulls full live metadata via package_search (paged) and builds a live snapshot in the exact
   ckan_catalog.parquet / ckan_resources.parquet schemas.
3. Diffs against the previous live snapshot (first run: baseline = the published Oct-2026 shelf,
   326 packages). Added / changed / removed packages are appended to an append-only JSONL diff log;
   removed packages keep their last-seen metadata in the log (preservation).
4. Uploads snapshot + diff log to HF only when the live catalog changed (or on first baseline).

The curated shelf files (ckan_catalog.parquet, ckan_resources.parquet) are never modified.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (STATE, WORK, base_result, baseline_file, hf_download, hf_list, hf_upload, now_local,  # noqa: E402
                    polite_request, read_json, schema_compatible, sha256_file, stamp, write_json)

SOURCE = "ckan"
REPO = "icohesionlab/moldova-ckan-shelf"
REQUESTED = "https://date.gov.md/ckan/api/3/action/package_list"
FALLBACK_BASE = "https://dataset.gov.md/api/3/action"
# Published curated shelf (ckan_catalog.parquet, ckan_resources.parquet) is fetched from the public
# HF dataset into $CIVIC_BASELINE_DIR.
SHELF_CATALOG = "ckan_catalog.parquet"
SHELF_RESOURCES = "ckan_resources.parquet"
ST = STATE / "ckan"
PREV = ST / "live_snapshot_prev.json"
LOG = ST / "ckan_diff_log.jsonl"


def ckan_json(fr):
    if not fr.ok:
        return None
    try:
        j = fr.json()
    except Exception:
        return None
    return j if isinstance(j, dict) and j.get("success") else None


def fetch_all_packages(base: str, probes: list) -> list[dict] | None:
    out, start = [], 0
    while True:
        fr = polite_request("GET", f"{base}/package_search",
                            params={"rows": 500, "start": start, "sort": "metadata_modified desc"},
                            timeout=(15, 120))
        probes.append({**fr.summary(), "what": f"package_search start={start}"})
        j = ckan_json(fr)
        if j is None:
            return None
        res = j["result"]["results"]
        out.extend(res)
        start += len(res)
        if not res or start >= int(j["result"]["count"]):
            return out


def pkg_meta(p: dict) -> dict:
    org = p.get("organization") or {}
    return {
        "id": p.get("id"),
        "name": p.get("name"),
        "title": p.get("title"),
        "notes": p.get("notes"),
        "organization_name": org.get("name"),
        "organization_title": org.get("title"),
        "license_id": p.get("license_id"),
        "license_title": p.get("license_title"),
        "metadata_created": p.get("metadata_created"),
        "metadata_modified": p.get("metadata_modified"),
        "num_resources": p.get("num_resources") if p.get("num_resources") is not None else len(p.get("resources") or []),
        "tags": [t.get("name") for t in (p.get("tags") or []) if t.get("name")],
        "groups": [g.get("name") for g in (p.get("groups") or []) if g.get("name")],
        "resources": [{
            "resource_id": r.get("id"), "resource_name": r.get("name"), "description": r.get("description"),
            "format": r.get("format"), "mimetype": r.get("mimetype"), "url": r.get("url"),
            "size": int(r["size"]) if str(r.get("size") or "").isdigit() else None,
            "created": r.get("created"),
            "last_modified": r.get("last_modified") or r.get("metadata_modified"),
        } for r in (p.get("resources") or [])],
    }


def shelf_baseline() -> dict[str, dict]:
    cat = pq.read_table(baseline_file(REPO, SHELF_CATALOG)).to_pylist()
    res = pq.read_table(baseline_file(REPO, SHELF_RESOURCES)).to_pylist()
    by_pkg: dict[str, list] = {}
    for r in res:
        by_pkg.setdefault(r["package_id"], []).append({k: r[k] for k in (
            "resource_id", "resource_name", "description", "format", "mimetype", "url", "size", "created", "last_modified")})
    out = {}
    for c in cat:
        out[c["name"]] = {k: c[k] for k in ("id", "name", "title", "notes", "organization_name", "organization_title",
                                             "license_id", "license_title", "metadata_created", "metadata_modified",
                                             "num_resources", "tags")}
        out[c["name"]]["groups"] = None
        out[c["name"]]["resources"] = by_pkg.get(c["id"], [])
        out[c["name"]]["primary_desk"] = c["primary_desk"]
        out[c["name"]]["desks"] = c["desks"]
    return out


def live_snapshot_from_hf(notes: list) -> dict | None:
    """Rebuild the previous live snapshot from the published live/*.parquet files.

    Used on stateless runners (GitHub Actions) where state/ckan/live_snapshot_prev.json does not
    survive between weekly runs. The live parquet keeps every field the diff compares
    (metadata_modified, title, resource id/url/last_modified); CKAN groups are not stored there,
    so groups are not compared for a restored snapshot.
    """
    try:
        remote = hf_list(REPO)
    except Exception as e:
        notes.append(f"could not list {REPO}: {type(e).__name__}: {e}")
        return None
    if "live/ckan_live_catalog.parquet" not in remote or "live/ckan_live_resources.parquet" not in remote:
        return None
    cat = pq.read_table(hf_download(REPO, "live/ckan_live_catalog.parquet", WORK / "ckan_prev")).to_pylist()
    res = pq.read_table(hf_download(REPO, "live/ckan_live_resources.parquet", WORK / "ckan_prev")).to_pylist()
    by_pkg: dict[str, list] = {}
    for r in res:
        by_pkg.setdefault(r["package_id"], []).append({k: r.get(k) for k in (
            "resource_id", "resource_name", "description", "format", "mimetype", "url", "size", "created",
            "last_modified")})
    out = {}
    for c in cat:
        if not c.get("name"):
            continue
        out[c["name"]] = {k: c.get(k) for k in ("id", "name", "title", "notes", "organization_name",
                                               "organization_title", "license_id", "license_title",
                                               "metadata_created", "metadata_modified", "num_resources", "tags")}
        out[c["name"]]["groups"] = None
        out[c["name"]]["resources"] = by_pkg.get(c["id"], [])
    return out or None


def restore_diff_log(notes: list) -> None:
    """Keep diffs/ckan_diff_log.jsonl append-only across stateless runs by seeding it from HF."""
    if LOG.exists():
        return
    try:
        if "diffs/ckan_diff_log.jsonl" in hf_list(REPO):
            p = hf_download(REPO, "diffs/ckan_diff_log.jsonl", WORK / "ckan_prev")
            LOG.parent.mkdir(parents=True, exist_ok=True)
            LOG.write_bytes(p.read_bytes())
            notes.append("restored diffs/ckan_diff_log.jsonl from HF (append-only log)")
    except Exception as e:
        notes.append(f"could not restore ckan_diff_log.jsonl: {type(e).__name__}: {e}")


def resource_sig(resources: list[dict]) -> list:
    return sorted((r.get("resource_id"), r.get("url"), r.get("last_modified")) for r in resources)


def diff(prev: dict[str, dict], cur: dict[str, dict], compare_groups: bool) -> dict:
    added = [cur[n] for n in sorted(set(cur) - set(prev))]
    removed = [prev[n] for n in sorted(set(prev) - set(cur))]
    changed = []
    for n in sorted(set(prev) & set(cur)):
        a, b = prev[n], cur[n]
        fields = []
        if (a.get("metadata_modified") or "") != (b.get("metadata_modified") or ""):
            fields.append("metadata_modified")
        if (a.get("title") or "") != (b.get("title") or ""):
            fields.append("title")
        if resource_sig(a.get("resources") or []) != resource_sig(b.get("resources") or []):
            fields.append("resources")
        if compare_groups and sorted(a.get("groups") or []) != sorted(b.get("groups") or []):
            fields.append("groups")
        if fields:
            changed.append({"name": n, "id": b.get("id"), "changed_fields": fields,
                            "previous_metadata_modified": a.get("metadata_modified"),
                            "current_metadata_modified": b.get("metadata_modified"),
                            "previous": a, "current": b})
    return {"added": added, "removed": removed, "changed": changed}


def run(dry_run: bool = False, max_new: int = 20) -> dict:
    res = base_result(SOURCE, REPO)
    ST.mkdir(parents=True, exist_ok=True)
    probes = res["probes"]

    fr = polite_request("GET", REQUESTED)
    probes.append({**fr.summary(), "what": "requested package_list (date.gov.md)"})
    j = ckan_json(fr)
    base = None
    if j is not None:
        base = "https://date.gov.md/ckan/api/3/action"
        names = j["result"]
        res["notes"].append(f"requested endpoint returned CKAN JSON with {len(names)} package names")
    else:
        res["notes"].append(f"requested endpoint {REQUESTED} -> HTTP {fr.status}"
                            f"{' ' + fr.error if fr.error else ''} (not CKAN JSON); trying dataset.gov.md fallback")
        fr2 = polite_request("GET", f"{FALLBACK_BASE}/package_list")
        probes.append({**fr2.summary(), "what": "fallback package_list (dataset.gov.md)"})
        j2 = ckan_json(fr2)
        if j2 is not None:
            base = FALLBACK_BASE
            names = j2["result"]
        else:
            res["http_status"] = fr2.status if fr2.status is not None else fr.status
            res["reachable"] = False
            res["status"] = "blocked" if (fr2.status in (401, 403, 429) or fr.status in (401, 403, 429)) else "error"
            res["error"] = (f"package_list failed: date.gov.md HTTP {fr.status}{' ' + fr.error if fr.error else ''}; "
                            f"dataset.gov.md HTTP {fr2.status}{' ' + fr2.error if fr2.error else ''}")
            return res
    res["api_base_used"] = base

    pkgs = fetch_all_packages(base, probes)
    if pkgs is None:
        last = probes[-1]
        res["http_status"] = last["http_status"]
        res["reachable"] = False
        res["status"] = "blocked" if last["http_status"] in (401, 403, 429) else "error"
        res["error"] = f"package_search failed: HTTP {last['http_status']} {last['error'] or ''}".strip()
        return res
    res["reachable"] = True
    res["http_status"] = 200
    res["live_total_packages"] = len(pkgs)
    res["package_list_names"] = len(names)

    cur = {m["name"]: m for m in (pkg_meta(p) for p in pkgs) if m["name"]}
    prev_state = read_json(PREV)
    restored = None
    if not (prev_state and prev_state.get("packages")):
        restored = live_snapshot_from_hf(res["notes"])
    if prev_state and prev_state.get("packages"):
        prev = prev_state["packages"]
        baseline_label = f"previous live snapshot {prev_state.get('taken_at')}"
        compare_groups = True
    elif restored:
        prev = restored
        baseline_label = "previous live snapshot restored from HF live/ckan_live_catalog.parquet"
        compare_groups = False
        res["notes"].append(f"no local previous snapshot; comparing against {len(restored)} packages in HF live/")
    else:
        prev = shelf_baseline()
        baseline_label = "published shelf baseline (Oct 2026 pull, 326 curated packages)"
        compare_groups = False
    d = diff(prev, cur, compare_groups)
    first_run = not ((prev_state and prev_state.get("packages")) or restored)
    res["baseline"] = baseline_label
    if first_run:
        # The curated shelf (326 packages) is a subset of the portal, so "added vs shelf" is not a
        # count of new packages. Report shelf coverage separately and count portal packages created
        # after the published 2026-12-27 live diff check as new.
        shelf_cmp = {k: len(v) for k, v in d.items()}
        created_after = [m for m in cur.values() if (m.get("metadata_created") or "") > "2026-12-27T15:03:38"]
        res["shelf_comparison"] = {**shelf_cmp,
                                   "note": "added = live portal packages not in the 326-package curated shelf (shelf is a subset)"}
        d = {"added": sorted(created_after, key=lambda m: m["name"]), "removed": d["removed"], "changed": d["changed"],
             "not_in_curated_shelf": d["added"]}
        baseline_label = "first live snapshot; new = portal packages created after published diff 2026-12-27T15:03"
        res["baseline"] = baseline_label
    res["diff_counts"] = {k: len(v) for k, v in d.items()}
    # "new_rows" for CKAN = packages added on the portal since the baseline
    res["new_rows_found"] = len(d["added"])
    res["new_rows"] = len(d["added"])

    # desk mapping from shelf for live snapshot rows that are shelf packages
    shelf = shelf_baseline()
    cat_schema = pq.read_schema(baseline_file(REPO, SHELF_CATALOG))
    res_schema = pq.read_schema(baseline_file(REPO, SHELF_RESOURCES))
    cat_rows, res_rows = [], []
    for n in sorted(cur):
        m = cur[n]
        s = shelf.get(n)
        cat_rows.append({
            "id": m["id"], "name": n, "title": m["title"], "notes": m["notes"],
            "primary_desk": s["primary_desk"] if s else None,
            "desks": s["desks"] if s else [],
            "organization_name": m["organization_name"], "organization_title": m["organization_title"],
            "license_id": m["license_id"], "license_title": m["license_title"],
            "metadata_created": m["metadata_created"], "metadata_modified": m["metadata_modified"],
            "num_resources": int(m["num_resources"] or 0),
            "downloaded_files": s and None, "downloaded_bytes": None,
            "tags": m["tags"], "url": f"https://dataset.gov.md/dataset/{n}",
        })
        for r in m["resources"]:
            res_rows.append({"package_id": m["id"], "package_name": n,
                             "primary_desk": s["primary_desk"] if s else None, **r})
    for row in cat_rows:
        row["downloaded_files"] = None
    cat_tbl = pa.Table.from_pylist(cat_rows, schema=cat_schema)
    res_tbl = pa.Table.from_pylist(res_rows, schema=res_schema)
    ok1, why1 = schema_compatible(cat_tbl.schema, cat_schema)
    ok2, why2 = schema_compatible(res_tbl.schema, res_schema)
    res["schema_compatible"] = ok1 and ok2
    if not (ok1 and ok2):
        res["status"] = "error"
        res["error"] = f"schema mismatch: {why1} / {why2}"
        return res

    changed = first_run or any(d[k] for k in ("added", "removed", "changed"))
    day = datetime_day()
    out = WORK / "ckan"
    out.mkdir(parents=True, exist_ok=True)
    cat_p = out / "ckan_live_catalog.parquet"
    res_p = out / "ckan_live_resources.parquet"
    pq.write_table(cat_tbl, cat_p, compression="zstd", compression_level=9)
    pq.write_table(res_tbl, res_p, compression="zstd", compression_level=9)
    entry = {
        "checked_at": now_local(),
        "api_base_used": base,
        "requested_endpoint": {"url": REQUESTED, "http_status": fr.status},
        "baseline": baseline_label,
        "live_total_packages": len(cur),
        "live_total_resources": len(res_rows),
        "added_count": len(d["added"]), "changed_count": len(d["changed"]), "removed_count": len(d["removed"]),
        "added": d["added"], "changed": d["changed"],
        "removed_preserved": d["removed"],  # last-seen metadata kept for preservation
        "not_in_curated_shelf_count": len(d.get("not_in_curated_shelf", [])),
        "shelf_comparison": res.get("shelf_comparison"),
        "dry_run": dry_run,
    }
    diff_p = out / f"ckan_diff_{day}_{stamp().split('_')[1]}.json"
    write_json(diff_p, entry)
    res["snapshot_rows"] = {"ckan_live_catalog": cat_tbl.num_rows, "ckan_live_resources": res_tbl.num_rows}
    res["changed_since_baseline"] = changed

    if dry_run:
        res["status"] = "dry_run"
        res["notes"].append("dry-run: no HF upload, state not advanced")
        return res

    if not changed:
        res["status"] = "ok_no_change"
        return res

    restore_diff_log(res["notes"])
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    up = hf_upload(REPO, [
        (cat_p, "live/ckan_live_catalog.parquet"),
        (res_p, "live/ckan_live_resources.parquet"),
        (diff_p, f"diffs/{diff_p.name}"),
        (LOG, "diffs/ckan_diff_log.jsonl"),
    ], f"Weekly CKAN refresh {day}: live {len(cur)} packages; +{len(d['added'])} added, "
       f"{len(d['changed'])} changed, {len(d['removed'])} removed vs {baseline_label}")
    res["hf_commit"] = up["commit"]
    res["hf_commit_url"] = up["commit_url"]
    res["hf_verified"] = up["all_verified"]
    if not up["all_verified"]:
        res["status"] = "error"
        res["error"] = "HF upload SHA-256 verification failed"
        return res
    write_json(PREV, {"taken_at": now_local(), "api_base_used": base, "packages": cur})
    res["uploaded_rows"] = len(d["added"])
    res["status"] = "updated" if not first_run else "baseline_snapshot_uploaded"
    return res


def datetime_day() -> str:
    from datetime import datetime
    return datetime.now().strftime("%Y-%m-%d")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-new", type=int, default=20)
    ap.add_argument("--result", default=str(WORK / "result_ckan.json"))
    a = ap.parse_args()
    try:
        r = run(a.dry_run, a.max_new)
    except Exception as e:  # isolated failure
        r = base_result(SOURCE, REPO)
        r["error"] = f"{type(e).__name__}: {e}"
    write_json(Path(a.result), r)
    print(json.dumps(r, ensure_ascii=False, indent=2))
