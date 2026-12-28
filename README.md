# civic-commons-refreshers

Weekly incremental refresh of the 5 public Civic Commons datasets, running entirely on **GitHub Actions**.
No dependency on any Grok Bot computer or personal laptop.

| Source | Script | Public dataset |
|---|---|---|
| CKAN open data | `refreshers/refresh_ckan.py` | `icohesionlab/moldova-ckan-shelf` |
| Supreme Court (CSJ) | `refreshers/refresh_csj.py` | `icohesionlab/moldova-csj-decisions` |
| Constitutional Court | `refreshers/refresh_ccm.py` | `icohesionlab/moldova-constitutional-court` |
| National Bank (NBM) | `refreshers/refresh_nbm.py` | `icohesionlab/moldova-nbm-legal` |
| Parliament (Wayback) | `refreshers/refresh_parliament.py` | `icohesionlab/moldova-parliament-wayback-text` |

Only these public `icohesionlab/*` datasets are read or written; the code refuses any other repo and refuses private datasets.
Politeness rules are unchanged: User-Agent `CivicCommons-Moldova/1.0`, at least 3 s between requests per host, no retries against refusals, no challenge bypass, no cookies.

## Setup (3 steps)

1. Create a **public** repo, `ibrinzila/civic-commons-refreshers` or `CohesionLab-org/civic-commons-refreshers`, and push this folder to it. Public repos get unlimited free GitHub Actions minutes.
2. In the repo: **Settings → Secrets and variables → Actions → New repository secret**, name `HF_TOKEN`, value a Hugging Face token with write access to the `icohesionlab` datasets.
3. **Actions → Civic Commons weekly refresh → Run workflow** once (optionally with `dry_run` checked) to confirm it works. After that it runs every Monday at 04:00 UTC (06:00 EET in winter, 07:00 EEST in summer).

## How it runs

- `.github/workflows/weekly-refresh.yml`: schedule + manual `workflow_dispatch` with `source` (all or one of the 5), `dry_run`, `max_new`.
- One matrix job per source with `fail-fast: false`, so a transient Parliament/Wayback 503/504 never blocks CKAN, CSJ, CCM or NBM.
- Each job uploads `refresh-status-<source>`; a final `combine` job merges them into the `refresh_status` artifact (`refresh_status.json`).
- State between weeks: each job saves `state/` as `refresh-state-<source>` and restores the newest one next week. If that artifact has expired (90 days), CKAN rebuilds its previous snapshot from the published `live/*.parquet` on HF and restores the append-only `diffs/ckan_diff_log.jsonl`; the legal sources re-sync their incremental shards from HF. Parliament then re-scans Wayback from 2026-10-08 and skips everything already archived.
- Baselines are downloaded from the public HF datasets into a local cache on first use.

## Run locally anywhere

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python refreshers/run_weekly_refresh.py --dry-run                 # probe + diff only, no token needed
HF_TOKEN=... python refreshers/run_weekly_refresh.py             # live, all 5
python refreshers/run_weekly_refresh.py --only nbm --root /tmp/ccr # custom state/output directory
```

Paths: `--root` / `CIVIC_REFRESH_ROOT` (state, work, logs, raw, status; default: the `refreshers/` folder), `--baseline-dir` / `CIVIC_BASELINE_DIR` (default: `<root>/baselines`), `CIVIC_PYTHON` (child interpreter; default: the current one).

## Optional: Cloudflare Worker trigger + status

`worker-trigger/` adds `GET /status` (latest workflow runs) and `POST /trigger` (starts the workflow; requires `Authorization: Bearer <TRIGGER_KEY>`), plus an optional safety-net cron.

```bash
cd worker-trigger && npm install
npx wrangler secret put GITHUB_DISPATCH_TOKEN   # fine-grained PAT, Actions read/write on this repo only
npx wrangler secret put TRIGGER_KEY
npx wrangler deploy
```

To serve `/status` on cohesionlab.org, uncomment the route in `wrangler.toml`.
