/**
 * Optional Cloudflare Worker for the Civic Commons weekly refreshers.
 *
 *   GET  /status    latest GitHub Actions runs of weekly-refresh.yml (public repo: readable anonymously)
 *   POST /trigger   start the workflow via workflow_dispatch (Authorization: Bearer <TRIGGER_KEY>)
 *                   optional JSON body: {"source": "all|ckan|csj|ccm|nbm|parliament", "dry_run": false}
 *   cron            optional safety-net trigger (see wrangler.toml)
 *
 * The refresh itself runs on GitHub Actions; this Worker only triggers and reports.
 */

interface Env {
  GITHUB_REPO: string;
  GITHUB_WORKFLOW: string;
  GITHUB_REF: string;
  CRON_SKIP_IF_RECENT?: string;
  GITHUB_DISPATCH_TOKEN?: string;
  TRIGGER_KEY?: string;
}

const SOURCES = ["all", "ckan", "csj", "ccm", "nbm", "parliament"];

function gh(env: Env, path: string, init: RequestInit = {}): Promise<Response> {
  const headers: Record<string, string> = {
    Accept: "application/vnd.github+json",
    "User-Agent": "CivicCommons-Moldova/1.0 (refresh-trigger)",
    "X-GitHub-Api-Version": "2022-11-28",
  };
  if (env.GITHUB_DISPATCH_TOKEN) headers.Authorization = `Bearer ${env.GITHUB_DISPATCH_TOKEN}`;
  return fetch(`https://api.github.com/repos/${env.GITHUB_REPO}${path}`, { ...init, headers });
}

interface RunInfo {
  id: number;
  event: string;
  status: string;
  conclusion: string | null;
  created_at: string;
  updated_at: string;
  html_url: string;
}

async function listRuns(env: Env): Promise<Response> {
  const r = await gh(env, `/actions/workflows/${env.GITHUB_WORKFLOW}/runs?per_page=10`);
  if (!r.ok) return Response.json({ ok: false, error: `GitHub API HTTP ${r.status}` }, { status: 502 });
  const data = (await r.json()) as { workflow_runs: RunInfo[] };
  const runs = data.workflow_runs.map((w) => ({
    id: w.id,
    event: w.event,
    status: w.status,
    conclusion: w.conclusion,
    created_at: w.created_at,
    updated_at: w.updated_at,
    url: w.html_url,
  }));
  const latest = runs[0] ?? null;
  return Response.json({
    ok: true,
    repo: env.GITHUB_REPO,
    workflow: env.GITHUB_WORKFLOW,
    latest,
    healthy: latest ? latest.conclusion === "success" : null,
    runs,
    note: "Per-source details are in the refresh_status artifact of each run.",
  });
}

async function dispatch(env: Env, source: string, dryRun: boolean): Promise<Response> {
  if (!env.GITHUB_DISPATCH_TOKEN) {
    return Response.json({ ok: false, error: "GITHUB_DISPATCH_TOKEN secret not configured" }, { status: 503 });
  }
  if (!SOURCES.includes(source)) {
    return Response.json({ ok: false, error: `source must be one of ${SOURCES.join(", ")}` }, { status: 400 });
  }
  const r = await gh(env, `/actions/workflows/${env.GITHUB_WORKFLOW}/dispatches`, {
    method: "POST",
    body: JSON.stringify({ ref: env.GITHUB_REF, inputs: { source, dry_run: dryRun ? "true" : "false", max_new: "20" } }),
  });
  if (r.status === 204) return Response.json({ ok: true, dispatched: true, source, dry_run: dryRun });
  return Response.json({ ok: false, error: `GitHub dispatch HTTP ${r.status}`, detail: await r.text() }, { status: 502 });
}

function authorized(req: Request, env: Env): boolean {
  if (!env.TRIGGER_KEY) return false;
  return (req.headers.get("Authorization") ?? "") === `Bearer ${env.TRIGGER_KEY}`;
}

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const url = new URL(req.url);
    if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/status")) return listRuns(env);
    if (req.method === "POST" && url.pathname === "/trigger") {
      if (!authorized(req, env)) return Response.json({ ok: false, error: "unauthorized" }, { status: 401 });
      let body: { source?: string; dry_run?: boolean } = {};
      try {
        body = (await req.json()) as typeof body;
      } catch {
        body = {};
      }
      return dispatch(env, body.source ?? "all", Boolean(body.dry_run));
    }
    return Response.json({ ok: false, error: "not found" }, { status: 404 });
  },

  async scheduled(_event: ScheduledEvent, env: Env, _ctx: ExecutionContext): Promise<void> {
    if ((env.CRON_SKIP_IF_RECENT ?? "true") === "true") {
      const r = await gh(env, `/actions/workflows/${env.GITHUB_WORKFLOW}/runs?per_page=1`);
      if (r.ok) {
        const data = (await r.json()) as { workflow_runs: { created_at: string }[] };
        const last = data.workflow_runs[0];
        if (last && Date.now() - Date.parse(last.created_at) < 6 * 3600 * 1000) return;
      }
    }
    await dispatch(env, "all", false);
  },
};
