#!/usr/bin/env python3
"""MergeGuard CI log collector.

Collects GitHub Actions data from public repositories into a local SQLite
database, for training the CI failure triage models:

  * every failed workflow run (and its jobs, steps and failed-job logs)
  * every run that was re-run, with the jobs of *each* attempt, so a job that
    failed on attempt 1 and passed on attempt 2 (same commit) can be labelled
    as flaky automatically (see the `flaky_candidates` view)

It is safe to run repeatedly (e.g. once a day): runs and logs that are already
saved are skipped, and each run picks up where the previous one stopped.
GitHub deletes Actions logs after ~90 days, so start it early and keep it going.

Usage:
    export GITHUB_TOKEN=<your own personal access token>   # never commit this
    python scripts/collect_ci_data.py collect                    # all repos in scripts/repos.txt
    python scripts/collect_ci_data.py collect --only psf/requests --days 7
    python scripts/collect_ci_data.py stats
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import logging
import os
import sqlite3
import sys
import time
from pathlib import Path

import requests

API = "https://api.github.com"
ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT / "data" / "ci.db"
DEFAULT_LOG_DIR = ROOT / "data" / "logs"
DEFAULT_REPOS = ROOT / "scripts" / "repos.txt"

SEARCH_CAP = 1000            # GitHub returns at most 1,000 runs for a filtered query
WINDOW_DAYS = 7              # list runs one week at a time (split further if needed)
OVERLAP_DAYS = 3             # re-check recent days for re-runs on later collections
MAX_LOG_BYTES = 20 * 1024 * 1024

log = logging.getLogger("collector")

DEADLINE: float | None = None   # time.monotonic() value set by --stop-after-minutes


def out_of_time() -> bool:
    return DEADLINE is not None and time.monotonic() >= DEADLINE

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
  run_id              INTEGER PRIMARY KEY,
  repo                TEXT NOT NULL,
  workflow_id         INTEGER,
  workflow_name       TEXT,
  event               TEXT,
  head_branch         TEXT,
  head_sha            TEXT,
  run_attempt         INTEGER,      -- latest attempt number seen
  conclusion          TEXT,         -- conclusion of the latest attempt
  pr_numbers          TEXT,         -- JSON list (empty for PRs from forks)
  created_at          TEXT,
  updated_at          TEXT,
  attempts_collected  INTEGER NOT NULL DEFAULT 0,  -- highest attempt whose jobs are stored
  collected_at        TEXT
);

CREATE TABLE IF NOT EXISTS jobs (
  job_id        INTEGER PRIMARY KEY,
  run_id        INTEGER NOT NULL REFERENCES runs(run_id),
  repo          TEXT NOT NULL,
  attempt       INTEGER NOT NULL,
  name          TEXT,
  conclusion    TEXT,
  started_at    TEXT,
  completed_at  TEXT,
  runner_name   TEXT,
  labels        TEXT,               -- JSON list of runner labels
  steps         TEXT,               -- JSON list of {number, name, conclusion}
  failed_step   TEXT,
  log_status    TEXT NOT NULL,      -- pending | ok | expired | error | skipped
  log_path      TEXT,               -- relative to the log directory
  log_bytes     INTEGER
);

CREATE INDEX IF NOT EXISTS idx_runs_repo_created ON runs(repo, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_run_attempt  ON jobs(run_id, attempt);
CREATE INDEX IF NOT EXISTS idx_jobs_log_status   ON jobs(repo, log_status);

CREATE TABLE IF NOT EXISTS repo_state (
  repo        TEXT PRIMARY KEY,
  cursor      TEXT,       -- runs created before this time are fully collected
  last_run_at TEXT,
  last_error  TEXT
);

-- Free flaky labels: same run (same commit), a job failed on one attempt
-- and the job with the same name passed on a later attempt.
CREATE VIEW IF NOT EXISTS flaky_candidates AS
SELECT f.repo,
       f.run_id,
       r.head_sha,
       f.name       AS job_name,
       f.job_id     AS failed_job_id,
       f.attempt    AS failed_attempt,
       p.job_id     AS passed_job_id,
       p.attempt    AS passed_attempt,
       f.failed_step,
       f.log_path
FROM jobs f
JOIN jobs p ON p.run_id = f.run_id
           AND p.name = f.name
           AND p.attempt > f.attempt
           AND p.conclusion = 'success'
JOIN runs r ON r.run_id = f.run_id
WHERE f.conclusion = 'failure';
"""


# --------------------------------------------------------------------------- #
# GitHub client
# --------------------------------------------------------------------------- #
class GitHub:
    def __init__(self, token: str | None):
        self.s = requests.Session()
        self.s.headers.update({
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "mergeguard-ci-collector",
        })
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"
        self.authenticated = bool(token)
        self.calls = 0

    def get(self, path_or_url: str, params: dict | None = None, *, stream: bool = False,
            allow_status: tuple[int, ...] = ()) -> requests.Response:
        url = path_or_url if path_or_url.startswith("http") else API + path_or_url
        for attempt in range(6):
            try:
                r = self.s.get(url, params=params, timeout=60, stream=stream)
            except (requests.ConnectionError, requests.Timeout) as e:
                wait = 2 ** attempt
                log.warning("Network error (%s); retrying in %ds", e.__class__.__name__, wait)
                time.sleep(wait)
                continue
            self.calls += 1
            if r.status_code in allow_status:
                return r
            if r.status_code in (403, 429):
                wait = self._rate_limit_wait(r)
                if wait is not None:
                    log.warning("Rate limited by GitHub; sleeping %d s", wait)
                    time.sleep(wait)
                    continue
            if r.status_code >= 500:
                time.sleep(2 ** attempt)
                continue
            r.raise_for_status()
            self._throttle(r)
            return r
        raise RuntimeError(f"GitHub request kept failing: {url}")

    @staticmethod
    def _rate_limit_wait(r: requests.Response) -> int | None:
        if "Retry-After" in r.headers:
            return int(r.headers["Retry-After"]) + 1
        if r.headers.get("X-RateLimit-Remaining") == "0":
            reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
            return max(5, reset - int(time.time()) + 5)
        if "rate limit" in r.text.lower():
            return 60
        return None

    @staticmethod
    def _throttle(r: requests.Response) -> None:
        """Slow down before hitting the limit instead of after."""
        remaining = r.headers.get("X-RateLimit-Remaining")
        if remaining is not None and int(remaining) < 20:
            reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
            wait = max(5, reset - int(time.time()) + 5)
            log.warning("Only %s API calls left this hour; pausing %d s until reset", remaining, wait)
            time.sleep(wait)

    def paginate(self, path: str, key: str, params: dict | None = None):
        params = dict(params or {}, per_page=100)
        r = self.get(path, params)
        while True:
            yield from r.json().get(key, [])
            nxt = r.links.get("next", {}).get("url")
            if not nxt:
                return
            r = self.get(nxt)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def iso(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s: str) -> dt.datetime:
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


def open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def read_repos(path: Path) -> list[str]:
    repos = []
    for line in path.read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            repos.append(line)
    return repos


# --------------------------------------------------------------------------- #
# Listing runs
# --------------------------------------------------------------------------- #
def list_runs(gh: GitHub, repo: str, status: str, start: dt.date, end: dt.date):
    """All runs with `status` created between start and end (inclusive).

    GitHub caps filtered queries at 1,000 results, so a window with more than
    that is split in half until each part fits.
    """
    params = {"status": status, "created": f"{start.isoformat()}..{end.isoformat()}", "per_page": 100}
    r = gh.get(f"/repos/{repo}/actions/runs", params)
    data = r.json()
    if data.get("total_count", 0) > SEARCH_CAP and start < end:
        mid = start + (end - start) // 2
        yield from list_runs(gh, repo, status, start, mid)
        yield from list_runs(gh, repo, status, mid + dt.timedelta(days=1), end)
        return
    while True:
        yield from data.get("workflow_runs", [])
        nxt = r.links.get("next", {}).get("url")
        if not nxt:
            return
        r = gh.get(nxt)
        data = r.json()


def runs_in_window(gh: GitHub, repo: str, start: dt.date, end: dt.date, include_reruns: bool) -> list[dict]:
    runs = {run["id"]: run for run in list_runs(gh, repo, "failure", start, end)}
    if include_reruns:
        # Runs whose latest attempt passed but which were re-run: attempt 1
        # may have failed (a flaky failure).
        for run in list_runs(gh, repo, "success", start, end):
            if run.get("run_attempt", 1) > 1:
                runs[run["id"]] = run
    return sorted(runs.values(), key=lambda r: r["created_at"])   # oldest first


# --------------------------------------------------------------------------- #
# Saving runs, jobs and logs
# --------------------------------------------------------------------------- #
def save_run(gh: GitHub, db: sqlite3.Connection, repo: str, run: dict) -> int:
    """Store a run and the jobs of any attempts not stored yet. Returns jobs added."""
    run_id, latest = run["id"], run.get("run_attempt", 1)
    row = db.execute("SELECT attempts_collected FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    done = row[0] if row else 0
    if done >= latest:
        return 0

    added = 0
    for attempt in range(done + 1, latest + 1):
        for job in gh.paginate(f"/repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs", "jobs"):
            steps = [{"number": s.get("number"), "name": s.get("name"), "conclusion": s.get("conclusion")}
                     for s in job.get("steps") or []]
            failed_step = next((s["name"] for s in steps if s["conclusion"] == "failure"), None)
            failed = job.get("conclusion") == "failure"
            db.execute(
                """INSERT OR IGNORE INTO jobs
                   (job_id, run_id, repo, attempt, name, conclusion, started_at, completed_at,
                    runner_name, labels, steps, failed_step, log_status)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (job["id"], run_id, repo, attempt, job.get("name"), job.get("conclusion"),
                 job.get("started_at"), job.get("completed_at"), job.get("runner_name"),
                 json.dumps(job.get("labels") or []), json.dumps(steps), failed_step,
                 "pending" if failed else "skipped"))
            added += 1

    db.execute(
        """INSERT INTO runs (run_id, repo, workflow_id, workflow_name, event, head_branch, head_sha,
                             run_attempt, conclusion, pr_numbers, created_at, updated_at,
                             attempts_collected, collected_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(run_id) DO UPDATE SET
             run_attempt = excluded.run_attempt, conclusion = excluded.conclusion,
             updated_at = excluded.updated_at, pr_numbers = excluded.pr_numbers,
             attempts_collected = excluded.attempts_collected, collected_at = excluded.collected_at""",
        (run_id, repo, run.get("workflow_id"), run.get("name"), run.get("event"), run.get("head_branch"),
         run.get("head_sha"), latest, run.get("conclusion"),
         json.dumps([p["number"] for p in run.get("pull_requests") or []]),
         run.get("created_at"), run.get("updated_at"), latest, iso(utcnow())))
    db.commit()
    return added


def fetch_logs(gh: GitHub, db: sqlite3.Connection, repo: str, log_dir: Path, limit: int) -> dict:
    """Download logs of failed jobs. Failed downloads ('error') are retried on later collections."""
    counts = {"ok": 0, "expired": 0, "error": 0}
    rows = db.execute(
        "SELECT job_id, run_id, attempt FROM jobs WHERE repo = ? AND log_status IN ('pending', 'error') "
        "ORDER BY started_at LIMIT ?", (repo, limit)).fetchall()
    for job_id, run_id, attempt in rows:
        if out_of_time():
            break
        try:
            r = gh.get(f"/repos/{repo}/actions/jobs/{job_id}/logs", stream=True, allow_status=(404, 410))
            if r.status_code in (404, 410):
                db.execute("UPDATE jobs SET log_status = 'expired' WHERE job_id = ?", (job_id,))
                counts["expired"] += 1
            else:
                body = bytearray()
                for chunk in r.iter_content(64 * 1024):
                    body.extend(chunk)
                    if len(body) >= MAX_LOG_BYTES:
                        break
                rel = Path(repo.replace("/", "__")) / str(run_id) / f"{job_id}_attempt{attempt}.log.gz"
                (log_dir / rel).parent.mkdir(parents=True, exist_ok=True)
                with gzip.open(log_dir / rel, "wb") as fh:
                    fh.write(bytes(body))
                db.execute("UPDATE jobs SET log_status = 'ok', log_path = ?, log_bytes = ? WHERE job_id = ?",
                           (str(rel), len(body), job_id))
                counts["ok"] += 1
        except requests.HTTPError as e:
            log.warning("  log for job %s failed: %s", job_id, e)
            db.execute("UPDATE jobs SET log_status = 'error' WHERE job_id = ?", (job_id,))
            counts["error"] += 1
        db.commit()
    return counts


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #
def collect_repo(gh: GitHub, db: sqlite3.Connection, repo: str, args) -> dict:
    now = utcnow()
    earliest = now - dt.timedelta(days=args.days)
    state = db.execute("SELECT cursor FROM repo_state WHERE repo = ?", (repo,)).fetchone()
    start = earliest
    if state and state[0] and not args.full:
        start = max(earliest, parse_iso(state[0]) - dt.timedelta(days=OVERLAP_DAYS))

    stats = {"runs": 0, "jobs": 0, "capped": False}
    cursor = now
    day = start.date()
    while day <= now.date() and not stats["capped"]:
        end = min(day + dt.timedelta(days=WINDOW_DAYS - 1), now.date())
        for run in runs_in_window(gh, repo, day, end, not args.no_reruns):
            if stats["runs"] >= args.max_runs_per_repo or out_of_time():
                stats["capped"] = True
                cursor = parse_iso(run["created_at"])   # resume from here next time
                break
            added = save_run(gh, db, repo, run)
            if added:
                stats["runs"] += 1
                stats["jobs"] += added
        day = end + dt.timedelta(days=1)

    if gh.authenticated:
        stats.update(fetch_logs(gh, db, repo, args.log_dir, args.max_logs_per_repo))
    else:
        stats.update(ok=0, expired=0, error=0)   # logs stay 'pending' until a token is set
    db.execute(
        """INSERT INTO repo_state (repo, cursor, last_run_at, last_error) VALUES (?,?,?,NULL)
           ON CONFLICT(repo) DO UPDATE SET cursor = excluded.cursor,
             last_run_at = excluded.last_run_at, last_error = NULL""",
        (repo, iso(cursor), iso(now)))
    db.commit()
    return stats


def cmd_collect(args) -> int:
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        log.warning("GITHUB_TOKEN is not set: limited to 60 API calls per hour, and job logs "
                    "cannot be downloaded (GitHub requires a token for logs, even on public repos). "
                    "Runs and jobs are still saved; their logs are fetched once a token is set.")
    gh = GitHub(token)
    db = open_db(args.db)
    repos = [args.only] if args.only else read_repos(args.repos)
    # Least recently collected first (never-collected repos lead), so a run cut short by
    # --stop-after-minutes is followed by one that starts with the repos it didn't reach.
    last_run = dict(db.execute("SELECT repo, last_run_at FROM repo_state").fetchall())
    repos.sort(key=lambda r: last_run.get(r) or "")
    log.info("Collecting %d repo(s), last %d days", len(repos), args.days)

    totals = {"runs": 0, "jobs": 0, "ok": 0, "expired": 0, "error": 0}
    failed_repos = 0
    global DEADLINE
    if args.stop_after_minutes:
        DEADLINE = time.monotonic() + args.stop_after_minutes * 60
    for i, repo in enumerate(repos, 1):
        if out_of_time():
            log.info("Time limit reached before %s; the next collection continues from here.", repo)
            break
        log.info("[%d/%d] %s", i, len(repos), repo)
        try:
            s = collect_repo(gh, db, repo, args)
        except KeyboardInterrupt:
            log.info("Interrupted; everything saved so far is kept.")
            break
        except Exception as e:   # one bad repo should not stop the whole collection
            failed_repos += 1
            log.error("  %s failed: %s", repo, e)
            db.execute(
                """INSERT INTO repo_state (repo, last_run_at, last_error) VALUES (?,?,?)
                   ON CONFLICT(repo) DO UPDATE SET last_run_at = excluded.last_run_at,
                     last_error = excluded.last_error""",
                (repo, iso(utcnow()), str(e)[:500]))
            db.commit()
            continue
        for k in totals:
            totals[k] += s.get(k, 0)
        log.info("  new runs: %d, new jobs: %d, logs saved: %d, expired: %d%s",
                 s["runs"], s["jobs"], s["ok"], s["expired"],
                 " (hit --max-runs-per-repo; continues next time)" if s["capped"] else "")

    log.info("Done. New runs: %d, new jobs: %d, logs saved: %d, expired: %d, errors: %d, "
             "repos failed: %d, API calls: %d",
             totals["runs"], totals["jobs"], totals["ok"], totals["expired"], totals["error"],
             failed_repos, gh.calls)
    return 0


def cmd_stats(args) -> int:
    db = open_db(args.db)
    rows = db.execute("""
        SELECT r.repo,
               COUNT(DISTINCT r.run_id),
               (SELECT COUNT(*) FROM jobs j WHERE j.repo = r.repo AND j.conclusion = 'failure'),
               (SELECT COUNT(*) FROM jobs j WHERE j.repo = r.repo AND j.log_status = 'ok'),
               (SELECT COUNT(*) FROM flaky_candidates f WHERE f.repo = r.repo)
        FROM runs r GROUP BY r.repo ORDER BY 3 DESC""").fetchall()
    if not rows:
        print("No data yet. Run: python scripts/collect_ci_data.py collect")
        return 0
    print(f"{'repo':40} {'runs':>6} {'failed jobs':>12} {'logs':>6} {'flaky':>6}")
    for repo, runs, failed, logs, flaky in rows:
        print(f"{repo:40} {runs:>6} {failed:>12} {logs:>6} {flaky:>6}")
    t = [sum(r[i] for r in rows) for i in range(1, 5)]
    print(f"{'TOTAL':40} {t[0]:>6} {t[1]:>12} {t[2]:>6} {t[3]:>6}")
    size = sum(p.stat().st_size for p in args.log_dir.rglob("*.log.gz")) if args.log_dir.exists() else 0
    print(f"\nCompressed logs on disk: {size / 1e6:.1f} MB")
    errors = db.execute("SELECT repo, last_error FROM repo_state WHERE last_error IS NOT NULL").fetchall()
    for repo, err in errors:
        print(f"Last error for {repo}: {err}")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Collect GitHub Actions failure data for MergeGuard.")
    p.add_argument("--db", type=Path, default=DEFAULT_DB, help="SQLite database path")
    p.add_argument("--log-dir", type=Path, default=DEFAULT_LOG_DIR, help="where gzipped logs are stored")
    sub = p.add_subparsers(dest="command", required=True)

    c = sub.add_parser("collect", help="collect new runs, jobs and logs")
    c.add_argument("--repos", type=Path, default=DEFAULT_REPOS, help="file with one owner/repo per line")
    c.add_argument("--only", help="collect a single owner/repo (for testing)")
    c.add_argument("--days", type=int, default=90, help="how far back to look (GitHub keeps ~90 days)")
    c.add_argument("--max-runs-per-repo", type=int, default=300, help="new runs per repo per collection")
    c.add_argument("--max-logs-per-repo", type=int, default=300, help="logs downloaded per repo per collection")
    c.add_argument("--no-reruns", action="store_true", help="skip re-run (flaky) runs; fewer API calls")
    c.add_argument("--full", action="store_true", help="ignore saved progress and re-scan the whole window")
    c.add_argument("--stop-after-minutes", type=float, default=None,
                   help="stop cleanly after this long (progress is saved; the next run continues)")
    c.set_defaults(func=cmd_collect)

    s = sub.add_parser("stats", help="show what has been collected")
    s.set_defaults(func=cmd_stats)

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
