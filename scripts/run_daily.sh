#!/bin/bash
# Runs the CI collector once and appends its output to data/collector.log.
# Used by the daily cron job; also fine to run by hand.
set -euo pipefail
cd "$(dirname "$0")/.."

# The token lives in .env (git-ignored), e.g.:  GITHUB_TOKEN=ghp_xxx
if [ -f .env ]; then
  set -a; source .env; set +a
fi

mkdir -p data
{
  echo "===== $(date '+%Y-%m-%d %H:%M:%S') ====="
  ./.venv/bin/python scripts/collect_ci_data.py collect
  ./.venv/bin/python scripts/collect_ci_data.py stats | tail -3
} >> data/collector.log 2>&1
