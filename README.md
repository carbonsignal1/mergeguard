# MergeGuard

An ML-powered GitHub App that predicts risky pull requests and automatically diagnoses CI build failures.

## Datasets

| Dataset | Used for | Where |
|---|---|---|
| **ApacheJIT** (106,674 commits from 15 Apache projects, labelled buggy/clean; Keshavarz & Nagappan, MSR 2022) | PR risk model | Source: [github.com/hosseinkshvrz/apachejit](https://github.com/hosseinkshvrz/apachejit). Download [`dataset/apachejit_total.csv`](https://github.com/hosseinkshvrz/apachejit/blob/master/dataset/apachejit_total.csv) into `data/raw/apachejit/` |
| **CI failure logs** (GitHub Actions, collected by `scripts/collect_ci_data.py`) | CI failure classifier | Collected locally into `data/ci.db` and `data/logs/` (not in the repo) |

Preprocessed data (committed in this repo):

| File | Made by | Contents |
|---|---|---|
| [`data/processed/commits_risk.xlsx`](data/processed/commits_risk.xlsx) | `notebooks/02_preprocess_commits.ipynb` | ApacheJIT after cleaning, time split, feature selection and log transform (sheets: Read Me, Summary, Features, Commits) |
| [`data/processed/ci_failures.xlsx`](data/processed/ci_failures.xlsx) | `notebooks/01_preprocess_ci_logs.ipynb` | One clean, labelled row per failed CI job (sheets: Read Me, Summary, Failures) |

The raw files, the collector database and the logs stay out of git (see `.gitignore`).

## CI log collector (Week 1, P3)

`scripts/collect_ci_data.py` builds the dataset for the CI triage models. For each repo in
`scripts/repos.txt` it saves:

- every **failed** GitHub Actions run, with its jobs, steps and the name of the step that failed
- every run that was **re-run**, with the jobs of *each* attempt, so failures that passed on
  re-run (same commit) become free **flaky** labels
- the **logs** of every failed job, gzipped, in `data/logs/`

Everything goes into a SQLite database at `data/ci.db`. Running it again only adds what's new,
and a capped run continues where it stopped next time.

> GitHub deletes Actions logs after about 90 days, so keep this running every day.

### 1. Setup (once)

```bash
cd mergeguard
python3 -m venv .venv
./.venv/bin/pip install -r requirements.txt
```

### 2. Create your own GitHub token

GitHub only lets you download job logs with a token, even for public repos.

1. GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** →
   Generate new token.
2. Give it a name like `mergeguard-collector`, set an expiry after your project ends,
   and **don't tick any scopes** (reading public repos needs none).
3. Create a file called `.env` in the `mergeguard` folder containing one line:

   ```
   GITHUB_TOKEN=paste_your_token_here
   ```

`.env` is in `.gitignore`. Never commit the token or paste it into chat.

### 3. Run it

```bash
./scripts/run_daily.sh
```

The first run covers the last 90 days for all 50 repos (up to 300 new runs per repo per
collection), so it can take an hour or more. Progress is written to `data/collector.log`.

Useful commands:

```bash
# Quick test on one repo
set -a; source .env; set +a
./.venv/bin/python scripts/collect_ci_data.py collect --only pallets/click --days 14

# What has been collected so far
./.venv/bin/python scripts/collect_ci_data.py stats
```

Options for `collect`: `--days` (default 90), `--max-runs-per-repo` (300),
`--max-logs-per-repo` (300), `--no-reruns` (fewer API calls, no flaky labels),
`--full` (re-scan the whole window), `--only owner/repo`.

### 4. Run it every day (macOS / Linux)

```bash
crontab -e
```

Add this line, changing the path to where your `mergeguard` folder is (runs daily at 9 pm):

```
0 21 * * * /Users/YOUR_NAME/capstone/mergeguard/scripts/run_daily.sh
```

The computer must be on at that time. If it often isn't, just run `./scripts/run_daily.sh`
by hand once a day, or run it on a teammate's machine that stays on.

### What's in the database

| Table / view | Contents |
|---|---|
| `runs` | One row per workflow run: repo, workflow, branch, commit, PR numbers, attempts |
| `jobs` | One row per job per attempt: conclusion, steps, failed step, log status and path |
| `repo_state` | Collection progress and last error for each repo |
| `flaky_candidates` | Jobs that failed and then passed on a re-run of the same commit |

Example queries (`sqlite3 data/ci.db`):

```sql
-- Which steps fail most often?
SELECT failed_step, COUNT(*) FROM jobs WHERE conclusion = 'failure'
GROUP BY failed_step ORDER BY 2 DESC LIMIT 20;

-- Flaky labels collected so far
SELECT repo, job_name, failed_job_id, log_path FROM flaky_candidates;
```

## Preprocessing the CI data

`notebooks/01_preprocess_ci_logs.ipynb` turns the collected logs into one clean, labelled row
per failed job and saves the Excel workbook `data/processed/ci_failures.xlsx`
(sheets: Read Me, Summary, Failures). Open the notebook with:

```bash
cd mergeguard
./.venv/bin/pip install pandas drain3 openpyxl scipy notebook
./.venv/bin/jupyter notebook notebooks/01_preprocess_ci_logs.ipynb
```

Run all cells top to bottom; re-run it whenever the collector has gathered more data.
Label failures by hand in the yellow `manual_label` column of the Failures sheet. Re-running
the notebook keeps those labels (close the file in Excel first).

## Preprocessing the commit data (risk model)

`notebooks/02_preprocess_commits.ipynb` prepares ApacheJIT (106,674 labelled commits, saved in
`data/raw/apachejit/apachejit_total.csv` from github.com/hosseinkshvrz/apachejit) and saves
`data/processed/commits_risk.xlsx` (sheets: Read Me, Summary, Features, Commits). It splits by
time (train 2003-2015, val 2016, test 2017-2018, 2019 left out because its bugs weren't found
yet), drops correlated features, log-transforms skewed ones and records the scaling values.

## Training the risk model

`notebooks/03_train_risk_model.ipynb` trains the pull request risk model on
`data/processed/commits_risk.xlsx`. It compares a size rule, logistic regression and LightGBM on
the same time split (train 2003-2015, val 2016, test 2017-2018), explains predictions with SHAP
and saves the model to `models/` and the metrics and charts to `results/`.

Test-year results (2017-2018):

| model | AUC | F1 | Recall@20% effort |
|---|---|---|---|
| Size rule (no ML) | 0.777 | 0.538 | 0.569 |
| Logistic regression | 0.848 | 0.625 | 0.584 |
| **LightGBM** | **0.865** | **0.646** | **0.591** |

```bash
cd mergeguard
python3 -m venv .venv
./.venv/bin/pip install -r requirements.txt
./.venv/bin/jupyter notebook notebooks/03_train_risk_model.ipynb
```

On macOS, LightGBM also needs OpenMP: `brew install libomp`.

Read a saved log with:

```bash
gunzip -c data/logs/pytest-dev__pytest/RUN_ID/JOB_ID_attempt1.log.gz | less
```
