# Greek Conflict Pulse

A near-real-time data pipeline that tracks how **Greek media and the Greek public** talk about armed conflicts worldwide. It classifies content by conflict, measures sentiment and framing across the political spectrum, and compares media coverage with public reaction, real-world events (ACLED/UCDP) and opinion polls.

> **Status: Phase 1 - news ingestion.** RSS feeds of Greek outlets → Bronze → Silver on Databricks, every 15 minutes.

## Architecture

```
Greek outlets' RSS ──► Python poller ──► UC Volume (JSONL) ──► Auto Loader ──► bronze.rss_items
 (19 outlets,          (conditional GET,   /Volumes/gcp/        (Lakeflow         bronze.feed_runs
  left → right)         robots.txt,         bronze/landing)      Declarative            │
                        de-dup state)                            Pipeline)              ▼
                                                                              silver.articles (1 row/article)
                                                                              ref.sources (outlet, leaning, owner)
```

Design choices:
- **Micro-batch every 15 minutes, not streaming.** News sites publish a few articles per hour; 15 minutes keeps the data fresh and the cost low.
- **Conditional GET (ETag / Last-Modified).** Unchanged feeds answer `304 Not Modified`, which saves bandwidth for us and for the publishers.
- **The raw entry is kept in Bronze**, so Silver can be rebuilt without fetching anything again.
- **Idempotent.** Item IDs are deterministic (`sha256(source_id|guid)`), so a re-run never creates duplicates.
- **Polite.** It respects robots.txt, waits 1 second between requests and sends a User-Agent that identifies the project.
- **Bias is labelled, not hidden.** Every outlet has a political leaning and an owner in `ref.sources`, so every metric can be split by them.

## Repository layout

```
config/sources.csv            outlet registry (feeds, leaning, owner, priority)
config/conflicts.yaml         conflict registry (Greek/English keyword stems)
src/gcp_ingest/               poller, feed discovery, parsing, state, sinks
tests/                        unit tests with a fake HTTP server (no network needed)
databricks.yml                Asset Bundle: pipeline + 15-minute job
databricks/sql/00_setup.sql   catalog, schemas, volumes
databricks/sql/01_checks.sql  feed-health and data-quality queries
databricks/pipelines/         Bronze/Silver pipeline
databricks/jobs/run_poll.py   job entry point
.github/workflows/            CI + fallback poller
```

---

# Setup guide - do these in order

## Step 1 - Local setup (≈15 min)

Requirements: Python 3.10+, git, a GitHub account.

```bash
git init greek-conflict-pulse   # or unzip this folder and `git init` inside it
cd greek-conflict-pulse
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -q                                               # all tests should pass
```

Open `src/gcp_ingest/__init__.py` and replace `YOUR_GITHUB_USER` in the User-Agent with your GitHub username. Site owners can then see who is polling them.

Create an empty GitHub repo called `greek-conflict-pulse` and push. The CI workflow runs the tests on every push.

## Step 2 - Find the real feed URLs (≈15 min)

The feed URLs in `sources.csv` are **candidates I could not verify** (feeds move and some sites have none). The discover command checks each one, looks for feed links on the homepage and tries common paths:

```bash
gcp-ingest discover --max-priority 1          # the 5 MVP outlets first
gcp-ingest discover                           # then all 19
```

Open `reports/feeds_discovered.csv`. For each outlet:
1. Pick the best working feed: `ok=True`, many entries, a recent `newest_entry`. Prefer the "all news" feed over a section feed. Use the `final_url` column (the URL after redirects), not `feed_url`.
2. In `sources.csv`, put that URL **first** in `candidate_feeds` and set `feed_verified=true`. Once verified, only that URL is polled.
3. If an outlet has no feed, set its `priority` to `9` (disabled: never polled, kept for the record) and explain why in `notes`. Replace it with another outlet of the **same leaning**, so the sample stays balanced.
4. To re-check a single outlet: `gcp-ingest discover --only rizospastis_902`.

Feeds that only cover one section (e.g. "World") are fine for this project, as long as you note it in `notes`.

## Step 3 - Review the bias labels (≈30 min, important)

The `leaning_draft` and `owner_draft` columns are **my starting point, not facts**. Several are marked `TBD` or `(verify)`. Check each against at least two of:
- Wikipedia (infobox: owner, political alignment)
- Eurotopics.net media profiles
- The Media Ownership Monitor for Greece (Reporters Without Borders and Reporters United)

Write where each label came from in `notes`. Reviewers will ask how you assigned leanings, and "two independent sources, documented" is a strong answer.

## Step 4 - Test a poll locally (≈5 min)

```bash
gcp-ingest poll --max-priority 1
```

You should see one log line per feed (`ok`, `not_modified` or `error`) and new files in `data/landing/rss_items/ingest_date=.../`. Run it again straight away: most feeds should now say `not_modified` or show `new=0`. That shows the de-duplication works.

If an outlet shows `skipped_robots`, its robots.txt blocks bots (or refuses access to it, which counts as a block). Leave it skipped, disable it (priority 9) and say so in the README. Never change the User-Agent to get around a block.

Open one `.jsonl` file and check that the Greek text looks right, the dates are in UTC, and the URLs have no `utm_` parameters.

## Step 5 - Databricks workspace (≈20 min)

1. Sign up for **Databricks Free Edition** (or use a trial or your own workspace). Free Edition is serverless-only, which fits this project. Check its current limits on compute and jobs before you leave things running all day.
2. Install the Databricks CLI (v0.2xx, the new one, not the old pip `databricks-cli`) and log in:
   ```bash
   # macOS: brew tap databricks/tap && brew install databricks
   # Linux/WSL: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
   databricks auth login --host https://<your-workspace-url>
   ```
3. Open the **SQL editor** in the workspace and run `databricks/sql/00_setup.sql`.
   - If `CREATE CATALOG` is not allowed, use your existing catalog instead: replace `gcp` in the SQL and set `catalog` in `databricks.yml`, or pass `--var catalog=<name>`.

## Step 6 - Deploy and run once (≈15 min)

```bash
databricks bundle validate        # catches config errors before anything is created
databricks bundle deploy -t dev
databricks bundle run gcp_rss_job -t dev
```

Then check in the SQL editor:
```sql
SELECT status, error, count(*) FROM gcp.bronze.feed_runs GROUP BY ALL;
SELECT source_id, count(*) FROM gcp.silver.articles GROUP BY ALL;
```

**If every feed shows a network or proxy error**, the serverless compute can't reach the internet from your workspace. Switch to **Plan B**: the poller runs in GitHub Actions (`.github/workflows/poll_fallback.yml`) and uploads files to the volume, while Databricks does the processing.
1. Create a personal access token in Databricks (User settings → Developer → Access tokens).
2. Add the repo secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN` on GitHub.
3. Run the workflow manually once, then uncomment its schedule.
4. In `databricks.yml`, remove the `poll_feeds` task from the job (keep the pipeline), so both don't poll.

## Step 7 - Turn on the schedule

`dev` mode pauses all schedules on purpose. When a manual run works:

```bash
databricks bundle deploy -t prod
```

Then open **Jobs → gcp-rss-poll-every-15-min** and unpause it. Keep `max_priority=1` (5 outlets) for the first days. Set it to `2` when the feed-health query shows no errors:

```bash
databricks bundle deploy -t prod --var max_priority=2
```

## Step 8 - Let it run for a week and check daily

Run the queries in `databricks/sql/01_checks.sql`:
1. **Feed health**: any feed with many `failed` runs needs a new URL.
2. **Articles per outlet per day**: a sudden drop to 0 means a feed broke.
3. **Duplicates**: same URL under several IDs means the canonical URL rule needs tuning.
4. **Publishing delay**: how quickly you see articles after they're published.

Put a screenshot of the feed-health query in the README. It shows you monitor your pipeline, which many portfolio projects skip.

---

## Rules this project follows

- Only public RSS feeds and pages robots.txt allows. No logins, no paywalls, no Facebook or Instagram scraping.
- Full article text is used for analysis only and is **never republished**. The dashboard shows aggregates, headlines and links.
- Comments (Phase 3) will be pseudonymised at ingestion. Political opinions are special-category data under GDPR.

## Roadmap

- [x] Phase 0 - registries, repo, bundle
- [x] Phase 1 - RSS ingestion → Bronze → Silver *(code ready; feeds to verify)*
- [ ] Phase 1b - full article text with `trafilatura` (one fetch per new article)
- [ ] Phase 2 - NLP: Greeklish handling, conflict classification, GreekBERT sentiment, framing terms, labelled test set
- [ ] Phase 3 - public voice: news-site comments, YouTube, Reddit (pseudonymised)
- [ ] Phase 4 - reference data: ACLED/UCDP events, Greek opinion polls
- [ ] Phase 5 - Gold tables + correlation analysis
- [ ] Phase 6 - public dashboard + write-up
