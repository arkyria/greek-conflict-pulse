"""Databricks job entry point: run one polling round, writing to UC volumes.

Parameters come from databricks.yml:
    --repo-root  where the bundle synced the repo files
    --catalog    Unity Catalog name (default gcp)
    --max-priority  1 = MVP outlets, 2 = all
"""

import argparse
import shutil
import sys
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--repo-root", required=True)
ap.add_argument("--catalog", default="gcp")
ap.add_argument("--max-priority", default="1")
args, _ = ap.parse_known_args()

repo = Path(args.repo_root)
sys.path.insert(0, str(repo / "src"))

from gcp_ingest.cli import main  # noqa: E402

# Keep a copy of the registry next to the data, so the pipeline's ref.sources
# table always matches what the poller used.
config_vol = Path(f"/Volumes/{args.catalog}/ref/config")
shutil.copyfile(repo / "config/sources.csv", config_vol / "sources.csv")
shutil.copyfile(repo / "config/conflicts.yaml", config_vol / "conflicts.yaml")

code = main([
    "poll",
    "--sources", str(repo / "config/sources.csv"),
    "--landing", f"/Volumes/{args.catalog}/bronze/landing",
    "--state", f"/Volumes/{args.catalog}/bronze/state/rss_state.json",
    "--max-priority", str(args.max_priority),
])
if code:
    raise SystemExit(f"All feeds failed (exit {code}) - check bronze.feed_runs and outbound internet access")
