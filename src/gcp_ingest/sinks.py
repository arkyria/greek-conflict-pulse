"""Write records as JSON Lines into the landing zone.

Layout (Auto Loader picks up new files):
    <landing>/rss_items/ingest_date=YYYY-MM-DD/<run_id>.jsonl
    <landing>/feed_runs/ingest_date=YYYY-MM-DD/<run_id>.jsonl

On Databricks, <landing> is a Unity Catalog volume path such as
/Volumes/gcp/bronze/landing - it behaves like a normal folder.
"""

from __future__ import annotations

import json
from pathlib import Path


def write_jsonl(records: list[dict], landing: str | Path, dataset: str,
                run_id: str, ingest_date: str) -> Path | None:
    if not records:
        return None
    out_dir = Path(landing) / dataset / f"ingest_date={ingest_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"{run_id}.jsonl"
    tmp = out_dir / f".{run_id}.jsonl.tmp"   # hidden: Auto Loader ignores dot-files
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.writelines(json.dumps(rec, ensure_ascii=False) + "\n" for rec in records)
    tmp.replace(final)
    return final
