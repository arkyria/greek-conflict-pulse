"""Command line entry point.

    gcp-ingest discover --sources config/sources.csv --out reports/feeds.csv
    gcp-ingest poll     --sources config/sources.csv --landing data/landing \
                        --state data/state/rss_state.json --max-priority 1
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from .discover import discover
from .poller import make_client, poll
from .registry import load_sources


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="gcp-ingest")
    sub = ap.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("discover", help="find and validate each source's RSS feed")
    d.add_argument("--sources", default="config/sources.csv")
    d.add_argument("--out", default="reports/feeds_discovered.csv")
    d.add_argument("--max-priority", type=int, default=None)
    d.add_argument("--only", nargs="*", help="check only these source_ids")

    p = sub.add_parser("poll", help="poll all feeds once and write new items")
    p.add_argument("--sources", default="config/sources.csv")
    p.add_argument("--landing", default="data/landing")
    p.add_argument("--state", default="data/state/rss_state.json")
    p.add_argument("--max-priority", type=int, default=2,
                   help="1 = MVP outlets only, 2 = all active outlets (9 = disabled, never polled)")
    p.add_argument("--only", nargs="*", help="poll only these source_ids")

    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")

    sources = load_sources(args.sources, args.max_priority)
    if args.only:
        sources = [s for s in sources if s.source_id in set(args.only)]
    if args.cmd == "discover":
        with make_client() as client:
            rows = discover(sources, args.out, client)
        missing = {r["source_id"] for r in rows} - {r["source_id"] for r in rows if r["ok"]}
        if missing:
            logging.getLogger("gcp_ingest").warning("No feed found for: %s", ", ".join(sorted(missing)))
        return 0

    summary = poll(sources, args.landing, args.state)
    print(json.dumps(summary, indent=2))
    # Non-zero exit only if *every* feed failed, so one broken site doesn't fail the job.
    return 1 if summary["feeds"] and summary["feeds_failed"] == summary["feeds"] else 0


if __name__ == "__main__":
    sys.exit(main())
