"""One polling run over all sources. Designed to run every ~15 minutes."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib import robotparser
from urllib.parse import urlsplit

import httpx

from . import USER_AGENT
from .registry import Source
from .rss import fetch_feed, parse_feed
from .sinks import write_jsonl
from .state import PollState

log = logging.getLogger(__name__)

# Pause between requests to the same site. Being polite costs nothing here.
PER_REQUEST_DELAY_S = 1.0


class RobotsCache:
    """Fetch robots.txt once per host per run and respect it."""

    def __init__(self, client: httpx.Client):
        self.client = client
        self._cache: dict[str, robotparser.RobotFileParser | None] = {}

    def allowed(self, url: str) -> bool:
        parts = urlsplit(url)
        host = f"{parts.scheme}://{parts.netloc}"
        if host not in self._cache:
            rp = robotparser.RobotFileParser()
            try:
                resp = self.client.get(f"{host}/robots.txt")
                if resp.status_code in (401, 403):
                    rp.disallow_all = True            # standard rule: access denied -> disallow all
                    self._cache[host] = rp
                elif resp.status_code >= 400:
                    self._cache[host] = None          # no robots.txt -> allowed
                else:
                    rp.parse(resp.text.splitlines())
                    self._cache[host] = rp
            except httpx.HTTPError:
                self._cache[host] = None
        rp = self._cache[host]
        return True if rp is None else rp.can_fetch(USER_AGENT, url)


def make_client(timeout: float = 20.0, transport: httpx.BaseTransport | None = None) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": USER_AGENT,
                 "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, */*;q=0.5"},
        timeout=timeout,
        follow_redirects=True,
        transport=transport,
    )


def poll(sources: list[Source], landing: str | Path, state_path: str | Path,
         client: httpx.Client | None = None, delay_s: float = PER_REQUEST_DELAY_S) -> dict:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    ingest_date = run_id[:4] + "-" + run_id[4:6] + "-" + run_id[6:8]
    state = PollState(state_path)
    own_client = client is None
    client = client or make_client()
    robots = RobotsCache(client)

    all_items: list[dict] = []
    feed_runs: list[dict] = []
    try:
        for src in sources:
            for feed_url in src.feeds:
                started = time.monotonic()
                fstate = state.feed(feed_url)
                run = {"ingest_run_id": run_id, "source_id": src.source_id, "feed_url": feed_url,
                       "started_at": datetime.now(timezone.utc).isoformat()}

                if not robots.allowed(feed_url):
                    run.update(status="skipped_robots", http_status=None, items_total=0,
                               items_new=0, error="disallowed by robots.txt")
                    feed_runs.append(run)
                    continue

                res = fetch_feed(client, feed_url, fstate["etag"], fstate["last_modified"])
                fetched_at = datetime.now(timezone.utc).isoformat()
                run["http_status"] = res.status

                if res.not_modified:
                    run.update(status="not_modified", items_total=0, items_new=0, error=None)
                    fstate["consecutive_failures"] = 0
                elif res.error or res.content is None:
                    run.update(status="error", items_total=0, items_new=0, error=res.error)
                    fstate["consecutive_failures"] += 1
                else:
                    records, problem = parse_feed(res.content, src, feed_url, run_id, fetched_at)
                    new = [r for r in records if state.is_new(feed_url, r["item_id"])]
                    state.mark_seen(feed_url, [r["item_id"] for r in new])
                    all_items.extend(new)
                    fstate.update(etag=res.etag, last_modified=res.last_modified,
                                  last_success=fetched_at)
                    fstate["consecutive_failures"] = 0 if not problem else fstate["consecutive_failures"] + 1
                    run.update(status="ok" if not problem else "parse_problem",
                               items_total=len(records), items_new=len(new), error=problem)

                run["duration_ms"] = int((time.monotonic() - started) * 1000)
                run["consecutive_failures"] = fstate["consecutive_failures"]
                feed_runs.append(run)
                log.info("%-16s %-14s new=%-3s total=%-3s %s", src.source_id, run["status"],
                         run["items_new"], run["items_total"], run.get("error") or "")
                if delay_s:
                    time.sleep(delay_s)
    finally:
        if own_client:
            client.close()

    # Write data before state: if the write fails, the next run re-emits the items
    # (Bronze de-duplicates on item_id), so nothing is lost.
    items_file = write_jsonl(all_items, landing, "rss_items", run_id, ingest_date)
    write_jsonl(feed_runs, landing, "feed_runs", run_id, ingest_date)
    state.save()

    return {"run_id": run_id, "items_new": len(all_items), "items_file": str(items_file or ""),
            "feeds": len(feed_runs),
            "feeds_failed": sum(r["status"] in ("error", "parse_problem") for r in feed_runs)}
