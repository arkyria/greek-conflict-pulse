"""Find and validate the RSS feed of every source.

For each source it tries, in order:
  1. the candidate URLs in sources.csv
  2. <link rel="alternate" type="application/rss+xml"> tags on the homepage
  3. common paths (/feed/, /rss, /rss.xml, ...)
and keeps every URL that parses as a feed with entries.

Run it locally (your own internet connection), review the output, then copy the
best URL into sources.csv as the first candidate and set feed_verified=true.
"""

from __future__ import annotations

import csv
import logging
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin

import feedparser
import httpx

from .registry import Source
from .rss import _to_utc_iso, _updated

log = logging.getLogger(__name__)

COMMON_PATHS = ["/feed/", "/rss", "/rss/", "/rss.xml", "/feed.xml", "/atom.xml", "/index.rss"]
FEED_TYPES = {"application/rss+xml", "application/atom+xml", "application/xml", "text/xml"}


class _FeedLinkParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag != "link":
            return
        a = {k.lower(): (v or "") for k, v in attrs}
        href = a.get("href", "")
        if ("alternate" in a.get("rel", "").lower() and a.get("type", "").lower() in FEED_TYPES
                and href and "/comments/feed" not in href):   # WordPress comment feeds are not news
            self.links.append(href)


def feed_links_in_html(html: str, base_url: str) -> list[str]:
    p = _FeedLinkParser()
    p.feed(html)
    return [urljoin(base_url, h) for h in p.links]


def check_feed(client: httpx.Client, url: str) -> dict:
    out = {"feed_url": url, "ok": False, "http_status": None, "entries": 0,
           "newest_entry": None, "has_full_text": False, "feed_title": None, "error": None}
    try:
        resp = client.get(url)
    except httpx.HTTPError as exc:
        out["error"] = type(exc).__name__
        return out
    out["http_status"] = resp.status_code
    if resp.status_code >= 400:
        out["error"] = f"HTTP {resp.status_code}"
        return out
    parsed = feedparser.parse(resp.content)
    out["entries"] = len(parsed.entries)
    out["feed_title"] = parsed.feed.get("title")
    if parsed.entries:
        dates = [d for d in (_to_utc_iso(e.get("published_parsed") or _updated(e))
                             for e in parsed.entries) if d]
        out["newest_entry"] = max(dates) if dates else None
        out["has_full_text"] = any(e.get("content") for e in parsed.entries)
        out["final_url"] = str(resp.url)        # after redirects - this is the URL to keep
        out["ok"] = True
    else:
        out["error"] = "not a feed / no entries"
    return out


def discover_source(client: httpx.Client, src: Source) -> list[dict]:
    tried: list[str] = []

    def add(u: str):
        if u and u not in tried:
            tried.append(u)

    for u in src.candidate_feeds:
        add(u)
    try:
        resp = client.get(src.homepage)
        if resp.status_code < 400:
            for u in feed_links_in_html(resp.text, str(resp.url)):
                add(u)
    except httpx.HTTPError:
        pass
    base = src.homepage.rstrip("/")
    for path in COMMON_PATHS:
        add(base + path)

    results = []
    seen_final = set()
    for u in tried:
        r = check_feed(client, u)
        r["source_id"] = src.source_id
        if r["ok"]:
            if r.get("final_url") in seen_final:     # same feed via a redirect
                continue
            seen_final.add(r.get("final_url"))
            results.append(r)
    if not results:
        results.append({"source_id": src.source_id, "feed_url": None, "ok": False,
                        "error": f"no working feed among {len(tried)} URLs tried"})
    return results


def discover(sources: list[Source], out_csv: str | Path, client: httpx.Client) -> list[dict]:
    rows: list[dict] = []
    for src in sources:
        found = discover_source(client, src)
        ok = [r for r in found if r["ok"]]
        log.info("%-16s %s", src.source_id,
                 f"{len(ok)} feed(s): " + ", ".join(f"{r['final_url']} ({r['entries']} entries)" for r in ok)
                 if ok else "NO FEED FOUND")
        rows.extend(found)

    cols = ["source_id", "ok", "final_url", "feed_url", "http_status", "entries",
            "newest_entry", "has_full_text", "feed_title", "error"]
    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    log.info("Report written to %s (%s UTC)", out_csv, datetime.now(timezone.utc).strftime("%H:%M"))
    return rows
