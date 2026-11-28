"""Fetch and parse RSS/Atom feeds into flat Bronze records."""

from __future__ import annotations

import calendar
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone

import feedparser
import httpx

from .registry import Source
from .text import canonicalize_url, strip_html


@dataclass
class FetchResult:
    url: str
    status: int                  # HTTP status, or 0 on network error
    content: bytes | None
    etag: str | None
    last_modified: str | None
    error: str | None = None

    @property
    def not_modified(self) -> bool:
        return self.status == 304


def fetch_feed(
    client: httpx.Client,
    url: str,
    etag: str | None = None,
    last_modified: str | None = None,
) -> FetchResult:
    """Conditional GET: the server answers 304 if nothing changed since last poll."""
    headers = {}
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified
    try:
        resp = client.get(url, headers=headers)
    except httpx.HTTPError as exc:
        return FetchResult(url, 0, None, etag, last_modified, error=f"{type(exc).__name__}: {exc}")
    if resp.status_code == 304:
        return FetchResult(url, 304, None, etag, last_modified)
    if resp.status_code >= 400:
        return FetchResult(url, resp.status_code, None, etag, last_modified,
                           error=f"HTTP {resp.status_code}")
    return FetchResult(
        url,
        resp.status_code,
        resp.content,
        resp.headers.get("ETag", etag),
        resp.headers.get("Last-Modified", last_modified),
    )


def _to_utc_iso(struct_time) -> str | None:
    if not struct_time:
        return None
    # feedparser returns UTC struct_time; timegm keeps it in UTC.
    return datetime.fromtimestamp(calendar.timegm(struct_time), tz=timezone.utc).isoformat()


def _updated(entry):
    # Read the real key only; feedparser's .get() falls back to published_parsed.
    return dict.get(entry, "updated_parsed")


def make_item_id(source_id: str, guid: str | None, url: str) -> str:
    """Deterministic ID: same article -> same ID across runs."""
    key = f"{source_id}|{guid or url}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]


def parse_feed(
    content: bytes,
    source: Source,
    feed_url: str,
    run_id: str,
    fetched_at: str,
) -> tuple[list[dict], str | None]:
    """Return (records, problem). problem is set when the feed is malformed or empty."""
    parsed = feedparser.parse(content)
    problem = None
    if parsed.bozo and not parsed.entries:
        problem = f"unparseable feed: {parsed.get('bozo_exception')!r}"
    elif not parsed.entries:
        problem = "feed has no entries"

    records = []
    for entry in parsed.entries:
        link = (entry.get("link") or "").strip()
        if not link.lower().startswith(("http://", "https://")):
            continue                     # no usable article URL
        url = canonicalize_url(link)
        guid = entry.get("id") or entry.get("guid")
        records.append(
            {
                "item_id": make_item_id(source.source_id, guid, url),
                "source_id": source.source_id,
                "feed_url": feed_url,
                "guid": guid,
                "url": url,
                "title": strip_html(entry.get("title")),
                "summary": strip_html(entry.get("summary")),
                "authors": [a.get("name") for a in entry.get("authors", []) if a.get("name")],
                "categories": [t.get("term") for t in entry.get("tags", []) if t.get("term")],
                "published_at": _to_utc_iso(entry.get("published_parsed")),
                "updated_at": _to_utc_iso(_updated(entry)),
                "language": parsed.feed.get("language") or source.language,
                "fetched_at": fetched_at,
                "ingest_run_id": run_id,
                # Keep the raw entry so Silver can be rebuilt without re-fetching.
                "raw_entry": json.dumps(entry, ensure_ascii=False, default=str),
            }
        )
    return records, problem
