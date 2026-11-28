import json
from pathlib import Path

import httpx

from gcp_ingest.discover import discover_source, feed_links_in_html
from gcp_ingest.poller import make_client, poll
from gcp_ingest.registry import Source, load_conflicts, load_sources
from gcp_ingest.rss import parse_feed
from gcp_ingest.text import canonicalize_url, normalize_greek, strip_html

ROOT = Path(__file__).resolve().parents[1]
FEED = (ROOT / "tests/fixtures/sample_feed.xml").read_bytes()

SRC = Source("example", "Example", "example.gr", "https://www.example.gr/",
             ("https://www.example.gr/feed/",), True, "web", "centre", "TBD", "el", 1)


# --- text helpers ------------------------------------------------------------
def test_normalize_greek_removes_accents_case_and_final_sigma():
    assert normalize_greek("ΟΥΚΡΑΝΊΑ") == normalize_greek("Ουκρανία") == "ουκρανια"
    assert normalize_greek("Πόλεμος") == "πολεμοσ"
    assert normalize_greek("Ελληνοτουρκικά Ϊ") == "ελληνοτουρκικα ι"


def test_canonicalize_url_drops_tracking_and_fragment():
    assert canonicalize_url("HTTPS://WWW.Example.gr/a/b/?utm_source=x&id=3#top") == \
        "https://www.example.gr/a/b?id=3"


def test_strip_html():
    assert strip_html("<p>Σφοδρή <b>επίθεση</b> &amp; εκρήξεις</p>") == "Σφοδρή επίθεση & εκρήξεις"


# --- registries --------------------------------------------------------------
def test_registries_load():
    sources = load_sources(ROOT / "config/sources.csv")
    assert len(sources) >= 15
    assert {s.source_id for s in sources if s.priority == 1} >= {"skai", "efsyn", "ertnews"}
    # every active outlet with verified=true has exactly one feed to poll
    for s in sources:
        if s.feed_verified:
            assert len(s.feeds) == 1, s.source_id
    # disabled outlets (priority 9) are excluded by the default poll setting
    assert all(s.priority != 9 for s in load_sources(ROOT / "config/sources.csv", max_priority=2))
    conflicts = load_conflicts(ROOT / "config/conflicts.yaml")
    ids = [c["conflict_id"] for c in conflicts.conflicts]
    assert len(ids) == len(set(ids))
    # stems must already be normalised, otherwise they never match
    for c in conflicts.conflicts:
        for stem in c["stems_el"]:
            assert stem == normalize_greek(stem), (c["conflict_id"], stem)


# --- parsing -----------------------------------------------------------------
def test_parse_feed_records():
    recs, problem = parse_feed(FEED, SRC, SRC.feeds[0], "run1", "2026-11-15T20:00:00+00:00")
    assert problem is None
    assert len(recs) == 2                         # item without link skipped
    first = recs[0]
    assert first["url"] == "https://www.example.gr/world/12345"
    assert first["published_at"] == "2026-11-15T18:41:00+00:00"   # converted to UTC
    assert first["summary"] == "Σφοδρή επίθεση & εκρήξεις τη νύχτα."
    assert first["categories"] == ["Κόσμος"]
    assert first["language"] == "el"
    assert len(first["item_id"]) == 32
    json.loads(first["raw_entry"])


def test_parse_garbage_reports_problem():
    recs, problem = parse_feed(b"<html>not a feed</html>", SRC, "u", "r", "t")
    assert recs == [] and problem


# --- full poll with a fake HTTP server ----------------------------------------
def _fake_site(etag="v1"):
    calls = []

    def handler(request: httpx.Request):
        calls.append(request)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow: /private/\n")
        if request.headers.get("If-None-Match") == etag:
            return httpx.Response(304)
        return httpx.Response(200, content=FEED, headers={"ETag": etag})

    return httpx.MockTransport(handler), calls


def test_poll_writes_new_items_then_uses_conditional_get(tmp_path):
    transport, calls = _fake_site()
    client = make_client(transport=transport)
    landing, state = tmp_path / "landing", tmp_path / "state.json"

    s1 = poll([SRC], landing, state, client=client, delay_s=0)
    assert s1["items_new"] == 2 and s1["feeds_failed"] == 0
    lines = Path(s1["items_file"]).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2

    s2 = poll([SRC], landing, state, client=client, delay_s=0)
    assert s2["items_new"] == 0                   # 304 Not Modified
    assert calls[-1].headers["If-None-Match"] == "v1"

    runs = list((landing / "feed_runs").rglob("*.jsonl"))
    statuses = sorted(json.loads(f.read_text())["status"] for f in runs)
    assert statuses == ["not_modified", "ok"]


def test_poll_dedupes_when_server_ignores_etag(tmp_path):
    transport, _ = _fake_site(etag=None)          # server never returns 304
    client = make_client(transport=transport)
    poll([SRC], tmp_path / "l", tmp_path / "s.json", client=client, delay_s=0)
    s2 = poll([SRC], tmp_path / "l", tmp_path / "s.json", client=client, delay_s=0)
    assert s2["items_new"] == 0                   # seen_ids catches repeats


def test_poll_respects_robots(tmp_path):
    transport, calls = _fake_site()
    blocked = Source(**{**SRC.__dict__, "candidate_feeds": ("https://www.example.gr/private/feed",)})
    s = poll([blocked], tmp_path / "l", tmp_path / "s.json", client=make_client(transport=transport), delay_s=0)
    assert s["items_new"] == 0
    assert all(c.url.path != "/private/feed" for c in calls)


# --- discovery ---------------------------------------------------------------
def test_feed_links_in_html():
    html = '<head><link rel="alternate" type="application/rss+xml" href="/rss.xml"></head>'
    assert feed_links_in_html(html, "https://x.gr/") == ["https://x.gr/rss.xml"]


def test_discover_finds_feed_from_homepage(tmp_path):
    def handler(request):
        if request.url.path == "/":
            return httpx.Response(200, html='<link rel="alternate" type="application/rss+xml" href="/real-feed">')
        if request.url.path == "/real-feed":
            return httpx.Response(200, content=FEED)
        return httpx.Response(404)

    src = Source(**{**SRC.__dict__, "candidate_feeds": ("https://www.example.gr/wrong",), "feed_verified": False})
    res = discover_source(make_client(transport=httpx.MockTransport(handler)), src)
    assert [r["feed_url"] for r in res if r["ok"]] == ["https://www.example.gr/real-feed"]


def test_robots_403_means_disallow_all(tmp_path):
    def handler(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(403)
        return httpx.Response(200, content=FEED)
    s = poll([SRC], tmp_path / "l", tmp_path / "s.json",
             client=make_client(transport=httpx.MockTransport(handler)), delay_s=0)
    assert s["items_new"] == 0
    run = json.loads(next((tmp_path / "l" / "feed_runs").rglob("*.jsonl")).read_text())
    assert run["status"] == "skipped_robots"


def test_discover_reports_final_url_and_skips_comment_feeds():
    def handler(request):
        if request.url.path == "/":
            return httpx.Response(200, html='<link rel="alternate" type="application/rss+xml" href="/comments/feed/">')
        if request.url.path == "/rss.xml":
            return httpx.Response(301, headers={"Location": "https://www.example.gr/feed/"})
        if request.url.path == "/feed/":
            return httpx.Response(200, content=FEED)
        if request.url.path == "/comments/feed/":
            raise AssertionError("comment feed should not be tried")
        return httpx.Response(404)

    src = Source(**{**SRC.__dict__, "candidate_feeds": ("https://www.example.gr/rss.xml",), "feed_verified": False})
    ok = [r for r in discover_source(make_client(transport=httpx.MockTransport(handler)), src) if r["ok"]]
    assert [r["final_url"] for r in ok] == ["https://www.example.gr/feed/"]   # one feed, not two
