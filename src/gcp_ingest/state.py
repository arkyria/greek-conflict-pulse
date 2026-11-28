"""Small JSON state file: ETags, failure counts and recently seen item IDs per feed.

Good enough for one poller. If you later run several pollers in parallel,
move this into a Delta table.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

MAX_SEEN_PER_FEED = 2000


class PollState:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.data: dict[str, dict] = {}
        if self.path.exists():
            self.data = json.loads(self.path.read_text(encoding="utf-8"))

    def feed(self, feed_url: str) -> dict:
        return self.data.setdefault(
            feed_url,
            {"etag": None, "last_modified": None, "last_success": None,
             "consecutive_failures": 0, "seen_ids": []},
        )

    def is_new(self, feed_url: str, item_id: str) -> bool:
        return item_id not in set(self.feed(feed_url)["seen_ids"])

    def mark_seen(self, feed_url: str, item_ids: list[str]) -> None:
        seen = self.feed(feed_url)["seen_ids"]
        seen.extend(i for i in item_ids if i not in seen)
        del seen[:-MAX_SEEN_PER_FEED]

    def save(self) -> None:
        """Atomic write so a crash never leaves a half-written state file."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(self.data, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, self.path)
