"""Load the source and conflict registries from config/."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Source:
    source_id: str
    name: str
    domain: str
    homepage: str
    candidate_feeds: tuple[str, ...]
    feed_verified: bool
    outlet_type: str
    leaning_draft: str
    owner_draft: str
    language: str
    priority: int
    notes: str = ""

    @property
    def feeds(self) -> tuple[str, ...]:
        """Feeds to poll. Once verified, only the first candidate is used."""
        if self.feed_verified and self.candidate_feeds:
            return self.candidate_feeds[:1]
        return self.candidate_feeds


def load_sources(path: str | Path, max_priority: int | None = None) -> list[Source]:
    sources: list[Source] = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            src = Source(
                source_id=row["source_id"].strip(),
                name=row["name"].strip(),
                domain=row["domain"].strip(),
                homepage=row["homepage"].strip(),
                candidate_feeds=tuple(
                    u.strip() for u in row["candidate_feeds"].split("|") if u.strip()
                ),
                feed_verified=row["feed_verified"].strip().lower() == "true",
                outlet_type=row["outlet_type"].strip(),
                leaning_draft=row["leaning_draft"].strip(),
                owner_draft=row["owner_draft"].strip(),
                language=row["language"].strip() or "el",
                priority=int(row["priority"]),
                notes=row.get("notes", "").strip(),
            )
            if max_priority is None or src.priority <= max_priority:
                sources.append(src)
    ids = [s.source_id for s in sources]
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        raise ValueError(f"Duplicate source_id(s) in {path}: {sorted(dupes)}")
    return sources


@dataclass
class ConflictRegistry:
    generic_stems: dict[str, list[str]]
    conflicts: list[dict] = field(default_factory=list)


def load_conflicts(path: str | Path) -> ConflictRegistry:
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    return ConflictRegistry(
        generic_stems=data.get("generic_conflict_stems", {}),
        conflicts=data.get("conflicts", []),
    )
