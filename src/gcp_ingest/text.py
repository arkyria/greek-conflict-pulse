"""Text helpers shared by ingestion and (later) the Silver layer."""

from __future__ import annotations

import html
import re
import unicodedata
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")

# Query parameters that only track clicks and never change the article.
_TRACKING_PARAMS = {"fbclid", "gclid", "mc_cid", "mc_eid", "ref", "ocid", "cmpid"}


def normalize_greek(text: str) -> str:
    """Lowercase, strip accents/diaeresis, turn final sigma into σ.

    'ΟΥΚΡΑΝΙΑ', 'Ουκρανία' and 'ουκρανια' all become 'ουκρανια', so keyword
    stems match regardless of how the text was typed.
    """
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFD", text)
    no_marks = "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")
    return unicodedata.normalize("NFC", no_marks).lower().replace("ς", "σ")


def strip_html(text: str | None) -> str:
    """Remove tags and entities from feed summaries; collapse whitespace."""
    if not text:
        return ""
    return _WS_RE.sub(" ", html.unescape(_TAG_RE.sub(" ", text))).strip()


def canonicalize_url(url: str | None) -> str:
    """Stable form of an article URL, used for de-duplication.

    Lowercases scheme and host, drops the fragment, tracking parameters
    (utm_*, fbclid, ...) and a trailing slash.
    """
    if not url:
        return ""
    parts = urlsplit(url.strip())
    query = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    ]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit(
        (parts.scheme.lower() or "https", parts.netloc.lower(), path, urlencode(query), "")
    )
