"""Per-movie storage layout for render artifacts (grouped renders).

Every clip artifact of one movie lands in one folder:
``renders/{title-slug}-{movie_id[:8]}/{clip_id}[.sub|.branded].mp4`` —
human-readable when browsing storage, collision-proof via the id prefix.

Only the FIRST artifact stage (video_cutter) computes the folder; downstream
stages (subtitle, branding) DERIVE their keys from the previous stage's stored
key, so the folder is consistent by construction and the slug rules can evolve
without touching them. Pure module: stdlib only.
"""
from __future__ import annotations

import re
import unicodedata
from uuid import UUID

_MAX_SLUG_LEN = 60
_FALLBACK = "movie"

# runs of anything that is NOT a unicode letter or digit collapse into one '-'
_NON_ALNUM = re.compile(r"[^\w]+|_+", re.UNICODE)


def slugify(title: str) -> str:
    """Lowercase, keep unicode letters/digits, collapse the rest into '-'."""
    normalized = unicodedata.normalize("NFKC", title).lower()
    slug = _NON_ALNUM.sub("-", normalized).strip("-")
    slug = slug[:_MAX_SLUG_LEN].rstrip("-")
    return slug or _FALLBACK


def render_folder(title: str, movie_id: UUID) -> str:
    """The movie's render folder name: readable slug + unambiguous id prefix."""
    return f"{slugify(title)}-{movie_id.hex[:8]}"
