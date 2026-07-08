"""Unit tests for the per-movie render folder naming (grouped renders)."""
from __future__ import annotations

from uuid import UUID

from vpipe.contexts.movies.media_paths import render_folder, slugify


def test_slugify_basic_title() -> None:
    assert slugify("How I Tricked The Internet") == "how-i-tricked-the-internet"


def test_slugify_strips_punctuation_and_collapses() -> None:
    assert slugify("  Wow!!  —  What's *this*??  ") == "wow-what-s-this"


def test_slugify_keeps_unicode_letters() -> None:
    assert slugify("Как я обманул интернет") == "как-я-обманул-интернет"


def test_slugify_empty_falls_back() -> None:
    assert slugify("***") == "movie"
    assert slugify("") == "movie"


def test_slugify_truncates_long_titles() -> None:
    assert len(slugify("word " * 40)) <= 60


def test_render_folder_is_slug_plus_id_prefix() -> None:
    movie_id = UUID("4566e138-7024-42c0-8b5d-835f21bb98d1")
    assert (
        render_folder("How I Tricked The Internet", movie_id)
        == "how-i-tricked-the-internet-4566e138"
    )
