"""Smoke test: the package is importable and self-consistent.

This is the T1 canary — if the package tree or pyproject metadata is
broken, this fails at collection/import time.
"""
from __future__ import annotations


def test_package_importable() -> None:
    import vpipe

    assert vpipe.__name__ == "vpipe"


def test_package_has_version() -> None:
    import vpipe

    assert isinstance(vpipe.__version__, str)
    assert vpipe.__version__  # non-empty


def test_core_subpackages_import() -> None:
    """The core package and its ports namespace import cleanly (empty now)."""
    import vpipe.core
    import vpipe.core.ports

    assert vpipe.core.__name__ == "vpipe.core"
    assert vpipe.core.ports.__name__ == "vpipe.core.ports"
