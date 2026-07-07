"""Composed persistence surface for workers that touch both contexts."""
from __future__ import annotations

from typing import Protocol, runtime_checkable

from vpipe.contexts.clips.repository import ClipsUnitOfWork
from vpipe.contexts.movies.repository import MoviesUnitOfWork


@runtime_checkable
class PipelineUnitOfWork(MoviesUnitOfWork, ClipsUnitOfWork, Protocol):
    pass
