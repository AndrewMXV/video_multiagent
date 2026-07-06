"""Typed UUID value objects for domain identifiers.

Each id is a thin ``uuid.UUID`` subclass so it behaves exactly like a UUID
(comparison, hashing, ``str``/``bytes`` serialization) while giving static
type checkers a distinct nominal type. This prevents accidentally passing a
``MovieId`` where a ``TenantId`` is expected.

Each id also implements ``__get_pydantic_core_schema__`` (via ``_TypedUuid``)
so it can be used directly as a Pydantic ``BaseModel`` field — required by
aggregates such as ``Movie`` (``id: MovieId``, ``tenant_id: TenantId``).
Without this hook, Pydantic v2 cannot generate a schema for an unrecognized
``uuid.UUID`` subclass and raises ``PydanticSchemaGenerationError``. The
validator accepts a UUID/str/bytes and coerces to the exact subclass; JSON/
python dumps serialize like a plain UUID.
"""
from __future__ import annotations

import uuid
from typing import Any

from pydantic import GetCoreSchemaHandler
from pydantic_core import CoreSchema, core_schema

__all__ = [
    "TenantId",
    "MovieId",
    "ClipId",
    "TaskId",
    "WorkflowId",
    "new_tenant_id",
    "new_movie_id",
    "new_clip_id",
    "new_task_id",
    "new_workflow_id",
]


class _TypedUuid(uuid.UUID):
    """Mixin giving a ``uuid.UUID`` subclass a Pydantic core schema.

    Subclasses remain plain ``uuid.UUID`` instances at runtime; this only
    teaches Pydantic how to validate (coerce str/bytes/UUID into the exact
    subclass) and serialize (as a plain UUID string) instances of the
    concrete subclass used as a ``BaseModel`` field annotation.
    """

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source_type: Any, handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        return core_schema.no_info_after_validator_function(cls._coerce, core_schema.uuid_schema())

    @classmethod
    def _coerce(cls, value: uuid.UUID) -> _TypedUuid:
        return value if type(value) is cls else cls(bytes=value.bytes)


class TenantId(_TypedUuid):
    """Identifier for a tenant (isolation boundary)."""


class MovieId(_TypedUuid):
    """Identifier for a Movie aggregate."""


class ClipId(_TypedUuid):
    """Identifier for a Clip aggregate."""


class TaskId(_TypedUuid):
    """Identifier for a control-plane Task."""


class WorkflowId(_TypedUuid):
    """Identifier for a workflow instance (distinct from the ``movie:<uuid>`` key string)."""


def new_tenant_id() -> TenantId:
    """Return a fresh random :class:`TenantId`."""
    return TenantId(bytes=uuid.uuid4().bytes)


def new_movie_id() -> MovieId:
    """Return a fresh random :class:`MovieId`."""
    return MovieId(bytes=uuid.uuid4().bytes)


def new_clip_id() -> ClipId:
    """Return a fresh random :class:`ClipId`."""
    return ClipId(bytes=uuid.uuid4().bytes)


def new_task_id() -> TaskId:
    """Return a fresh random :class:`TaskId`."""
    return TaskId(bytes=uuid.uuid4().bytes)


def new_workflow_id() -> WorkflowId:
    """Return a fresh random :class:`WorkflowId`."""
    return WorkflowId(bytes=uuid.uuid4().bytes)
