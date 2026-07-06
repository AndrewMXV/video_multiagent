"""Structured logging setup and context-variable binding.

`configure_logging` installs a structlog pipeline whose first processor merges
contextvars into every log line. `bind_context` stamps correlation/causation/
tenant ids (and any extra keys) onto the current async context so all
subsequent log lines carry them without threading arguments through call sites.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

import structlog

__all__ = ["bind_context", "configure_logging", "get_logger"]


def configure_logging(json: bool = True) -> None:
    """Configure structlog once per process.

    Args:
        json: emit machine-readable JSON lines (prod); otherwise a colorized
            console renderer for local development.
    """

    renderer: structlog.types.Processor
    if json:
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer()
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            renderer,
        ],
        logger_factory=structlog.PrintLoggerFactory(),
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        cache_logger_on_first_use=False,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a bound logger identified by ``name``."""

    return structlog.get_logger(name)


def bind_context(
    *,
    correlation_id: uuid.UUID | str | None = None,
    causation_id: uuid.UUID | str | None = None,
    tenant_id: uuid.UUID | str | None = None,
    **extra: Any,
) -> None:
    """Bind ids and extra keys into contextvars merged into every log line.

    ``None`` values are dropped so unset ids never appear in the output.
    """

    data: dict[str, Any] = {}
    if correlation_id is not None:
        data["correlation_id"] = str(correlation_id)
    if causation_id is not None:
        data["causation_id"] = str(causation_id)
    if tenant_id is not None:
        data["tenant_id"] = str(tenant_id)
    data.update(extra)
    structlog.contextvars.bind_contextvars(**data)
