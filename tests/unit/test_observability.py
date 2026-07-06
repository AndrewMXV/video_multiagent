"""Unit tests for structlog configuration and contextvar binding."""

from __future__ import annotations

import json
import uuid

import structlog

from vpipe.core.observability import bind_context, configure_logging, get_logger


def test_bind_context_fields_appear_in_json_log(capsys) -> None:
    structlog.contextvars.clear_contextvars()
    configure_logging(json=True)
    correlation_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    bind_context(
        correlation_id=correlation_id,
        tenant_id=tenant_id,
        worker="library_scanner",
    )
    get_logger("test").info("processed")

    line = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["event"] == "processed"
    assert record["correlation_id"] == str(correlation_id)
    assert record["tenant_id"] == str(tenant_id)
    assert record["worker"] == "library_scanner"
    structlog.contextvars.clear_contextvars()


def test_causation_id_omitted_when_none(capsys) -> None:
    structlog.contextvars.clear_contextvars()
    configure_logging(json=True)
    bind_context(correlation_id=uuid.uuid4())
    get_logger("test").info("no-causation")

    line = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(line)
    assert "causation_id" not in record
    structlog.contextvars.clear_contextvars()
