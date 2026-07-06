# AI Media Processing Platform — Foundation Implementation Plan (Increment 0 + 1)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Each task is a sequence of numbered **Step** actions (write failing test → run/see it fail → minimal implementation → run/pass → commit); implement one task per fresh worker and review between tasks.

**Goal:** Build the modular-monolith foundation (six core seams + multi-tenant persistence + a config-driven pipeline) and prove it with one end-to-end vertical slice — `MovieAdded → LibraryScanner → MovieAnalysis(stub) → ClipDiscovery(stub) → ClipDiscovered` — persisted and observable, running with no Docker and (same code) against Postgres/Redis/MinIO.

**Architecture:** Clean-architecture / DDD modular monolith. A domain-agnostic `core` (ports, a DAG-ready pipeline reducer, the worker runner) sits under DDD bounded contexts (tenants, movies, clips, plus scaffolded stubs), one shared persistence package, pluggable adapters (event bus, task queue, state-machine workflow engine, storage), and a single composition root that names concrete adapters. Workers are pure `(task, ctx) → WorkerResult`; the generic `WorkerRunner` owns `claim → dedup → handle → stage(outbox+followups+marker) → commit → ack` (commit always precedes ack); the workflow engine starts on a trigger event and advances via a generic reducer under `SELECT … FOR UPDATE` + optimistic version + causation dedup. Multi-tenant from day one, enforced centrally in the repository layer. Local ↔ realistic is a config-only swap.

**Tech Stack:** Python 3.12+, FastAPI, SQLAlchemy 2.x (async), Alembic, Pydantic v2 + pydantic-settings, Redis (Streams), MinIO (S3), structlog, Typer, pytest + pytest-asyncio, import-linter, ruff.

## Global Constraints

Every task's requirements implicitly include this section.

- **Python** ≥ 3.12; `src`-layout, package root `src/vpipe`; async throughout (`asyncio`, `pytest-asyncio` with `asyncio_mode=auto`).
- **Dependency pins:** `sqlalchemy[asyncio]>=2.0.36,<2.1` · `alembic>=1.14` · `pydantic>=2.9,<3` · `pydantic-settings>=2.6` · `asyncpg>=0.30` · `aiosqlite>=0.20` · `redis>=5` · `minio>=7` · `structlog>=24` · `fastapi>=0.115` · `uvicorn>=0.30` · `typer>=0.12` · `pyyaml>=6`; dev: `pytest>=8` · `pytest-asyncio>=0.24` · `import-linter>=2.7` · `ruff>=0.6`.
- **File size** ~300–500 lines max; one clear responsibility per file.
- **Every module:** type hints, docstrings, structured logging (structlog), explicit error handling (no bare `except`).
- **Architecture invariants (enforced by import-linter in CI):**
  - `domain`/`application` import NO `sqlalchemy`/`fastapi`/`redis` — only `core` ports, stdlib, Pydantic.
  - `core` imports nothing from `contexts`/`workers`/`plugins`/`composition`/`interfaces`/`persistence`/`eventbus`.
  - bounded contexts never import each other except via a context's published `integration.py`.
  - concrete adapters are named ONLY in `composition/`.
  - events are Pydantic with `model_config = ConfigDict(extra="forbid")`; `EventMeta` carries `tenant_id` / `correlation_id` / `causation_id`; all `EventMeta` is built through `make_meta(...)` so ONE `correlation_id` threads a run (D3).
  - **Multi-tenant:** `tenant_id` on every table; repositories auto-scope (`WHERE tenant_id=:t`) and stamp on `add`; cross-tenant load raises `CrossTenantAccess`; uniqueness is per-tenant.
  - **WorkerRunner (not the worker)** owns `claim → dedup-check → handle → stage(outbox+followups+marker) → commit → ack`; **commit ALWAYS precedes ack**. Workers are pure, no commit/ack/dedup.
  - **Workflow advance:** the engine starts on the pipeline `trigger_event` (idempotent `INSERT … ON CONFLICT DO NOTHING`) and advances under `SELECT … FOR UPDATE` + optimistic `version` bump + dedup on `(workflow_id, causation_event_id)`; every workflow event is routed by `workflow_id = f"movie:{payload['movie_id']}"`.
- **TDD:** every Step is ONE action: write the failing test → run it and SEE it fail → minimal implementation → run and pass → commit. Real test + real implementation code in every code Step. No placeholders, no "add error handling", no "similar to Task N".
- **Commits:** conventional commits (`feat:` / `test:` / `chore:` / `docs:`).

---


---

### T1: Project bootstrap & tooling

**Goal:** an installable `vpipe` package with the full empty `src/vpipe/` tree, pinned dependencies, `ruff` + `pytest` (`asyncio_mode=auto`) + `import-linter` configured, a passing smoke test, and green `lint-imports` on the initial (trivial-but-real) architecture contracts.

#### Files

| Action | Path |
|---|---|
| Create | `pyproject.toml` |
| Create | `.gitignore` |
| Create | full `src/vpipe/` package tree (`__init__.py` in every package per §3) |
| Create | `tests/__init__.py`, `tests/unit/__init__.py`, `tests/integration/__init__.py`, `tests/e2e/__init__.py` |
| Test | `tests/unit/test_smoke.py` |

#### Interfaces

**Consumes:** nothing (T1 is the root task; `consumes: []`).

**Produces** (relied on by every downstream task):
- An installable, editable package: `pip install -e ".[dev]"` succeeds; `import vpipe` works and `vpipe.__version__` is defined.
- `pytest` collects and runs with `asyncio_mode=auto` (so `T4+` async tests need no `@pytest.mark.asyncio`).
- `lint-imports` runs green against these initially-trivial-but-real contracts (tightened as modules land):
  - `vpipe.core` may not import `vpipe.contexts`, `vpipe.workers`, `vpipe.plugins`, `vpipe.composition`, `vpipe.interfaces`, `vpipe.persistence`, `vpipe.eventbus`.
  - the six contexts (`movies`, `clips`, `channels`, `publishing`, `compliance`, `analytics`, plus `tenants`) are mutually independent.
- The exact package directory layout from §3, so downstream tasks only add files, never create packages.

---

#### Step 1 — Write the failing smoke test

**Action:** create `tests/unit/test_smoke.py`.

```python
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
```

#### Step 2 — Run the test, see it FAIL

**Action:** run

```bash
python -m pytest tests/unit/test_smoke.py -q
```

**Expected FAIL:** collection error / `ModuleNotFoundError: No module named 'vpipe'` — `pytest` is not installed and the package does not exist yet. (If a bare `python -m pytest` reports `No module named pytest`, that is the same failure signal: tooling not yet installed.)

#### Step 3 — Create `pyproject.toml` (deps + pins + ruff + pytest + import-linter)

**Action:** create `pyproject.toml` at repo root.

```toml
[build-system]
requires = ["hatchling>=1.25"]
build-backend = "hatchling.build"

[project]
name = "vpipe"
version = "0.1.0"
description = "AI media processing platform — foundation (increment 0 + 1)"
readme = "README.md"
requires-python = ">=3.12"
license = { text = "Proprietary" }
dependencies = [
    "sqlalchemy[asyncio]>=2.0.36,<2.1",
    "alembic>=1.14",
    "pydantic>=2.9,<3",
    "pydantic-settings>=2.6",
    "asyncpg>=0.30",
    "aiosqlite>=0.20",
    "redis>=5",
    "minio>=7",
    "structlog>=24",
    "fastapi>=0.115",
    "uvicorn>=0.30",
    "typer>=0.12",
    "pyyaml>=6",
]

[project.optional-dependencies]
dev = [
    "pytest>=8",
    "pytest-asyncio>=0.24",
    "import-linter>=2.7",
    "ruff>=0.6",
]

[project.scripts]
vpipe = "vpipe.interfaces.cli:app"

[tool.hatch.build.targets.wheel]
packages = ["src/vpipe"]

[tool.ruff]
line-length = 100
target-version = "py312"
src = ["src", "tests"]

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B", "ASYNC"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
pythonpath = ["src"]
addopts = "-ra"

[tool.importlinter]
root_packages = ["vpipe"]

[[tool.importlinter.contracts]]
name = "core is domain-agnostic (imports no outer ring)"
type = "forbidden"
source_modules = ["vpipe.core"]
forbidden_modules = [
    "vpipe.contexts",
    "vpipe.workers",
    "vpipe.plugins",
    "vpipe.composition",
    "vpipe.interfaces",
    "vpipe.persistence",
    "vpipe.eventbus",
]

[[tool.importlinter.contracts]]
name = "bounded contexts are mutually independent"
type = "independence"
modules = [
    "vpipe.contexts.tenants",
    "vpipe.contexts.movies",
    "vpipe.contexts.clips",
    "vpipe.contexts.channels",
    "vpipe.contexts.publishing",
    "vpipe.contexts.compliance",
    "vpipe.contexts.analytics",
]
```

> Note: the `project.scripts` entry point and the two contexts referenced by contracts point at modules that land in later tasks (T21 CLI, T10–T12 contexts). import-linter only analyses packages that exist; the empty `__init__.py` files created in Step 4 make every referenced package importable now, so `lint-imports` is green from T1 onward. The `vpipe` console script is only *invoked* after T21 — its declaration here is inert until then.

#### Step 4 — Create the full package tree with `__init__.py` per §3

**Action:** create every package directory with an `__init__.py`. The root package `__init__.py` carries the version; all others are empty markers (later tasks add real modules into them).

Create `src/vpipe/__init__.py`:

```python
"""vpipe — AI media processing platform (foundation increment)."""
from __future__ import annotations

__version__ = "0.1.0"
```

Create the following as **empty** files (package markers), each exactly:

```python
```

Paths to create as empty `__init__.py`:

```
src/vpipe/core/__init__.py
src/vpipe/core/ports/__init__.py
src/vpipe/contexts/__init__.py
src/vpipe/contexts/tenants/__init__.py
src/vpipe/contexts/movies/__init__.py
src/vpipe/contexts/clips/__init__.py
src/vpipe/contexts/channels/__init__.py
src/vpipe/contexts/publishing/__init__.py
src/vpipe/contexts/compliance/__init__.py
src/vpipe/contexts/analytics/__init__.py
src/vpipe/persistence/__init__.py
src/vpipe/eventbus/__init__.py
src/vpipe/plugins/__init__.py
src/vpipe/workers/__init__.py
src/vpipe/composition/__init__.py
src/vpipe/interfaces/__init__.py
```

Run this one shell action to materialize the tree and the empty markers:

```bash
mkdir -p src/vpipe/core/ports \
  src/vpipe/contexts/tenants src/vpipe/contexts/movies src/vpipe/contexts/clips \
  src/vpipe/contexts/channels src/vpipe/contexts/publishing \
  src/vpipe/contexts/compliance src/vpipe/contexts/analytics \
  src/vpipe/persistence src/vpipe/eventbus src/vpipe/plugins \
  src/vpipe/workers src/vpipe/composition src/vpipe/interfaces \
  tests/unit tests/integration tests/e2e \
&& touch \
  src/vpipe/core/__init__.py src/vpipe/core/ports/__init__.py \
  src/vpipe/contexts/__init__.py src/vpipe/contexts/tenants/__init__.py \
  src/vpipe/contexts/movies/__init__.py src/vpipe/contexts/clips/__init__.py \
  src/vpipe/contexts/channels/__init__.py src/vpipe/contexts/publishing/__init__.py \
  src/vpipe/contexts/compliance/__init__.py src/vpipe/contexts/analytics/__init__.py \
  src/vpipe/persistence/__init__.py src/vpipe/eventbus/__init__.py \
  src/vpipe/plugins/__init__.py src/vpipe/workers/__init__.py \
  src/vpipe/composition/__init__.py src/vpipe/interfaces/__init__.py \
  tests/__init__.py tests/unit/__init__.py tests/integration/__init__.py tests/e2e/__init__.py
```

Then write the root `src/vpipe/__init__.py` with the version content shown above (the `touch` above intentionally did **not** create it, so write it explicitly with the module docstring + `__version__`).

#### Step 5 — Create `.gitignore`

**Action:** create `.gitignore` at repo root.

```gitignore
# Python
__pycache__/
*.py[cod]
*.egg-info/
.eggs/
build/
dist/

# Virtualenvs
.venv/
venv/
env/

# Test / tooling caches
.pytest_cache/
.ruff_cache/
.mypy_cache/
.coverage
htmlcov/

# Local runtime artifacts
local.db
local.db-wal
local.db-shm
*.log

# Env / secrets
.env
.env.*
!.env.example

# Editors / OS
.idea/
.vscode/
.DS_Store
```

#### Step 6 — Install the package (editable, with dev extras)

**Action:** run

```bash
pip install -e ".[dev]"
```

**Expected:** resolves and installs all pinned deps plus `pytest`, `pytest-asyncio`, `import-linter`, `ruff`; finishes with `Successfully installed vpipe-0.1.0 ...`. This is a required tooling step (documented as part of the DoD), not a code step.

#### Step 7 — Run the smoke test, see it PASS

**Action:** run

```bash
python -m pytest tests/unit/test_smoke.py -q
```

**Expected PASS:** `3 passed`. `vpipe` imports, `__version__` is the non-empty string `"0.1.0"`, and `vpipe.core` / `vpipe.core.ports` import cleanly from the empty package markers.

#### Step 8 — Run `lint-imports`, see it PASS

**Action:** run

```bash
lint-imports
```

**Expected PASS:** `Contracts: 2 kept, 0 broken.` — `vpipe.core` imports nothing from the outer rings (it currently imports nothing at all), and the seven bounded-context packages are mutually independent (all empty). This is the documented boundary-gate command that later tasks must keep green.

#### Step 9 — Run ruff (lint gate sanity)

**Action:** run

```bash
ruff check .
```

**Expected PASS:** `All checks passed!` — confirms the tooling config is valid and the created files are clean.

#### Step 10 — Commit

**Action:**

```bash
git init -b main   # only if the repo is not yet initialized
git add pyproject.toml .gitignore src/vpipe tests
git commit -m "chore: bootstrap vpipe package, tooling, and import-linter contracts

- src-layout package tree per design §3 (core/ports, seven bounded contexts,
  persistence, eventbus, plugins, workers, composition, interfaces)
- pinned deps + [tool.ruff] + pytest asyncio_mode=auto + import-linter contracts
  (core domain-agnostic; bounded contexts mutually independent)
- passing smoke test; lint-imports green on initial contracts

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

**Definition of done for T1:** `pip install -e ".[dev]"` succeeds; `python -m pytest tests/unit/test_smoke.py -q` shows `3 passed`; `lint-imports` shows `2 kept, 0 broken`; `ruff check .` passes; the full §3 package tree exists with an `__init__.py` in every package, ready for T2+ to drop modules into `src/vpipe/core/`.

---

### T2: Core primitives: ids, errors, clock, tenancy

**Goal:** Land the domain-agnostic core primitives (typed UUIDs, error hierarchy, clock abstraction, tenant contextvar binding) that every later task imports. No infra dependencies — stdlib + `dataclasses` only. Files live under `src/vpipe/core/` and are covered by one unit test module.

#### Files
- **Create:** `src/vpipe/core/ids.py`
- **Create:** `src/vpipe/core/errors.py`
- **Create:** `src/vpipe/core/clock.py`
- **Create:** `src/vpipe/core/tenancy.py`
- **Test:** `tests/unit/test_core_primitives.py`

(Assumes T1 already created `src/vpipe/core/__init__.py`, `tests/__init__.py`, `tests/unit/__init__.py`, and `pyproject.toml` with `asyncio_mode=auto`.)

#### Interfaces

**Consumes:** nothing. T2 is the base of the dependency graph.

**Produces** (later tasks import these exact names):

```python
# ids.py
class TenantId(uuid.UUID): ...
class MovieId(uuid.UUID): ...
class ClipId(uuid.UUID): ...
class TaskId(uuid.UUID): ...
class WorkflowId(uuid.UUID): ...
def new_tenant_id() -> TenantId: ...
def new_movie_id() -> MovieId: ...
def new_clip_id() -> ClipId: ...
def new_task_id() -> TaskId: ...
def new_workflow_id() -> WorkflowId: ...

# errors.py
class VpipeError(Exception): ...
class RetryableError(VpipeError): ...
class ProviderNotFound(VpipeError): ...
class InvariantViolation(VpipeError): ...
class InvalidStateTransition(VpipeError): ...
class CrossTenantAccess(VpipeError): ...

# clock.py
class Clock(Protocol):
    def now(self) -> datetime: ...
class SystemClock:            # def now(self) -> datetime  (tz-aware UTC)
class FixedClock:             # __init__(now_value: datetime); now() -> datetime; advance(delta: timedelta) -> None

# tenancy.py
@dataclass(frozen=True, slots=True)
class TenantContext:
    tenant_id: TenantId
def bind_tenant(ctx: TenantContext) -> contextvars.Token[TenantContext]: ...
def current_tenant() -> TenantContext: ...   # raises InvariantViolation if unbound
def unbind_tenant(token: contextvars.Token[TenantContext]) -> None: ...
```

---

#### Step 1 — Write failing test for typed ids

Create `tests/unit/test_core_primitives.py`:

```python
"""Unit tests for core primitives: ids, errors, clock, tenancy."""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta, timezone

import pytest

from vpipe.core import ids


def test_typed_ids_are_uuid_subclasses() -> None:
    for factory in (
        ids.new_tenant_id,
        ids.new_movie_id,
        ids.new_clip_id,
        ids.new_task_id,
        ids.new_workflow_id,
    ):
        value = factory()
        assert isinstance(value, uuid.UUID)


def test_typed_ids_are_distinct_types() -> None:
    assert issubclass(ids.TenantId, uuid.UUID)
    assert ids.TenantId is not ids.MovieId
    tenant = ids.new_tenant_id()
    movie = ids.new_movie_id()
    assert type(tenant) is ids.TenantId
    assert type(movie) is ids.MovieId


def test_typed_id_uuid_roundtrip() -> None:
    original = ids.new_movie_id()
    restored = ids.MovieId(str(original))
    assert restored == original
    assert isinstance(restored, ids.MovieId)
    # bytes roundtrip too
    from_bytes = ids.MovieId(bytes=original.bytes)
    assert from_bytes == original


def test_factories_produce_unique_values() -> None:
    values = {ids.new_task_id() for _ in range(100)}
    assert len(values) == 100
```

#### Step 2 — Run it, see it FAIL

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.ids'` (module not yet created).

#### Step 3 — Implement `ids.py`

Create `src/vpipe/core/ids.py`:

```python
"""Typed UUID value objects for domain identifiers.

Each id is a thin ``uuid.UUID`` subclass so it behaves exactly like a UUID
(comparison, hashing, ``str``/``bytes`` serialization) while giving static
type checkers a distinct nominal type. This prevents accidentally passing a
``MovieId`` where a ``TenantId`` is expected.
"""
from __future__ import annotations

import uuid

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


class TenantId(uuid.UUID):
    """Identifier for a tenant (isolation boundary)."""


class MovieId(uuid.UUID):
    """Identifier for a Movie aggregate."""


class ClipId(uuid.UUID):
    """Identifier for a Clip aggregate."""


class TaskId(uuid.UUID):
    """Identifier for a control-plane Task."""


class WorkflowId(uuid.UUID):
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
```

Note: constructing via `bytes=` avoids the `uuid.UUID.__init__` quirk where subclass instances built from a `hex`/`int` still work — using `bytes` is the most robust roundtrip form and keeps the concrete subclass type.

#### Step 4 — Run it, see it PASS

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected: 4 passed.

#### Step 5 — Commit

```bash
git add src/vpipe/core/ids.py tests/unit/test_core_primitives.py
git commit -m "feat(core): typed UUID id value objects with factories"
```

---

#### Step 6 — Add failing test for the error hierarchy

Append to `tests/unit/test_core_primitives.py`:

```python
from vpipe.core import errors


def test_error_hierarchy_isinstance() -> None:
    for cls in (
        errors.RetryableError,
        errors.ProviderNotFound,
        errors.InvariantViolation,
        errors.InvalidStateTransition,
        errors.CrossTenantAccess,
    ):
        assert issubclass(cls, errors.VpipeError)
        assert issubclass(cls, Exception)
        instance = cls("boom")
        assert isinstance(instance, errors.VpipeError)
        assert str(instance) == "boom"


def test_errors_are_catchable_as_base() -> None:
    with pytest.raises(errors.VpipeError):
        raise errors.CrossTenantAccess("tenant mismatch")
    # a non-vpipe error is NOT a VpipeError
    assert not isinstance(ValueError("x"), errors.VpipeError)
```

#### Step 7 — Run it, see it FAIL

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.errors'`.

#### Step 8 — Implement `errors.py`

Create `src/vpipe/core/errors.py`:

```python
"""Exception hierarchy for the vpipe platform.

Every deliberate failure raised by platform code derives from
:class:`VpipeError` so callers can catch the whole family. ``RetryableError``
is special-cased by the :class:`~vpipe.core.runner.WorkerRunner`: it triggers a
backoff-and-retry ``nack`` instead of a terminal one.
"""
from __future__ import annotations

__all__ = [
    "VpipeError",
    "RetryableError",
    "ProviderNotFound",
    "InvariantViolation",
    "InvalidStateTransition",
    "CrossTenantAccess",
]


class VpipeError(Exception):
    """Base class for all deliberate platform errors."""


class RetryableError(VpipeError):
    """A transient failure; the runner should nack with backoff and retry."""


class ProviderNotFound(VpipeError):
    """A requested plugin provider (kind, name) is not registered."""


class InvariantViolation(VpipeError):
    """A domain or platform invariant was violated."""


class InvalidStateTransition(VpipeError):
    """An aggregate was asked to move between states in a way its state machine forbids."""


class CrossTenantAccess(VpipeError):
    """An operation attempted to read or write data belonging to another tenant."""
```

#### Step 9 — Run it, see it PASS

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected: 6 passed.

#### Step 10 — Commit

```bash
git add src/vpipe/core/errors.py tests/unit/test_core_primitives.py
git commit -m "feat(core): VpipeError exception hierarchy"
```

---

#### Step 11 — Add failing test for the Clock abstraction

Append to `tests/unit/test_core_primitives.py`:

```python
from vpipe.core import clock as clock_mod


def test_system_clock_now_is_tz_aware_utc() -> None:
    sc = clock_mod.SystemClock()
    before = datetime.now(UTC)
    value = sc.now()
    after = datetime.now(UTC)
    assert value.tzinfo is not None
    assert value.utcoffset() == timedelta(0)  # UTC
    assert before <= value <= after


def test_system_clock_satisfies_protocol() -> None:
    # runtime_checkable Protocol membership
    assert isinstance(clock_mod.SystemClock(), clock_mod.Clock)
    assert isinstance(clock_mod.FixedClock(datetime.now(UTC)), clock_mod.Clock)


def test_fixed_clock_returns_fixed_value_and_advances() -> None:
    start = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    fc = clock_mod.FixedClock(start)
    assert fc.now() == start
    assert fc.now() == start  # stable across calls
    fc.advance(timedelta(seconds=30))
    assert fc.now() == start + timedelta(seconds=30)
    fc.advance(timedelta(hours=1))
    assert fc.now() == start + timedelta(seconds=30) + timedelta(hours=1)


def test_fixed_clock_rejects_naive_datetime() -> None:
    naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(errors.InvariantViolation):
        clock_mod.FixedClock(naive)
```

#### Step 12 — Run it, see it FAIL

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.clock'`.

#### Step 13 — Implement `clock.py`

Create `src/vpipe/core/clock.py`:

```python
"""Time abstraction so business code never calls ``datetime.now`` directly.

A :class:`Clock` is injected everywhere a timestamp is needed. Production uses
:class:`SystemClock`; tests use :class:`FixedClock` to make time deterministic.
All clocks return timezone-aware UTC datetimes.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

from vpipe.core.errors import InvariantViolation

__all__ = ["Clock", "SystemClock", "FixedClock"]


@runtime_checkable
class Clock(Protocol):
    """Source of the current time as a tz-aware UTC ``datetime``."""

    def now(self) -> datetime:
        """Return the current time as a timezone-aware UTC datetime."""
        ...


class SystemClock:
    """Real wall-clock time in UTC."""

    def now(self) -> datetime:
        """Return :func:`datetime.now` in UTC."""
        return datetime.now(UTC)


class FixedClock:
    """A controllable clock for tests.

    Holds a fixed instant that only moves when :meth:`advance` is called.
    """

    def __init__(self, now_value: datetime) -> None:
        if now_value.tzinfo is None or now_value.utcoffset() is None:
            raise InvariantViolation("FixedClock requires a timezone-aware datetime")
        self._now = now_value.astimezone(UTC)

    def now(self) -> datetime:
        """Return the current fixed instant (UTC)."""
        return self._now

    def advance(self, delta: timedelta) -> None:
        """Move the clock forward (or backward) by ``delta``."""
        self._now = self._now + delta
```

#### Step 14 — Run it, see it PASS

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected: 10 passed.

#### Step 15 — Commit

```bash
git add src/vpipe/core/clock.py tests/unit/test_core_primitives.py
git commit -m "feat(core): Clock protocol with SystemClock and FixedClock"
```

---

#### Step 16 — Add failing test for tenancy binding

Append to `tests/unit/test_core_primitives.py`:

```python
from vpipe.core import tenancy


def test_tenant_context_is_frozen_and_slotted() -> None:
    ctx = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    with pytest.raises(Exception):  # FrozenInstanceError (a dataclasses subclass)
        ctx.tenant_id = ids.new_tenant_id()  # type: ignore[misc]
    # slots => no __dict__
    assert not hasattr(ctx, "__dict__")


def test_current_tenant_raises_when_unbound() -> None:
    with pytest.raises(errors.InvariantViolation):
        tenancy.current_tenant()


def test_bind_and_current_tenant_roundtrip() -> None:
    tid = ids.new_tenant_id()
    ctx = tenancy.TenantContext(tenant_id=tid)
    token = tenancy.bind_tenant(ctx)
    try:
        assert tenancy.current_tenant() is ctx
        assert tenancy.current_tenant().tenant_id == tid
    finally:
        tenancy.unbind_tenant(token)
    # after unbind it raises again
    with pytest.raises(errors.InvariantViolation):
        tenancy.current_tenant()


def test_nested_bind_restores_previous_on_unbind() -> None:
    outer = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    inner = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    outer_token = tenancy.bind_tenant(outer)
    try:
        inner_token = tenancy.bind_tenant(inner)
        assert tenancy.current_tenant() is inner
        tenancy.unbind_tenant(inner_token)
        assert tenancy.current_tenant() is outer
    finally:
        tenancy.unbind_tenant(outer_token)
```

#### Step 17 — Run it, see it FAIL

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.tenancy'`.

#### Step 18 — Implement `tenancy.py`

Create `src/vpipe/core/tenancy.py`:

```python
"""Tenant context binding.

The current tenant is carried in a :class:`contextvars.ContextVar` so it flows
implicitly through async call stacks (API request handlers, worker runs) without
being threaded through every signature. Repositories read
:func:`current_tenant` to auto-scope queries.
"""
from __future__ import annotations

import contextvars
from dataclasses import dataclass

from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import TenantId

__all__ = ["TenantContext", "bind_tenant", "current_tenant", "unbind_tenant"]


@dataclass(frozen=True, slots=True)
class TenantContext:
    """Immutable value object naming the active tenant."""

    tenant_id: TenantId


_current_tenant: contextvars.ContextVar[TenantContext] = contextvars.ContextVar(
    "vpipe_current_tenant"
)


def bind_tenant(ctx: TenantContext) -> contextvars.Token[TenantContext]:
    """Bind ``ctx`` as the active tenant, returning a token to restore prior state.

    Pass the returned token to :func:`unbind_tenant` (typically in a ``finally``)
    to restore whatever tenant (or absence of one) was active before.
    """
    return _current_tenant.set(ctx)


def current_tenant() -> TenantContext:
    """Return the active :class:`TenantContext`.

    Raises:
        InvariantViolation: if no tenant is bound in the current context.
    """
    try:
        return _current_tenant.get()
    except LookupError as exc:
        raise InvariantViolation("no tenant bound in current context") from exc


def unbind_tenant(token: contextvars.Token[TenantContext]) -> None:
    """Restore the tenant binding captured by ``token`` from :func:`bind_tenant`."""
    _current_tenant.reset(token)
```

#### Step 19 — Run it, see it PASS

```bash
python -m pytest tests/unit/test_core_primitives.py -q
```

Expected: 14 passed.

#### Step 20 — Lint imports still green

Core imports only stdlib + its own siblings, so the import-linter contract (core independent of contexts/workers/plugins/composition/interfaces) holds:

```bash
lint-imports
ruff check src/vpipe/core tests/unit/test_core_primitives.py
```

Expected: contracts kept; ruff clean.

#### Step 21 — Commit

```bash
git add src/vpipe/core/tenancy.py tests/unit/test_core_primitives.py
git commit -m "feat(core): TenantContext value object with contextvar binding"
```

---

### T3: Core events: DomainEvent, EventMeta, registry, correlation context + make_meta

**Deliverable:** event registry + serialize/deserialize roundtrip; unknown type raises; logs carry bound contextvars; a correlation ContextVar (`core/context.py`) plus a single `make_meta` EventMeta factory that threads one `correlation_id` through a run (spec §8/§10, per D3).

#### Files
- **Create:** `src/vpipe/core/events.py`  (DomainEvent + EventMeta + registry + `make_meta`)
- **Create:** `src/vpipe/core/observability.py`
- **Create:** `src/vpipe/core/context.py`  (correlation ContextVar: `bind_correlation`/`current_correlation`/`new_correlation`)
- **Test:** `tests/unit/test_events.py`
- **Test:** `tests/unit/test_observability.py`
- **Test:** `tests/unit/test_context.py`
- **Test:** `tests/unit/test_make_meta.py`

#### Interfaces

**Consumes** (from T2 `core/errors.py`, exact signatures):
```python
class VpipeError(Exception): ...
class ProviderNotFound(VpipeError): ...
class InvariantViolation(VpipeError): ...
```
(EventMeta uses plain `uuid.UUID` for `tenant_id`/`correlation_id`/`causation_id`/`aggregate_id` per the ledger, so no direct import of T2 `ids`/`tenancy` is needed here — those typed ids are structurally `uuid.UUID` subclasses and validate fine.)

**Produces** (relied on by T4, T5, T8, T10, T11, T13, T15, T18, T19):
```python
# core/events.py
class DomainEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    event_type: ClassVar[str] = "domain.event"

class EventMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: str
    occurred_at: datetime
    tenant_id: uuid.UUID
    correlation_id: uuid.UUID
    causation_id: uuid.UUID | None = None
    producer: str
    aggregate_id: uuid.UUID | None = None
    schema_version: int = 1

EVENT_REGISTRY: dict[str, type[DomainEvent]]
def register(cls: type[DomainEvent]) -> type[DomainEvent]: ...   # sets by cls.event_type
def event_from(type: str, payload: dict) -> DomainEvent: ...     # unknown -> ProviderNotFound

# The SINGLE EventMeta construction path (per D3). Sets
# correlation_id = current_correlation() or new_correlation() so all events on a
# run share one id. Domain record methods, RegisterMovie, and workers build meta
# ONLY through this — never `correlation_id=uuid4()` inline.
def make_meta(*, event_type: str, tenant_id: uuid.UUID, aggregate_id: uuid.UUID,
              producer: str, causation_id: uuid.UUID | None = None) -> EventMeta: ...

# core/context.py  (part of core; importable by the domain — imports nothing from contexts/)
def bind_correlation(cid: uuid.UUID) -> contextvars.Token: ...   # binds + stamps structlog; returns Token
def current_correlation() -> uuid.UUID | None: ...
def new_correlation() -> uuid.UUID: ...                          # mints uuid4, binds it, returns it

# core/observability.py
def configure_logging(json: bool = True) -> None: ...
def get_logger(name: str) -> structlog.stdlib.BoundLogger: ...
def bind_context(*, correlation_id=None, causation_id=None, tenant_id=None, **extra) -> None: ...
```

Module dependency direction (no cycle): `events.py → context.py → observability.py → structlog`. `context.py`/`observability.py` never import `events.py`.

---

#### Step 1 — Write the failing test for events (registry + roundtrip + extra-forbidden)

Create `tests/unit/test_events.py`:

```python
"""Unit tests for the DomainEvent base, EventMeta envelope, and registry."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from vpipe.core.errors import InvariantViolation, ProviderNotFound
from vpipe.core.events import (
    EVENT_REGISTRY,
    DomainEvent,
    EventMeta,
    event_from,
    register,
)


@register
class _MovieAdded(DomainEvent):
    event_type = "test.movie.added"
    movie_id: uuid.UUID
    title: str


@register
class _MovieScanned(DomainEvent):
    event_type = "test.movie.scanned"
    movie_id: uuid.UUID
    duration: float


def test_two_events_registered() -> None:
    assert EVENT_REGISTRY["test.movie.added"] is _MovieAdded
    assert EVENT_REGISTRY["test.movie.scanned"] is _MovieScanned


def test_event_from_roundtrip() -> None:
    mid = uuid.uuid4()
    original = _MovieAdded(movie_id=mid, title="Blade Runner")
    rebuilt = event_from("test.movie.added", original.model_dump(mode="json"))
    assert isinstance(rebuilt, _MovieAdded)
    assert rebuilt.movie_id == mid
    assert rebuilt.title == "Blade Runner"


def test_event_from_unknown_raises() -> None:
    with pytest.raises(ProviderNotFound):
        event_from("test.does.not.exist", {})


def test_extra_field_forbidden() -> None:
    with pytest.raises(ValidationError):
        _MovieAdded(movie_id=uuid.uuid4(), title="X", bogus=1)


def test_register_requires_overridden_event_type() -> None:
    with pytest.raises(InvariantViolation):

        @register
        class _Unnamed(DomainEvent):
            value: int


def test_event_meta_defaults_and_optional_causation() -> None:
    meta = EventMeta(
        event_type="test.movie.added",
        occurred_at=datetime.now(timezone.utc),
        tenant_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        producer="unit-test",
    )
    assert isinstance(meta.event_id, uuid.UUID)
    assert meta.causation_id is None
    assert meta.aggregate_id is None
    assert meta.schema_version == 1
```

#### Step 2 — Run it, expect FAIL

```bash
python -m pytest tests/unit/test_events.py -q
```
Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.core.events'` (module not yet created).

#### Step 3 — Implement `src/vpipe/core/events.py`

Create `src/vpipe/core/events.py` (base + registry only; `make_meta` is added in Step 18 once `core/context.py` exists):

```python
"""Domain event base, event envelope, and the event-type registry.

`DomainEvent` is the immutable Pydantic base every integration event extends.
`EventMeta` is the transport envelope carrying tenant/correlation/causation ids.
`EVENT_REGISTRY` maps ``event_type`` -> class so a serialized event can be
rehydrated by `event_from`. Events forbid extra fields to catch schema drift.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import ClassVar, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.errors import InvariantViolation, ProviderNotFound

__all__ = [
    "EVENT_REGISTRY",
    "DomainEvent",
    "EventMeta",
    "event_from",
    "register",
]


class DomainEvent(BaseModel):
    """Immutable past-tense fact. Subclasses set a unique ``event_type``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_type: ClassVar[str] = "domain.event"


class EventMeta(BaseModel):
    """Transport envelope wrapping a `DomainEvent` on the bus and in the outbox."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: str
    occurred_at: datetime
    tenant_id: uuid.UUID
    correlation_id: uuid.UUID
    causation_id: uuid.UUID | None = None
    producer: str
    aggregate_id: uuid.UUID | None = None
    schema_version: int = 1


EVENT_REGISTRY: dict[str, type[DomainEvent]] = {}

_E = TypeVar("_E", bound=type[DomainEvent])


def register(cls: _E) -> _E:
    """Class decorator registering ``cls`` under its ``event_type``.

    Raises:
        InvariantViolation: if the class did not override the base ``event_type``
            or if ``event_type`` is already registered to a different class.
    """

    event_type = cls.event_type
    if event_type == DomainEvent.event_type:
        raise InvariantViolation(
            f"{cls.__name__} must override the class-level 'event_type'"
        )
    existing = EVENT_REGISTRY.get(event_type)
    if existing is not None and existing is not cls:
        raise InvariantViolation(
            f"event_type {event_type!r} already registered to {existing.__name__}"
        )
    EVENT_REGISTRY[event_type] = cls
    return cls


def event_from(type: str, payload: dict) -> DomainEvent:
    """Rebuild a `DomainEvent` subclass instance from its type name and payload.

    Raises:
        ProviderNotFound: if ``type`` is not present in `EVENT_REGISTRY`.
        pydantic.ValidationError: if ``payload`` violates the event schema.
    """

    try:
        cls = EVENT_REGISTRY[type]
    except KeyError as exc:
        raise ProviderNotFound(f"no event registered for type {type!r}") from exc
    return cls.model_validate(payload)
```

#### Step 4 — Run it, expect PASS

```bash
python -m pytest tests/unit/test_events.py -q
```
Expected: `6 passed`.

#### Step 5 — Commit

```bash
git add src/vpipe/core/events.py tests/unit/test_events.py
git commit -m "feat(core): DomainEvent base, EventMeta envelope, and event registry"
```

---

#### Step 6 — Write the failing test for observability (bound contextvars appear in logs)

Create `tests/unit/test_observability.py`:

```python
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
```

#### Step 7 — Run it, expect FAIL

```bash
python -m pytest tests/unit/test_observability.py -q
```
Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.core.observability'`.

#### Step 8 — Implement `src/vpipe/core/observability.py`

Create `src/vpipe/core/observability.py`:

```python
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
```

Note: `cache_logger_on_first_use=False` so each `get_logger` call rebuilds against the currently-captured `sys.stdout` (required for `capsys` capture and for re-`configure_logging` between tests).

#### Step 9 — Run it, expect PASS

```bash
python -m pytest tests/unit/test_observability.py -q
```
Expected: `2 passed`.

#### Step 10 — Commit observability

```bash
git add src/vpipe/core/observability.py tests/unit/test_observability.py
git commit -m "feat(core): structlog configuration with contextvar-merged logging"
```

---

#### Step 11 — Write the failing test for the correlation context (`core/context.py`)

Create `tests/unit/test_context.py`:

```python
"""Unit tests for correlation-id context propagation (core/context.py)."""

from __future__ import annotations

import json
import uuid

import pytest
import structlog

from vpipe.core.context import bind_correlation, current_correlation, new_correlation


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the correlation ContextVar per test (sync tests share a context)."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_current_correlation_is_none_when_unbound() -> None:
    assert current_correlation() is None


def test_new_correlation_mints_binds_and_returns() -> None:
    cid = new_correlation()
    assert isinstance(cid, uuid.UUID)
    assert current_correlation() == cid


def test_bind_correlation_sets_current_and_returns_resettable_token() -> None:
    from vpipe.core import context as ctx

    cid = uuid.uuid4()
    token = bind_correlation(cid)
    assert current_correlation() == cid
    ctx._correlation.reset(token)
    assert current_correlation() is None


def test_new_correlation_replaces_prior_binding() -> None:
    first = new_correlation()
    second = new_correlation()
    assert first != second
    assert current_correlation() == second


def test_bind_correlation_stamps_structlog(capsys) -> None:
    from vpipe.core.observability import configure_logging, get_logger

    structlog.contextvars.clear_contextvars()
    configure_logging(json=True)
    cid = uuid.uuid4()
    bind_correlation(cid)
    get_logger("test").info("hello")

    line = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["correlation_id"] == str(cid)
    structlog.contextvars.clear_contextvars()
```

#### Step 12 — Run it, expect FAIL

```bash
python -m pytest tests/unit/test_context.py -q
```
Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.core.context'`.

#### Step 13 — Implement `src/vpipe/core/context.py`

Create `src/vpipe/core/context.py`:

```python
"""Correlation-id propagation for a single run (spec §8/§10, per D3).

One ``correlation_id`` threads a whole run so the spine is reconstructable from
structlog + the control-plane tables. ``new_correlation`` mints and binds a
fresh id at the start of a run (``RegisterMovie.execute``, ``WorkerRunner``);
``make_meta`` (core/events.py) reads ``current_correlation() or
new_correlation()`` so every event emitted on the run shares that id. Binding
also stamps the id into structlog so every log line on the run carries it.

Part of ``core`` and importable by the domain — imports nothing from
``contexts``/``workers``/``plugins``.
"""

from __future__ import annotations

import uuid
from contextvars import ContextVar, Token

from vpipe.core.observability import bind_context

__all__ = ["bind_correlation", "current_correlation", "new_correlation"]

_correlation: ContextVar[uuid.UUID | None] = ContextVar(
    "vpipe_correlation_id", default=None
)


def bind_correlation(cid: uuid.UUID) -> Token:
    """Bind ``cid`` as the current correlation id and stamp it into structlog.

    Returns the ContextVar ``Token`` so a caller can ``_correlation.reset(token)``
    to restore the previous binding (used by scoped runs and tests).
    """

    token = _correlation.set(cid)
    bind_context(correlation_id=cid)
    return token


def current_correlation() -> uuid.UUID | None:
    """Return the correlation id bound to the current context, or ``None``."""

    return _correlation.get()


def new_correlation() -> uuid.UUID:
    """Mint a fresh uuid4 correlation id, bind it, and return it."""

    cid = uuid.uuid4()
    bind_correlation(cid)
    return cid
```

#### Step 14 — Run it, expect PASS

```bash
python -m pytest tests/unit/test_context.py -q
```
Expected: `5 passed`.

#### Step 15 — Commit context

```bash
git add src/vpipe/core/context.py tests/unit/test_context.py
git commit -m "feat(core): correlation-id ContextVar (bind/current/new_correlation)"
```

---

#### Step 16 — Write the failing test for `make_meta` (correlation threading)

Create `tests/unit/test_make_meta.py`:

```python
"""Unit tests for the make_meta EventMeta factory (single construction path)."""

from __future__ import annotations

import uuid

import pytest

from vpipe.core.context import bind_correlation, current_correlation
from vpipe.core.events import EventMeta, make_meta


@pytest.fixture(autouse=True)
def _reset_correlation():
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_make_meta_builds_event_meta() -> None:
    tenant = uuid.uuid4()
    agg = uuid.uuid4()
    meta = make_meta(
        event_type="movie.added",
        tenant_id=tenant,
        aggregate_id=agg,
        producer="vpipe.contexts.movies",
    )
    assert isinstance(meta, EventMeta)
    assert meta.event_type == "movie.added"
    assert meta.tenant_id == tenant
    assert meta.aggregate_id == agg
    assert meta.producer == "vpipe.contexts.movies"
    assert meta.causation_id is None
    assert isinstance(meta.correlation_id, uuid.UUID)


def test_make_meta_uses_bound_correlation() -> None:
    cid = uuid.uuid4()
    bind_correlation(cid)
    meta = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    assert meta.correlation_id == cid


def test_make_meta_mints_and_binds_when_unbound() -> None:
    assert current_correlation() is None
    meta = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    # the minted id is now bound for the rest of the run
    assert current_correlation() == meta.correlation_id


def test_make_meta_threads_one_correlation_across_events() -> None:
    first = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    second = make_meta(
        event_type="movie.scanned",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    assert first.correlation_id == second.correlation_id


def test_make_meta_passes_causation_id() -> None:
    caus = uuid.uuid4()
    meta = make_meta(
        event_type="movie.scanned",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
        causation_id=caus,
    )
    assert meta.causation_id == caus
```

#### Step 17 — Run it, expect FAIL

```bash
python -m pytest tests/unit/test_make_meta.py -q
```
Expected FAIL: collection error `ImportError: cannot import name 'make_meta' from 'vpipe.core.events'` (the factory is not defined yet).

#### Step 18 — Add `make_meta` to `src/vpipe/core/events.py`

Apply three edits to `src/vpipe/core/events.py`:

1. Change the datetime import so `make_meta` can stamp `occurred_at`:

```python
from datetime import UTC, datetime
```

2. Add the correlation-context import (no cycle: `context.py` imports only `observability.py`) and extend `__all__`:

```python
from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.errors import InvariantViolation, ProviderNotFound

__all__ = [
    "EVENT_REGISTRY",
    "DomainEvent",
    "EventMeta",
    "event_from",
    "make_meta",
    "register",
]
```

3. Append the factory (the ONLY EventMeta construction path — per D3, all domain record methods / `RegisterMovie` / workers build meta through this, never `correlation_id=uuid4()` inline):

```python
def make_meta(
    *,
    event_type: str,
    tenant_id: uuid.UUID,
    aggregate_id: uuid.UUID,
    producer: str,
    causation_id: uuid.UUID | None = None,
) -> EventMeta:
    """Build an `EventMeta`, threading the run's correlation id (per D3).

    ``correlation_id`` is ``current_correlation()`` when one is bound (so every
    event on a run shares it), otherwise a freshly minted-and-bound id. This is
    the single construction site for EventMeta — never set ``correlation_id``
    inline, or each event would get a distinct correlation and the run would no
    longer be reconstructable from one id (spec §8/§10).
    """

    return EventMeta(
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        tenant_id=tenant_id,
        correlation_id=current_correlation() or new_correlation(),
        causation_id=causation_id,
        producer=producer,
        aggregate_id=aggregate_id,
    )
```

#### Step 19 — Run it, expect PASS

```bash
python -m pytest tests/unit/test_make_meta.py -q
```
Expected: `5 passed`.

#### Step 20 — Run the full unit tier to confirm no regressions, then commit

```bash
python -m pytest tests/unit -q
git add src/vpipe/core/events.py tests/unit/test_make_meta.py
git commit -m "feat(core): make_meta EventMeta factory threading one correlation_id"
```
Expected: all prior unit tests plus the new events/observability/context/make_meta tests pass.


---

### T4: Ports: EventBus + TaskQueue

**Deliverable:** ports import cleanly; `TaskSpec`/`LeasedTask` validate and round-trip (including the `correlation_id` propagation vehicle); the ABCs cannot be instantiated (`EventBus()` / `TaskQueue()` raise `TypeError`).

---

#### 1) Files

| Kind | Path |
|---|---|
| Create | `src/vpipe/core/ports/__init__.py` |
| Create | `src/vpipe/core/ports/event_bus.py` |
| Create | `src/vpipe/core/ports/task_queue.py` |
| Test | `tests/unit/test_ports_taskqueue_models.py` |

---

#### 2) Interfaces

**Consumes** (from T3 — `src/vpipe/core/events.py`, used verbatim):
```python
class DomainEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_type: ClassVar[str]

class EventMeta(BaseModel):
    event_id: UUID          # default uuid4
    event_type: str
    occurred_at: datetime
    tenant_id: UUID
    correlation_id: UUID
    causation_id: UUID | None = None
    producer: str
    aggregate_id: UUID | None = None
    schema_version: int = 1
```

**Consumes** (from T5 — forward reference only, imported under `TYPE_CHECKING`; T5 does not exist yet, so it is a string annotation resolved never at runtime):
```python
class UnitOfWork(Protocol): ...   # src/vpipe/core/ports/repository.py
```

**Produces** (other tasks import these verbatim):
```python
# event_bus.py
EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]

class Subscription(Protocol):
    async def unsubscribe(self) -> None: ...

class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None: ...
    @abstractmethod
    async def subscribe(self, event_type: str, handler: EventHandler, *, group: str = "default") -> Subscription: ...
    async def start(self) -> None: ...   # no-op default
    async def close(self) -> None: ...   # no-op default

# task_queue.py
class TaskStatus(StrEnum):
    PENDING="pending"; LEASED="leased"; SUCCEEDED="succeeded"; FAILED="failed"; DEAD="dead"

class TaskSpec(BaseModel):     # extra="forbid"
    tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None = None; payload: dict = {}; priority: int = 0
    max_retries: int = 5; available_at: datetime | None = None; idempotency_key: str | None = None
    correlation_id: UUID | None = None   # D3: propagation vehicle. The engine sets it on
                                         # DispatchTask (spec.correlation_id = state["correlation_id"]);
                                         # direct enqueues pass current_correlation(). Nullable default so
                                         # reducer/use-case construction stays additive (the engine mutates it).

class LeasedTask(BaseModel):   # extra="forbid"
    id: UUID; tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None; payload: dict; attempt: int; max_retries: int
    idempotency_key: str; correlation_id: UUID   # D3: always concrete on a leased row; the queue fills it
    lease_token: UUID; lease_expires_at: datetime

class TaskQueue(ABC):
    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    @abstractmethod
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]: ...
    @abstractmethod
    async def ack(self, task_id: UUID, lease_token: UUID) -> None: ...
    @abstractmethod
    async def nack(self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None) -> None: ...
    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None: ...  # default deferred
```

> **D3 note on `correlation_id`.** `TaskSpec.correlation_id` is nullable (`UUID | None = None`) because D3 has the engine *mutate* it after the reducer builds the spec (`On DispatchTask, set spec.correlation_id = instance.state["correlation_id"]`) — so the field must be constructible without it, keeping every existing `TaskSpec(...)` call site additive. `LeasedTask.correlation_id` is required `UUID`: a leased row always carries a concrete correlation (the queue fills it from `spec.correlation_id`, or from `current_correlation()`/`new_correlation()` for direct enqueues) so `WorkerRunner._process` can `bind_correlation(leased.correlation_id)`.

---

#### 3) Steps

**Step 1 — Write the failing test.**

Create `tests/unit/test_ports_taskqueue_models.py`:

```python
"""Unit tests for T4 ports: EventBus/TaskQueue ABCs and TaskSpec/LeasedTask models."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus


def test_task_status_values() -> None:
    assert TaskStatus.PENDING == "pending"
    assert TaskStatus.LEASED == "leased"
    assert TaskStatus.SUCCEEDED == "succeeded"
    assert TaskStatus.FAILED == "failed"
    assert TaskStatus.DEAD == "dead"
    assert {s.value for s in TaskStatus} == {
        "pending",
        "leased",
        "succeeded",
        "failed",
        "dead",
    }


def test_taskspec_requires_tenant_and_defaults_hold() -> None:
    spec = TaskSpec(
        tenant_id=uuid4(),
        worker="library_scanner",
        entity_type="movie",
        entity_id="abc",
    )
    assert spec.workflow_id is None
    assert spec.payload == {}
    assert spec.priority == 0
    assert spec.max_retries == 5
    assert spec.available_at is None
    assert spec.idempotency_key is None
    assert spec.correlation_id is None  # D3: nullable default; engine sets it on dispatch


def test_taskspec_accepts_and_mutates_correlation_id() -> None:
    cid = uuid4()
    spec = TaskSpec(
        tenant_id=uuid4(),
        worker="w",
        entity_type="movie",
        entity_id="1",
        correlation_id=cid,
    )
    assert spec.correlation_id == cid
    # the engine mutates it post-construction (D3: DispatchTask sets it from state)
    new = uuid4()
    spec.correlation_id = new
    assert spec.correlation_id == new


def test_taskspec_payload_default_is_not_shared() -> None:
    a = TaskSpec(tenant_id=uuid4(), worker="w", entity_type="movie", entity_id="1")
    b = TaskSpec(tenant_id=uuid4(), worker="w", entity_type="movie", entity_id="2")
    a.payload["k"] = "v"
    assert b.payload == {}


def test_taskspec_missing_tenant_id_raises() -> None:
    with pytest.raises(ValidationError):
        TaskSpec(worker="w", entity_type="movie", entity_id="1")  # type: ignore[call-arg]


def test_taskspec_forbids_extra_fields() -> None:
    with pytest.raises(ValidationError):
        TaskSpec(
            tenant_id=uuid4(),
            worker="w",
            entity_type="movie",
            entity_id="1",
            bogus="x",  # type: ignore[call-arg]
        )


def test_leasedtask_roundtrip() -> None:
    original = LeasedTask(
        id=uuid4(),
        tenant_id=uuid4(),
        worker="clip_discovery",
        entity_type="movie",
        entity_id="movie-1",
        workflow_id="movie:xyz",
        payload={"candidate_spans": [[10.0, 25.0]]},
        attempt=1,
        max_retries=5,
        idempotency_key="idem-1",
        correlation_id=uuid4(),
        lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, 12, 0, tzinfo=timezone.utc),
    )
    dumped = original.model_dump()
    restored = LeasedTask.model_validate(dumped)
    assert restored == original


def test_leasedtask_requires_correlation_id() -> None:
    with pytest.raises(ValidationError):
        LeasedTask(
            id=uuid4(),
            tenant_id=uuid4(),
            worker="clip_discovery",
            entity_type="movie",
            entity_id="movie-1",
            workflow_id=None,
            payload={},
            attempt=1,
            max_retries=5,
            idempotency_key="idem-1",
            lease_token=uuid4(),
            lease_expires_at=datetime(2026, 7, 5, 12, 0, tzinfo=timezone.utc),
        )  # type: ignore[call-arg]


def test_eventbus_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError):
        EventBus()  # type: ignore[abstract]


def test_taskqueue_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError):
        TaskQueue()  # type: ignore[abstract]


def test_eventhandler_and_subscription_are_importable() -> None:
    # Type aliases / protocols must be importable for adapters (T14/T19).
    assert EventHandler is not None
    assert isinstance(Subscription, type)


async def test_eventbus_start_close_defaults_are_noops() -> None:
    class _Bus(EventBus):
        async def publish(self, event, *, meta) -> None:  # noqa: ANN001
            return None

        async def subscribe(self, event_type, handler, *, group="default"):  # noqa: ANN001
            raise NotImplementedError

    bus = _Bus()
    assert await bus.start() is None
    assert await bus.close() is None


async def test_taskqueue_extend_lease_default_raises_not_implemented() -> None:
    from datetime import timedelta as _td

    class _Queue(TaskQueue):
        async def enqueue(self, spec, *, uow=None):  # noqa: ANN001
            return uuid4()

        async def dequeue(self, worker, *, lease, max_tasks=1):  # noqa: ANN001
            return []

        async def ack(self, task_id, lease_token) -> None:  # noqa: ANN001
            return None

        async def nack(self, task_id, lease_token, *, error, retry_in) -> None:  # noqa: ANN001
            return None

    q = _Queue()
    with pytest.raises(NotImplementedError):
        await q.extend_lease(uuid4(), uuid4(), _td(seconds=30))
```

**Step 2 — Run it and see it FAIL.**

```bash
python -m pytest tests/unit/test_ports_taskqueue_models.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.ports.event_bus'` (and `...task_queue`) — collection errors because neither port module exists yet.

**Step 3 — Minimal implementation: the ports package init.**

Create `src/vpipe/core/ports/__init__.py`:

```python
"""Core seam ports — pure ABCs/Protocols with zero infrastructure imports.

Concrete adapters live under ``persistence/``, ``eventbus/``, and ``plugins/``
and are named only in ``composition/``. Nothing in this package may import
SQLAlchemy, FastAPI, Redis, or any concrete adapter.
"""
```

**Step 4 — Minimal implementation: `event_bus.py`.**

Create `src/vpipe/core/ports/event_bus.py`:

```python
"""EventBus port: fan-out of immutable past-tense domain facts.

Publishers never know their subscribers. Handlers subscribed under the same
``group`` compete for each event (exactly one wins); distinct groups each
receive a copy (broadcast). Delivery is at-least-once, so handlers MUST dedupe
on ``meta.event_id``.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Protocol, runtime_checkable

from vpipe.core.events import DomainEvent, EventMeta

EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]
"""Async callback invoked by an adapter for each delivered event."""


@runtime_checkable
class Subscription(Protocol):
    """Handle returned by :meth:`EventBus.subscribe`; cancels delivery."""

    async def unsubscribe(self) -> None:
        """Stop delivering to the associated handler and release resources."""
        ...


class EventBus(ABC):
    """Port for publishing and subscribing to domain events."""

    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        """Publish ``event`` carried by its ``meta`` envelope (at-least-once)."""
        raise NotImplementedError

    @abstractmethod
    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> Subscription:
        """Register ``handler`` for ``event_type`` within a consumer ``group``."""
        raise NotImplementedError

    async def start(self) -> None:
        """Begin consuming from the backend. No-op for in-process adapters."""
        return None

    async def close(self) -> None:
        """Release resources / stop consumers. No-op default."""
        return None
```

**Step 5 — Minimal implementation: `task_queue.py`.**

Create `src/vpipe/core/ports/task_queue.py`:

```python
"""TaskQueue port: durable, leased unit-of-work dispatch that drives workers.

``lease_token`` is a *fencing token*: an ack/nack originating from an
expired-and-reclaimed lease must fail, which prevents double-completion.
``enqueue`` may join the caller's :class:`UnitOfWork` transaction so that
follow-up tasks and aggregate state changes commit atomically. ``correlation_id``
threads one run's id across the task hop (D3): the engine stamps it on dispatch,
the runner rebinds it from the leased row before ``worker.handle``.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

if TYPE_CHECKING:  # pragma: no cover - typing-only, avoids a runtime import cycle
    from vpipe.core.ports.repository import UnitOfWork


class TaskStatus(StrEnum):
    """Lifecycle states of a durable task row."""

    PENDING = "pending"
    LEASED = "leased"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEAD = "dead"


class TaskSpec(BaseModel):
    """Enqueue request. ``entity_*`` are references only; the worker reloads
    authoritative state. ``payload`` carries small non-authoritative hints.

    ``correlation_id`` is the run-correlation propagation vehicle (D3). It is
    nullable so a reducer/use-case can construct the spec without it; the engine
    sets it on ``DispatchTask`` (``spec.correlation_id = state["correlation_id"]``)
    and direct enqueues pass ``current_correlation()``.
    """

    model_config = ConfigDict(extra="forbid")

    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None = None
    payload: dict = Field(default_factory=dict)
    priority: int = 0
    max_retries: int = 5
    available_at: datetime | None = None
    idempotency_key: str | None = None
    correlation_id: UUID | None = None


class LeasedTask(BaseModel):
    """A task claimed by a worker under a fencing ``lease_token``.

    ``correlation_id`` is always concrete on a leased row (the queue fills it at
    enqueue time) so the runner can ``bind_correlation(leased.correlation_id)``.
    """

    model_config = ConfigDict(extra="forbid")

    id: UUID
    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None
    payload: dict
    attempt: int
    max_retries: int
    idempotency_key: str
    correlation_id: UUID
    lease_token: UUID
    lease_expires_at: datetime


class TaskQueue(ABC):
    """Port for enqueueing, leasing, and completing durable tasks."""

    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID:
        """Insert a task (deduped on ``(tenant, idempotency_key)``). When ``uow``
        is given, join its transaction so the write is atomic with state."""
        raise NotImplementedError

    @abstractmethod
    async def dequeue(
        self, worker: str, *, lease: timedelta, max_tasks: int = 1
    ) -> list[LeasedTask]:
        """Atomically claim up to ``max_tasks`` runnable tasks for ``worker``,
        reclaiming expired leases first."""
        raise NotImplementedError

    @abstractmethod
    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        """Mark the task SUCCEEDED. Fails if ``lease_token`` is not the live one."""
        raise NotImplementedError

    @abstractmethod
    async def nack(
        self,
        task_id: UUID,
        lease_token: UUID,
        *,
        error: str,
        retry_in: timedelta | None,
    ) -> None:
        """Requeue after ``retry_in`` (bumping attempt), or dead-letter when
        ``retry_in`` is None and attempts are exhausted. Fencing-checked."""
        raise NotImplementedError

    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
        """Extend a live lease. Optional capability; deferred by default."""
        raise NotImplementedError
```

Note: `TaskSpec.payload` uses `Field(default_factory=dict)` so each instance gets a fresh dict (verified by `test_taskspec_payload_default_is_not_shared`). `correlation_id` is nullable on `TaskSpec` (engine-set on dispatch) but required on `LeasedTask` (a leased row always carries one — verified by `test_leasedtask_requires_correlation_id`). All files are well under 300 lines; no split needed.

**Step 6 — Run tests and see them PASS.**

```bash
python -m pytest tests/unit/test_ports_taskqueue_models.py -q
```
Expected PASS: all 14 tests green (async tests run under `asyncio_mode=auto` from T1's `[tool.pytest.ini_options]`).

**Step 7 — Verify the import boundary still holds.**

```bash
lint-imports
```
Expected: green — `core/ports/*` imports only `vpipe.core.events` (T3) plus stdlib + pydantic, violating no contract (no `contexts`/`workers`/`plugins`/`composition`/`interfaces`/sqlalchemy/fastapi/redis imports).

**Step 8 — Commit.**

```bash
git add src/vpipe/core/ports/__init__.py \
        src/vpipe/core/ports/event_bus.py \
        src/vpipe/core/ports/task_queue.py \
        tests/unit/test_ports_taskqueue_models.py
git commit -m "feat: add EventBus and TaskQueue ports with TaskSpec/LeasedTask models"
```


---

### T5: Ports: WorkflowEngine + Repository/UnitOfWork

**Files:**
- Create: `src/vpipe/core/ports/workflow.py`
- Create: `src/vpipe/core/ports/repository.py`
- Test: `tests/unit/test_ports_workflow.py`

**Interfaces:**

*Consumes (exact signatures from named ledger tasks):*
- From **T4** `src/vpipe/core/ports/task_queue.py`:
  ```python
  class TaskSpec(BaseModel):
      tenant_id: UUID
      worker: str
      entity_type: str
      entity_id: str
      workflow_id: str | None = None
      payload: dict = {}
      priority: int = 0
      max_retries: int = 5
      available_at: datetime | None = None
      idempotency_key: str | None = None
      correlation_id: UUID | None = None
  ```
- From **T2** `src/vpipe/core/tenancy.py`:
  ```python
  @dataclass(frozen=True, slots=True)
  class TenantContext:
      tenant_id: TenantId
  ```
- From **T3** `src/vpipe/core/events.py`:
  ```python
  class DomainEvent(BaseModel): ...        # model_config = ConfigDict(extra="forbid"); event_type: ClassVar[str]
  class EventMeta(BaseModel): ...          # event_id, event_type, occurred_at, tenant_id, correlation_id, causation_id, producer, aggregate_id, schema_version
  ```

*Produces (other tasks — T7 reducer, T15 engine, T13 UoW, T18 use-cases — rely on these verbatim):*
- `workflow.py`:
  ```python
  class WorkflowStatus(StrEnum): RUNNING/COMPLETED/FAILED/CANCELED/TERMINATED
  class WorkflowState(BaseModel): workflow_id:str; tenant_id:UUID; status:WorkflowStatus; current_step:str|None=None; state:dict={}; result:dict|None=None; error:str|None=None
  class DispatchTask(BaseModel): kind:Literal["dispatch"]="dispatch"; spec:TaskSpec
  class Complete(BaseModel): kind:Literal["complete"]="complete"; result:dict={}
  class Fail(BaseModel): kind:Literal["fail"]="fail"; error:str
  Command = Annotated[DispatchTask | Complete | Fail, Field(discriminator="kind")]
  Reducer = Callable[[dict, str, dict], list[Command]]
  class WorkflowEngine(ABC): register(name, reducer)->None; async start(...)->str; async get_state(workflow_id)->WorkflowState; async cancel(workflow_id, *, reason)->None
  ```
- `repository.py`:
  ```python
  T = TypeVar("T")
  class Repository(Protocol[T]): async add/get/update
  class MovieRepository(Repository["Movie"], Protocol): async get_by_source_path(path)->"Movie|None"
  class ClipRepository(Repository["Clip"], Protocol): async list_for_movie(movie_id)->list["Clip"]
  class ProcessedTaskRepository(Protocol): async seen(key)->bool; async mark(key)->None
  class UnitOfWork(Protocol): session (property -> AsyncSession); tenant; movies; clips; processed_tasks; async __aenter__/__aexit__/commit/rollback; add_event(event, meta)
  ```
  > **D5 note.** The `UnitOfWork` Protocol declares a read-only `session` property (typed `AsyncSession`, imported only under `TYPE_CHECKING`). `TaskQueue.enqueue` reads `uow.session` to join the caller's transaction (Sqlite/Postgres queues in T14/T23), and T15's `_SessionBridge` exposes the same attribute. The concrete implementation lands in T13's `SqlAlchemyUnitOfWork` (raises `InvariantViolation` if accessed outside `async with`). Keeping the import `TYPE_CHECKING`-only preserves the port's zero-runtime-SQLAlchemy contract.

---

#### Step 1 — Write the failing test for `workflow.py` (Command union + WorkflowState + ABC)

Create `tests/unit/test_ports_workflow.py`:

```python
"""Unit tests for the WorkflowEngine + Repository/UnitOfWork ports."""
from __future__ import annotations

import inspect
from uuid import uuid4

import pytest
from pydantic import TypeAdapter, ValidationError

from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import (
    Command,
    Complete,
    DispatchTask,
    Fail,
    WorkflowEngine,
    WorkflowState,
    WorkflowStatus,
)

_ADAPTER: TypeAdapter[Command] = TypeAdapter(Command)


def _task_spec() -> TaskSpec:
    return TaskSpec(
        tenant_id=uuid4(),
        worker="library_scanner",
        entity_type="movie",
        entity_id=str(uuid4()),
    )


def test_dispatch_command_parses_by_discriminator() -> None:
    spec = _task_spec()
    cmd = _ADAPTER.validate_python({"kind": "dispatch", "spec": spec.model_dump()})
    assert isinstance(cmd, DispatchTask)
    assert cmd.kind == "dispatch"
    assert cmd.spec.worker == "library_scanner"


def test_complete_command_parses_by_discriminator() -> None:
    cmd = _ADAPTER.validate_python({"kind": "complete", "result": {"clip_ids": ["a"]}})
    assert isinstance(cmd, Complete)
    assert cmd.result == {"clip_ids": ["a"]}


def test_complete_command_result_defaults_to_empty_dict() -> None:
    cmd = _ADAPTER.validate_python({"kind": "complete"})
    assert isinstance(cmd, Complete)
    assert cmd.result == {}


def test_fail_command_parses_by_discriminator() -> None:
    cmd = _ADAPTER.validate_python({"kind": "fail", "error": "boom"})
    assert isinstance(cmd, Fail)
    assert cmd.error == "boom"


def test_unknown_discriminator_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ADAPTER.validate_python({"kind": "nope", "error": "x"})


def test_dispatch_command_round_trips_through_serialization() -> None:
    cmd = DispatchTask(spec=_task_spec())
    dumped = cmd.model_dump()
    restored = _ADAPTER.validate_python(dumped)
    assert isinstance(restored, DispatchTask)
    assert restored.spec.entity_type == "movie"


def test_workflow_state_defaults() -> None:
    tenant_id = uuid4()
    state = WorkflowState(
        workflow_id="movie:1234",
        tenant_id=tenant_id,
        status=WorkflowStatus.RUNNING,
    )
    assert state.current_step is None
    assert state.state == {}
    assert state.result is None
    assert state.error is None
    assert state.status is WorkflowStatus.RUNNING


def test_workflow_status_string_values() -> None:
    assert WorkflowStatus.RUNNING == "running"
    assert WorkflowStatus.COMPLETED == "completed"
    assert WorkflowStatus.FAILED == "failed"
    assert WorkflowStatus.CANCELED == "canceled"
    assert WorkflowStatus.TERMINATED == "terminated"


def test_workflow_engine_abc_not_instantiable() -> None:
    with pytest.raises(TypeError):
        WorkflowEngine()  # type: ignore[abstract]


def test_workflow_engine_abstract_methods_declared() -> None:
    assert WorkflowEngine.__abstractmethods__ == frozenset(
        {"start", "get_state", "cancel"}
    )
    assert inspect.iscoroutinefunction(WorkflowEngine.start)
    assert inspect.iscoroutinefunction(WorkflowEngine.get_state)
    assert inspect.iscoroutinefunction(WorkflowEngine.cancel)
```

#### Step 2 — Run the test, see it FAIL

```bash
python -m pytest tests/unit/test_ports_workflow.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.ports.workflow'` (the module does not exist yet).

#### Step 3 — Implement `src/vpipe/core/ports/workflow.py` (minimal, complete)

```python
"""WorkflowEngine port: control-plane lifecycle surface (never processes media).

Modeled 1:1 on Temporal's ``WorkflowHandle`` so a future Temporal adapter is a
pass-through. The advance-on-result mechanism is deliberately NOT on the port:
the state-machine adapter subscribes to result events and runs a generic
reducer internally.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from enum import StrEnum
from typing import Annotated, Callable, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.ports.task_queue import TaskSpec

__all__ = [
    "WorkflowStatus",
    "WorkflowState",
    "DispatchTask",
    "Complete",
    "Fail",
    "Command",
    "Reducer",
    "WorkflowEngine",
]


class WorkflowStatus(StrEnum):
    """Lifecycle status of a workflow instance. Terminal states are all but RUNNING."""

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"
    TERMINATED = "terminated"


class WorkflowState(BaseModel):
    """Read model of a workflow instance returned by :meth:`WorkflowEngine.get_state`."""

    model_config = ConfigDict(extra="forbid")

    workflow_id: str
    tenant_id: UUID
    status: WorkflowStatus
    current_step: str | None = None
    state: dict = {}  # arbitrary reducer state: branch counters, pending-set (DAG-ready)
    result: dict | None = None
    error: str | None = None


class DispatchTask(BaseModel):
    """Command asking the engine to enqueue ``spec`` (in the advance transaction)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["dispatch"] = "dispatch"
    spec: TaskSpec


class Complete(BaseModel):
    """Command moving the workflow to COMPLETED with ``result``."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["complete"] = "complete"
    result: dict = {}


class Fail(BaseModel):
    """Command moving the workflow to FAILED with ``error``."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["fail"] = "fail"
    error: str


Command = Annotated[DispatchTask | Complete | Fail, Field(discriminator="kind")]

# (state, event_type, payload) -> commands. A LIST return is fan-out capable.
Reducer = Callable[[dict, str, dict], list[Command]]


class WorkflowEngine(ABC):
    """Control-plane lifecycle port. Adapters: StateMachineWorkflowEngine (now),
    TemporalWorkflowEngine / CeleryWorkflowEngine (future, behind this seam)."""

    def register(self, name: str, reducer: Reducer) -> None:
        """Register a named reducer. Concrete engines override to store it.

        Base is a no-op so pure-query adapters need not implement it.
        """
        raise NotImplementedError

    @abstractmethod
    async def start(
        self,
        workflow: str,
        input: dict,
        *,
        workflow_id: str,
        tenant_id: UUID,
        idempotency_key: str | None = None,
    ) -> str:
        """Idempotently start ``workflow`` under ``workflow_id``; returns workflow_id."""

    @abstractmethod
    async def get_state(self, workflow_id: str) -> WorkflowState:
        """Return the current state (folds Temporal query/describe)."""

    @abstractmethod
    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None:
        """Cancel a running workflow."""
```

> Note: `register` is defined as a concrete (non-abstract) method raising `NotImplementedError` so it is not part of `__abstractmethods__` (matching the ledger, where only `start`/`get_state`/`cancel` are `@abstractmethod`). The test asserts exactly `{"start", "get_state", "cancel"}`.

#### Step 4 — Run the test, expect PASS

```bash
python -m pytest tests/unit/test_ports_workflow.py -q
```

Expected PASS: all workflow tests green (`test_dispatch_command_parses_by_discriminator`, `test_complete_command_result_defaults_to_empty_dict`, `test_unknown_discriminator_is_rejected`, `test_workflow_state_defaults`, `test_workflow_engine_abc_not_instantiable`, `test_workflow_engine_abstract_methods_declared`, etc.).

#### Step 5 — Commit workflow port

```bash
git add src/vpipe/core/ports/workflow.py tests/unit/test_ports_workflow.py
git commit -m "feat: add WorkflowEngine port with Command union and WorkflowState"
```

---

#### Step 6 — Append failing tests for `repository.py` (Repository/UnitOfWork protocols)

Add to the end of `tests/unit/test_ports_workflow.py`:

```python
# --- Repository / UnitOfWork port tests --------------------------------------

from typing import get_type_hints
from typing import runtime_checkable  # noqa: E402  (grouped with port import below)

from vpipe.core.ports.repository import (  # noqa: E402
    ClipRepository,
    MovieRepository,
    ProcessedTaskRepository,
    Repository,
    UnitOfWork,
)


def test_repository_is_a_protocol_with_generic_methods() -> None:
    # Protocols are not concrete: they cannot be instantiated as if concrete.
    assert hasattr(Repository, "_is_protocol")
    for method in ("add", "get", "update"):
        assert hasattr(Repository, method)


def test_processed_task_repository_protocol_methods() -> None:
    assert hasattr(ProcessedTaskRepository, "_is_protocol")
    for method in ("seen", "mark"):
        assert hasattr(ProcessedTaskRepository, method)


def test_movie_repository_declares_get_by_source_path() -> None:
    assert hasattr(MovieRepository, "get_by_source_path")


def test_clip_repository_declares_list_for_movie() -> None:
    assert hasattr(ClipRepository, "list_for_movie")


def test_unit_of_work_protocol_surface() -> None:
    assert hasattr(UnitOfWork, "_is_protocol")
    for member in (
        "session",
        "commit",
        "rollback",
        "add_event",
        "__aenter__",
        "__aexit__",
    ):
        assert hasattr(UnitOfWork, member)


def test_fake_unit_of_work_satisfies_protocol_shape() -> None:
    """A structural duck-typed UoW exposes the required attributes."""

    class _FakeUoW:
        def __init__(self) -> None:
            self.tenant = object()
            self.movies = object()
            self.clips = object()
            self.processed_tasks = object()
            self._session = object()
            self._events: list = []

        @property
        def session(self) -> object:
            return self._session

        async def __aenter__(self) -> "_FakeUoW":
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        def add_event(self, event: object, meta: object) -> None:
            self._events.append((event, meta))

    uow = _FakeUoW()
    for attr in ("session", "tenant", "movies", "clips", "processed_tasks"):
        assert hasattr(uow, attr)
    assert callable(uow.commit)
    assert callable(uow.add_event)
```

#### Step 7 — Run repository tests, see them FAIL

```bash
python -m pytest tests/unit/test_ports_workflow.py -q -k "repository or unit_of_work or processed_task"
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.ports.repository'`.

#### Step 8 — Implement `src/vpipe/core/ports/repository.py` (minimal, complete)

```python
"""Repository + UnitOfWork ports: persistence seams as Pydantic-only Protocols.

domain/application depend on these Protocols and NEVER import SQLAlchemy. Repos
``flush()`` only; the UoW owns the single ``commit()`` and stages outbox rows in
the SAME transaction. Repositories are tenant-scoped (the UoW is built with a
``TenantContext``); the SQLAlchemy adapter (T13) enforces ``WHERE tenant_id=:t``
and stamps ``tenant_id`` on ``add``.

Entity types ``Movie`` / ``Clip`` and the ``AsyncSession`` are referenced only
under ``TYPE_CHECKING`` so this core port imports nothing from ``contexts/`` and
carries no hard SQLAlchemy runtime dependency.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, TypeVar, runtime_checkable
from uuid import UUID

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext

if TYPE_CHECKING:  # pragma: no cover - typing only, avoids context/sqlalchemy imports at runtime
    from sqlalchemy.ext.asyncio import AsyncSession

    from vpipe.contexts.clips.domain import Clip
    from vpipe.contexts.movies.domain import Movie

__all__ = [
    "Repository",
    "MovieRepository",
    "ClipRepository",
    "ProcessedTaskRepository",
    "UnitOfWork",
]

T = TypeVar("T")


@runtime_checkable
class Repository(Protocol[T]):
    """Generic aggregate repository. All reads are auto-scoped to the UoW tenant."""

    async def add(self, entity: T) -> T:
        """Persist a new entity, stamping tenant_id from the UoW scope."""
        ...

    async def get(self, id: UUID) -> T | None:
        """Load by id within the current tenant; None if absent."""
        ...

    async def update(self, entity: T) -> T:
        """Persist changes to an existing entity."""
        ...


@runtime_checkable
class MovieRepository(Repository["Movie"], Protocol):
    """Movie aggregate repository."""

    async def get_by_source_path(self, path: str) -> "Movie | None":
        """Load the tenant's movie by source_path; None if absent."""
        ...


@runtime_checkable
class ClipRepository(Repository["Clip"], Protocol):
    """Clip aggregate repository."""

    async def list_for_movie(self, movie_id: UUID) -> list["Clip"]:
        """List all clips for a movie within the current tenant."""
        ...


@runtime_checkable
class ProcessedTaskRepository(Protocol):
    """Dedup marker store used by the WorkerRunner for effectively-once effects."""

    async def seen(self, idempotency_key: str) -> bool:
        """True if a task with this idempotency_key was already processed."""
        ...

    async def mark(self, idempotency_key: str) -> None:
        """Record that a task with this idempotency_key has been processed."""
        ...


@runtime_checkable
class UnitOfWork(Protocol):
    """Transactional boundary holding tenant-scoped repositories + outbox buffer.

    ``commit()`` stages buffered events into the outbox and commits state + outbox
    + follow-ups + dedup marker in ONE atomic transaction.
    """

    tenant: TenantContext
    movies: MovieRepository
    clips: ClipRepository
    processed_tasks: ProcessedTaskRepository

    @property
    def session(self) -> "AsyncSession":
        """The active SQLAlchemy ``AsyncSession`` for this UoW.

        ``TaskQueue.enqueue`` reads this to join the caller's transaction so
        follow-up tasks commit atomically with state (T14/T23). The concrete
        adapter (T13) raises ``InvariantViolation`` if accessed outside
        ``async with``.
        """
        ...

    async def __aenter__(self) -> "UnitOfWork":
        ...

    async def __aexit__(self, *exc: object) -> None:
        ...

    async def commit(self) -> None:
        """stage_outbox(buffered events) then session.commit() — one atomic write."""
        ...

    async def rollback(self) -> None:
        """Discard the outbox buffer and the session state."""
        ...

    def add_event(self, event: DomainEvent, meta: EventMeta) -> None:
        """Buffer an event for the outbox (tenant carried on meta)."""
        ...
```

> The `runtime_checkable` decorator plus the `TYPE_CHECKING`-guarded `Movie`/`Clip`/`AsyncSession` imports keep this port free of any `contexts/` import and of a SQLAlchemy runtime dependency, satisfying the import-linter contract (core independent of contexts, no framework in ports). The unused-at-runtime `runtime_checkable` re-import in the test file is imported from `typing`, not from this module.

#### Step 9 — Run the full test file, expect PASS

```bash
python -m pytest tests/unit/test_ports_workflow.py -q
```

Expected PASS: all workflow + repository/UoW tests green (including `test_unit_of_work_protocol_surface` asserting the `session` member is present).

#### Step 10 — Verify import boundaries stay green

```bash
lint-imports
```

Expected PASS: `core` still imports nothing from `contexts/`/`workers/`/`plugins/`/`composition/`/`interfaces/` and no SQLAlchemy at runtime (the `Movie`/`Clip`/`AsyncSession` references are `TYPE_CHECKING`-only).

#### Step 11 — Commit repository port

```bash
git add src/vpipe/core/ports/repository.py tests/unit/test_ports_workflow.py
git commit -m "feat: add Repository and UnitOfWork ports as tenant-scoped protocols"
```


---

### T6: Ports: PluginRegistry + StorageProvider

**Deliverable:** `plugins.py` + `storage.py` ports import cleanly; `ObjectRef` is immutable + hashable; the ABCs cannot be instantiated; `ProviderKind` carries the six provider kinds. No infra imports — this is a pure seam file (only stdlib + pydantic + `abc`).

#### 1) Files

| Action | Path |
|--------|------|
| Create | `src/vpipe/core/ports/plugins.py` |
| Create | `src/vpipe/core/ports/storage.py` |
| Test   | `tests/unit/test_ports_plugins.py` |

> `src/vpipe/core/ports/__init__.py` already exists (created in T4). Do **not** recreate it. These two modules stand alone and are imported by name (`from vpipe.core.ports.storage import StorageProvider`), so no re-export edit to `__init__.py` is required.

#### 2) Interfaces

**Consumes:** *(none — T6 depends only on stdlib, `abc`, and `pydantic`; per the architecture invariant `core/` imports nothing from contexts/workers/plugins/composition/interfaces, and this file imports nothing from other core modules either.)*

**Produces** (other tasks — T17 registry/resolver/local_fs, T18 workers, T20 composition — rely on these VERBATIM):

`src/vpipe/core/ports/plugins.py`:
```python
class ProviderKind(StrEnum):
    STORAGE = "storage"; LLM = "llm"; STT = "stt"
    VIDEO = "video"; PUBLISHING = "publishing"; MUSIC = "music"

class PluginFactory(ABC):
    kind: ClassVar[ProviderKind]
    name: ClassVar[str]
    config_model: ClassVar[type[BaseModel]]
    @abstractmethod
    def create(self, config: BaseModel) -> object: ...

class PluginRegistry(ABC):
    @abstractmethod
    def register(self, factory: PluginFactory) -> None: ...
    @abstractmethod
    def get(self, kind: ProviderKind, name: str) -> object: ...

class ProviderResolver(ABC):
    @abstractmethod
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object: ...
    #  name=None -> profile/tenant default provider for that kind
```

`src/vpipe/core/ports/storage.py`:
```python
@dataclass(frozen=True, slots=True)
class ObjectRef:
    bucket: str
    key: str            # opaque, tenant-scoped blob key (NOT a business path)

@dataclass(frozen=True, slots=True)
class ObjectStat:
    size: int
    etag: str
    content_type: str | None

class StorageProvider(ABC):
    @abstractmethod
    async def put(self, ref: ObjectRef, data: AsyncIterator[bytes] | bytes, *,
                  content_type: str | None = None) -> ObjectStat: ...
    @abstractmethod
    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]: ...
    @abstractmethod
    async def stat(self, ref: ObjectRef) -> ObjectStat: ...
    @abstractmethod
    async def exists(self, ref: ObjectRef) -> bool: ...
    @abstractmethod
    async def delete(self, ref: ObjectRef) -> None: ...
    @abstractmethod
    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str: ...
```

---

#### Step 1 — Write the failing test for the storage value objects

Create `tests/unit/test_ports_plugins.py` with the storage-VO tests first (we will grow the same file across steps).

```python
"""Unit tests for the plugin and storage capability ports (T6).

These ports are pure seams: no infra imports, ABCs are not instantiable,
value objects are frozen + hashable.
"""
from __future__ import annotations

import inspect

import pytest


def test_object_ref_frozen_and_hashable() -> None:
    from vpipe.core.ports.storage import ObjectRef

    ref = ObjectRef(bucket="media", key="t/abc/movie.mp4")
    assert ref.bucket == "media"
    assert ref.key == "t/abc/movie.mp4"

    # frozen: attribute assignment must raise
    with pytest.raises(Exception):  # dataclasses raises FrozenInstanceError
        ref.bucket = "other"  # type: ignore[misc]

    # hashable + value equality (slots=True, frozen=True)
    assert hash(ref) == hash(ObjectRef(bucket="media", key="t/abc/movie.mp4"))
    assert ref == ObjectRef(bucket="media", key="t/abc/movie.mp4")
    assert ref != ObjectRef(bucket="media", key="other")
    assert {ref, ObjectRef(bucket="media", key="t/abc/movie.mp4")} == {ref}


def test_object_ref_has_slots() -> None:
    from vpipe.core.ports.storage import ObjectRef

    ref = ObjectRef(bucket="b", key="k")
    # slots=True -> no per-instance __dict__, cannot set undeclared attrs
    assert not hasattr(ref, "__dict__")
    with pytest.raises(AttributeError):
        ref.extra = "nope"  # type: ignore[attr-defined]


def test_object_stat_frozen_and_optional_content_type() -> None:
    from vpipe.core.ports.storage import ObjectStat

    stat = ObjectStat(size=123, etag="deadbeef", content_type=None)
    assert stat.size == 123
    assert stat.etag == "deadbeef"
    assert stat.content_type is None

    with pytest.raises(Exception):
        stat.size = 999  # type: ignore[misc]

    assert stat == ObjectStat(size=123, etag="deadbeef", content_type=None)
```

#### Step 2 — Run the test, watch it FAIL

```bash
python -m pytest tests/unit/test_ports_plugins.py -q
```

Expected: **FAIL** — collection error `ModuleNotFoundError: No module named 'vpipe.core.ports.storage'` (the module does not exist yet).

#### Step 3 — Implement `storage.py` (minimal, complete)

Create `src/vpipe/core/ports/storage.py`:

```python
"""Storage capability port (T6).

The StorageProvider port is deliberately shaped against the *hardest* real
adapter (MinIO: streaming put/get + presigned URLs), not the local-FS stub,
so that no breaking port change is forced when the realistic adapter lands.

``ObjectRef.key`` is an OPAQUE, tenant-scoped blob key carrying no business
meaning; tenant scoping (the ``t/{tenant_id}/`` prefix) is applied by the
ProviderResolver, not here. This module imports NOTHING from infrastructure.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ObjectRef:
    """Immutable, hashable reference to a stored object.

    Attributes:
        bucket: The storage bucket / namespace.
        key: Opaque, tenant-scoped blob key. NOT a business path.
    """

    bucket: str
    key: str


@dataclass(frozen=True, slots=True)
class ObjectStat:
    """Metadata about a stored object.

    Attributes:
        size: Object size in bytes.
        etag: Provider-supplied entity tag / content hash.
        content_type: MIME type if known, else None.
    """

    size: int
    etag: str
    content_type: str | None


class StorageProvider(ABC):
    """Port for durable object storage.

    Adapters: LocalFsStorageProvider (local, T17), MinioStorageProvider
    (docker, T23). Business logic depends only on this ABC.
    """

    @abstractmethod
    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        """Store ``data`` at ``ref``; return the resulting object metadata."""

    @abstractmethod
    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        """Stream the bytes stored at ``ref``."""

    @abstractmethod
    async def stat(self, ref: ObjectRef) -> ObjectStat:
        """Return metadata for the object at ``ref``."""

    @abstractmethod
    async def exists(self, ref: ObjectRef) -> bool:
        """Return True if an object exists at ``ref``."""

    @abstractmethod
    async def delete(self, ref: ObjectRef) -> None:
        """Delete the object at ``ref`` (idempotent: no error if absent)."""

    @abstractmethod
    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        """Return a time-limited pre-signed URL granting GET access to ``ref``."""
```

#### Step 4 — Run the storage tests, watch them PASS

```bash
python -m pytest tests/unit/test_ports_plugins.py -q
```

Expected: **PASS** — 3 passed.

#### Step 5 — Add the failing test for `StorageProvider` non-instantiability

Append to `tests/unit/test_ports_plugins.py`:

```python
def test_storage_provider_is_abstract() -> None:
    from vpipe.core.ports.storage import StorageProvider

    assert inspect.isabstract(StorageProvider)
    with pytest.raises(TypeError):
        StorageProvider()  # type: ignore[abstract]


def test_storage_provider_abstract_method_set() -> None:
    from vpipe.core.ports.storage import StorageProvider

    assert StorageProvider.__abstractmethods__ == frozenset(
        {"put", "get", "stat", "exists", "delete", "presign_get"}
    )
```

#### Step 6 — Run, watch it PASS

```bash
python -m pytest tests/unit/test_ports_plugins.py -q
```

Expected: **PASS** — 5 passed. (`storage.py` from Step 3 already satisfies these; the two new tests lock the abstract surface so later edits can't silently drop `@abstractmethod`.)

#### Step 7 — Write the failing test for `plugins.py`

Append to `tests/unit/test_ports_plugins.py`:

```python
def test_provider_kind_values() -> None:
    from vpipe.core.ports.plugins import ProviderKind

    assert ProviderKind.STORAGE.value == "storage"
    assert ProviderKind.LLM.value == "llm"
    assert ProviderKind.STT.value == "stt"
    assert ProviderKind.VIDEO.value == "video"
    assert ProviderKind.PUBLISHING.value == "publishing"
    assert ProviderKind.MUSIC.value == "music"
    assert {k.value for k in ProviderKind} == {
        "storage", "llm", "stt", "video", "publishing", "music"
    }
    # StrEnum: member compares equal to its string value
    assert ProviderKind.STORAGE == "storage"


def test_plugin_factory_is_abstract() -> None:
    from vpipe.core.ports.plugins import PluginFactory

    assert inspect.isabstract(PluginFactory)
    with pytest.raises(TypeError):
        PluginFactory()  # type: ignore[abstract]
    assert "create" in PluginFactory.__abstractmethods__


def test_plugin_registry_is_abstract() -> None:
    from vpipe.core.ports.plugins import PluginRegistry

    assert inspect.isabstract(PluginRegistry)
    with pytest.raises(TypeError):
        PluginRegistry()  # type: ignore[abstract]
    assert PluginRegistry.__abstractmethods__ == frozenset({"register", "get"})


def test_provider_resolver_is_abstract() -> None:
    from vpipe.core.ports.plugins import ProviderResolver

    assert inspect.isabstract(ProviderResolver)
    with pytest.raises(TypeError):
        ProviderResolver()  # type: ignore[abstract]
    assert ProviderResolver.__abstractmethods__ == frozenset({"resolve"})


def test_concrete_plugin_factory_can_subclass() -> None:
    """A well-formed concrete factory declaring all ClassVars is instantiable."""
    from pydantic import BaseModel

    from vpipe.core.ports.plugins import PluginFactory, ProviderKind

    class _FakeConfig(BaseModel):
        root: str

    class _FakeFactory(PluginFactory):
        kind = ProviderKind.STORAGE
        name = "fake"
        config_model = _FakeConfig

        def create(self, config: BaseModel) -> object:
            return ("created", config)

    factory = _FakeFactory()
    assert factory.kind is ProviderKind.STORAGE
    assert factory.name == "fake"
    assert factory.config_model is _FakeConfig
    assert factory.create(_FakeConfig(root="/data")) == (
        "created", _FakeConfig(root="/data")
    )
```

#### Step 8 — Run the test, watch it FAIL

```bash
python -m pytest tests/unit/test_ports_plugins.py -q
```

Expected: **FAIL** — the 5 storage tests still pass, but the 5 new tests error with `ModuleNotFoundError: No module named 'vpipe.core.ports.plugins'`.

#### Step 9 — Implement `plugins.py` (minimal, complete)

Create `src/vpipe/core/ports/plugins.py`:

```python
"""Plugin registry + provider resolution ports (T6).

Three layers:
  * ``PluginFactory``  — knows how to build one concrete provider from config.
  * ``PluginRegistry`` — maps ``(kind, name) -> factory``; touched only by the
    composition root.
  * ``ProviderResolver`` — picks the provider port for a given tenant/channel
    config; ``name=None`` selects the profile/tenant default for that kind.

Only ``StorageProvider`` (see ``storage.py``) is built in this increment; the
other five kinds are named in ``ProviderKind`` and get their ABCs in the
increment that needs them. This module imports NOTHING from infrastructure.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from enum import StrEnum
from typing import ClassVar

from pydantic import BaseModel


class ProviderKind(StrEnum):
    """The categories of external capability a provider can supply."""

    STORAGE = "storage"
    LLM = "llm"
    STT = "stt"
    VIDEO = "video"
    PUBLISHING = "publishing"
    MUSIC = "music"


class PluginFactory(ABC):
    """Builds one concrete provider instance from a validated config.

    Concrete factories declare the three ClassVars and implement ``create``.
    ``name`` is unique within ``kind`` (e.g. ``"minio"`` for STORAGE).
    """

    kind: ClassVar[ProviderKind]
    name: ClassVar[str]
    config_model: ClassVar[type[BaseModel]]

    @abstractmethod
    def create(self, config: BaseModel) -> object:
        """Instantiate the provider from a ``config_model`` instance."""


class PluginRegistry(ABC):
    """Registry mapping ``(kind, name) -> PluginFactory``.

    Populated in the composition root; never imported by business logic.
    """

    @abstractmethod
    def register(self, factory: PluginFactory) -> None:
        """Register ``factory`` under its ``(kind, name)``."""

    @abstractmethod
    def get(self, kind: ProviderKind, name: str) -> object:
        """Return the built provider for ``(kind, name)``.

        Raises:
            ProviderNotFound: if no factory is registered for ``(kind, name)``.
        """


class ProviderResolver(ABC):
    """Selects the provider port for a given tenant/channel config."""

    @abstractmethod
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        """Return the provider for ``kind``.

        Args:
            kind: The capability category to resolve.
            name: Provider name, or ``None`` to use the profile/tenant default.
        """
```

#### Step 10 — Run the full test file, watch it PASS

```bash
python -m pytest tests/unit/test_ports_plugins.py -q
```

Expected: **PASS** — 10 passed.

#### Step 11 — Verify import-linter contracts still hold

These ports live in `core/` and import only stdlib + pydantic, so the boundary gate must stay green.

```bash
lint-imports
```

Expected: **PASS** — all contracts kept (core imports nothing from contexts/workers/plugins/composition/interfaces).

#### Step 12 — Commit

```bash
git add src/vpipe/core/ports/plugins.py src/vpipe/core/ports/storage.py tests/unit/test_ports_plugins.py
git commit -m "feat: add PluginRegistry, ProviderResolver, and StorageProvider ports"
```

---

### T7: Pipeline config + generic DAG-ready reducer

**Deliverable:** a data-driven `PipelineConfig` (ordered stages) plus a generic `build_reducer(config) -> Reducer` that advances a linear chain, fans out one event into N `DispatchTask`s, and **joins the terminal stage on a candidate-span count** — proving the workflow seam is DAG-ready before any real reducer is written. Plus `load_pipeline(path)` (YAML).

#### 1. Files

- **Create:** `src/vpipe/core/pipeline.py`
- **Test:** `tests/unit/test_pipeline_reducer.py`
- **Modify:** none

This module lives in `core/`, so it may import only `core/*` + stdlib + pydantic + pyyaml (respects the architecture invariant: no sqlalchemy/fastapi/redis, no `contexts/`).

#### 2. Interfaces

**Consumes** (exact signatures from the named ledger tasks — do not redefine, import them):

From **T5** `src/vpipe/core/ports/workflow.py`:
```python
class DispatchTask(BaseModel):
    kind: Literal["dispatch"] = "dispatch"
    spec: TaskSpec

class Complete(BaseModel):
    kind: Literal["complete"] = "complete"
    result: dict = {}

class Fail(BaseModel):
    kind: Literal["fail"] = "fail"
    error: str

Command = Annotated[DispatchTask | Complete | Fail, Field(discriminator="kind")]
Reducer = Callable[[dict, str, dict], list[Command]]   # (state, event_type, payload) -> commands
```

From **T4** `src/vpipe/core/ports/task_queue.py`:
```python
class TaskSpec(BaseModel):
    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None = None
    payload: dict = {}
    priority: int = 0
    max_retries: int = 5
    available_at: datetime | None = None
    idempotency_key: str | None = None
    correlation_id: UUID          # D3: propagation vehicle; default = current_correlation() or new_correlation()
```
The reducer never sets `correlation_id` explicitly: the constructed `TaskSpec` picks it up from its default, and the engine overwrites it from `instance.state["correlation_id"]` on every `DispatchTask` (D3, see T15). This keeps the reducer correlation-agnostic.

From **T2** `src/vpipe/core/errors.py`: `class InvariantViolation(VpipeError)`.
From **T3** `src/vpipe/core/observability.py`: `get_logger(name) -> structlog.BoundLogger`.

**Produces** (other tasks — T15 engine, T20 composition — rely on these exact names/signatures):
```python
class PipelineStage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    worker: str
    on_event: str                 # result event that completes this stage
    fan_out: bool = False
    join_count_from: str | None = None   # D4: name of the list in the PRIOR stage's payload to join on

class PipelineConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    trigger_event: str
    stages: list[PipelineStage]   # ordered, non-empty

def build_reducer(config: PipelineConfig) -> Reducer:
    """(state, event_type, payload) -> list[Command]. Mutates `state` in place
    (current_stage_index + pending counter + join counters) and returns commands."""

def load_pipeline(path: str | Path) -> PipelineConfig:
    """Parse a YAML pipeline definition into a validated PipelineConfig."""
```

**Reducer state contract** (the dict the engine persists and hands back each call): the engine seeds it at `start()` with `tenant_id` (str), `entity_type` (str), `entity_id` (str), `workflow_id` (str|None), and `correlation_id` (str, D3). The reducer additionally manages `current_stage_index` (int, `-1`/absent before start), `pending` (int, remaining fan-out branches for the current stage), and — for a join stage — `_join_expected` (int) and `_join_ids` (list[str]).

**Reducer semantics:** `trigger_event` (only when not yet started) → dispatch stage 0; a stage's `on_event` → advance to next stage (dispatch) or `Complete(result=payload)` if it was the last stage; a `fan_out` stage emits one `DispatchTask` per list item in the payload and only advances once all N branches have reported; a **join stage** (`join_count_from` set) seeds `_join_expected`/`_join_ids` when advanced *into* (from the prior stage's payload) and, on each of *its own* `on_event`s, appends `payload["clip_id"]` and only `Complete`s once `len(_join_ids) == _join_expected` (otherwise stays and waits); any other event → `[]`.

---

#### Cycle 1 — models + linear reducer

**Step 1 — write the failing test (linear chain + models).** Create `tests/unit/test_pipeline_reducer.py`:

```python
"""Unit tests for the config-driven pipeline reducer (no infra)."""

from __future__ import annotations

from vpipe.core.pipeline import (
    PipelineConfig,
    PipelineStage,
    build_reducer,
)
from vpipe.core.ports.workflow import Complete, DispatchTask

TENANT = "11111111-1111-1111-1111-111111111111"


def _linear_config() -> PipelineConfig:
    return PipelineConfig(
        name="clip_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="scan", worker="library_scanner", on_event="movie.scanned"
            ),
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover", worker="clip_discovery", on_event="clip.discovered"
            ),
        ],
    )


def _state() -> dict:
    return {
        "tenant_id": TENANT,
        "entity_type": "movie",
        "entity_id": "abc",
        "workflow_id": "movie:abc",
    }


def test_trigger_dispatches_first_stage() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    cmds = reduce(state, "movie.added", {"movie_id": "abc"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "library_scanner"
    assert cmds[0].spec.entity_id == "abc"
    assert str(cmds[0].spec.tenant_id) == TENANT
    assert state["current_stage_index"] == 0


def test_stage_event_advances_to_next() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    cmds = reduce(state, "movie.scanned", {"movie_id": "abc", "duration": 120.0})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "movie_analysis"
    assert state["current_stage_index"] == 1


def test_last_stage_event_completes() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    reduce(state, "movie.added", {})
    reduce(state, "movie.scanned", {})
    reduce(state, "movie.analyzed", {})
    cmds = reduce(state, "clip.discovered", {"clip_id": "c1"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_id": "c1"}


def test_unknown_event_returns_empty() -> None:
    reduce = build_reducer(_linear_config())
    # before the trigger has fired
    assert reduce(_state(), "some.noise", {}) == []
    # after the pipeline has started
    state = _state()
    reduce(state, "movie.added", {})
    assert reduce(state, "some.random.event", {}) == []
```

**Step 2 — run it, see it FAIL.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.pipeline'` (the module does not exist yet).

**Step 3 — minimal implementation (linear only).** Create `src/vpipe/core/pipeline.py`:

```python
"""Config-driven pipeline definitions and a generic, DAG-ready reducer.

A :class:`PipelineConfig` is an ordered list of stages. :func:`build_reducer`
turns it into a :data:`~vpipe.core.ports.workflow.Reducer` — a pure function
``(state, event_type, payload) -> list[Command]`` that the workflow engine runs
inside its advance transaction. Returning a *list* of commands is what makes the
seam DAG-ready: a single event can fan out into N dispatched tasks, and a
terminal stage can *join* on a count of result events before completing.
"""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Command, Complete, DispatchTask, Reducer

# Reducer-managed keys inside the engine-persisted ``state`` dict.
_STAGE_INDEX = "current_stage_index"
_PENDING = "pending"


class PipelineStage(BaseModel):
    """One ordered step of a pipeline."""

    model_config = ConfigDict(extra="forbid")

    name: str
    worker: str
    on_event: str  # the result event that completes this stage
    fan_out: bool = False
    join_count_from: str | None = None  # D4: list key in the PRIOR stage's payload


class PipelineConfig(BaseModel):
    """An ordered pipeline definition (loadable from YAML)."""

    model_config = ConfigDict(extra="forbid")

    name: str
    trigger_event: str
    stages: list[PipelineStage] = Field(min_length=1)


def build_reducer(config: PipelineConfig) -> Reducer:
    """Return a reducer that advances `config`'s stages.

    The returned callable mutates `state` in place (``current_stage_index`` and
    ``pending``) and returns the commands the engine must execute.
    """

    stages = config.stages

    def _dispatch(state: dict, index: int, payload: dict) -> list[Command]:
        stage = stages[index]
        state[_STAGE_INDEX] = index
        state[_PENDING] = 1
        spec = TaskSpec(
            tenant_id=UUID(str(state["tenant_id"])),
            worker=stage.worker,
            entity_type=state["entity_type"],
            entity_id=state["entity_id"],
            workflow_id=state.get("workflow_id"),
            payload=dict(payload),
        )
        return [DispatchTask(spec=spec)]

    def reduce(state: dict, event_type: str, payload: dict) -> list[Command]:
        index = int(state.get(_STAGE_INDEX, -1))
        # 1. Not started yet: only the trigger event starts stage 0.
        if index < 0:
            if event_type == config.trigger_event:
                return _dispatch(state, 0, payload)
            return []
        # 2. Already terminal.
        if index >= len(stages):
            return []
        # 3. Only the current stage's completion event advances the pipeline.
        current = stages[index]
        if event_type != current.on_event:
            return []
        # 4. Advance to the next stage, or complete on the last one.
        next_index = index + 1
        if next_index >= len(stages):
            state[_STAGE_INDEX] = next_index
            return [Complete(result=dict(payload))]
        return _dispatch(state, next_index, payload)

    return reduce
```

**Step 4 — run tests, see them PASS.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q
```
Expected: `4 passed`.

**Step 5 — commit.**
```bash
git add src/vpipe/core/pipeline.py tests/unit/test_pipeline_reducer.py
git commit -m "feat(pipeline): PipelineConfig + linear stage-advancing reducer"
```

---

#### Cycle 2 — fan-out (one event → N DispatchTask)

**Step 6 — add the failing fan-out tests.** Append to `tests/unit/test_pipeline_reducer.py`:

```python
def _fanout_config() -> PipelineConfig:
    return PipelineConfig(
        name="fanout_pipeline",
        trigger_event="movie.analyzed",
        stages=[
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                fan_out=True,
            ),
            PipelineStage(
                name="publish", worker="publisher", on_event="clip.published"
            ),
        ],
    )


def test_fan_out_emits_one_task_per_item() -> None:
    reduce = build_reducer(_fanout_config())
    state = _state()
    spans = [[10.0, 25.0], [60.0, 78.0], [90.0, 120.0]]
    cmds = reduce(state, "movie.analyzed", {"candidate_spans": spans})
    assert len(cmds) == len(spans)
    assert all(isinstance(c, DispatchTask) for c in cmds)
    assert [c.spec.payload["item"] for c in cmds] == spans
    assert state["pending"] == len(spans)


def test_fan_out_waits_for_all_branches() -> None:
    reduce = build_reducer(_fanout_config())
    state = _state()
    spans = [[10.0, 25.0], [60.0, 78.0]]
    reduce(state, "movie.analyzed", {"candidate_spans": spans})
    # First branch completes: still pending, no advance.
    assert reduce(state, "clip.discovered", {"clip_id": "c1"}) == []
    assert state["pending"] == 1
    # Second (last) branch completes: advance to next stage.
    cmds = reduce(state, "clip.discovered", {"clip_id": "c2"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "publisher"
```

**Step 7 — run it, see it FAIL.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q -k fan_out
```
Expected FAIL: `test_fan_out_emits_one_task_per_item` gets `len(cmds) == 1` (the current `_dispatch` ignores `fan_out` and emits a single task) → `assert 1 == 3`; and `test_fan_out_waits_for_all_branches` advances on the first `clip.discovered` instead of returning `[]`.

**Step 8 — extend the implementation with the fan-out branch.** In `src/vpipe/core/pipeline.py`, add the error import at the top of the import block:

```python
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Command, Complete, DispatchTask, Reducer
```

Add a module-level helper directly above `build_reducer`:

```python
def _first_list(payload: dict) -> list:
    """Return the first list-valued entry in `payload` for a fan-out stage."""
    for value in payload.values():
        if isinstance(value, list):
            return value
    raise InvariantViolation(
        "fan_out stage requires a list-valued item in the event payload"
    )
```

Replace the `_dispatch` inner function so a `fan_out` stage emits one task per item:

```python
    def _dispatch(state: dict, index: int, payload: dict) -> list[Command]:
        stage = stages[index]
        state[_STAGE_INDEX] = index
        base = {
            "tenant_id": UUID(str(state["tenant_id"])),
            "worker": stage.worker,
            "entity_type": state["entity_type"],
            "entity_id": state["entity_id"],
            "workflow_id": state.get("workflow_id"),
        }
        if stage.fan_out:
            items = _first_list(payload)
            state[_PENDING] = len(items)
            return [
                DispatchTask(spec=TaskSpec(**base, payload={"item": item}))
                for item in items
            ]
        state[_PENDING] = 1
        return [DispatchTask(spec=TaskSpec(**base, payload=dict(payload)))]
```

Add the pending-counter guard inside `reduce`, immediately after the `if event_type != current.on_event: return []` block and before computing `next_index`:

```python
        # A fan-out stage advances only once every branch has reported.
        if current.fan_out:
            state[_PENDING] = int(state.get(_PENDING, 1)) - 1
            if state[_PENDING] > 0:
                return []
```

**Step 9 — run tests, see them PASS.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q
```
Expected: `6 passed` (the 4 linear tests still pass; a single non-fan-out dispatch now routes through the shared `base` dict).

**Step 10 — commit.**
```bash
git add src/vpipe/core/pipeline.py tests/unit/test_pipeline_reducer.py
git commit -m "feat(pipeline): fan-out reducer emits N DispatchTask and joins on pending counter"
```

---

#### Cycle 2b — join-to-complete on a candidate-span count (D4)

The terminal `discover` stage of the real `clip_pipeline` is not a fan-out (one `clip_discovery` task emits all clips); instead it must **wait for N `clip.discovered` events** — one per candidate span — and then `Complete(result={"clip_ids": [...]})`. This is the join seam the workflow engine advertises as DAG-ready, and it is what makes T22's `len(state.result["clip_ids"]) == 2` satisfiable.

**Step J1 — add the failing join test.** Append to `tests/unit/test_pipeline_reducer.py`:

```python
def _join_config() -> PipelineConfig:
    return PipelineConfig(
        name="clip_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="scan", worker="library_scanner", on_event="movie.scanned"
            ),
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                join_count_from="candidate_spans",
            ),
        ],
    )


def test_join_stage_seeds_expected_from_prior_payload() -> None:
    reduce = build_reducer(_join_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(state, "movie.scanned", {"movie_id": "abc"})
    # Advancing INTO the join stage reads candidate_spans from movie.analyzed.
    cmds = reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "clip_discovery"
    assert state["_join_expected"] == 2
    assert state["_join_ids"] == []


def test_join_stays_until_last_clip_then_completes() -> None:
    reduce = build_reducer(_join_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(state, "movie.scanned", {"movie_id": "abc"})
    reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    # N-1 (== 1) clip.discovered: stay in the stage, emit nothing.
    assert reduce(state, "clip.discovered", {"movie_id": "abc", "clip_id": "c1"}) == []
    assert state["_join_ids"] == ["c1"]
    # Nth (== 2) clip.discovered: Complete with all collected clip ids.
    cmds = reduce(state, "clip.discovered", {"movie_id": "abc", "clip_id": "c2"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_ids": ["c1", "c2"]}
    assert len(cmds[0].result["clip_ids"]) == 2
```

**Step J2 — run it, see it FAIL.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q -k join
```
Expected FAIL: advancing into `discover` does not seed `_join_expected`/`_join_ids` (KeyError on `state["_join_expected"]`), and the first `clip.discovered` `Complete`s immediately with `result={"clip_id": "c1"}` (the linear last-stage path) instead of returning `[]`.

**Step J3 — implement the join branch.** In `src/vpipe/core/pipeline.py`, add the two join keys next to the other reducer-managed keys:

```python
_STAGE_INDEX = "current_stage_index"
_PENDING = "pending"
_JOIN_EXPECTED = "_join_expected"
_JOIN_IDS = "_join_ids"
```

Extend `_dispatch` so advancing *into* a join stage seeds the counters from the incoming (prior-stage) payload — add this block immediately after `state[_STAGE_INDEX] = index` and before the `base = {...}` dict:

```python
        # Advancing INTO a join stage: seed the counters from the PRIOR stage's
        # payload (e.g. movie.analyzed.candidate_spans), then dispatch this stage.
        if stage.join_count_from is not None:
            items = payload.get(stage.join_count_from) or []
            state[_JOIN_EXPECTED] = len(items)
            state[_JOIN_IDS] = []
```

Add the join branch inside `reduce`, immediately after the `if event_type != current.on_event: return []` block and BEFORE the fan-out guard:

```python
        # A join stage stays put, collecting clip ids, until it has them all.
        if current.join_count_from is not None:
            join_ids = list(state.get(_JOIN_IDS, []))
            join_ids.append(payload["clip_id"])
            state[_JOIN_IDS] = join_ids
            if len(join_ids) >= int(state.get(_JOIN_EXPECTED, 0)):
                state[_STAGE_INDEX] = index + 1
                return [Complete(result={"clip_ids": join_ids})]
            return []
```

For clarity, the final `_dispatch` and `reduce` read:

```python
    def _dispatch(state: dict, index: int, payload: dict) -> list[Command]:
        stage = stages[index]
        state[_STAGE_INDEX] = index
        # Advancing INTO a join stage: seed the counters from the PRIOR stage's
        # payload (e.g. movie.analyzed.candidate_spans), then dispatch this stage.
        if stage.join_count_from is not None:
            items = payload.get(stage.join_count_from) or []
            state[_JOIN_EXPECTED] = len(items)
            state[_JOIN_IDS] = []
        base = {
            "tenant_id": UUID(str(state["tenant_id"])),
            "worker": stage.worker,
            "entity_type": state["entity_type"],
            "entity_id": state["entity_id"],
            "workflow_id": state.get("workflow_id"),
        }
        if stage.fan_out:
            items = _first_list(payload)
            state[_PENDING] = len(items)
            return [
                DispatchTask(spec=TaskSpec(**base, payload={"item": item}))
                for item in items
            ]
        state[_PENDING] = 1
        return [DispatchTask(spec=TaskSpec(**base, payload=dict(payload)))]

    def reduce(state: dict, event_type: str, payload: dict) -> list[Command]:
        index = int(state.get(_STAGE_INDEX, -1))
        # 1. Not started yet: only the trigger event starts stage 0.
        if index < 0:
            if event_type == config.trigger_event:
                return _dispatch(state, 0, payload)
            return []
        # 2. Already terminal.
        if index >= len(stages):
            return []
        # 3. Only the current stage's completion event advances the pipeline.
        current = stages[index]
        if event_type != current.on_event:
            return []
        # 4a. A join stage stays put, collecting clip ids, until it has them all.
        if current.join_count_from is not None:
            join_ids = list(state.get(_JOIN_IDS, []))
            join_ids.append(payload["clip_id"])
            state[_JOIN_IDS] = join_ids
            if len(join_ids) >= int(state.get(_JOIN_EXPECTED, 0)):
                state[_STAGE_INDEX] = index + 1
                return [Complete(result={"clip_ids": join_ids})]
            return []
        # 4b. A fan-out stage advances only once every branch has reported.
        if current.fan_out:
            state[_PENDING] = int(state.get(_PENDING, 1)) - 1
            if state[_PENDING] > 0:
                return []
        # 4c. Advance to the next stage, or complete on the last one.
        next_index = index + 1
        if next_index >= len(stages):
            state[_STAGE_INDEX] = next_index
            return [Complete(result=dict(payload))]
        return _dispatch(state, next_index, payload)
```

**Step J4 — run tests, see them PASS.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q
```
Expected: `8 passed` — linear, fan-out, and both join tests green. The linear last-stage test still completes with `result={"clip_id": "c1"}` because its `discover` stage has no `join_count_from`.

**Step J5 — commit.**
```bash
git add src/vpipe/core/pipeline.py tests/unit/test_pipeline_reducer.py
git commit -m "feat(pipeline): join terminal stage on candidate-span count -> Complete(clip_ids)"
```

---

#### Cycle 3 — `load_pipeline` (YAML)

**Step 11 — add the failing YAML-loading test.** Append to `tests/unit/test_pipeline_reducer.py` (and extend the import from `vpipe.core.pipeline` to include `load_pipeline`):

```python
from pathlib import Path

from vpipe.core.pipeline import load_pipeline


def test_load_pipeline_parses_yaml(tmp_path: Path) -> None:
    text = """
name: clip_pipeline
trigger_event: movie.added
stages:
  - name: scan
    worker: library_scanner
    on_event: movie.scanned
  - name: analyze
    worker: movie_analysis
    on_event: movie.analyzed
  - name: discover
    worker: clip_discovery
    on_event: clip.discovered
    join_count_from: candidate_spans
"""
    path = tmp_path / "clip_pipeline.yaml"
    path.write_text(text, encoding="utf-8")

    config = load_pipeline(path)

    assert config.name == "clip_pipeline"
    assert config.trigger_event == "movie.added"
    assert [s.worker for s in config.stages] == [
        "library_scanner",
        "movie_analysis",
        "clip_discovery",
    ]
    assert config.stages[2].join_count_from == "candidate_spans"
    # The loaded config drives the same reducer as hand-built ones.
    reduce = build_reducer(config)
    cmds = reduce(
        {
            "tenant_id": TENANT,
            "entity_type": "movie",
            "entity_id": "abc",
            "workflow_id": "movie:abc",
        },
        "movie.added",
        {},
    )
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "library_scanner"
```

Place the new `from pathlib import Path` and `from vpipe.core.pipeline import load_pipeline` at the top of the test file with the other imports (or merge `load_pipeline` into the existing `from vpipe.core.pipeline import (...)` block).

**Step 12 — run it, see it FAIL.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q -k load_pipeline
```
Expected FAIL: `ImportError: cannot import name 'load_pipeline' from 'vpipe.core.pipeline'`.

**Step 13 — implement `load_pipeline`.** In `src/vpipe/core/pipeline.py`, add the two imports to the top (stdlib `Path`, third-party `yaml`, and the logger):

```python
from __future__ import annotations

from pathlib import Path
from uuid import UUID

import yaml
from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Command, Complete, DispatchTask, Reducer

logger = get_logger(__name__)
```

Append the loader at the end of the file:

```python
def load_pipeline(path: str | Path) -> PipelineConfig:
    """Load and validate a pipeline definition from a YAML file.

    Raises `InvariantViolation` if the file does not contain a YAML mapping.
    """
    file_path = Path(path)
    raw = yaml.safe_load(file_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise InvariantViolation(
            f"pipeline file {file_path} must contain a YAML mapping, got {type(raw).__name__}"
        )
    config = PipelineConfig.model_validate(raw)
    logger.info(
        "pipeline.loaded",
        pipeline=config.name,
        stages=len(config.stages),
        path=str(file_path),
    )
    return config
```

**Step 14 — run the full test file, see it PASS.**
```bash
python -m pytest tests/unit/test_pipeline_reducer.py -q
```
Expected: `9 passed`.

**Step 15 — verify the import boundary still holds (core must not depend on contexts/infra).**
```bash
lint-imports
```
Expected: `Contracts: N kept, 0 broken.` (`pipeline.py` imports only `core.*` + stdlib + pydantic + pyyaml.)

**Step 16 — commit.**
```bash
git add src/vpipe/core/pipeline.py tests/unit/test_pipeline_reducer.py
git commit -m "feat(pipeline): load_pipeline parses and validates YAML pipeline configs"
```

---

**Note on file size:** `src/vpipe/core/pipeline.py` lands at roughly 130 lines — well within the 300–500 line budget; no split needed. The `clip_pipeline.yaml` data file that this loader consumes is authored in **T20** (`config/pipelines/clip_pipeline.yaml`), whose `discover` stage carries `join_count_from: candidate_spans` (D4); this task only needs the ad-hoc YAML written by the test.


---

### T8: Worker base + WorkerRunner + RetryPolicy

**Goal:** the generic `WorkerRunner` (identical for all 18 workers) owns `claim → dedup-check → bind-correlation → handle → stage(outbox+followups+marker) → commit → ack`, plus retry/DLQ, with **commit always preceding ack**. Before `handle`, the runner binds the leased task's `correlation_id` (D3) so every event the worker records via `make_meta` inherits the run correlation. Workers stay pure `(task, ctx) → WorkerResult`. Proven end-to-end with fakes: no DB, no bus.

#### 1) Files

| Kind | Path |
|------|------|
| Create | `src/vpipe/core/worker.py` — `WorkerContext`, `WorkerResult`, `Worker` |
| Create | `src/vpipe/core/runner.py` — `RetryPolicy`, `WorkerRunner` |
| Test | `tests/unit/test_runner.py` — worker-model + `RetryPolicy` + runner-behavior tests (fakes) |

Both source files stay well under 300 lines.

#### 2) Interfaces

**Consumes (exact signatures from named ledger tasks — do not redefine):**

```python
# T2 core/clock.py
class Clock(Protocol):
    def now(self) -> datetime: ...
class FixedClock:                       # tests
    def __init__(self, now_value: datetime) -> None: ...
    def now(self) -> datetime: ...
    def advance(self, delta: timedelta) -> None: ...

# T2 core/tenancy.py
@dataclass(frozen=True, slots=True)
class TenantContext:
    tenant_id: TenantId

# T2 core/errors.py
class VpipeError(Exception): ...
class RetryableError(VpipeError): ...

# T3 core/context.py (D3)
def bind_correlation(cid: UUID) -> Token: ...      # binds the run correlation into the contextvar
# T3 core/observability.py (D3)
def bind_context(*, correlation_id=None, causation_id=None, tenant_id=None, **extra) -> None: ...

# T3 core/events.py
class DomainEvent(BaseModel):           # model_config extra="forbid"; event_type: ClassVar[str]
    ...
class EventMeta(BaseModel):
    event_id: UUID; event_type: str; occurred_at: datetime; tenant_id: UUID
    correlation_id: UUID; causation_id: UUID | None = None; producer: str
    aggregate_id: UUID | None = None; schema_version: int = 1

# T4 core/ports/task_queue.py
class TaskStatus(StrEnum): PENDING; LEASED; SUCCEEDED; FAILED; DEAD
class TaskSpec(BaseModel):
    tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None = None; payload: dict = {}; priority: int = 0
    max_retries: int = 5; available_at: datetime | None = None; idempotency_key: str | None = None
    correlation_id: UUID            # D3
class LeasedTask(BaseModel):
    id: UUID; tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None; payload: dict; attempt: int; max_retries: int
    idempotency_key: str; lease_token: UUID; lease_expires_at: datetime
    correlation_id: UUID            # D3 — carried from the enqueued TaskSpec
class TaskQueue(ABC):
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]: ...
    async def ack(self, task_id: UUID, lease_token: UUID) -> None: ...
    async def nack(self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None) -> None: ...
    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None: ...  # default

# T5 core/ports/repository.py
class ProcessedTaskRepository(Protocol):
    async def seen(self, idempotency_key: str) -> bool: ...
    async def mark(self, idempotency_key: str) -> None: ...
class UnitOfWork(Protocol):
    tenant: TenantContext
    movies: MovieRepository; clips: ClipRepository; processed_tasks: ProcessedTaskRepository
    async def __aenter__(self) -> "UnitOfWork": ...
    async def __aexit__(self, *exc) -> None: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...
    def add_event(self, event: DomainEvent, meta: EventMeta) -> None: ...

# T6 core/ports/plugins.py
class ProviderResolver(ABC):
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object: ...
```

**Produces (other tasks — T18 workers, T20/T22 wiring — rely on these VERBATIM):**

```python
# core/worker.py
@dataclass
class WorkerContext:
    logger: structlog.BoundLogger
    tenant: TenantContext
    uow: UnitOfWork
    resolver: ProviderResolver
    clock: Clock

class WorkerResult(BaseModel):                     # model_config extra="forbid"
    events: list[tuple[DomainEvent, EventMeta]] = []
    followups: list[TaskSpec] = []

class Worker(ABC):
    task_type: ClassVar[str]
    @abstractmethod
    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult: ...

# core/runner.py
@dataclass(frozen=True)
class RetryPolicy:
    base: timedelta
    cap: timedelta
    def backoff(self, attempt: int) -> timedelta: ...   # min(base*2**attempt, cap) + deterministic jitter, capped

class WorkerRunner:
    def __init__(self, worker: Worker, queue: TaskQueue,
                 uow_factory: Callable[[TenantContext], UnitOfWork],
                 resolver: ProviderResolver, clock: Clock,
                 retry: RetryPolicy, logger: structlog.BoundLogger,
                 *, lease: timedelta = timedelta(seconds=60)) -> None: ...
    async def run_once(self) -> bool: ...            # dequeue 1; False if none, else process; True
    async def run_forever(self, poll: timedelta) -> None: ...
```

---

#### Cycle A — Worker base (`worker.py`)

**Step 1 — Write the failing test.** Create `tests/unit/test_runner.py`:

```python
"""Unit tests for the worker base and the WorkerRunner orchestration.

Uses in-process fakes (FakeQueue / FakeUoW / spy worker) so no DB or bus is
touched. Proves commit-before-ack ordering, dedup skip, retry, and DLQ.
"""
from __future__ import annotations

from datetime import UTC, datetime
from typing import ClassVar
from uuid import uuid4

import pytest

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ports.task_queue import LeasedTask, TaskSpec
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class _SpyEvent(DomainEvent):
    event_type: ClassVar[str] = "spy.happened"
    value: int


def _meta() -> EventMeta:
    return EventMeta(
        event_type="spy.happened",
        occurred_at=datetime.now(UTC),
        tenant_id=uuid4(),
        correlation_id=uuid4(),
        producer="test",
    )


def _spec() -> TaskSpec:
    return TaskSpec(tenant_id=uuid4(), worker="next", entity_type="movie", entity_id="e1")


def test_worker_result_has_empty_defaults() -> None:
    result = WorkerResult()
    assert result.events == []
    assert result.followups == []


def test_worker_result_carries_events_and_followups() -> None:
    event, meta, spec = _SpyEvent(value=7), _meta(), _spec()
    result = WorkerResult(events=[(event, meta)], followups=[spec])
    assert result.events[0][0].value == 7          # subclass fields preserved
    assert result.events[0][1] is meta
    assert result.followups[0] is spec


def test_worker_result_forbids_extra_fields() -> None:
    with pytest.raises(Exception):
        WorkerResult(bogus=1)


def test_worker_cannot_be_instantiated_without_handle() -> None:
    with pytest.raises(TypeError):
        Worker()  # type: ignore[abstract]


async def test_worker_subclass_handles_and_returns_result() -> None:
    class _W(Worker):
        task_type = "spy"

        async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
            return WorkerResult(events=[(_SpyEvent(value=1), _meta())])

    leased = LeasedTask(
        id=uuid4(), tenant_id=uuid4(), worker="spy", entity_type="movie",
        entity_id="e1", workflow_id="movie:x", payload={}, attempt=0,
        max_retries=5, idempotency_key="k", lease_token=uuid4(),
        lease_expires_at=datetime.now(UTC), correlation_id=uuid4(),
    )
    result = await _W().handle(leased, ctx=None)  # type: ignore[arg-type]
    assert len(result.events) == 1
```

**Step 2 — Run it, see it FAIL.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.worker'`.

**Step 3 — Minimal implementation.** Create `src/vpipe/core/worker.py`:

```python
"""Worker abstraction: pure (task, ctx) -> WorkerResult units of work.

A Worker reloads authoritative state through the tenant-scoped UnitOfWork,
calls provider ports, and returns domain events plus follow-up tasks. It never
commits, acks, or dedupes -- the WorkerRunner owns that lifecycle. Keeping
workers pure is what lets one runner enforce exactly-once effects for all 18.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar

import structlog
from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.clock import Clock
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ports.plugins import ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import LeasedTask, TaskSpec
from vpipe.core.tenancy import TenantContext


@dataclass
class WorkerContext:
    """Per-task dependencies handed to a worker. Read-only from the worker."""

    logger: structlog.BoundLogger
    tenant: TenantContext
    uow: UnitOfWork
    resolver: ProviderResolver
    clock: Clock


class WorkerResult(BaseModel):
    """The pure output of a worker: events to publish + follow-up tasks.

    ``events`` are staged to the transactional outbox by the runner; ``followups``
    are enqueued in the same transaction as the state change.
    """

    model_config = ConfigDict(extra="forbid")

    events: list[tuple[DomainEvent, EventMeta]] = Field(default_factory=list)
    followups: list[TaskSpec] = Field(default_factory=list)


class Worker(ABC):
    """A pure unit of work. Must be idempotent: it may be redelivered."""

    task_type: ClassVar[str]

    @abstractmethod
    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        """Process one leased task.

        Reload authoritative state via ``task.entity_type``/``task.entity_id``.
        No self-mutation of the task, no direct commit, no ack.
        """
        raise NotImplementedError
```

**Step 4 — Run tests, see them PASS.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected: all worker-model tests PASS.

**Step 5 — Commit.**

```bash
git add src/vpipe/core/worker.py tests/unit/test_runner.py
git commit -m "feat: add Worker base, WorkerContext, and WorkerResult"
```

---

#### Cycle B — RetryPolicy (`runner.py`)

**Step 6 — Add the failing test.** Edit `tests/unit/test_runner.py`: add the runner import directly below the existing `from vpipe.core.worker import ...` line —

```python
from vpipe.core.runner import RetryPolicy
```

— and append these tests to the end of the file:

```python
from datetime import timedelta  # add to the import block at top


def _policy() -> RetryPolicy:
    return RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=30))


def test_backoff_never_exceeds_cap() -> None:
    policy = _policy()
    for attempt in range(0, 20):
        assert policy.backoff(attempt) <= timedelta(seconds=30)


def test_backoff_saturates_exactly_to_cap() -> None:
    assert _policy().backoff(50) == timedelta(seconds=30)


def test_backoff_is_monotonic_non_decreasing() -> None:
    policy = _policy()
    previous = timedelta(0)
    for attempt in range(0, 20):
        current = policy.backoff(attempt)
        assert current >= previous
        previous = current


def test_backoff_grows_before_saturation() -> None:
    policy = RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=100_000))
    assert policy.backoff(3) > policy.backoff(0)


def test_backoff_is_deterministic() -> None:
    policy = _policy()
    assert policy.backoff(4) == policy.backoff(4)
```

**Step 7 — Run it, see it FAIL.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.runner'`.

**Step 8 — Minimal implementation.** Create `src/vpipe/core/runner.py` with `RetryPolicy` only:

```python
"""WorkerRunner and RetryPolicy: the single orchestration point for all workers.

The runner -- not the worker -- owns claim -> dedup-check -> bind-correlation ->
handle -> stage(outbox + followups + marker) -> commit -> ack, plus retry/DLQ.
COMMIT ALWAYS PRECEDES ACK. This is the seam that turns three at-least-once
hops into effectively-exactly-once effects for every one of the 18 workers.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

_EXP_LIMIT = 63  # guard 2**attempt against float overflow for pathological inputs
_JITTER_MOD = 997  # prime modulus for deterministic, bounded jitter


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with a hard cap and deterministic (rng-free) jitter.

    ``backoff(attempt) = min(base * 2**attempt + jitter(attempt), cap)`` where the
    jitter is a fixed fraction of ``base`` derived from ``attempt``. Because the
    doubling step always exceeds the jitter band, the result is monotonic
    non-decreasing and never exceeds ``cap``.
    """

    base: timedelta
    cap: timedelta

    def backoff(self, attempt: int) -> timedelta:
        base_s = self.base.total_seconds()
        cap_s = self.cap.total_seconds()
        raw = base_s * float(2 ** min(attempt, _EXP_LIMIT))
        jitter = base_s * (((attempt * 2654435761) % _JITTER_MOD) / _JITTER_MOD)
        return timedelta(seconds=min(raw + jitter, cap_s))
```

**Step 9 — Run tests, see them PASS.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected: worker-model + all `RetryPolicy` tests PASS.

**Step 10 — Commit.**

```bash
git add src/vpipe/core/runner.py tests/unit/test_runner.py
git commit -m "feat: add RetryPolicy with capped monotonic deterministic backoff"
```

---

#### Cycle C — WorkerRunner orchestration (`runner.py`)

**Step 11 — Add the failing behavior tests.** Edit `tests/unit/test_runner.py`: change the runner import line

```python
from vpipe.core.runner import RetryPolicy
```

to

```python
from vpipe.core.runner import RetryPolicy, WorkerRunner
```

Add these imports to the top import block:

```python
from vpipe.core.errors import RetryableError
from vpipe.core.ports.plugins import ProviderKind, ProviderResolver
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.tenancy import TenantContext
```

Then append the fakes and behavior tests to the end of the file:

```python
# --------------------------- fakes (pure DI, no infra) ---------------------------

class FakeLogger:
    """Structlog-shaped no-op logger; bind() returns self."""

    def bind(self, **_kw: object) -> "FakeLogger":
        return self

    def info(self, *a: object, **k: object) -> None: ...
    def warning(self, *a: object, **k: object) -> None: ...
    def error(self, *a: object, **k: object) -> None: ...


class FakeResolver(ProviderResolver):
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        return object()


class FakeProcessedTasks:
    def __init__(self, calls: list[str], seen_keys: set[str] | None = None) -> None:
        self._calls = calls
        self._seen = set(seen_keys or ())
        self.marked: list[str] = []

    async def seen(self, idempotency_key: str) -> bool:
        return idempotency_key in self._seen

    async def mark(self, idempotency_key: str) -> None:
        self._calls.append("mark")
        self.marked.append(idempotency_key)
        self._seen.add(idempotency_key)


class FakeUoW:
    def __init__(self, calls: list[str], tenant: TenantContext,
                 processed: FakeProcessedTasks) -> None:
        self._calls = calls
        self.tenant = tenant
        self.movies = None
        self.clips = None
        self.processed_tasks = processed
        self.events: list[tuple[object, object]] = []
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self._calls.append("commit")
        self.committed = True

    async def rollback(self) -> None:
        self._calls.append("rollback")
        self.rolled_back = True

    def add_event(self, event: object, meta: object) -> None:
        self._calls.append("add_event")
        self.events.append((event, meta))


class FakeQueue(TaskQueue):
    def __init__(self, calls: list[str], leased: list[LeasedTask] | None = None) -> None:
        self._calls = calls
        self._leased = list(leased or ())
        self.enqueued: list[TaskSpec] = []
        self.acked: list[tuple] = []
        self.nacked: list[dict] = []

    async def enqueue(self, spec: TaskSpec, *, uow: object | None = None) -> object:
        self._calls.append("enqueue")
        self.enqueued.append(spec)
        return uuid4()

    async def dequeue(self, worker: str, *, lease: timedelta,
                      max_tasks: int = 1) -> list[LeasedTask]:
        if not self._leased:
            return []
        return [self._leased.pop(0)]

    async def ack(self, task_id: object, lease_token: object) -> None:
        self._calls.append("ack")
        self.acked.append((task_id, lease_token))

    async def nack(self, task_id: object, lease_token: object, *,
                   error: str, retry_in: timedelta | None) -> None:
        self._calls.append("nack")
        self.nacked.append(
            {"task_id": task_id, "lease_token": lease_token,
             "error": error, "retry_in": retry_in}
        )


class SpyWorker(Worker):
    task_type = "spy"

    def __init__(self, result: WorkerResult | None = None,
                 exc: Exception | None = None) -> None:
        self._result = result
        self._exc = exc
        self.calls = 0

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        self.calls += 1
        if self._exc is not None:
            raise self._exc
        return self._result if self._result is not None else WorkerResult()


def _leased(attempt: int = 0, max_retries: int = 5, idem: str = "idem-1") -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=uuid4(), worker="spy", entity_type="movie",
        entity_id=str(uuid4()), workflow_id="movie:x", payload={}, attempt=attempt,
        max_retries=max_retries, idempotency_key=idem, lease_token=uuid4(),
        lease_expires_at=datetime.now(UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


def _runner(worker: Worker, queue: FakeQueue, uow: FakeUoW) -> WorkerRunner:
    return WorkerRunner(
        worker=worker, queue=queue, uow_factory=lambda _t: uow,
        resolver=FakeResolver(), clock=FixedClock(datetime.now(UTC)),
        retry=RetryPolicy(timedelta(seconds=1), timedelta(seconds=30)),
        logger=FakeLogger(),
    )


# --------------------------------- behavior ------------------------------------

async def test_run_once_returns_false_when_queue_empty() -> None:
    calls: list[str] = []
    queue = FakeQueue(calls, leased=[])
    uow = FakeUoW(calls, TenantContext(tenant_id=uuid4()), FakeProcessedTasks(calls))
    assert await _runner(SpyWorker(), queue, uow).run_once() is False


async def test_success_commits_before_ack_and_stages_all_effects() -> None:
    calls: list[str] = []
    event, meta, followup = _SpyEvent(value=9), _meta(), _spec()
    worker = SpyWorker(result=WorkerResult(events=[(event, meta)], followups=[followup]))
    leased = _leased()
    queue = FakeQueue(calls, leased=[leased])
    processed = FakeProcessedTasks(calls)
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id), processed)

    assert await _runner(worker, queue, uow).run_once() is True

    assert worker.calls == 1
    assert uow.events == [(event, meta)]
    assert queue.enqueued == [followup]
    assert processed.marked == [leased.idempotency_key]
    assert queue.acked == [(leased.id, leased.lease_token)]
    assert queue.nacked == []
    # THE load-bearing invariant: commit strictly precedes ack.
    assert calls.index("commit") < calls.index("ack")


async def test_duplicate_idempotency_key_skips_handle_and_acks() -> None:
    calls: list[str] = []
    worker = SpyWorker()
    leased = _leased(idem="dupe")
    queue = FakeQueue(calls, leased=[leased])
    processed = FakeProcessedTasks(calls, seen_keys={"dupe"})
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id), processed)

    await _runner(worker, queue, uow).run_once()

    assert worker.calls == 0                                   # handle NOT called
    assert processed.marked == []
    assert queue.acked == [(leased.id, leased.lease_token)]    # task acked
    assert queue.nacked == []
    assert calls.index("commit") < calls.index("ack")


async def test_retryable_error_rolls_back_and_nacks_with_backoff_no_ack() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=RetryableError("boom"))
    leased = _leased(attempt=1, max_retries=5)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert uow.rolled_back is True
    assert uow.committed is False
    assert queue.acked == []                                   # NO ack on failure
    assert len(queue.nacked) == 1
    nack = queue.nacked[0]
    assert nack["error"] == "boom"
    assert nack["retry_in"] == RetryPolicy(
        timedelta(seconds=1), timedelta(seconds=30)).backoff(1)


async def test_retryable_error_at_max_attempts_dead_letters() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=RetryableError("dead"))
    leased = _leased(attempt=5, max_retries=5)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert queue.acked == []
    assert queue.nacked[0]["retry_in"] is None                 # DLQ, not requeue


async def test_non_retryable_error_nacks_without_retry() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=ValueError("nope"))
    leased = _leased(attempt=0)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert uow.rolled_back is True
    assert queue.acked == []
    assert queue.nacked[0]["retry_in"] is None
    assert "ValueError" in queue.nacked[0]["error"]
```

**Step 12 — Run it, see it FAIL.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected FAIL: `ImportError: cannot import name 'WorkerRunner' from 'vpipe.core.runner'`.

**Step 13 — Minimal implementation.** Edit `src/vpipe/core/runner.py` — extend the import block, then add the `WorkerRunner` class after `RetryPolicy`.

Change the top of the file (add imports below the module docstring):

```python
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

import structlog

from vpipe.core.clock import Clock
from vpipe.core.context import bind_correlation
from vpipe.core.errors import RetryableError
from vpipe.core.observability import bind_context
from vpipe.core.ports.plugins import ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import Worker, WorkerContext
```

Append this class to the end of `runner.py`:

```python
class WorkerRunner:
    """Drives a single Worker over a TaskQueue with commit-before-ack semantics.

    Owns the full lifecycle so workers stay pure:
      dequeue -> dedup-check -> bind-correlation -> handle
      -> stage(events + followups + marker) -> commit -> ack. On failure it rolls
    back and nacks; RetryableError with attempts remaining is requeued with
    backoff, everything else dead-letters.
    """

    def __init__(
        self,
        worker: Worker,
        queue: TaskQueue,
        uow_factory: Callable[[TenantContext], UnitOfWork],
        resolver: ProviderResolver,
        clock: Clock,
        retry: RetryPolicy,
        logger: structlog.BoundLogger,
        *,
        lease: timedelta = timedelta(seconds=60),
    ) -> None:
        self._worker = worker
        self._queue = queue
        self._uow_factory = uow_factory
        self._resolver = resolver
        self._clock = clock
        self._retry = retry
        self._logger = logger
        self._lease = lease

    async def run_once(self) -> bool:
        """Dequeue and process at most one task. Returns False if the queue is empty."""
        leased = await self._queue.dequeue(self._worker.task_type, lease=self._lease)
        if not leased:
            return False
        await self._process(leased[0])
        return True

    async def run_forever(self, poll: timedelta) -> None:
        """Poll the queue forever, sleeping ``poll`` between empty dequeues."""
        while True:
            did_work = await self.run_once()
            if not did_work:
                await asyncio.sleep(poll.total_seconds())

    async def _process(self, leased: LeasedTask) -> None:
        tenant = TenantContext(tenant_id=leased.tenant_id)  # type: ignore[arg-type]
        # D3: bind the run correlation from the leased task BEFORE handle so any
        # event the worker records via make_meta inherits the same correlation_id,
        # and every log line for this task is threaded to the run.
        bind_correlation(leased.correlation_id)
        bind_context(
            correlation_id=leased.correlation_id,
            tenant_id=leased.tenant_id,
            task_id=leased.id,
            worker=leased.worker,
        )
        log = self._logger.bind(
            task_id=str(leased.id),
            worker=leased.worker,
            workflow_id=leased.workflow_id,
            tenant_id=str(leased.tenant_id),
            correlation_id=str(leased.correlation_id),
        )
        uow = self._uow_factory(tenant)
        async with uow:
            # Dedup: a redelivered task whose effects already landed is a no-op ack.
            if await uow.processed_tasks.seen(leased.idempotency_key):
                log.info("task.duplicate.skipped")
                await uow.commit()
                await self._queue.ack(leased.id, leased.lease_token)
                return

            ctx = WorkerContext(
                logger=log,
                tenant=tenant,
                uow=uow,
                resolver=self._resolver,
                clock=self._clock,
            )
            try:
                result = await self._worker.handle(leased, ctx)
            except RetryableError as exc:
                await uow.rollback()
                await self._fail(leased, str(exc), retryable=True, log=log)
                return
            except Exception as exc:  # noqa: BLE001 - runner is the fault boundary
                await uow.rollback()
                await self._fail(leased, repr(exc), retryable=False, log=log)
                return

            # Stage state + events + followups + dedup marker into ONE transaction.
            for event, meta in result.events:
                uow.add_event(event, meta)
            for followup in result.followups:
                await self._queue.enqueue(followup, uow=uow)
            await uow.processed_tasks.mark(leased.idempotency_key)

            await uow.commit()                                     # atomic: state+outbox+followups+marker
            await self._queue.ack(leased.id, leased.lease_token)   # AFTER commit, never before
            log.info("task.succeeded")

    async def _fail(
        self,
        leased: LeasedTask,
        error: str,
        retryable: bool,
        log: structlog.BoundLogger,
    ) -> None:
        """Nack the task: requeue with backoff if retryable and attempts remain, else DLQ."""
        if retryable and leased.attempt < leased.max_retries:
            retry_in: timedelta | None = self._retry.backoff(leased.attempt)
            log.warning(
                "task.retry",
                attempt=leased.attempt,
                retry_in_s=retry_in.total_seconds(),
                error=error,
            )
        else:
            retry_in = None
            log.error("task.dead_lettered", attempt=leased.attempt, error=error)
        await self._queue.nack(
            leased.id, leased.lease_token, error=error, retry_in=retry_in
        )
```

**Step 14 — Run tests, see them PASS.**

```bash
python -m pytest tests/unit/test_runner.py -q
```

Expected: every test PASSES (worker-model, `RetryPolicy`, and all seven `WorkerRunner` behavior tests). The correlation binding is a no-op side-effect for the fakes (each `LeasedTask` carries a `correlation_id`), so ordering/dedup/retry/DLQ assertions are unchanged. Also confirm the import boundary holds:

```bash
lint-imports
```

Expected: green (`core/runner.py` imports only `core/` modules + stdlib + structlog; no contexts/infra).

**Step 15 — Commit.**

```bash
git add src/vpipe/core/runner.py tests/unit/test_runner.py
git commit -m "feat: add WorkerRunner with commit-before-ack, dedup, retry, DLQ, correlation binding"
```


---

### T9: Persistence base + engine (portable sqlite/postgres)

**Depends on:** T1 (package tree, pyproject with `asyncio_mode=auto`, deps), T2 (`vpipe.core.ids`).

#### Files

| Action | Path |
|---|---|
| Create | `src/vpipe/persistence/__init__.py` |
| Create | `src/vpipe/persistence/base.py` |
| Create | `src/vpipe/persistence/engine.py` |
| Test | `tests/integration/test_persistence_base.py` |

#### Interfaces

**Consumes** (from T2 `src/vpipe/core/ids.py`, exact signatures):

```python
class TenantId(uuid.UUID): ...          # thin uuid.UUID subclass
def new_tenant_id() -> TenantId: ...     # uuid4-backed factory
# (TenantMixin stores a plain uuid.UUID column; TenantId is assignment-compatible)
```

**Produces** (other tasks T10–T15 rely on these exact names/signatures):

```python
# src/vpipe/persistence/base.py
def utcnow() -> datetime: ...                                  # tz-aware UTC now (app-side default)
PortableJSON = JSON().with_variant(JSONB(), "postgresql")      # JSONB on pg, JSON on sqlite
class Base(AsyncAttrs, DeclarativeBase): ...                   # declarative base for all ORMs
class TenantMixin:                                             # tenant_id: Mapped[uuid.UUID], indexed, not null
    tenant_id: Mapped[uuid.UUID]
class TimestampMixin:                                          # created_at / updated_at, server-managed
    created_at: Mapped[datetime]
    updated_at: Mapped[datetime]
def register_sqlite_pragmas(engine: AsyncEngine) -> None: ...  # attaches FK=ON + WAL connect listener (no-op off sqlite)

# src/vpipe/persistence/engine.py
def create_engine(dsn: str) -> AsyncEngine: ...                               # echo from VPIPE_SQL_ECHO; registers sqlite pragmas
def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]: ...  # expire_on_commit=False
```

---

#### Step 1 — Write the failing integration test

Create `tests/integration/test_persistence_base.py` with the complete contents below. It defines a throwaway ORM model exercising `Base` + `TenantMixin` + `TimestampMixin` + `PortableJSON` + `Uuid`, does `create_all` on a tmp-file SQLite DB, round-trips a row, and asserts the SQLite `foreign_keys` pragma is ON.

```python
"""Integration tests for the shared persistence base and engine helpers.

Verifies: metadata create_all on sqlite; portable JSON + UUID + tenant_id
round-trip; server-side timestamps populate; sqlite FK pragma enabled on connect.
"""
from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin
from vpipe.persistence.engine import create_engine, create_session_factory


class _Widget(Base, TenantMixin, TimestampMixin):
    """Throwaway model living only in this test module's import scope."""

    __tablename__ = "_widgets_test"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(), primary_key=True)
    data: Mapped[dict] = mapped_column(PortableJSON, nullable=False)


@pytest.fixture
def sqlite_dsn(tmp_path: Path) -> str:
    return f"sqlite+aiosqlite:///{tmp_path / 'base.db'}"


async def test_metadata_create_and_portable_roundtrip(sqlite_dsn: str) -> None:
    engine = create_engine(sqlite_dsn)
    session_factory = create_session_factory(engine)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        tenant_id = uuid.uuid4()
        widget_id = uuid.uuid4()
        payload = {"k": "v", "n": 3, "nested": {"a": [1, 2]}}

        async with session_factory() as session:
            session.add(_Widget(id=widget_id, tenant_id=tenant_id, data=payload))
            await session.commit()

        async with session_factory() as session:
            loaded = await session.get(_Widget, widget_id)
            assert loaded is not None
            assert isinstance(loaded.id, uuid.UUID)
            assert loaded.id == widget_id
            assert loaded.tenant_id == tenant_id
            assert loaded.data == payload  # dict preserved through PortableJSON
            assert loaded.created_at is not None
            assert loaded.updated_at is not None
    finally:
        await engine.dispose()


async def test_sqlite_foreign_keys_pragma_enabled(sqlite_dsn: str) -> None:
    engine = create_engine(sqlite_dsn)
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("PRAGMA foreign_keys"))
            assert result.scalar() == 1
    finally:
        await engine.dispose()
```

#### Step 2 — Run the test, see it FAIL

```bash
python -m pytest tests/integration/test_persistence_base.py -q
```

Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.persistence.base'` (the `persistence` package has only `__init__.py` from T1's tree; `base.py`/`engine.py` do not exist yet).

#### Step 3 — Implement `base.py` (portable types, mixins, pragmas)

Create `src/vpipe/persistence/base.py` with the complete contents below. (`src/vpipe/persistence/__init__.py` already exists as an empty package marker from T1; leave it empty.)

```python
"""Shared SQLAlchemy persistence base.

Portability solved once here so every ORM is identical across sqlite (local)
and postgres (docker): a JSON type that becomes JSONB on postgres, generic
Uuid/DateTime, tenant + timestamp mixins, and a connect-time listener that
turns on SQLite foreign-key enforcement and WAL. Imports only stdlib +
SQLAlchemy + vpipe.core (no context/framework imports).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, JSON, Uuid, event, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncAttrs, AsyncEngine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

__all__ = [
    "Base",
    "PortableJSON",
    "TenantMixin",
    "TimestampMixin",
    "register_sqlite_pragmas",
    "utcnow",
]


def utcnow() -> datetime:
    """Return a timezone-aware UTC ``datetime`` for application-side defaults."""
    return datetime.now(timezone.utc)


# JSONB on postgresql (indexable, typed), generic JSON elsewhere (sqlite).
PortableJSON = JSON().with_variant(JSONB(), "postgresql")


class Base(AsyncAttrs, DeclarativeBase):
    """Declarative base for all ORM models (async-attribute aware)."""


class TenantMixin:
    """Adds an indexed, non-null ``tenant_id`` column for multi-tenant scoping."""

    tenant_id: Mapped[uuid.UUID] = mapped_column(Uuid(), index=True, nullable=False)


class TimestampMixin:
    """Adds server-managed ``created_at`` / ``updated_at`` timestamp columns."""

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


def register_sqlite_pragmas(engine: AsyncEngine) -> None:
    """Enable FK enforcement + WAL on every new sqlite connection.

    No-op for non-sqlite engines. The listener is attached to the underlying
    sync engine; SQLAlchemy runs it inside the asyncio greenlet for aiosqlite.
    """
    if engine.dialect.name != "sqlite":
        return

    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection: object, _record: object) -> None:
        cursor = dbapi_connection.cursor()  # type: ignore[attr-defined]
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
        finally:
            cursor.close()
```

#### Step 4 — Run, see it still FAIL on the missing engine module

```bash
python -m pytest tests/integration/test_persistence_base.py -q
```

Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.persistence.engine'` (`base.py` now imports cleanly; `engine.py` is still absent).

#### Step 5 — Implement `engine.py` (async engine + session factory)

Create `src/vpipe/persistence/engine.py` with the complete contents below.

```python
"""Async engine and session-factory construction.

One ``dsn`` string drives both local (``sqlite+aiosqlite``) and docker
(``postgresql+asyncpg``); no business code branches on the backend. Sessions
use ``expire_on_commit=False`` so returned objects stay usable after commit.
"""
from __future__ import annotations

import os

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from vpipe.persistence.base import register_sqlite_pragmas

__all__ = ["create_engine", "create_session_factory"]

_TRUTHY = {"1", "true", "yes", "on"}


def create_engine(dsn: str) -> AsyncEngine:
    """Create an async engine from ``dsn``.

    SQL echo is controlled by the ``VPIPE_SQL_ECHO`` environment variable.
    For sqlite DSNs the FK+WAL pragma listener is registered automatically.
    """
    echo = os.environ.get("VPIPE_SQL_ECHO", "").strip().lower() in _TRUTHY
    engine = create_async_engine(dsn, echo=echo)
    register_sqlite_pragmas(engine)
    return engine


def create_session_factory(
    engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    """Build an ``async_sessionmaker`` bound to ``engine``.

    ``expire_on_commit=False`` keeps ORM objects readable after ``commit()``,
    which the UnitOfWork (T13) relies on when returning entities to use-cases.
    """
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
```

#### Step 6 — Run the test, see it PASS

```bash
python -m pytest tests/integration/test_persistence_base.py -q
```

Expected PASS: `2 passed`. `test_metadata_create_and_portable_roundtrip` proves `create_all` works on SQLite and that the `dict` payload, `uuid.UUID` id, and `tenant_id` survive a full write/read cycle; `test_sqlite_foreign_keys_pragma_enabled` proves the connect listener fired (`PRAGMA foreign_keys == 1`).

#### Step 7 — Commit

```bash
git add src/vpipe/persistence/base.py src/vpipe/persistence/engine.py tests/integration/test_persistence_base.py
git commit -m "feat: portable persistence base and async engine helpers"
```

**Note:** `base.py` (~90 lines) and `engine.py` (~55 lines) are each well under the 300–500 line limit. The throwaway `_Widget` model registers `_widgets_test` on the shared `Base.metadata`; this is test-only and harmless (other integration tests using `Base.metadata.create_all` will additionally create this table but never touch it). If future test isolation demands it, move `_Widget` onto a private `DeclarativeBase` subclass — the mixins and `PortableJSON`/`Uuid` types work on any declarative base unchanged.

---

### T10: Movies context: domain + infrastructure

**Goal:** Movie aggregate with enforced invariants (forward-only status machine, `release_year` bounds, `mark_scanned` duration guard) that records integration events **through `make_meta`** (so one `correlation_id` threads the run — per D3/coverageGap#3), plus a tenant-scoped SQLAlchemy repository (`add` / `get` / `update` / `get_by_source_path`) with `UNIQUE(tenant_id, source_path)` and `CrossTenantAccess` guarding.

#### 1. Files

| Action | Path |
|---|---|
| Create | `src/vpipe/contexts/__init__.py` |
| Create | `src/vpipe/contexts/movies/__init__.py` |
| Create | `src/vpipe/contexts/movies/integration.py` |
| Create | `src/vpipe/contexts/movies/domain.py` |
| Create | `src/vpipe/contexts/movies/infrastructure.py` |
| Test | `tests/unit/test_movie_domain.py` |
| Test | `tests/integration/test_movie_repository.py` |

#### 2. Interfaces

**Consumes (exact signatures from named tasks — do not redefine):**

- From **T2** `src/vpipe/core/ids.py`:
  ```python
  class TenantId(uuid.UUID): ...
  class MovieId(uuid.UUID): ...
  def new_movie_id() -> MovieId: ...     # uuid4-backed
  def new_tenant_id() -> TenantId: ...
  ```
- From **T2** `src/vpipe/core/errors.py`:
  ```python
  class VpipeError(Exception): ...
  class InvariantViolation(VpipeError): ...
  class InvalidStateTransition(VpipeError): ...
  class CrossTenantAccess(VpipeError): ...
  ```
- From **T2** `src/vpipe/core/tenancy.py`:
  ```python
  @dataclass(frozen=True, slots=True)
  class TenantContext:
      tenant_id: TenantId
  ```
- From **T3** `src/vpipe/core/events.py`:
  ```python
  class DomainEvent(BaseModel):
      model_config = ConfigDict(extra="forbid")
      event_type: ClassVar[str]
  class EventMeta(BaseModel):
      event_id: UUID = Field(default_factory=uuid4)
      event_type: str
      occurred_at: datetime
      tenant_id: UUID
      correlation_id: UUID
      causation_id: UUID | None = None
      producer: str
      aggregate_id: UUID | None = None
      schema_version: int = 1
  def register(cls: type[DomainEvent]) -> type[DomainEvent]: ...   # sets EVENT_REGISTRY[cls.event_type]
  # The SINGLE EventMeta construction path — threads current_correlation() or mints one:
  def make_meta(*, event_type: str, tenant_id: UUID, aggregate_id: UUID,
                producer: str, causation_id: UUID | None = None) -> EventMeta: ...
  ```
- From **T5** `src/vpipe/core/ports/repository.py`:
  ```python
  class Repository(Protocol[T]):
      async def add(self, entity: T) -> T: ...
      async def get(self, id: UUID) -> T | None: ...
      async def update(self, entity: T) -> T: ...
  class MovieRepository(Repository["Movie"], Protocol):
      async def get_by_source_path(self, path: str) -> "Movie | None": ...
  ```
- From **T9** `src/vpipe/persistence/base.py`:
  ```python
  class Base(AsyncAttrs, DeclarativeBase): ...
  PortableJSON = JSON().with_variant(JSONB(), "postgresql")
  class TenantMixin:      # tenant_id: Mapped[UUID] = mapped_column(index=True)
  class TimestampMixin:   # created_at / updated_at: Mapped[datetime]
  ```
- From **T9** `src/vpipe/persistence/engine.py`:
  ```python
  def create_engine(dsn: str) -> AsyncEngine: ...
  def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]: ...
  ```

**Produces (other tasks — T13/T18/T20/T22 — rely on these VERBATIM):**

```python
# contexts/movies/integration.py
class MovieAdded(DomainEvent):     # event_type="movie.added"
    movie_id: UUID; source_path: str; source: str; language: str; title: str
class MovieScanned(DomainEvent):   # event_type="movie.scanned"
    movie_id: UUID; duration: float; subtitle_path: str | None = None
class MovieAnalyzed(DomainEvent):  # event_type="movie.analyzed"
    movie_id: UUID; scene_count: int; dominant_emotion: str
    candidate_spans: list[tuple[float, float]]; language: str
# NOTE: every Movie event payload carries movie_id (D2 workflow routing).

# contexts/movies/domain.py
class MovieStatus(StrEnum):  REGISTERED; SCANNED; ANALYZED; FAILED
class Movie(BaseModel):
    id: MovieId; tenant_id: TenantId; title: str; source: str; language: str
    genre: str | None = None; studio: str | None = None; release_year: int | None = None
    duration: float | None = None; source_path: str; subtitle_path: str | None = None
    meta: dict = {}; status: MovieStatus = MovieStatus.REGISTERED
    created_at: datetime; updated_at: datetime
    @classmethod
    def register(cls, *, tenant_id: TenantId, title: str, source: str, language: str,
                 source_path: str, genre: str | None = None, studio: str | None = None,
                 release_year: int | None = None, subtitle_path: str | None = None,
                 meta: dict | None = None) -> "Movie": ...
    def mark_scanned(self, duration: float, subtitle_path: str | None = None) -> None: ...
    def mark_analyzed(self, summary: dict) -> None: ...
    def mark_failed(self, reason: str) -> None: ...
    def pull_events(self) -> list[tuple[DomainEvent, EventMeta]]: ...   # meta built via make_meta

# contexts/movies/infrastructure.py
class MovieORM(Base, TenantMixin, TimestampMixin):  __tablename__ = "movies"  # UniqueConstraint(tenant_id, source_path)
class SqlAlchemyMovieRepository:   # implements MovieRepository
    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None: ...
```

---

#### Step 1 — Write the failing unit test

Create `tests/unit/test_movie_domain.py`:

```python
"""Unit tests for the Movie aggregate: invariants, transitions, events."""
from __future__ import annotations

import pytest
from pydantic import ValidationError

from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.ids import new_tenant_id
from vpipe.contexts.movies.domain import Movie, MovieStatus

_ANALYSIS = {
    "scene_count": 12,
    "dominant_emotion": "joy",
    "candidate_spans": [(10.0, 25.0), (60.0, 78.0)],
    "language": "en",
}


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the run correlation per test so threading assertions are deterministic."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def _register() -> Movie:
    return Movie.register(
        tenant_id=new_tenant_id(),
        title="Big Buck Bunny",
        source="local",
        language="en",
        source_path="/library/bbb.mp4",
    )


def test_register_records_movie_added() -> None:
    movie = _register()
    assert movie.status is MovieStatus.REGISTERED
    events = movie.pull_events()
    assert len(events) == 1
    event, meta = events[0]
    assert event.event_type == "movie.added"
    assert meta.event_type == "movie.added"
    assert event.source_path == "/library/bbb.mp4"
    assert event.movie_id == movie.id
    assert meta.tenant_id == movie.tenant_id
    assert meta.aggregate_id == movie.id
    # pull_events drains the buffer
    assert movie.pull_events() == []


def test_forward_only_scan_then_analyze() -> None:
    movie = _register()
    movie.mark_scanned(120.0)
    assert movie.status is MovieStatus.SCANNED
    assert movie.duration == 120.0
    movie.mark_analyzed(_ANALYSIS)
    assert movie.status is MovieStatus.ANALYZED
    types = [e.event_type for e, _ in movie.pull_events()]
    assert types == ["movie.added", "movie.scanned", "movie.analyzed"]


def test_events_share_one_correlation_id() -> None:
    # D3: make_meta threads one correlation across every event on the run.
    movie = _register()
    movie.mark_scanned(120.0)
    movie.mark_analyzed(_ANALYSIS)
    correlations = {meta.correlation_id for _, meta in movie.pull_events()}
    assert len(correlations) == 1


def test_illegal_transition_analyzed_to_scanned_raises() -> None:
    movie = _register()
    movie.mark_scanned(120.0)
    movie.mark_analyzed(_ANALYSIS)
    with pytest.raises(InvalidStateTransition):
        movie.mark_scanned(120.0)


def test_mark_scanned_zero_duration_raises() -> None:
    movie = _register()
    with pytest.raises(InvariantViolation):
        movie.mark_scanned(0)
    # still REGISTERED, no scan event recorded
    assert movie.status is MovieStatus.REGISTERED
    assert [e.event_type for e, _ in movie.pull_events()] == ["movie.added"]


def test_release_year_1500_raises() -> None:
    with pytest.raises(ValidationError):
        Movie.register(
            tenant_id=new_tenant_id(),
            title="Ancient",
            source="local",
            language="en",
            source_path="/library/old.mp4",
            release_year=1500,
        )
```

#### Step 2 — Run the unit test (expect FAIL)

```bash
python -m pytest tests/unit/test_movie_domain.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.contexts.movies.domain'` — the package and module do not exist yet.

#### Step 3 — Implement the context packages + integration events + domain

Create `src/vpipe/contexts/__init__.py`:

```python
"""Bounded contexts. Contexts communicate only via their integration.py events."""
```

Create `src/vpipe/contexts/movies/__init__.py`:

```python
"""Movies bounded context: Movie aggregate, repository, integration events."""
```

Create `src/vpipe/contexts/movies/integration.py`:

```python
"""Published integration events for the Movies context.

These are the ONLY symbols other contexts / the workflow engine may depend on.
All are registered into EVENT_REGISTRY via @register (keyed on ``event_type``).
Every payload carries ``movie_id`` so the engine can route by movie (D2).
"""
from __future__ import annotations

from typing import ClassVar
from uuid import UUID

from vpipe.core.events import DomainEvent, register


@register
class MovieAdded(DomainEvent):
    """A movie was registered (control-plane trigger for clip_pipeline)."""

    event_type: ClassVar[str] = "movie.added"

    movie_id: UUID
    source_path: str
    source: str
    language: str
    title: str


@register
class MovieScanned(DomainEvent):
    """LibraryScanner probed the source and recorded its duration."""

    event_type: ClassVar[str] = "movie.scanned"

    movie_id: UUID
    duration: float
    subtitle_path: str | None = None


@register
class MovieAnalyzed(DomainEvent):
    """MovieAnalysis produced candidate spans + dominant emotion."""

    event_type: ClassVar[str] = "movie.analyzed"

    movie_id: UUID
    scene_count: int
    dominant_emotion: str
    candidate_spans: list[tuple[float, float]]
    language: str
```

Create `src/vpipe/contexts/movies/domain.py`:

```python
"""Movie aggregate: invariants + forward-only status machine + event recording.

Pure domain — imports only stdlib, pydantic, and vpipe.core (+ this context's
integration events). NEVER imports sqlalchemy/fastapi/redis. All EventMeta is
built via ``make_meta`` so every event on a run inherits one correlation_id (D3).
"""
from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, field_validator

from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta, make_meta
from vpipe.core.ids import MovieId, TenantId, new_movie_id
from vpipe.contexts.movies.integration import MovieAdded, MovieAnalyzed, MovieScanned

_PRODUCER = "vpipe.contexts.movies"


class MovieStatus(StrEnum):
    """Forward-only lifecycle; any non-terminal state may fail."""

    REGISTERED = "registered"
    SCANNED = "scanned"
    ANALYZED = "analyzed"
    FAILED = "failed"


# Allowed forward transitions (terminal states have no outgoing edges).
_ALLOWED: dict[MovieStatus, set[MovieStatus]] = {
    MovieStatus.REGISTERED: {MovieStatus.SCANNED, MovieStatus.FAILED},
    MovieStatus.SCANNED: {MovieStatus.ANALYZED, MovieStatus.FAILED},
    MovieStatus.ANALYZED: {MovieStatus.FAILED},
    MovieStatus.FAILED: set(),
}


def _now() -> datetime:
    return datetime.now(UTC)


class Movie(BaseModel):
    """A source movie tracked through registration → scan → analysis."""

    model_config = ConfigDict(extra="forbid", validate_assignment=False)

    id: MovieId
    tenant_id: TenantId
    title: str
    source: str
    language: str
    genre: str | None = None
    studio: str | None = None
    release_year: int | None = None
    duration: float | None = None
    source_path: str
    subtitle_path: str | None = None
    meta: dict = Field(default_factory=dict)
    status: MovieStatus = MovieStatus.REGISTERED
    created_at: datetime = Field(default_factory=_now)
    updated_at: datetime = Field(default_factory=_now)

    _events: list[tuple[DomainEvent, EventMeta]] = PrivateAttr(default_factory=list)

    @field_validator("source_path")
    @classmethod
    def _source_path_non_empty(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("source_path must be non-empty")
        return value

    @field_validator("release_year")
    @classmethod
    def _release_year_in_range(cls, value: int | None) -> int | None:
        if value is None:
            return value
        upper = _now().year + 2
        if not (1888 <= value <= upper):
            raise ValueError(f"release_year must be in [1888, {upper}]")
        return value

    # --- construction -----------------------------------------------------

    @classmethod
    def register(
        cls,
        *,
        tenant_id: TenantId,
        title: str,
        source: str,
        language: str,
        source_path: str,
        genre: str | None = None,
        studio: str | None = None,
        release_year: int | None = None,
        subtitle_path: str | None = None,
        meta: dict | None = None,
    ) -> "Movie":
        """Create a REGISTERED movie and record a ``movie.added`` event."""
        movie = cls(
            id=new_movie_id(),
            tenant_id=tenant_id,
            title=title,
            source=source,
            language=language,
            source_path=source_path,
            genre=genre,
            studio=studio,
            release_year=release_year,
            subtitle_path=subtitle_path,
            meta=meta or {},
            status=MovieStatus.REGISTERED,
        )
        movie._record(
            MovieAdded(
                movie_id=movie.id,
                source_path=source_path,
                source=source,
                language=language,
                title=title,
            )
        )
        return movie

    # --- mutators ---------------------------------------------------------

    def mark_scanned(self, duration: float, subtitle_path: str | None = None) -> None:
        """Transition REGISTERED → SCANNED, recording ``movie.scanned``."""
        if duration <= 0:
            raise InvariantViolation("duration must be > 0 on scan")
        self._transition(MovieStatus.SCANNED)
        self.duration = duration
        if subtitle_path is not None:
            self.subtitle_path = subtitle_path
        self.updated_at = _now()
        self._record(
            MovieScanned(
                movie_id=self.id,
                duration=duration,
                subtitle_path=self.subtitle_path,
            )
        )

    def mark_analyzed(self, summary: dict) -> None:
        """Transition SCANNED → ANALYZED, recording ``movie.analyzed``."""
        self._transition(MovieStatus.ANALYZED)
        self.updated_at = _now()
        self._record(
            MovieAnalyzed(
                movie_id=self.id,
                scene_count=int(summary["scene_count"]),
                dominant_emotion=str(summary["dominant_emotion"]),
                candidate_spans=[tuple(span) for span in summary["candidate_spans"]],
                language=str(summary.get("language", self.language)),
            )
        )

    def mark_failed(self, reason: str) -> None:
        """Transition any non-terminal state → FAILED (no integration event)."""
        self._transition(MovieStatus.FAILED)
        self.meta = {**self.meta, "failure_reason": reason}
        self.updated_at = _now()

    # --- event buffer -----------------------------------------------------

    def pull_events(self) -> list[tuple[DomainEvent, EventMeta]]:
        """Return and clear buffered (event, meta) pairs."""
        drained = list(self._events)
        self._events.clear()
        return drained

    # --- internals --------------------------------------------------------

    def _transition(self, target: MovieStatus) -> None:
        if target not in _ALLOWED[self.status]:
            raise InvalidStateTransition(
                f"illegal movie transition {self.status.value} -> {target.value}"
            )
        self.status = target

    def _record(self, event: DomainEvent) -> None:
        # Build meta through make_meta so every event on this run shares one
        # correlation_id (D3) — NEVER `correlation_id=uuid4()` inline.
        meta = make_meta(
            event_type=event.event_type,
            tenant_id=self.tenant_id,
            aggregate_id=self.id,
            producer=_PRODUCER,
        )
        self._events.append((event, meta))
```

#### Step 4 — Run the unit test (expect PASS)

```bash
python -m pytest tests/unit/test_movie_domain.py -q
```

Expected PASS: 6 passed. `register` records `movie.added`; the illegal `ANALYZED → SCANNED` raises `InvalidStateTransition`; `mark_scanned(0)` raises `InvariantViolation`; `release_year=1500` raises `ValidationError`; and all three events on the run share one `correlation_id` (make_meta threading).

#### Step 5 — Commit

```bash
git add src/vpipe/contexts/__init__.py src/vpipe/contexts/movies/__init__.py \
        src/vpipe/contexts/movies/integration.py src/vpipe/contexts/movies/domain.py \
        tests/unit/test_movie_domain.py
git commit -m "feat: add Movie aggregate with invariants and integration events"
```

---

#### Step 6 — Write the failing integration test

Create `tests/integration/test_movie_repository.py`:

```python
"""Integration tests (sqlite): tenant-scoped MovieRepository."""
from __future__ import annotations

import pytest
import sqlalchemy.exc

from vpipe.core.ids import new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.contexts.movies.domain import Movie
from vpipe.contexts.movies.infrastructure import (
    MovieORM,  # noqa: F401 -- ensures table registered on Base.metadata
    SqlAlchemyMovieRepository,
)


@pytest.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/movies.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


def _movie(tenant_id, source_path: str) -> Movie:
    return Movie.register(
        tenant_id=tenant_id,
        title="T",
        source="local",
        language="en",
        source_path=source_path,
    )


async def test_add_and_get_roundtrip(session_factory) -> None:
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant.tenant_id, "/library/a.mp4")
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant)
        await repo.add(movie)
        await session.commit()
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant)
        loaded = await repo.get(movie.id)
    assert loaded is not None
    assert loaded.id == movie.id
    assert loaded.source_path == "/library/a.mp4"
    assert loaded.title == "T"
    assert loaded.tenant_id == tenant.tenant_id


async def test_get_by_source_path_is_tenant_scoped(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/shared.mp4")
    async with session_factory() as session:
        await SqlAlchemyMovieRepository(session, tenant_a).add(movie)
        await session.commit()
    async with session_factory() as session:
        found = await SqlAlchemyMovieRepository(session, tenant_a).get_by_source_path(
            "/library/shared.mp4"
        )
        missing = await SqlAlchemyMovieRepository(session, tenant_b).get_by_source_path(
            "/library/shared.mp4"
        )
    assert found is not None and found.id == movie.id
    assert missing is None


async def test_get_other_tenant_id_returns_none(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/iso.mp4")
    async with session_factory() as session:
        await SqlAlchemyMovieRepository(session, tenant_a).add(movie)
        await session.commit()
    async with session_factory() as session:
        # tenant B cannot see tenant A's row even by exact id
        assert await SqlAlchemyMovieRepository(session, tenant_b).get(movie.id) is None


async def test_unique_source_path_per_tenant_enforced(session_factory) -> None:
    tenant = TenantContext(tenant_id=new_tenant_id())
    m1 = _movie(tenant.tenant_id, "/library/dup.mp4")
    m2 = _movie(tenant.tenant_id, "/library/dup.mp4")
    with pytest.raises(sqlalchemy.exc.IntegrityError):
        async with session_factory() as session:
            repo = SqlAlchemyMovieRepository(session, tenant)
            await repo.add(m1)
            await repo.add(m2)  # flush inside add trips UNIQUE(tenant_id, source_path)
```

#### Step 7 — Run the integration test (expect FAIL)

```bash
python -m pytest tests/integration/test_movie_repository.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.contexts.movies.infrastructure'` — the ORM and repository do not exist yet.

#### Step 8 — Implement the infrastructure (ORM + tenant-scoped repository)

Create `src/vpipe/contexts/movies/infrastructure.py`:

```python
"""SQLAlchemy persistence for the Movies context.

Infrastructure ring: may import sqlalchemy + persistence base + this context's
domain. Enforces multi-tenancy centrally — every query auto-filters by the
UoW's tenant, ``add``/``update`` stamp/guard tenant_id, and a cross-tenant
write raises CrossTenantAccess.
"""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import Float, Integer, String, UniqueConstraint, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.errors import CrossTenantAccess, InvariantViolation
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin
from vpipe.contexts.movies.domain import Movie, MovieStatus

# Mapped ORM attribute names that mirror the domain scalar fields.
_SCALAR_FIELDS = (
    "title",
    "source",
    "language",
    "genre",
    "studio",
    "release_year",
    "duration",
    "source_path",
    "subtitle_path",
)


class MovieORM(Base, TenantMixin, TimestampMixin):
    """Movies table. Uniqueness is per-tenant on the source path."""

    __tablename__ = "movies"
    __table_args__ = (
        UniqueConstraint("tenant_id", "source_path", name="uq_movies_tenant_source_path"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    title: Mapped[str] = mapped_column(String(512))
    source: Mapped[str] = mapped_column(String(128))
    language: Mapped[str] = mapped_column(String(32))
    genre: Mapped[str | None] = mapped_column(String(128), nullable=True)
    studio: Mapped[str | None] = mapped_column(String(256), nullable=True)
    release_year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    duration: Mapped[float | None] = mapped_column(Float, nullable=True)
    source_path: Mapped[str] = mapped_column(String(1024))
    subtitle_path: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    # Domain attr `meta` maps to the reserved-name-safe DB column "metadata".
    meta: Mapped[dict] = mapped_column("metadata", PortableJSON, default=dict)
    status: Mapped[str] = mapped_column(String(32), default=MovieStatus.REGISTERED.value)


class SqlAlchemyMovieRepository:
    """Tenant-scoped MovieRepository over an AsyncSession."""

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    async def add(self, entity: Movie) -> Movie:
        self._guard_tenant(entity)
        orm = self._to_orm(entity)
        self._session.add(orm)
        await self._session.flush()
        return entity

    async def get(self, id: UUID) -> Movie | None:
        stmt = select(MovieORM).where(
            MovieORM.id == id,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(orm) if orm is not None else None

    async def update(self, entity: Movie) -> Movie:
        self._guard_tenant(entity)
        stmt = select(MovieORM).where(
            MovieORM.id == entity.id,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        if orm is None:
            raise InvariantViolation(f"movie {entity.id} not found for tenant scope")
        for field in _SCALAR_FIELDS:
            setattr(orm, field, getattr(entity, field))
        orm.meta = entity.meta
        orm.status = entity.status.value
        orm.updated_at = entity.updated_at
        await self._session.flush()
        return entity

    async def get_by_source_path(self, path: str) -> Movie | None:
        stmt = select(MovieORM).where(
            MovieORM.source_path == path,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(orm) if orm is not None else None

    # --- helpers ----------------------------------------------------------

    def _guard_tenant(self, entity: Movie) -> None:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"movie tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )

    def _to_orm(self, entity: Movie) -> MovieORM:
        return MovieORM(
            id=entity.id,
            tenant_id=self._tenant.tenant_id,
            title=entity.title,
            source=entity.source,
            language=entity.language,
            genre=entity.genre,
            studio=entity.studio,
            release_year=entity.release_year,
            duration=entity.duration,
            source_path=entity.source_path,
            subtitle_path=entity.subtitle_path,
            meta=entity.meta,
            status=entity.status.value,
            created_at=entity.created_at,
            updated_at=entity.updated_at,
        )

    def _to_domain(self, orm: MovieORM) -> Movie:
        return Movie(
            id=orm.id,
            tenant_id=orm.tenant_id,
            title=orm.title,
            source=orm.source,
            language=orm.language,
            genre=orm.genre,
            studio=orm.studio,
            release_year=orm.release_year,
            duration=orm.duration,
            source_path=orm.source_path,
            subtitle_path=orm.subtitle_path,
            meta=dict(orm.meta or {}),
            status=MovieStatus(orm.status),
            created_at=orm.created_at,
            updated_at=orm.updated_at,
        )
```

#### Step 9 — Run the integration test (expect PASS)

```bash
python -m pytest tests/integration/test_movie_repository.py -q
```

Expected PASS: 4 passed. `add`+`get` round-trips; `get_by_source_path` and `get` are tenant-scoped (tenant B sees `None`); the second `add` with a duplicate `source_path` raises `sqlalchemy.exc.IntegrityError` from `UNIQUE(tenant_id, source_path)`.

#### Step 10 — Run the whole Movies suite + import boundary check

```bash
python -m pytest tests/unit/test_movie_domain.py tests/integration/test_movie_repository.py -q
lint-imports
```

Expected: 10 passed; `lint-imports` green (domain imports only core + integration; infrastructure is the only file importing sqlalchemy; no cross-context import).

#### Step 11 — Commit

```bash
git add src/vpipe/contexts/movies/infrastructure.py tests/integration/test_movie_repository.py
git commit -m "feat: add tenant-scoped SqlAlchemyMovieRepository with MovieORM"
```


---

### T11: Clips context: domain + infrastructure

**Deliverable:** `Clip` / `TimeRange` invariants (zero-length + reversed + negative-start ranges rejected, `duration == end − start`, `viral_score ∈ [0,1]`), a `ClipDiscovered` integration event (carrying BOTH `clip_id` and `movie_id`), a `Clip.discover` that builds its EventMeta via **`make_meta`** (so one `correlation_id` threads the run — per D3), and a tenant-scoped `SqlAlchemyClipRepository` with `list_for_movie`. Depends on T2 (ids/tenancy/errors), T3 (events/register/make_meta), T5 (`ClipRepository` protocol), T9 (`Base`/`TenantMixin`/`TimestampMixin`/`PortableJSON`), and — in the integration test only — T10's `MovieORM` (FK target).

#### Files
- **Create:** `src/vpipe/contexts/clips/__init__.py`
- **Create:** `src/vpipe/contexts/clips/integration.py`
- **Create:** `src/vpipe/contexts/clips/domain.py`
- **Create:** `src/vpipe/contexts/clips/infrastructure.py`
- **Test:** `tests/unit/test_clip_domain.py`
- **Test:** `tests/integration/test_clip_repository.py`

#### Interfaces

**Consumes (exact signatures from named ledger tasks — do not redefine):**

- From **T2** `core/ids.py`: `ClipId`, `MovieId`, `TenantId` (thin `uuid.UUID` subclasses) and factories `new_clip_id() -> ClipId`, `new_movie_id() -> MovieId`, `new_tenant_id() -> TenantId`.
- From **T2** `core/errors.py`: `class InvariantViolation(VpipeError)`, `class CrossTenantAccess(VpipeError)`.
- From **T2** `core/tenancy.py`: `@dataclass(frozen=True, slots=True) class TenantContext { tenant_id: TenantId }`.
- From **T3** `core/events.py`: `class DomainEvent(BaseModel)` (`model_config = ConfigDict(extra="forbid")`, `event_type: ClassVar[str]`); `class EventMeta(BaseModel)` with `event_id: UUID = uuid4 default`, `event_type: str`, `occurred_at: datetime`, `tenant_id: UUID`, `correlation_id: UUID`, `causation_id: UUID | None = None`, `producer: str`, `aggregate_id: UUID | None = None`, `schema_version: int = 1`; `register(cls)` decorator (registers by `cls.event_type`); the SINGLE EventMeta factory `make_meta(*, event_type: str, tenant_id: UUID, aggregate_id: UUID, producer: str, causation_id: UUID | None = None) -> EventMeta` (sets `correlation_id = current_correlation() or new_correlation()`).
- From **T5** `core/ports/repository.py`: `class ClipRepository(Repository["Clip"], Protocol)` with `async add(entity) -> Clip`, `async get(id: UUID) -> Clip | None`, `async update(entity) -> Clip`, `async list_for_movie(movie_id: UUID) -> list["Clip"]`.
- From **T9** `persistence/base.py`: `class Base(AsyncAttrs, DeclarativeBase)`; `PortableJSON`; `class TenantMixin { tenant_id: Mapped[UUID] = mapped_column(index=True) }`; `class TimestampMixin { created_at; updated_at }`.
- From **T9** `persistence/engine.py`: `create_engine(dsn: str) -> AsyncEngine`; `create_session_factory(engine) -> async_sessionmaker[AsyncSession]`.
- From **T10** (integration test only) `contexts/movies/infrastructure.py`: `class MovieORM(Base, TenantMixin, TimestampMixin)` `__tablename__ = "movies"` — imported so the FK target table is created.

**Produces (other tasks — T18 `DiscoverClips`, T13 UoW, T16 migrations — rely on these verbatim):**

- `domain.py`: `@dataclass(frozen=True, slots=True) class TimeRange { start: float; end: float; duration: float (property) }` — `__post_init__` enforces `0 <= start < end`, else `InvariantViolation`.
- `domain.py`: `class ClipStatus(StrEnum) { DISCOVERED, SCORED, RENDERED, PUBLISHED, FAILED }`.
- `domain.py`: `class Clip(BaseModel)` with fields `id: ClipId`, `tenant_id: TenantId`, `movie_id: MovieId`, `start_time: float`, `end_time: float`, `duration: float`, `viral_score: float | None = None`, `emotion: str | None = None`, `characters: list[str] = []`, `transcript: str | None = None`, `status: ClipStatus = DISCOVERED`, `created_at`, `updated_at`, private `_events`; `@classmethod discover(tenant_id: TenantId, movie_id: MovieId, rng: TimeRange, viral_score: float | None = None, emotion: str | None = None) -> Clip` (records `ClipDiscovered`, meta via `make_meta`); `pull_events() -> list[tuple[DomainEvent, EventMeta]]`; `model_validator` enforcing `duration == end − start` and `viral_score ∈ [0,1]`.
- `integration.py`: `@register class ClipDiscovered(DomainEvent)` `event_type = "clip.discovered"` with `clip_id, movie_id, start_time, end_time, viral_score, emotion, transcript` (BOTH `clip_id` and `movie_id` are required — `movie_id` drives D2 workflow routing).
- `infrastructure.py`: `class ClipORM(Base, TenantMixin, TimestampMixin)` `__tablename__ = "clips"` with FK `movie_id -> movies.id`; `class SqlAlchemyClipRepository(session, tenant: TenantContext)` implementing `ClipRepository` (auto tenant scope + stamp + `CrossTenantAccess` on mismatch) with `list_for_movie`; `_to_domain` / `_to_orm` mappers.

---

#### Step 1 — Write the failing unit test (domain invariants + `discover`)

Create `tests/unit/test_clip_domain.py`:

```python
"""Unit tests for the clips domain: TimeRange + Clip invariants and discovery."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import new_clip_id, new_movie_id, new_tenant_id
from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the run correlation per test so threading assertions are deterministic."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_timerange_rejects_zero_length() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(5.0, 5.0)


def test_timerange_rejects_reversed() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(9.0, 3.0)


def test_timerange_rejects_negative_start() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(-1.0, 3.0)


def test_timerange_duration_is_span() -> None:
    assert TimeRange(10.0, 25.0).duration == 15.0


def test_clip_duration_must_match_span() -> None:
    now = datetime.now(timezone.utc)
    with pytest.raises(InvariantViolation):
        Clip(
            id=new_clip_id(),
            tenant_id=new_tenant_id(),
            movie_id=new_movie_id(),
            start_time=0.0,
            end_time=10.0,
            duration=5.0,
            created_at=now,
            updated_at=now,
        )


def test_clip_viral_score_out_of_range() -> None:
    with pytest.raises(InvariantViolation):
        Clip.discover(new_tenant_id(), new_movie_id(), TimeRange(0.0, 10.0), viral_score=1.5)


def test_discover_records_event_and_sets_fields() -> None:
    tenant = new_tenant_id()
    movie = new_movie_id()
    clip = Clip.discover(tenant, movie, TimeRange(10.0, 25.0), viral_score=0.8, emotion="joy")

    assert clip.status is ClipStatus.DISCOVERED
    assert clip.duration == 15.0
    assert clip.viral_score == 0.8

    events = clip.pull_events()
    assert len(events) == 1
    event, meta = events[0]
    assert event.event_type == "clip.discovered"
    assert event.clip_id == clip.id
    assert event.movie_id == movie
    assert event.start_time == 10.0 and event.end_time == 25.0
    assert meta.tenant_id == tenant
    assert meta.aggregate_id == clip.id
    # events drained exactly once
    assert clip.pull_events() == []


def test_discovered_clips_share_one_correlation_id() -> None:
    # D3: make_meta threads one correlation across every clip discovered on the run.
    tenant = new_tenant_id()
    movie = new_movie_id()
    first = Clip.discover(tenant, movie, TimeRange(10.0, 25.0))
    second = Clip.discover(tenant, movie, TimeRange(60.0, 78.0))
    m1 = first.pull_events()[0][1]
    m2 = second.pull_events()[0][1]
    assert m1.correlation_id == m2.correlation_id
```

#### Step 2 — Run it, see it FAIL

```bash
python -m pytest tests/unit/test_clip_domain.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.contexts.clips.domain'` (the package and module do not exist yet).

#### Step 3 — Create the empty package marker

Create `src/vpipe/contexts/clips/__init__.py`:

```python
"""Clips bounded context: viral-clip discovery domain, integration events, ORM."""
```

#### Step 4 — Implement the integration event

Create `src/vpipe/contexts/clips/integration.py`:

```python
"""Published integration events for the clips context (contract other contexts consume).

``ClipDiscovered`` carries BOTH ``clip_id`` (the emitting aggregate) and
``movie_id`` — the engine routes the workflow by ``movie_id`` (D2), never by the
clip aggregate id.
"""
from __future__ import annotations

from typing import ClassVar
from uuid import UUID

from vpipe.core.events import DomainEvent, register


@register
class ClipDiscovered(DomainEvent):
    """A candidate viral clip was discovered within a movie."""

    event_type: ClassVar[str] = "clip.discovered"

    clip_id: UUID
    movie_id: UUID
    start_time: float
    end_time: float
    viral_score: float | None = None
    emotion: str | None = None
    transcript: str | None = None
```

#### Step 5 — Implement the domain

Create `src/vpipe/contexts/clips/domain.py`:

```python
"""Clip aggregate + TimeRange value object with tenant-aware invariants.

Pure domain — imports only stdlib, pydantic, and vpipe.core (+ this context's
integration event). ``Clip.discover`` builds its EventMeta via ``make_meta`` so
every clip discovered on a run inherits the run's one correlation_id (D3) —
NEVER ``correlation_id=uuid4()`` inline.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta, make_meta
from vpipe.core.ids import ClipId, MovieId, TenantId, new_clip_id
from vpipe.contexts.clips.integration import ClipDiscovered

_DURATION_TOLERANCE = 1e-9
_PRODUCER = "clips.domain"


@dataclass(frozen=True, slots=True)
class TimeRange:
    """A validated half-open time span ``[start, end)`` in seconds."""

    start: float
    end: float

    def __post_init__(self) -> None:
        if self.start < 0:
            raise InvariantViolation(f"TimeRange.start must be >= 0, got {self.start}")
        if self.end <= self.start:
            raise InvariantViolation(
                f"TimeRange requires start < end, got start={self.start} end={self.end}"
            )

    @property
    def duration(self) -> float:
        """Length of the span in seconds."""
        return self.end - self.start


class ClipStatus(StrEnum):
    """Lifecycle of a clip; forward-moving through the pipeline."""

    DISCOVERED = "discovered"
    SCORED = "scored"
    RENDERED = "rendered"
    PUBLISHED = "published"
    FAILED = "failed"


class Clip(BaseModel):
    """A candidate viral clip carved out of a movie."""

    model_config = ConfigDict(validate_assignment=False)

    id: ClipId
    tenant_id: TenantId
    movie_id: MovieId
    start_time: float
    end_time: float
    duration: float
    viral_score: float | None = None
    emotion: str | None = None
    characters: list[str] = Field(default_factory=list)
    transcript: str | None = None
    status: ClipStatus = ClipStatus.DISCOVERED
    created_at: datetime
    updated_at: datetime

    _events: list[tuple[DomainEvent, EventMeta]] = PrivateAttr(default_factory=list)

    @model_validator(mode="after")
    def _check_invariants(self) -> "Clip":
        if abs(self.duration - (self.end_time - self.start_time)) > _DURATION_TOLERANCE:
            raise InvariantViolation(
                f"duration {self.duration} != end-start "
                f"{self.end_time - self.start_time} for clip {self.id}"
            )
        if self.viral_score is not None and not (0.0 <= self.viral_score <= 1.0):
            raise InvariantViolation(
                f"viral_score must be in [0, 1], got {self.viral_score}"
            )
        return self

    @classmethod
    def discover(
        cls,
        tenant_id: TenantId,
        movie_id: MovieId,
        rng: TimeRange,
        viral_score: float | None = None,
        emotion: str | None = None,
    ) -> "Clip":
        """Create a DISCOVERED clip from a validated span, recording ClipDiscovered."""
        now = datetime.now(timezone.utc)
        clip = cls(
            id=new_clip_id(),
            tenant_id=tenant_id,
            movie_id=movie_id,
            start_time=rng.start,
            end_time=rng.end,
            duration=rng.duration,
            viral_score=viral_score,
            emotion=emotion,
            status=ClipStatus.DISCOVERED,
            created_at=now,
            updated_at=now,
        )
        event = ClipDiscovered(
            clip_id=clip.id,
            movie_id=clip.movie_id,
            start_time=clip.start_time,
            end_time=clip.end_time,
            viral_score=clip.viral_score,
            emotion=clip.emotion,
            transcript=clip.transcript,
        )
        # Build meta via make_meta so the correlation threads the whole run (D3).
        meta = make_meta(
            event_type=ClipDiscovered.event_type,
            tenant_id=tenant_id,
            aggregate_id=clip.id,
            producer=_PRODUCER,
        )
        clip._events.append((event, meta))
        return clip

    def pull_events(self) -> list[tuple[DomainEvent, EventMeta]]:
        """Return and clear the buffered domain events (drained exactly once)."""
        drained = list(self._events)
        self._events.clear()
        return drained
```

> Note: `InvariantViolation` is not a `ValueError`/`AssertionError`, so Pydantic v2 lets it propagate unwrapped out of `model_validator` — the tests catch `InvariantViolation` directly, not `ValidationError`.

#### Step 6 — Run the unit test, see it PASS

```bash
python -m pytest tests/unit/test_clip_domain.py -q
```

Expected PASS: all 8 tests green (including the correlation-threading assertion: two `discover` calls on one run share one `correlation_id`).

#### Step 7 — Commit

```bash
git add src/vpipe/contexts/clips/__init__.py \
        src/vpipe/contexts/clips/integration.py \
        src/vpipe/contexts/clips/domain.py \
        tests/unit/test_clip_domain.py
git commit -m "feat(clips): Clip aggregate + TimeRange invariants + ClipDiscovered event"
```

---

#### Step 8 — Write the failing integration test (tenant-scoped repository)

Create `tests/integration/test_clip_repository.py`:

```python
"""Integration tests for SqlAlchemyClipRepository: list_for_movie + tenant scoping."""
from __future__ import annotations

import pytest

from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_movie_id, new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.contexts.clips.domain import Clip, TimeRange
from vpipe.contexts.clips.infrastructure import SqlAlchemyClipRepository
from vpipe.contexts.movies.infrastructure import MovieORM  # FK target: creates movies table


@pytest.fixture
async def session_factory(tmp_path):
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'clips.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


async def _insert_movie(session, tenant, movie_id) -> None:
    session.add(
        MovieORM(
            id=movie_id,
            tenant_id=tenant,
            title="M",
            source="src",
            language="en",
            source_path=f"/{movie_id}.mp4",
            status="registered",
        )
    )
    await session.flush()


async def test_list_for_movie_returns_two_scoped_clips(session_factory) -> None:
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0)))
        await repo.add(Clip.discover(tenant, movie_id, TimeRange(60.0, 78.0)))
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        clips = await repo.list_for_movie(movie_id)

    assert len(clips) == 2
    assert {round(c.duration, 3) for c in clips} == {15.0, 18.0}
    assert all(c.tenant_id == tenant and c.movie_id == movie_id for c in clips)


async def test_cross_tenant_isolation(session_factory) -> None:
    tenant_a = new_tenant_id()
    tenant_b = new_tenant_id()
    ctx_a = TenantContext(tenant_id=tenant_a)
    ctx_b = TenantContext(tenant_id=tenant_b)
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant_a, movie_id)
        clip = Clip.discover(tenant_a, movie_id, TimeRange(10.0, 25.0))
        await SqlAlchemyClipRepository(session, ctx_a).add(clip)
        await session.commit()

    async with session_factory() as session:
        repo_b = SqlAlchemyClipRepository(session, ctx_b)
        assert await repo_b.list_for_movie(movie_id) == []
        with pytest.raises(CrossTenantAccess):
            await repo_b.get(clip.id)


async def test_add_rejects_foreign_tenant_entity(session_factory) -> None:
    tenant_a = new_tenant_id()
    tenant_b = new_tenant_id()
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant_a, movie_id)
        # repo scoped to B, but the clip belongs to A -> reject on add
        repo_b = SqlAlchemyClipRepository(session, TenantContext(tenant_id=tenant_b))
        clip = Clip.discover(tenant_a, movie_id, TimeRange(10.0, 25.0))
        with pytest.raises(CrossTenantAccess):
            await repo_b.add(clip)
```

#### Step 9 — Run it, see it FAIL

```bash
python -m pytest tests/integration/test_clip_repository.py -q
```

Expected FAIL: `ImportError: cannot import name 'SqlAlchemyClipRepository' from 'vpipe.contexts.clips.infrastructure'` (the `infrastructure` module does not exist yet).

#### Step 10 — Implement the infrastructure

Create `src/vpipe/contexts/clips/infrastructure.py`:

```python
"""SQLAlchemy ORM + tenant-scoped repository for the clips context."""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import ForeignKey, String, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import Uuid

from vpipe.core.errors import CrossTenantAccess
from vpipe.core.observability import get_logger
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin
from vpipe.contexts.clips.domain import Clip, ClipStatus

_logger = get_logger("vpipe.contexts.clips.infrastructure")


class ClipORM(Base, TenantMixin, TimestampMixin):
    """Persistence row for a discovered clip. Uniqueness/scoping is per tenant."""

    __tablename__ = "clips"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    movie_id: Mapped[UUID] = mapped_column(
        Uuid, ForeignKey("movies.id"), index=True, nullable=False
    )
    start_time: Mapped[float] = mapped_column(nullable=False)
    end_time: Mapped[float] = mapped_column(nullable=False)
    duration: Mapped[float] = mapped_column(nullable=False)
    viral_score: Mapped[float | None] = mapped_column(nullable=True)
    emotion: Mapped[str | None] = mapped_column(String(64), nullable=True)
    characters: Mapped[list] = mapped_column(PortableJSON, default=list, nullable=False)
    transcript: Mapped[str | None] = mapped_column(String, nullable=True)
    status: Mapped[str] = mapped_column(
        String(32), default=ClipStatus.DISCOVERED.value, nullable=False
    )


def _to_orm(clip: Clip) -> ClipORM:
    """Map a domain Clip to its ORM row."""
    return ClipORM(
        id=clip.id,
        tenant_id=clip.tenant_id,
        movie_id=clip.movie_id,
        start_time=clip.start_time,
        end_time=clip.end_time,
        duration=clip.duration,
        viral_score=clip.viral_score,
        emotion=clip.emotion,
        characters=list(clip.characters),
        transcript=clip.transcript,
        status=clip.status.value,
        created_at=clip.created_at,
        updated_at=clip.updated_at,
    )


def _to_domain(orm: ClipORM) -> Clip:
    """Map an ORM row to a domain Clip."""
    return Clip(
        id=orm.id,
        tenant_id=orm.tenant_id,
        movie_id=orm.movie_id,
        start_time=orm.start_time,
        end_time=orm.end_time,
        duration=orm.duration,
        viral_score=orm.viral_score,
        emotion=orm.emotion,
        characters=list(orm.characters or []),
        transcript=orm.transcript,
        status=ClipStatus(orm.status),
        created_at=orm.created_at,
        updated_at=orm.updated_at,
    )


class SqlAlchemyClipRepository:
    """Tenant-scoped ClipRepository: auto-filters and stamps ``tenant_id``."""

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant
        self._log = _logger.bind(tenant_id=str(tenant.tenant_id))

    async def add(self, entity: Clip) -> Clip:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )
        orm = _to_orm(entity)
        orm.tenant_id = self._tenant.tenant_id
        self._session.add(orm)
        await self._session.flush()
        self._log.info(
            "clip_added", clip_id=str(entity.id), movie_id=str(entity.movie_id)
        )
        return entity

    async def get(self, id: UUID) -> Clip | None:
        orm = await self._session.get(ClipORM, id)
        if orm is None:
            return None
        if orm.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip {id} not visible to tenant {self._tenant.tenant_id}"
            )
        return _to_domain(orm)

    async def update(self, entity: Clip) -> Clip:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )
        orm = await self._session.get(ClipORM, entity.id)
        if orm is None or orm.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip {entity.id} not visible to tenant {self._tenant.tenant_id}"
            )
        orm.viral_score = entity.viral_score
        orm.emotion = entity.emotion
        orm.characters = list(entity.characters)
        orm.transcript = entity.transcript
        orm.status = entity.status.value
        orm.updated_at = entity.updated_at
        await self._session.flush()
        return entity

    async def list_for_movie(self, movie_id: UUID) -> list[Clip]:
        stmt = (
            select(ClipORM)
            .where(
                ClipORM.tenant_id == self._tenant.tenant_id,
                ClipORM.movie_id == movie_id,
            )
            .order_by(ClipORM.start_time)
        )
        result = await self._session.execute(stmt)
        return [_to_domain(orm) for orm in result.scalars().all()]
```

#### Step 11 — Run the integration test, see it PASS

```bash
python -m pytest tests/integration/test_clip_repository.py -q
```

Expected PASS: all 3 tests green (`list_for_movie` returns 2 scoped clips; tenant B sees none and `get` raises `CrossTenantAccess`; `add` of a foreign-tenant clip raises).

#### Step 12 — Run the whole clips slice + import contracts

```bash
python -m pytest tests/unit/test_clip_domain.py tests/integration/test_clip_repository.py -q
lint-imports
```

Expected PASS: 11 tests green; `lint-imports` reports contracts kept (clips context imports only `core.*` + `persistence.base` in `src/`; the cross-context `MovieORM` import lives in the test tree, which the contracts do not govern).

#### Step 13 — Commit

```bash
git add src/vpipe/contexts/clips/infrastructure.py \
        tests/integration/test_clip_repository.py
git commit -m "feat(clips): tenant-scoped SqlAlchemyClipRepository with list_for_movie"
```


---

### T12: Tenants context + control-plane ORMs + seed

**Goal:** the `tenants` table with an idempotent default-tenant seed, plus behaviorless ORM stubs (`channels`, `publications`, `analytics`, `compliance_events`) so the single Alembic migration (T16) and `Base.metadata` are schema-complete. Domain stays pure (no SQLAlchemy); every ORM lives in an `infrastructure.py`.

#### 1) Files

**Create**
- `src/vpipe/contexts/tenants/__init__.py`
- `src/vpipe/contexts/tenants/domain.py`
- `src/vpipe/contexts/tenants/infrastructure.py`
- `src/vpipe/contexts/channels/__init__.py` (confirm; may already exist empty from T1)
- `src/vpipe/contexts/channels/infrastructure.py`  (`ChannelORM` stub)
- `src/vpipe/contexts/publishing/__init__.py` (confirm)
- `src/vpipe/contexts/publishing/infrastructure.py`  (`PublicationORM` stub)
- `src/vpipe/contexts/analytics/__init__.py` (confirm)
- `src/vpipe/contexts/analytics/infrastructure.py`  (`AnalyticsORM` stub)
- `src/vpipe/contexts/compliance/__init__.py` (confirm)
- `src/vpipe/contexts/compliance/infrastructure.py`  (`ComplianceEventORM` stub)

**Test**
- `tests/integration/test_tenant_seed.py`

**Modify**: none.

> Note on the boundary invariant: the ledger phrase "(+domain stub ORM)" is realized as `infrastructure.py` per stub context, because `domain/application` MUST NOT import SQLAlchemy. `contexts/*` importing `vpipe.persistence.*` is permitted (persistence is shared infra, not another bounded context), so no import-linter contract is violated.

#### 2) Interfaces

**Consumes**

From **T9** (`src/vpipe/persistence/base.py`, `engine.py`) — exact symbols:
```python
class Base(AsyncAttrs, DeclarativeBase): ...
PortableJSON = JSON().with_variant(JSONB(), "postgresql")
class TenantMixin:      # tenant_id: Mapped[UUID] = mapped_column(index=True)
    ...
class TimestampMixin:   # created_at / updated_at, utcnow() server defaults
    ...
def create_engine(dsn: str) -> AsyncEngine: ...
def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]: ...
```

From **T2** (`src/vpipe/core/ids.py`) and **T3** (`src/vpipe/core/observability.py`):
```python
class TenantId(uuid.UUID): ...
def new_tenant_id() -> TenantId: ...          # uuid4-backed
def get_logger(name: str) -> structlog.BoundLogger: ...
```

**Produces** (other tasks — T16 migration, T20 container, T21 CLI `seed` — rely on these verbatim):
```python
# contexts/tenants/domain.py
class TenantStatus(StrEnum):
    ACTIVE = "active"; SUSPENDED = "suspended"

class Tenant(BaseModel):                       # frozen, extra="forbid"
    id: TenantId; name: str; slug: str
    status: TenantStatus = TenantStatus.ACTIVE
    created_at: datetime; updated_at: datetime

# contexts/tenants/infrastructure.py
class TenantORM(Base, TimestampMixin):         # __tablename__ = "tenants"; slug UNIQUE
    ...
class SqlAlchemyTenantRepository:
    def __init__(self, session: AsyncSession) -> None: ...
    async def get(self, tenant_id: UUID) -> Tenant | None: ...
    async def get_by_slug(self, slug: str) -> Tenant | None: ...
    async def add(self, tenant: Tenant) -> Tenant: ...
async def seed_default_tenant(session: AsyncSession) -> Tenant: ...   # idempotent by slug="default"

# stub ORMs (behaviorless; columns per spec §6)
class ChannelORM(Base, TenantMixin, TimestampMixin): ...         # __tablename__ = "channels"
class PublicationORM(Base, TenantMixin, TimestampMixin): ...     # __tablename__ = "publications"
class AnalyticsORM(Base, TenantMixin, TimestampMixin): ...       # __tablename__ = "analytics"
class ComplianceEventORM(Base, TenantMixin, TimestampMixin): ... # __tablename__ = "compliance_events"
```

---

#### Cycle A — tenants table + idempotent seed

**Step A1 — Write the failing integration test.**

Create `tests/integration/test_tenant_seed.py`:
```python
"""Integration tests for the tenants table and the idempotent default-tenant seed."""
from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from vpipe.core.ids import new_tenant_id
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.contexts.tenants.domain import TenantStatus
from vpipe.contexts.tenants.infrastructure import TenantORM, seed_default_tenant


@pytest.fixture
async def session_factory(tmp_path):
    """A file-backed SQLite engine with all tables created (in-memory is per-connection)."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'tenant.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


async def test_seed_twice_same_session_yields_one_row_same_id(session_factory):
    async with session_factory() as session:
        first = await seed_default_tenant(session)
        second = await seed_default_tenant(session)
        await session.commit()

    assert first.slug == "default"
    assert first.status is TenantStatus.ACTIVE
    assert second.id == first.id            # second call is a no-op, not a new tenant

    async with session_factory() as session:
        rows = (await session.execute(select(TenantORM))).scalars().all()
    assert len(rows) == 1
    assert rows[0].slug == "default"


async def test_seed_across_sessions_returns_same_row(session_factory):
    async with session_factory() as session:
        first = await seed_default_tenant(session)
        await session.commit()
    async with session_factory() as session:
        second = await seed_default_tenant(session)
        await session.commit()

    assert second.id == first.id

    async with session_factory() as session:
        count = len((await session.execute(select(TenantORM))).scalars().all())
    assert count == 1


async def test_tenant_slug_is_unique(session_factory):
    async with session_factory() as session:
        session.add(TenantORM(id=new_tenant_id(), name="A", slug="acme", status="active"))
        session.add(TenantORM(id=new_tenant_id(), name="B", slug="acme", status="active"))
        with pytest.raises(IntegrityError):
            await session.commit()
```

**Step A2 — Run it, expect FAIL.**
```bash
python -m pytest tests/integration/test_tenant_seed.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.contexts.tenants.infrastructure'` (collection error) — the domain and infrastructure modules do not exist yet.

**Step A3 — Implement the pure domain.**

Create `src/vpipe/contexts/tenants/__init__.py`:
```python
"""Tenants bounded context: the root of the multi-tenancy dimension."""
```

Create `src/vpipe/contexts/tenants/domain.py`:
```python
"""Tenant bounded-context domain model.

Pure domain: NO SQLAlchemy / infrastructure imports. The tenant is the root of
the tenant-isolation dimension carried by ``tenant_id`` on every other table.
"""
from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from vpipe.core.ids import TenantId


class TenantStatus(StrEnum):
    """Lifecycle state of a tenant."""

    ACTIVE = "active"
    SUSPENDED = "suspended"


class Tenant(BaseModel):
    """A customer tenant. Immutable value read from the control plane."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: TenantId
    name: str
    slug: str
    status: TenantStatus = TenantStatus.ACTIVE
    created_at: datetime
    updated_at: datetime
```

**Step A4 — Implement the ORM, repository, and idempotent seed.**

Create `src/vpipe/contexts/tenants/infrastructure.py`:
```python
"""Tenant persistence: ORM, control-plane repository, and default-tenant seeding.

The ``tenants`` table is itself the tenant root, so it carries NO ``tenant_id``
column (it does not use ``TenantMixin``). Repository access here is control-plane,
not tenant-scoped.
"""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.ids import TenantId, new_tenant_id
from vpipe.core.observability import get_logger
from vpipe.persistence.base import Base, TimestampMixin
from vpipe.contexts.tenants.domain import Tenant, TenantStatus

logger = get_logger(__name__)

DEFAULT_TENANT_SLUG = "default"
DEFAULT_TENANT_NAME = "Default Tenant"


class TenantORM(Base, TimestampMixin):
    """The ``tenants`` table. ``slug`` is globally unique (control-plane scope)."""

    __tablename__ = "tenants"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=new_tenant_id)
    name: Mapped[str] = mapped_column(String(255))
    slug: Mapped[str] = mapped_column(String(255), unique=True, index=True)
    status: Mapped[str] = mapped_column(String(32), default=TenantStatus.ACTIVE.value)


def _to_domain(orm: TenantORM) -> Tenant:
    """Map an ORM row to the pure domain value object."""
    return Tenant(
        id=TenantId(str(orm.id)),
        name=orm.name,
        slug=orm.slug,
        status=TenantStatus(orm.status),
        created_at=orm.created_at,
        updated_at=orm.updated_at,
    )


class SqlAlchemyTenantRepository:
    """Control-plane repository over the tenants table (not tenant-scoped)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, tenant_id: UUID) -> Tenant | None:
        """Load a tenant by primary key, or ``None`` if absent."""
        orm = await self._session.get(TenantORM, tenant_id)
        return _to_domain(orm) if orm is not None else None

    async def get_by_slug(self, slug: str) -> Tenant | None:
        """Load a tenant by its unique slug, or ``None`` if absent."""
        result = await self._session.execute(
            select(TenantORM).where(TenantORM.slug == slug)
        )
        orm = result.scalar_one_or_none()
        return _to_domain(orm) if orm is not None else None

    async def add(self, tenant: Tenant) -> Tenant:
        """Insert a tenant and return the persisted (timestamped) value."""
        orm = TenantORM(
            id=tenant.id,
            name=tenant.name,
            slug=tenant.slug,
            status=tenant.status.value,
        )
        self._session.add(orm)
        await self._session.flush()
        await self._session.refresh(orm)
        return _to_domain(orm)


async def seed_default_tenant(session: AsyncSession) -> Tenant:
    """Create the default tenant if absent; idempotent by ``slug == "default"``.

    Flushes (does not commit) so a caller can bundle seeding into a larger
    transaction. Returns the existing row on repeat calls, so the tenant id is
    stable across every invocation.
    """
    result = await session.execute(
        select(TenantORM).where(TenantORM.slug == DEFAULT_TENANT_SLUG)
    )
    existing = result.scalar_one_or_none()
    if existing is not None:
        logger.info(
            "tenant.seed.exists",
            slug=DEFAULT_TENANT_SLUG,
            tenant_id=str(existing.id),
        )
        return _to_domain(existing)

    orm = TenantORM(
        id=new_tenant_id(),
        name=DEFAULT_TENANT_NAME,
        slug=DEFAULT_TENANT_SLUG,
        status=TenantStatus.ACTIVE.value,
    )
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    logger.info("tenant.seeded", slug=DEFAULT_TENANT_SLUG, tenant_id=str(orm.id))
    return _to_domain(orm)
```

**Step A5 — Run, expect PASS.**
```bash
python -m pytest tests/integration/test_tenant_seed.py -q
```
Expected: `3 passed` — idempotent within a session, idempotent across sessions (same id, one row), and the unique-slug constraint raises `IntegrityError`.

**Step A6 — Commit.**
```bash
git add src/vpipe/contexts/tenants/__init__.py \
        src/vpipe/contexts/tenants/domain.py \
        src/vpipe/contexts/tenants/infrastructure.py \
        tests/integration/test_tenant_seed.py
git commit -m "feat: tenants context with idempotent default-tenant seed"
```

---

#### Cycle B — control-plane stub ORMs (schema completeness)

**Step B1 — Add the failing schema-completeness test.**

Append to `tests/integration/test_tenant_seed.py`:
```python
async def test_control_plane_stub_tables_create(tmp_path):
    """The behaviorless stub ORMs register on Base.metadata and create cleanly."""
    from vpipe.contexts.channels.infrastructure import ChannelORM
    from vpipe.contexts.publishing.infrastructure import PublicationORM
    from vpipe.contexts.analytics.infrastructure import AnalyticsORM
    from vpipe.contexts.compliance.infrastructure import ComplianceEventORM

    dsn = f"sqlite+aiosqlite:///{tmp_path / 'schema.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    tables = set(Base.metadata.tables)
    await engine.dispose()

    assert {"channels", "publications", "analytics", "compliance_events"} <= tables
    assert ChannelORM.__tablename__ == "channels"
    assert PublicationORM.__tablename__ == "publications"
    assert AnalyticsORM.__tablename__ == "analytics"
    assert ComplianceEventORM.__tablename__ == "compliance_events"
    # every stub carries the tenant dimension
    assert hasattr(ChannelORM, "tenant_id")
    assert hasattr(PublicationORM, "tenant_id")
```

**Step B2 — Run it, expect FAIL.**
```bash
python -m pytest tests/integration/test_tenant_seed.py::test_control_plane_stub_tables_create -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.contexts.channels.infrastructure'` — the stub infrastructure modules do not exist yet.

**Step B3 — Implement the channels stub ORM.**

Create `src/vpipe/contexts/channels/__init__.py` (if not already present from T1):
```python
"""Channels bounded context (scaffold: ORM stub only in this increment)."""
```

Create `src/vpipe/contexts/channels/infrastructure.py`:
```python
"""Channel ORM stub — schema completeness only, no behavior (spec §6).

Per-tenant configuration profiles (branding/subtitle/music/advertisement/
publishing) are stored as opaque, portable JSON blobs.
"""
from __future__ import annotations

from uuid import UUID, uuid4

from sqlalchemy import String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class ChannelORM(Base, TenantMixin, TimestampMixin):
    """A publishing channel and its per-tenant configuration profiles."""

    __tablename__ = "channels"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(255))
    platform: Mapped[str] = mapped_column(String(64))
    language: Mapped[str] = mapped_column(String(16))
    branding_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    subtitle_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    music_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    advertisement_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    publishing_schedule: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    publishing_rules: Mapped[dict] = mapped_column(PortableJSON, default=dict)
```

**Step B4 — Implement the publishing stub ORM.**

Create `src/vpipe/contexts/publishing/__init__.py` (if absent):
```python
"""Publishing bounded context (scaffold: ORM stub only in this increment)."""
```

Create `src/vpipe/contexts/publishing/infrastructure.py`:
```python
"""Publication ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class PublicationORM(Base, TenantMixin, TimestampMixin):
    """A clip published (or scheduled) to a channel on an external platform."""

    __tablename__ = "publications"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    channel_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    clip_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    platform: Mapped[str] = mapped_column(String(64))
    platform_video_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    scheduled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    meta: Mapped[dict] = mapped_column(PortableJSON, default=dict)
```

**Step B5 — Implement the analytics stub ORM.**

Create `src/vpipe/contexts/analytics/__init__.py` (if absent):
```python
"""Analytics bounded context (scaffold: ORM stub only in this increment)."""
```

Create `src/vpipe/contexts/analytics/infrastructure.py`:
```python
"""Analytics ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class AnalyticsORM(Base, TenantMixin, TimestampMixin):
    """Per-publication engagement metrics collected from an external platform."""

    __tablename__ = "analytics"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    publication_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    views: Mapped[int] = mapped_column(default=0)
    likes: Mapped[int] = mapped_column(default=0)
    comments: Mapped[int] = mapped_column(default=0)
    shares: Mapped[int] = mapped_column(default=0)
    collected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    metrics: Mapped[dict] = mapped_column(PortableJSON, default=dict)
```

**Step B6 — Implement the compliance stub ORM.**

Create `src/vpipe/contexts/compliance/__init__.py` (if absent):
```python
"""Compliance bounded context (scaffold: ORM stub only in this increment)."""
```

Create `src/vpipe/contexts/compliance/infrastructure.py`:
```python
"""Compliance-event ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from uuid import UUID, uuid4

from sqlalchemy import String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class ComplianceEventORM(Base, TenantMixin, TimestampMixin):
    """An audit/compliance event recorded against an arbitrary entity."""

    __tablename__ = "compliance_events"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    entity_type: Mapped[str] = mapped_column(String(64))
    entity_id: Mapped[str] = mapped_column(String(255))
    event_type: Mapped[str] = mapped_column(String(128))
    details: Mapped[dict] = mapped_column(PortableJSON, default=dict)
```

**Step B7 — Run the full test file, expect PASS.**
```bash
python -m pytest tests/integration/test_tenant_seed.py -q
```
Expected: `4 passed` — the three seed tests plus `test_control_plane_stub_tables_create` (all four stub tables register on `Base.metadata` and `create_all` succeeds).

**Step B8 — Verify the import boundary is still green.**
```bash
lint-imports
```
Expected: contracts pass — `contexts/*/domain.py` imports no SQLAlchemy; the stub ORMs live only in `infrastructure.py`, and no context imports another context.

**Step B9 — Commit.**
```bash
git add src/vpipe/contexts/channels/__init__.py \
        src/vpipe/contexts/channels/infrastructure.py \
        src/vpipe/contexts/publishing/__init__.py \
        src/vpipe/contexts/publishing/infrastructure.py \
        src/vpipe/contexts/analytics/__init__.py \
        src/vpipe/contexts/analytics/infrastructure.py \
        src/vpipe/contexts/compliance/__init__.py \
        src/vpipe/contexts/compliance/infrastructure.py \
        tests/integration/test_tenant_seed.py
git commit -m "feat: control-plane stub ORMs (channels/publications/analytics/compliance) for schema completeness"
```

---

### T13: Unit of Work + transactional outbox + relay

**Deliverable:** domain state + staged events commit in ONE atomic transaction (transactional outbox); a relay loop later publishes unpublished rows to the `EventBus` and stamps `published_at`. This is the seam that turns "change state, then publish" into an effectively-exactly-once effect (spec §4.4, §8 step 0–1). The UoW exposes a public `session` property (D5) so `SqliteTaskQueue`/`PostgresTaskQueue` can join its transaction when a follow-up task is enqueued inside the UoW.

---

#### 1. Files

| Action | Path |
|---|---|
| Create | `src/vpipe/persistence/outbox.py` |
| Create | `src/vpipe/persistence/unit_of_work.py` |
| Create (test) | `tests/integration/test_uow_outbox.py` |

Both source files land well under 500 lines (~120 and ~130). No split needed.

**Forward-dependency note (documented, not a placeholder):** `SqlAlchemyProcessedTaskRepository.seen/mark` reference `ProcessedTaskORM`, whose table is owned by `persistence/task_store.py` (T14, which runs after this task). The import is done **lazily inside the methods**, and `uow.processed_tasks` is a lazy property, so this task's tests (which exercise only `movies` + outbox) never trigger that import and stay green before T14 exists. Once T14 lands, the runner's dedup path (T8) resolves it unchanged.

---

#### 2. Interfaces

**Consumes (exact signatures from named ledger tasks):**

- **T9** `persistence/base.py`, `persistence/engine.py`:
  ```python
  class Base(AsyncAttrs, DeclarativeBase): ...
  PortableJSON = JSON().with_variant(JSONB(), "postgresql")
  class TenantMixin:  # tenant_id: Mapped[UUID] = mapped_column(index=True)
  def utcnow() -> ...              # server-default timestamp expression
  def create_engine(dsn: str) -> AsyncEngine
  def create_session_factory(engine) -> async_sessionmaker[AsyncSession]  # expire_on_commit=False
  ```
- **T10** `contexts/movies`:
  ```python
  class Movie(BaseModel):  # + classmethod register(...), pull_events() -> list[tuple[DomainEvent, EventMeta]]
  Movie.register(*, tenant_id, title, source_path, source, language) -> Movie   # records MovieAdded (via make_meta)
  class MovieORM(Base, TenantMixin, TimestampMixin)  # __tablename__="movies"
  class SqlAlchemyMovieRepository:  # __init__(session, tenant: TenantContext)
  # integration.py: MovieAdded(event_type="movie.added"){movie_id, source_path, source, language, title}
  ```
- **T11** `contexts/clips`:
  ```python
  class ClipORM(Base, TenantMixin, TimestampMixin)  # __tablename__="clips"
  class SqlAlchemyClipRepository:  # __init__(session, tenant: TenantContext)
  ```
- **T4** `core/ports/event_bus.py`:
  ```python
  EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]
  class Subscription(Protocol):
      async def unsubscribe(self) -> None: ...
  class EventBus(ABC):
      @abstractmethod
      async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None: ...
      @abstractmethod
      async def subscribe(self, event_type: str, handler: EventHandler, *, group: str = "default") -> Subscription: ...
      async def start(self) -> None: ...
      async def close(self) -> None: ...
  ```
- **T5** `core/ports/repository.py`:
  ```python
  class ProcessedTaskRepository(Protocol):
      async def seen(self, idempotency_key: str) -> bool: ...
      async def mark(self, idempotency_key: str) -> None: ...
  class UnitOfWork(Protocol):
      tenant: TenantContext
      movies: MovieRepository
      clips: ClipRepository
      processed_tasks: ProcessedTaskRepository
      async def __aenter__(self) -> "UnitOfWork": ...
      async def __aexit__(self, *exc) -> None: ...
      async def commit(self) -> None: ...
      async def rollback(self) -> None: ...
      def add_event(self, event: DomainEvent, meta: EventMeta) -> None: ...
  ```
- **T3** `core/events.py`: `class DomainEvent(BaseModel)`; `class EventMeta(BaseModel)`; `event_from(type: str, payload: dict) -> DomainEvent`. `core/observability.py`: `get_logger(name) -> structlog.BoundLogger`. `core/errors.py`: `class InvariantViolation(VpipeError)`.
- **T2** `core/tenancy.py`: `@dataclass(frozen, slots) class TenantContext{ tenant_id: TenantId }`; `core/clock.py`: `class Clock(Protocol)`, `class SystemClock`; `core/ids.py`: `new_tenant_id() -> TenantId`.

**Produces (other tasks rely on these VERBATIM):**

```python
# persistence/outbox.py
class OutboxRecordORM(Base, TenantMixin):
    __tablename__ = "outbox"
    id: Mapped[uuid.UUID]                 # pk
    event_id: Mapped[uuid.UUID]           # UNIQUE
    event_type: Mapped[str]
    payload: Mapped[dict]                 # PortableJSON
    meta: Mapped[dict]                    # PortableJSON  (carries correlation_id — read by T22 e2e)
    created_at: Mapped[datetime]
    published_at: Mapped[datetime | None] # None until relayed

async def stage_outbox(session: AsyncSession, tenant: TenantContext,
                       events: list[tuple[DomainEvent, EventMeta]]) -> None
    # INSERT one row per event, deduped on event_id (within-batch + against existing rows)

class OutboxRelay:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], bus: EventBus,
                 *, batch: int = 100, logger: BoundLogger | None = None) -> None
    async def run_once(self) -> int      # select unpublished (FOR UPDATE SKIP LOCKED on pg), publish, stamp; returns count
    async def run_forever(self, poll: timedelta) -> None

# persistence/unit_of_work.py
class SqlAlchemyProcessedTaskRepository:  # ProcessedTaskRepository impl (seen/mark), tenant-scoped
    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None

class SqlAlchemyUnitOfWork:               # UnitOfWork impl
    tenant: TenantContext
    movies: SqlAlchemyMovieRepository
    clips: SqlAlchemyClipRepository
    processed_tasks: ProcessedTaskRepository   # lazy property
    session: AsyncSession                      # PUBLIC property (D5): active session; raises InvariantViolation if not inside `async with`
    def __init__(self, session_factory: async_sessionmaker[AsyncSession],
                 tenant: TenantContext, clock: Clock) -> None
    async def __aenter__(self) -> "SqlAlchemyUnitOfWork"
    async def __aexit__(self, exc_type, exc, tb) -> None
    def add_event(self, event: DomainEvent, meta: EventMeta) -> None
    async def commit(self) -> None        # stage_outbox(buffered) THEN session.commit() — one txn
    async def rollback(self) -> None
```

The public `session` property is the contract `SqliteTaskQueue.enqueue(spec, uow=uow)` (T14) and `StateMachineWorkflowEngine._SessionBridge` (T15) rely on: when a follow-up task is enqueued inside a UoW, the queue reads `uow.session` and `add()`s the `TaskORM` row on the same session so it commits atomically with domain state + outbox + dedup marker.

---

#### 3. Steps

##### Cycle 1 — UnitOfWork commit/rollback atomicity

**Step 1 — Write the failing tests (commit + rollback atomicity + public session).**

Create `tests/integration/test_uow_outbox.py`:

```python
"""Integration tests: UnitOfWork + transactional outbox atomicity and relay."""
from __future__ import annotations

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vpipe.contexts.clips.infrastructure import ClipORM  # noqa: F401  # register clips table on Base
from vpipe.contexts.movies.domain import Movie
from vpipe.contexts.movies.infrastructure import MovieORM
from vpipe.contexts.movies.integration import MovieAdded  # noqa: F401  # register "movie.added" event
from vpipe.core.clock import SystemClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.outbox import OutboxRecordORM
from vpipe.persistence.unit_of_work import SqlAlchemyUnitOfWork


@pytest_asyncio.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / 'uow.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture
def tenant() -> TenantContext:
    return TenantContext(tenant_id=new_tenant_id())


def _movie(tenant: TenantContext) -> Movie:
    return Movie.register(
        tenant_id=tenant.tenant_id,
        title="Casablanca",
        source_path="/library/casablanca.mp4",
        source="library",
        language="en",
    )


async def test_commit_persists_state_and_outbox_atomically(session_factory, tenant):
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    events = movie.pull_events()
    assert events, "Movie.register must record MovieAdded"

    async with uow:
        await uow.movies.add(movie)
        for event, meta in events:
            uow.add_event(event, meta)
        await uow.commit()

    async with session_factory() as session:
        movies = (await session.execute(select(MovieORM))).scalars().all()
        outbox = (await session.execute(select(OutboxRecordORM))).scalars().all()

    assert len(movies) == 1
    assert len(outbox) == 1
    assert outbox[0].event_type == "movie.added"
    assert outbox[0].tenant_id == tenant.tenant_id
    assert outbox[0].published_at is None


async def test_rollback_persists_neither_state_nor_outbox(session_factory, tenant):
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    events = movie.pull_events()

    with pytest.raises(RuntimeError, match="boom"):
        async with uow:
            await uow.movies.add(movie)
            for event, meta in events:
                uow.add_event(event, meta)
            raise RuntimeError("boom before commit")

    async with session_factory() as session:
        movies = (await session.execute(select(MovieORM))).scalars().all()
        outbox = (await session.execute(select(OutboxRecordORM))).scalars().all()

    assert movies == []
    assert outbox == []


async def test_session_property_exposes_active_session(session_factory, tenant):
    """D5: `uow.session` is a public property that queues/bridge use to join the txn."""
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    with pytest.raises(InvariantViolation):
        _ = uow.session                       # not inside `async with`
    async with uow:
        assert isinstance(uow.session, AsyncSession)
        assert uow.session is uow.session     # stable within the block
    with pytest.raises(InvariantViolation):
        _ = uow.session                       # closed again after the block
```

**Step 2 — Run; see it FAIL.**

```bash
cd /home/itx/mahnev/video_multiagent && python -m pytest tests/integration/test_uow_outbox.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.persistence.outbox'` (and `vpipe.persistence.unit_of_work`) — the modules do not exist yet.

**Step 3 — Create `src/vpipe/persistence/outbox.py` (staging only; relay added in Cycle 2).**

```python
"""Transactional outbox: staging table + staging helper.

The outbox turns the two-step "change state, then publish an event" into a
single atomic database write: events are inserted into the ``outbox`` table in
the SAME transaction that persists domain state (see
:class:`vpipe.persistence.unit_of_work.SqlAlchemyUnitOfWork`). A separate
``OutboxRelay`` loop later publishes unpublished rows and stamps
``published_at`` so each event is delivered at-least-once and never lost.
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import DateTime, String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, utcnow


class OutboxRecordORM(Base, TenantMixin):
    """One staged domain event awaiting publication to the event bus."""

    __tablename__ = "outbox"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    event_id: Mapped[uuid.UUID] = mapped_column(Uuid, unique=True, index=True)
    event_type: Mapped[str] = mapped_column(String(255), index=True)
    payload: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    meta: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=utcnow(), index=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, default=None
    )


async def stage_outbox(
    session: AsyncSession,
    tenant: TenantContext,
    events: list[tuple[DomainEvent, EventMeta]],
) -> None:
    """Insert staged events into the outbox, deduped on ``event_id``.

    De-dup happens twice: within the batch (same event handed in twice) and
    against rows already present (a redelivered handle re-staging the same
    event). This only ``add``s to the session — the caller's ``commit`` makes
    the rows durable in the SAME transaction as domain state.
    """
    if not events:
        return

    deduped: list[tuple[DomainEvent, EventMeta]] = []
    seen: set[uuid.UUID] = set()
    for event, meta in events:
        if meta.event_id in seen:
            continue
        seen.add(meta.event_id)
        deduped.append((event, meta))

    existing = set(
        (
            await session.execute(
                select(OutboxRecordORM.event_id).where(
                    OutboxRecordORM.event_id.in_([m.event_id for _, m in deduped])
                )
            )
        )
        .scalars()
        .all()
    )

    session.add_all(
        [
            OutboxRecordORM(
                id=uuid.uuid4(),
                tenant_id=tenant.tenant_id,
                event_id=meta.event_id,
                event_type=meta.event_type,
                payload=event.model_dump(mode="json"),
                meta=meta.model_dump(mode="json"),
            )
            for event, meta in deduped
            if meta.event_id not in existing
        ]
    )
```

**Step 4 — Create `src/vpipe/persistence/unit_of_work.py`.**

```python
"""SQLAlchemy Unit of Work: one transaction spanning state + outbox + marker.

The UoW is the single place a business transaction commits. It holds the
tenant-scoped repositories, buffers domain events via :meth:`add_event`, and on
:meth:`commit` stages those events into the outbox and commits — state and
events land in ONE atomic write (the transactional-outbox invariant, spec §4.4).
The public :attr:`session` property is what a ``TaskQueue`` reads to enqueue a
follow-up task inside this same transaction (T14/T15).
"""
from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.contexts.clips.infrastructure import SqlAlchemyClipRepository
from vpipe.contexts.movies.infrastructure import SqlAlchemyMovieRepository
from vpipe.core.clock import Clock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.outbox import stage_outbox

if TYPE_CHECKING:
    from vpipe.core.ports.repository import ProcessedTaskRepository


class SqlAlchemyProcessedTaskRepository:
    """Idempotency-marker store keyed by ``(tenant_id, idempotency_key)``.

    Backed by ``ProcessedTaskORM`` (owned by ``persistence.task_store``, T14).
    That model is imported lazily inside the methods so this module is usable
    before that table's module exists; the runner's dedup path (T8) drives it.
    """

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    async def seen(self, idempotency_key: str) -> bool:
        from vpipe.persistence.task_store import ProcessedTaskORM

        result = await self._session.execute(
            select(ProcessedTaskORM.id).where(
                ProcessedTaskORM.tenant_id == self._tenant.tenant_id,
                ProcessedTaskORM.idempotency_key == idempotency_key,
            )
        )
        return result.first() is not None

    async def mark(self, idempotency_key: str) -> None:
        from vpipe.persistence.task_store import ProcessedTaskORM

        self._session.add(
            ProcessedTaskORM(
                id=uuid.uuid4(),
                tenant_id=self._tenant.tenant_id,
                idempotency_key=idempotency_key,
            )
        )


class SqlAlchemyUnitOfWork:
    """Concrete :class:`~vpipe.core.ports.repository.UnitOfWork`.

    Opens one ``AsyncSession`` per ``async with`` block, exposes tenant-scoped
    repositories bound to it, buffers events, and commits state + outbox in one
    transaction. On exception or explicit rollback the buffer and session are
    discarded.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        tenant: TenantContext,
        clock: Clock,
    ) -> None:
        self._session_factory = session_factory
        self.tenant = tenant
        self._clock = clock
        self._session: AsyncSession | None = None
        self._events: list[tuple[DomainEvent, EventMeta]] = []
        self.movies: SqlAlchemyMovieRepository | None = None
        self.clips: SqlAlchemyClipRepository | None = None
        self._processed_tasks: SqlAlchemyProcessedTaskRepository | None = None

    async def __aenter__(self) -> "SqlAlchemyUnitOfWork":
        self._session = self._session_factory()
        self.movies = SqlAlchemyMovieRepository(self._session, self.tenant)
        self.clips = SqlAlchemyClipRepository(self._session, self.tenant)
        self._processed_tasks = None
        self._events = []
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is not None:
                await self.rollback()
        finally:
            if self._session is not None:
                await self._session.close()
            self._session = None
            self.movies = None
            self.clips = None
            self._processed_tasks = None

    @property
    def session(self) -> AsyncSession:
        """The active session (D5). Raises if used outside ``async with uow:``.

        This is the join point for ``TaskQueue.enqueue(spec, uow=uow)`` and the
        engine's ``_SessionBridge``: enqueuing a follow-up on this session makes
        the task row land in the SAME transaction as domain state + outbox.
        """
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        return self._session

    @property
    def processed_tasks(self) -> "ProcessedTaskRepository":
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        if self._processed_tasks is None:
            self._processed_tasks = SqlAlchemyProcessedTaskRepository(
                self._session, self.tenant
            )
        return self._processed_tasks

    def add_event(self, event: DomainEvent, meta: EventMeta) -> None:
        self._events.append((event, meta))

    async def commit(self) -> None:
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        await stage_outbox(self._session, self.tenant, self._events)
        await self._session.commit()
        self._events = []

    async def rollback(self) -> None:
        self._events = []
        if self._session is not None:
            await self._session.rollback()
```

**Step 5 — Run; see it PASS.**

```bash
cd /home/itx/mahnev/video_multiagent && python -m pytest tests/integration/test_uow_outbox.py -q
```
Expected: `3 passed` — commit persists both the `movies` row and the `outbox` row (with `published_at is None`); the pre-commit exception path persists neither; and `uow.session` is an `AsyncSession` inside the block and raises `InvariantViolation` outside it.

**Step 6 — Commit.**

```bash
cd /home/itx/mahnev/video_multiagent && git add src/vpipe/persistence/outbox.py src/vpipe/persistence/unit_of_work.py tests/integration/test_uow_outbox.py && git commit -m "feat: add SqlAlchemy UnitOfWork with transactional outbox staging and public session property"
```

##### Cycle 2 — OutboxRelay publishes and stamps

**Step 7 — Append the failing relay tests to `tests/integration/test_uow_outbox.py`.**

Add these imports at the top of the file (next to the existing imports):

```python
from datetime import timedelta

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription
from vpipe.persistence.outbox import OutboxRelay
```

Append at the end of the file:

```python
class _FakeBus(EventBus):
    """Records every publish; refuses subscribe (relay never subscribes)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, DomainEvent, EventMeta]] = []

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        self.published.append((meta.event_type, event, meta))

    async def subscribe(
        self, event_type: str, handler: EventHandler, *, group: str = "default"
    ) -> Subscription:
        raise NotImplementedError


async def _stage_one_movie(session_factory, tenant: TenantContext) -> None:
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    async with uow:
        await uow.movies.add(movie)
        for event, meta in movie.pull_events():
            uow.add_event(event, meta)
        await uow.commit()


async def test_relay_publishes_unpublished_and_stamps(session_factory, tenant):
    await _stage_one_movie(session_factory, tenant)
    bus = _FakeBus()
    relay = OutboxRelay(session_factory, bus)

    first = await relay.run_once()

    assert first == 1
    assert bus.published[0][0] == "movie.added"
    assert isinstance(bus.published[0][1], MovieAdded)
    assert isinstance(bus.published[0][2], EventMeta)

    async with session_factory() as session:
        record = (await session.execute(select(OutboxRecordORM))).scalar_one()
    assert record.published_at is not None


async def test_relay_second_run_publishes_nothing(session_factory, tenant):
    await _stage_one_movie(session_factory, tenant)
    bus = _FakeBus()
    relay = OutboxRelay(session_factory, bus)

    assert await relay.run_once() == 1
    assert await relay.run_once() == 0
    assert len(bus.published) == 1
```

**Step 8 — Run; see it FAIL.**

```bash
cd /home/itx/mahnev/video_multiagent && python -m pytest tests/integration/test_uow_outbox.py -q
```
Expected FAIL: `ImportError: cannot import name 'OutboxRelay' from 'vpipe.persistence.outbox'` — the relay class does not exist yet.

**Step 9 — Edit `src/vpipe/persistence/outbox.py` to add the relay.**

Replace the import block at the top:

```python
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import DateTime, String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, utcnow
```

with:

```python
from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from sqlalchemy import DateTime, String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.events import DomainEvent, EventMeta, event_from
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, utcnow

if TYPE_CHECKING:
    from structlog.stdlib import BoundLogger
```

Then append the `OutboxRelay` class to the end of the file:

```python
class OutboxRelay:
    """Control-plane loop: publish unpublished outbox rows, then stamp them.

    Publish-then-stamp happens inside one transaction. Publishing precedes the
    ``published_at`` write, so a crash after publish but before commit merely
    re-publishes on the next pass (at-least-once) — never a lost event. On
    Postgres the select claims rows with ``FOR UPDATE SKIP LOCKED`` so multiple
    relay replicas never publish the same row twice; SQLite is single-writer.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        bus: EventBus,
        *,
        batch: int = 100,
        logger: "BoundLogger | None" = None,
    ) -> None:
        self._session_factory = session_factory
        self._bus = bus
        self._batch = batch
        self._log = logger or get_logger("vpipe.persistence.outbox")

    async def run_once(self) -> int:
        """Publish up to ``batch`` unpublished rows; return how many were sent."""
        published = 0
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(OutboxRecordORM)
                    .where(OutboxRecordORM.published_at.is_(None))
                    .order_by(OutboxRecordORM.created_at)
                    .limit(self._batch)
                )
                if session.bind.dialect.name == "postgresql":
                    stmt = stmt.with_for_update(skip_locked=True)
                records = (await session.execute(stmt)).scalars().all()
                for record in records:
                    event = event_from(record.event_type, record.payload)
                    meta = EventMeta.model_validate(record.meta)
                    await self._bus.publish(event, meta=meta)
                    record.published_at = datetime.now(tz=UTC)
                    published += 1
        if published:
            self._log.info("outbox.relayed", count=published)
        return published

    async def run_forever(self, poll: timedelta) -> None:
        """Relay in a loop, sleeping ``poll`` whenever there is nothing to send."""
        while True:
            sent = await self.run_once()
            if sent == 0:
                await asyncio.sleep(poll.total_seconds())
```

**Step 10 — Run; see it PASS.**

```bash
cd /home/itx/mahnev/video_multiagent && python -m pytest tests/integration/test_uow_outbox.py -q
```
Expected: `5 passed` — the relay reconstructs `MovieAdded` + `EventMeta` from the row via `event_from`, publishes to the `_FakeBus`, stamps `published_at`, and a second `run_once()` finds nothing unpublished and returns `0`.

**Step 11 — Confirm import boundaries still hold.**

```bash
cd /home/itx/mahnev/video_multiagent && lint-imports
```
Expected: contracts kept — `persistence/` imports only `core/*` ports/events + context infrastructure (never `composition/`, `interfaces/`, `workers/`), and `core/`/domain remain framework-free.

**Step 12 — Commit.**

```bash
cd /home/itx/mahnev/video_multiagent && git add src/vpipe/persistence/outbox.py tests/integration/test_uow_outbox.py && git commit -m "feat: add OutboxRelay that publishes staged events and stamps published_at"
```


---

### T14: SQLite TaskQueue + shared contract suite

**Deliverable:** a durable, leased task queue on SQLite with fencing lease tokens, per-tenant idempotency dedup, lease-expiry reclaim, and a DLQ path — verified by a reusable contract suite that any `TaskQueue` adapter (T23's Postgres queue) will re-run.

#### 1. Files

| Action | Path | Purpose |
|--------|------|---------|
| Create | `src/vpipe/persistence/task_store.py` | `TaskORM`, `ProcessedTaskORM`, `SqliteTaskQueue` |
| Create (test) | `tests/integration/_taskqueue_contract.py` | reusable `taskqueue_contract_tests(make_queue)` suite (underscore prefix → not collected on its own) |
| Create (test) | `tests/integration/test_taskqueue_sqlite.py` | binds the contract suite to a SQLite-backed `make_queue` factory |

No files modified. `task_store.py` stays ~200 lines; if the Postgres adapter (T23) pushes it past ~450, split into `task_store/{sqlite,postgres}.py` without touching consumers.

#### 2. Interfaces

**Consumes (exact signatures from earlier tasks — do not redefine):**

From **T4** `src/vpipe/core/ports/task_queue.py`:
```python
class TaskStatus(StrEnum):
    PENDING = "pending"; LEASED = "leased"; SUCCEEDED = "succeeded"
    FAILED = "failed"; DEAD = "dead"

class TaskSpec(BaseModel):
    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None = None
    payload: dict = {}
    priority: int = 0
    max_retries: int = 5
    available_at: datetime | None = None
    idempotency_key: str | None = None

class LeasedTask(BaseModel):
    id: UUID; tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None; payload: dict
    attempt: int; max_retries: int; idempotency_key: str
    lease_token: UUID; lease_expires_at: datetime

class TaskQueue(ABC):
    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    @abstractmethod
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]: ...
    @abstractmethod
    async def ack(self, task_id: UUID, lease_token: UUID) -> None: ...
    @abstractmethod
    async def nack(self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None) -> None: ...
    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None: ...
```

From **T9** `src/vpipe/persistence/base.py`: `Base`, `PortableJSON`, `TenantMixin` (supplies `tenant_id: Mapped[UUID]`, indexed), `TimestampMixin` (`created_at`/`updated_at`). From `src/vpipe/persistence/engine.py`: `create_engine(dsn) -> AsyncEngine`, `create_session_factory(engine) -> async_sessionmaker[AsyncSession]` (built with `expire_on_commit=False`).

From **T2** `src/vpipe/core/clock.py`: `class FixedClock` with `now() -> datetime` and `advance(delta: timedelta)`. From `src/vpipe/core/errors.py`: `InvariantViolation(VpipeError)`. From `src/vpipe/core/ids.py`: `new_tenant_id() -> TenantId`.

From **T3** `src/vpipe/core/observability.py`: `get_logger(name) -> structlog.BoundLogger`.

**Produces (other tasks rely on these — copy verbatim):**
```python
# src/vpipe/persistence/task_store.py
class TaskORM(Base, TenantMixin, TimestampMixin):        # __tablename__ = "tasks"
    #   UniqueConstraint(tenant_id, idempotency_key)
    #   columns: id, workflow_id, correlation_id:UUID, worker(index), entity_type, entity_id, priority,
    #            attempt=0, max_retries, status:TaskStatus, idempotency_key,
    #            available_at, lease_token:UUID|None, lease_expires_at, payload:PortableJSON, last_error
    #   NOTE: correlation_id (D3) is always populated by enqueue (spec.correlation_id or ambient or new).
class ProcessedTaskORM(Base, TenantMixin):               # __tablename__ = "processed_tasks"
    #   UniqueConstraint(tenant_id, idempotency_key); columns: id, idempotency_key

class SqliteTaskQueue(TaskQueue):
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None: ...
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]: ...
    async def ack(self, task_id: UUID, lease_token: UUID) -> None: ...
    async def nack(self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None) -> None: ...

# tests/integration/_taskqueue_contract.py
async def taskqueue_contract_tests(make_queue: Callable[[], Awaitable[tuple[TaskQueue, FixedClock]]]) -> None: ...
```
`T20` registers `SqliteTaskQueue` in `TASK_QUEUE_ADAPTERS["sqlite"]`; `T13/T15/T18` depend on `enqueue(..., uow=...)` joining the caller's session; `T23` re-runs `taskqueue_contract_tests` against `PostgresTaskQueue`.

---

#### Cycle 1 — enqueue → dequeue → ack, per-tenant dedup, and fencing rejection

**Step 1.1 — Write the failing contract suite (three scenarios).**
Create `tests/integration/_taskqueue_contract.py`:
```python
"""Reusable, adapter-agnostic contract suite for any TaskQueue implementation.

Underscore-prefixed so pytest does not collect it directly. Concrete adapter
test modules import `taskqueue_contract_tests` and drive it with a `make_queue`
factory that returns a *fresh* (queue, clock) pair each call.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from uuid import uuid4

import pytest

from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec

MakeQueue = Callable[[], Awaitable[tuple[TaskQueue, FixedClock]]]


async def _enqueue_dequeue_ack(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")

    task_id = await queue.enqueue(spec)

    leased = await queue.dequeue("scanner", lease=timedelta(seconds=60))
    assert len(leased) == 1
    task: LeasedTask = leased[0]
    assert task.id == task_id
    assert task.worker == "scanner"
    assert task.entity_id == "m1"
    assert task.attempt == 0
    assert task.lease_token is not None

    # Already leased -> a second dequeue sees nothing.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []
    # Different worker routing key -> nothing.
    assert await queue.dequeue("other", lease=timedelta(seconds=60)) == []

    await queue.ack(task.id, task.lease_token)
    # Terminal SUCCEEDED -> never dispatched again.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _duplicate_idempotency_key_is_noop(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="scanner", entity_type="movie",
        entity_id="m1", idempotency_key="dup-key",
    )

    first = await queue.enqueue(spec)
    second = await queue.enqueue(spec)  # same (tenant, idempotency_key)
    assert first == second

    leased = await queue.dequeue("scanner", lease=timedelta(seconds=60))
    assert len(leased) == 1  # exactly one row materialised
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _ack_with_wrong_token_is_rejected(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")
    await queue.enqueue(spec)
    task = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]

    with pytest.raises(InvariantViolation):
        await queue.ack(task.id, uuid4())  # fencing: stale/forged token


async def taskqueue_contract_tests(make_queue: MakeQueue) -> None:
    """Run every TaskQueue contract scenario, each against a fresh queue."""
    await _enqueue_dequeue_ack(make_queue)
    await _duplicate_idempotency_key_is_noop(make_queue)
    await _ack_with_wrong_token_is_rejected(make_queue)
```

Create `tests/integration/test_taskqueue_sqlite.py`:
```python
"""SQLite binding of the shared TaskQueue contract suite."""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from vpipe.core.clock import FixedClock
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue

from tests.integration._taskqueue_contract import taskqueue_contract_tests

pytestmark = pytest.mark.asyncio


async def test_sqlite_taskqueue_contract(tmp_path) -> None:
    async def make_queue() -> tuple[SqliteTaskQueue, FixedClock]:
        clock = FixedClock(datetime(2026, 7, 5, 12, 0, 0, tzinfo=timezone.utc))
        db_path = tmp_path / f"queue_{uuid4().hex}.db"
        engine = create_engine(f"sqlite+aiosqlite:///{db_path}")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = create_session_factory(engine)
        return SqliteTaskQueue(session_factory, clock), clock

    await taskqueue_contract_tests(make_queue)
```

**Step 1.2 — Run it, see it FAIL.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.persistence.task_store'` (the `_taskqueue_contract` import chain resolves, but `SqliteTaskQueue` does not exist yet).

**Step 1.3 — Minimal implementation.**
Create `src/vpipe/persistence/task_store.py`:
```python
"""Durable, leased task queue on SQLAlchemy (SQLite adapter).

The queue is the control-plane dispatch surface that drives workers. Lease
tokens are fencing tokens: an ack/nack presenting a token that no longer
matches the row's live lease is rejected, which is what prevents an
expired-and-reclaimed worker from double-completing a task.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import (
    DateTime, Enum as SAEnum, Integer, String, Text, Uuid, UniqueConstraint, select,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.clock import Clock
from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

_logger = get_logger("vpipe.persistence.task_store")


class TaskORM(Base, TenantMixin, TimestampMixin):
    """Control-plane task row. Uniqueness of idempotency_key is per tenant."""

    __tablename__ = "tasks"
    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_tasks_tenant_idempotency"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    workflow_id: Mapped[str | None] = mapped_column(String, nullable=True)
    correlation_id: Mapped[UUID] = mapped_column(Uuid)  # run-correlation; threaded onto every emitted event/log (D3)
    worker: Mapped[str] = mapped_column(String, index=True)
    entity_type: Mapped[str] = mapped_column(String)
    entity_id: Mapped[str] = mapped_column(String)
    priority: Mapped[int] = mapped_column(Integer, default=0)
    attempt: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=5)
    status: Mapped[TaskStatus] = mapped_column(
        SAEnum(TaskStatus, native_enum=False, length=16),
        default=TaskStatus.PENDING, index=True,
    )
    idempotency_key: Mapped[str] = mapped_column(String)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    payload: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)


class ProcessedTaskORM(Base, TenantMixin):
    """Dedup marker written by the WorkerRunner (T8) in the worker's commit txn."""

    __tablename__ = "processed_tasks"
    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_processed_tenant_idempotency"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    idempotency_key: Mapped[str] = mapped_column(String)


def _to_leased(row: TaskORM) -> LeasedTask:
    """Map a freshly-leased ORM row to the transport model. Called inside the txn."""
    assert row.lease_token is not None and row.lease_expires_at is not None
    return LeasedTask(
        id=row.id,
        tenant_id=row.tenant_id,
        worker=row.worker,
        entity_type=row.entity_type,
        entity_id=row.entity_id,
        workflow_id=row.workflow_id,
        correlation_id=row.correlation_id,
        payload=row.payload or {},
        attempt=row.attempt,
        max_retries=row.max_retries,
        idempotency_key=row.idempotency_key,
        lease_token=row.lease_token,
        lease_expires_at=row.lease_expires_at,
    )


class SqliteTaskQueue(TaskQueue):
    """SQLite-backed leased queue. Claims serialise on the database write lock."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def _find_existing(
        self, session: AsyncSession, tenant_id: UUID, idempotency_key: str,
    ) -> UUID | None:
        stmt = select(TaskORM.id).where(
            TaskORM.tenant_id == tenant_id,
            TaskORM.idempotency_key == idempotency_key,
        )
        return (await session.execute(stmt)).scalar_one_or_none()

    def _build_orm(
        self, spec: TaskSpec, task_id: UUID, idempotency_key: str,
        correlation_id: UUID, now: datetime,
    ) -> TaskORM:
        return TaskORM(
            id=task_id,
            tenant_id=spec.tenant_id,
            workflow_id=spec.workflow_id,
            correlation_id=correlation_id,
            worker=spec.worker,
            entity_type=spec.entity_type,
            entity_id=spec.entity_id,
            priority=spec.priority,
            attempt=0,
            max_retries=spec.max_retries,
            status=TaskStatus.PENDING,
            idempotency_key=idempotency_key,
            available_at=spec.available_at or now,
            payload=spec.payload or {},
        )

    async def enqueue(self, spec: TaskSpec, *, uow: "object | None" = None) -> UUID:
        now = self._clock.now()
        task_id = uuid4()
        idempotency_key = spec.idempotency_key or str(task_id)
        # Every stored task carries a run-correlation. The engine sets spec.correlation_id
        # on dispatch (D3); a direct enqueue outside a run inherits the ambient correlation
        # (or mints one). This is why LeasedTask.correlation_id is always populated.
        correlation_id = spec.correlation_id or current_correlation() or new_correlation()

        if uow is not None:
            # Join the caller's transaction so follow-ups + state commit atomically.
            session: AsyncSession = uow.session  # SqlAlchemyUnitOfWork exposes .session (T13)
            existing = await self._find_existing(session, spec.tenant_id, idempotency_key)
            if existing is not None:
                return existing
            session.add(self._build_orm(spec, task_id, idempotency_key, correlation_id, now))
            await session.flush()
            return task_id

        async with self._session_factory() as session:
            async with session.begin():
                existing = await self._find_existing(session, spec.tenant_id, idempotency_key)
                if existing is not None:
                    _logger.debug("task.enqueue.dedup", idempotency_key=idempotency_key)
                    return existing
                session.add(self._build_orm(spec, task_id, idempotency_key, correlation_id, now))
        return task_id

    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]:
        now = self._clock.now()
        leased: list[LeasedTask] = []
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.PENDING,
                        TaskORM.available_at <= now,
                    )
                    .order_by(TaskORM.priority.desc(), TaskORM.created_at.asc())
                    .limit(max_tasks)
                )
                for row in (await session.execute(stmt)).scalars().all():
                    row.status = TaskStatus.LEASED
                    row.lease_token = uuid4()
                    row.lease_expires_at = now + lease
                    leased.append(_to_leased(row))
        return leased

    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"ack: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"ack: stale lease token for task {task_id}")
                row.status = TaskStatus.SUCCEEDED
                row.lease_token = None
                row.lease_expires_at = None

    async def nack(
        self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None,
    ) -> None:
        raise NotImplementedError("nack implemented in Cycle 3")
```

**Step 1.4 — Run tests, see them PASS.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected PASS (1 passed): enqueue/dequeue/ack round-trips, duplicate `idempotency_key` returns the same id and yields a single leased row, and `ack` with a forged token raises `InvariantViolation`.

**Step 1.5 — Commit.**
```bash
git add src/vpipe/persistence/task_store.py \
        tests/integration/_taskqueue_contract.py \
        tests/integration/test_taskqueue_sqlite.py
git commit -m "feat(persistence): SqliteTaskQueue enqueue/dequeue/ack with dedup + fencing"
```

---

#### Cycle 2 — reclaim expired leases on the next dequeue

**Step 2.1 — Add the failing reclaim scenario.**
Edit `tests/integration/_taskqueue_contract.py` — add this scenario function above `taskqueue_contract_tests`:
```python
async def _expired_lease_is_reclaimed(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")
    task_id = await queue.enqueue(spec)

    first = (await queue.dequeue("scanner", lease=timedelta(seconds=30)))[0]
    # Lease still live -> not re-dispatched.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=30)) == []

    clock.advance(timedelta(seconds=31))  # lease expires
    second = (await queue.dequeue("scanner", lease=timedelta(seconds=30)))[0]
    assert second.id == task_id
    assert second.attempt == first.attempt + 1          # reclaim bumps the attempt
    assert second.lease_token != first.lease_token      # fresh fencing token

    # The stale first token can no longer ack the (now re-leased) task.
    with pytest.raises(InvariantViolation):
        await queue.ack(first.id, first.lease_token)
```
And register it in `taskqueue_contract_tests`, after `_ack_with_wrong_token_is_rejected`:
```python
    await _ack_with_wrong_token_is_rejected(make_queue)
    await _expired_lease_is_reclaimed(make_queue)
```

**Step 2.2 — Run it, see it FAIL.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected FAIL: after `clock.advance(31s)` the second `dequeue` returns `[]` (`IndexError: list index out of range`) because `dequeue` has no reclaim step — the row is still `LEASED`.

**Step 2.3 — Implement reclaim inside `dequeue`.**
Edit `src/vpipe/persistence/task_store.py`, replacing the body of `dequeue` (add the reclaim pass before the candidate select):
```python
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]:
        now = self._clock.now()
        leased: list[LeasedTask] = []
        async with self._session_factory() as session:
            async with session.begin():
                # Reclaim leases whose deadline has passed: back to PENDING, attempt+1.
                reclaim_stmt = select(TaskORM).where(
                    TaskORM.worker == worker,
                    TaskORM.status == TaskStatus.LEASED,
                    TaskORM.lease_expires_at < now,
                )
                for expired in (await session.execute(reclaim_stmt)).scalars().all():
                    expired.status = TaskStatus.PENDING
                    expired.attempt += 1
                    expired.lease_token = None
                    expired.lease_expires_at = None
                    expired.available_at = now
                    _logger.info(
                        "task.lease.reclaimed", task_id=str(expired.id),
                        worker=worker, attempt=expired.attempt,
                    )

                stmt = (
                    select(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.PENDING,
                        TaskORM.available_at <= now,
                    )
                    .order_by(TaskORM.priority.desc(), TaskORM.created_at.asc())
                    .limit(max_tasks)
                )
                for row in (await session.execute(stmt)).scalars().all():
                    row.status = TaskStatus.LEASED
                    row.lease_token = uuid4()
                    row.lease_expires_at = now + lease
                    leased.append(_to_leased(row))
        return leased
```

**Step 2.4 — Run tests, see them PASS.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected PASS (1 passed): the expired lease is reclaimed with `attempt` incremented and a fresh token; the stale token is rejected on `ack`.

**Step 2.5 — Commit.**
```bash
git add src/vpipe/persistence/task_store.py tests/integration/_taskqueue_contract.py
git commit -m "feat(persistence): reclaim expired task leases on dequeue"
```

---

#### Cycle 3 — nack: retry with backoff, DLQ over max retries

**Step 3.1 — Add the failing nack/DLQ scenario.**
Edit `tests/integration/_taskqueue_contract.py` — add this scenario above `taskqueue_contract_tests`:
```python
async def _nack_retries_then_dead_letters(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="scanner", entity_type="movie",
        entity_id="m1", max_retries=1,
    )
    await queue.enqueue(spec)

    first = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]
    assert first.attempt == 0
    # Retryable failure: requeue with a delay.
    await queue.nack(first.id, first.lease_token, error="boom", retry_in=timedelta(seconds=5))

    # Not yet available -> no dispatch until the delay elapses.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []
    clock.advance(timedelta(seconds=6))

    second = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]
    assert second.attempt == 1  # nack bumped the attempt
    # attempt (1) >= max_retries (1) and retry_in is None -> dead-letter, never retried.
    await queue.nack(second.id, second.lease_token, error="fatal", retry_in=None)

    clock.advance(timedelta(seconds=600))
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []
```
Register it last in `taskqueue_contract_tests`:
```python
    await _expired_lease_is_reclaimed(make_queue)
    await _nack_retries_then_dead_letters(make_queue)
```

**Step 3.2 — Run it, see it FAIL.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected FAIL: `NotImplementedError: nack implemented in Cycle 3` raised at the first `queue.nack(...)` call.

**Step 3.3 — Implement `nack`.**
Edit `src/vpipe/persistence/task_store.py`, replacing the `nack` stub:
```python
    async def nack(
        self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None,
    ) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"nack: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"nack: stale lease token for task {task_id}")
                row.last_error = error
                row.lease_token = None
                row.lease_expires_at = None
                if retry_in is None and row.attempt >= row.max_retries:
                    row.status = TaskStatus.DEAD
                    _logger.warning(
                        "task.dead_lettered", task_id=str(row.id), worker=row.worker,
                        entity_type=row.entity_type, entity_id=row.entity_id,
                        attempts=row.attempt, last_error=error,
                    )
                else:
                    row.status = TaskStatus.PENDING
                    row.attempt += 1
                    row.available_at = now + (retry_in or timedelta(0))
```

**Step 3.4 — Run tests, see them PASS.**
```bash
pytest tests/integration/test_taskqueue_sqlite.py -x -q
```
Expected PASS (1 passed): a delayed nack requeues and is not dispatchable until the delay elapses; a final nack with `retry_in=None` at `attempt >= max_retries` moves the row to `DEAD`, and it is never re-dispatched.

**Step 3.5 — Run the whole integration tier to confirm no regressions.**
```bash
pytest tests/integration -q && lint-imports
```
Expected PASS: all integration tests green; `lint-imports` green (`task_store.py` imports only `core.*`, `persistence.base`, and SQLAlchemy — no context/worker/plugin imports).

**Step 3.6 — Commit.**
```bash
git add src/vpipe/persistence/task_store.py tests/integration/_taskqueue_contract.py
git commit -m "feat(persistence): nack retry-with-backoff and DLQ over max retries"
```

---

### T15: State-machine WorkflowEngine

**Depends on:** T3 (events + context), T5 (workflow port), T7 (PipelineConfig/reducer), T9 (persistence base/engine), T14 (SqliteTaskQueue).

**Reconciliation (D1/D2/D3):** the engine owns triggers AND advances through a **single `on_event` path**. `register` stores the `PipelineConfig` (so the engine knows each pipeline's `trigger_event`). On the trigger event `on_event` does an idempotent start (INSERT..ON CONFLICT DO NOTHING) then advances; there is NO separate `start()` call from composition. Every workflow event is routed by `f"movie:{payload['movie_id']}"` (D2), never `meta.aggregate_id` (which is the clip id for `clip.discovered`). The trigger's `correlation_id` is stored in `state["correlation_id"]` and stamped onto every dispatched `TaskSpec` (D3).

#### 1. Files

| Action | Path |
|--------|------|
| Create | `src/vpipe/persistence/workflow_store.py` |
| Create (test) | `tests/integration/test_workflow_engine.py` |

`workflow_store.py` stays well under 300 lines (two thin ORMs + one engine class). No split needed.

#### 2. Interfaces

**Consumes (exact signatures already defined by earlier tasks — do NOT redefine):**

```python
# T5  src/vpipe/core/ports/workflow.py
class WorkflowStatus(StrEnum):
    RUNNING="running"; COMPLETED="completed"; FAILED="failed"; CANCELED="canceled"; TERMINATED="terminated"
class WorkflowState(BaseModel):
    workflow_id: str; tenant_id: UUID; status: WorkflowStatus
    current_step: str | None = None; state: dict = {}
    result: dict | None = None; error: str | None = None
class DispatchTask(BaseModel): kind: Literal["dispatch"]="dispatch"; spec: TaskSpec
class Complete(BaseModel):     kind: Literal["complete"]="complete"; result: dict = {}
class Fail(BaseModel):         kind: Literal["fail"]="fail"; error: str
Command = Annotated[DispatchTask | Complete | Fail, Field(discriminator="kind")]
Reducer = Callable[[dict, str, dict], list[Command]]   # (state, event_type, payload) -> commands; MUTATES state in place
class WorkflowEngine(ABC):
    def register(self, name: str, reducer: Reducer) -> None: ...   # base declaration; this adapter accepts a PipelineConfig (D1)
    @abstractmethod
    async def start(self, workflow: str, input: dict, *, workflow_id: str, tenant_id: UUID,
                    idempotency_key: str | None = None) -> str: ...
    @abstractmethod
    async def get_state(self, workflow_id: str) -> WorkflowState: ...
    @abstractmethod
    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None: ...

# T7  src/vpipe/core/pipeline.py
class PipelineStage(BaseModel): name: str; worker: str; on_event: str; fan_out: bool=False; join_count_from: str|None=None
class PipelineConfig(BaseModel): name: str; trigger_event: str; stages: list[PipelineStage]

# T4  src/vpipe/core/ports/task_queue.py
class TaskSpec(BaseModel):
    tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None = None; payload: dict = {}; priority: int = 0
    max_retries: int = 5; available_at: datetime | None = None; idempotency_key: str | None = None
    correlation_id: UUID            # D3 — mutable; the engine stamps it on every DispatchTask
class TaskQueue(ABC):
    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    # T14 SqliteTaskQueue.enqueue: when uow is passed it reads `uow.session` and INSERTs the TaskORM row
    #     WITHOUT committing (joins the caller's transaction).

# T3  src/vpipe/core/events.py
class DomainEvent(BaseModel): model_config = ConfigDict(extra="forbid"); event_type: ClassVar[str]
class EventMeta(BaseModel):
    event_id: UUID; event_type: str; occurred_at: datetime; tenant_id: UUID
    correlation_id: UUID; causation_id: UUID | None = None; producer: str
    aggregate_id: UUID | None = None; schema_version: int = 1

# T9  src/vpipe/persistence/base.py
class Base(AsyncAttrs, DeclarativeBase): ...
PortableJSON = JSON().with_variant(JSONB(), "postgresql")
class TenantMixin:    tenant_id: Mapped[UUID] = mapped_column(index=True)
class TimestampMixin: created_at: Mapped[datetime]; updated_at: Mapped[datetime]
# T9  src/vpipe/persistence/engine.py
def create_engine(dsn: str) -> AsyncEngine: ...
def create_session_factory(engine) -> async_sessionmaker[AsyncSession]: ...   # expire_on_commit=False

# T2  src/vpipe/core/clock.py    -> class Clock(Protocol){ def now(self)->datetime }; class SystemClock
# T2  src/vpipe/core/errors.py   -> class InvariantViolation(VpipeError)
```

**Produces (other tasks — T20 wiring, T16 migrations, T22 e2e — rely on these VERBATIM):**

```python
# src/vpipe/persistence/workflow_store.py
class WorkflowInstanceORM(Base, TenantMixin, TimestampMixin):
    __tablename__ = "workflow_instances"     # PK workflow_id -> idempotent start (no separate id column)
    workflow_id: Mapped[str]  # pk
    definition: Mapped[str]; status: Mapped[str]; current_step: Mapped[str | None]
    state: Mapped[dict]      # PortableJSON, DAG-ready reducer state (incl. correlation_id)
    version: Mapped[int]     # optimistic bump, one per advance
    result: Mapped[dict | None]; error: Mapped[str | None]

class ProcessedAdvanceORM(Base):
    __tablename__ = "processed_advances"     # composite PK (workflow_id, causation_event_id) -> advance dedup

class StateMachineWorkflowEngine(WorkflowEngine):
    def __init__(self, session_factory, queue: TaskQueue, clock: Clock, logger=None) -> None: ...
    def register(self, pipeline: PipelineConfig | str, reducer: Reducer) -> None: ...   # D1: PipelineConfig (start-on-trigger) OR legacy name (explicit start, e.g. T23)
    async def start(self, workflow, input, *, workflow_id, tenant_id, idempotency_key=None) -> str: ...
    async def get_state(self, workflow_id: str) -> WorkflowState: ...   # missing -> InvariantViolation (T21 -> 404)
    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None: ...
    async def on_event(self, meta: EventMeta, event: DomainEvent) -> None: ...
    # on_event (single path, D1/D2/D3):
    #   1. workflow_id = f"movie:{payload['movie_id']}"  (D2 — NEVER meta.aggregate_id)
    #   2. if meta.event_type is a registered trigger -> idempotent start() (seed state incl correlation_id)
    #   3. SELECT..FOR UPDATE the instance (none -> return); terminal -> return
    #   4. dedup on (workflow_id, meta.event_id) via ProcessedAdvanceORM
    #   5. reducer(state, meta.event_type, payload) -> commands
    #   6. DispatchTask -> set spec.correlation_id from state, enqueue(spec, uow=<same session>), current_step=worker
    #      Complete -> COMPLETED+result; Fail -> FAILED+error; bump version; mark; commit (ONE txn)
    # NOTE: engine.on_event is what a bus subscriber calls; bus wiring lives in composition (T20).
```

---

#### 3. Steps

##### Step 1 — Write the failing test (start-on-trigger + get_state + cancel)

Create `tests/integration/test_workflow_engine.py`:

```python
"""Integration tests for the SQLite-backed StateMachineWorkflowEngine."""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select

from vpipe.core.clock import SystemClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.pipeline import PipelineConfig, PipelineStage
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Complete, DispatchTask, WorkflowStatus
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue, TaskORM  # noqa: F401 (registers TaskORM)
from vpipe.persistence.workflow_store import (
    StateMachineWorkflowEngine,
    WorkflowInstanceORM,
)


# --- test integration events (extra=forbid enforced by DomainEvent) ---
class StartEvt(DomainEvent):
    event_type = "start.evt"
    movie_id: str


class Stage1Done(DomainEvent):
    event_type = "stage1.done"
    movie_id: str


class Stage2Done(DomainEvent):
    event_type = "stage2.done"
    movie_id: str


def make_test_pipeline() -> PipelineConfig:
    """A linear 2-stage pipeline whose trigger is `start.evt`."""
    return PipelineConfig(
        name="wf2",
        trigger_event="start.evt",
        stages=[
            PipelineStage(name="s1", worker="w1", on_event="stage1.done"),
            PipelineStage(name="s2", worker="w2", on_event="stage2.done"),
        ],
    )


def make_reducer(tenant_id: uuid.UUID, movie_id: uuid.UUID, workflow_id: str):
    """A linear 2-stage reducer that mutates `state` and returns commands.

    Ignores the engine-seeded keys (tenant_id/entity_*/correlation_id) and tracks
    its own progress in `state["i"]`, so it exercises the engine independently of
    the T7 generic reducer.
    """

    def reducer(state: dict, event_type: str, payload: dict):
        idx = state.get("i", 0)
        if event_type == "start.evt" and idx == 0:
            state["i"] = 1
            return [DispatchTask(spec=TaskSpec(
                tenant_id=tenant_id, worker="w1", entity_type="movie",
                entity_id=str(movie_id), workflow_id=workflow_id))]
        if event_type == "stage1.done" and idx == 1:
            state["i"] = 2
            return [DispatchTask(spec=TaskSpec(
                tenant_id=tenant_id, worker="w2", entity_type="movie",
                entity_id=str(movie_id), workflow_id=workflow_id))]
        if event_type == "stage2.done" and idx == 2:
            state["i"] = 3
            return [Complete(result={"done": True})]
        return []

    return reducer


def meta_for(event_type: str, tenant_id: uuid.UUID, movie_id: uuid.UUID,
             event_id: uuid.UUID | None = None,
             aggregate_id: uuid.UUID | None = None) -> EventMeta:
    return EventMeta(
        event_id=event_id or uuid.uuid4(),
        event_type=event_type,
        occurred_at=datetime.now(timezone.utc),
        tenant_id=tenant_id,
        correlation_id=uuid.uuid4(),
        producer="test",
        aggregate_id=aggregate_id if aggregate_id is not None else movie_id,
    )


async def _row(session_factory, wid: str) -> WorkflowInstanceORM:
    async with session_factory() as s:
        row = await s.get(WorkflowInstanceORM, wid)
    assert row is not None
    return row


@pytest.fixture
def ids():
    mid = uuid.uuid4()
    tid = uuid.uuid4()
    return mid, tid, f"movie:{mid}"


@pytest.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/wf.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture
async def engine_and_queue(session_factory, ids):
    mid, tid, wid = ids
    clock = SystemClock()
    queue = SqliteTaskQueue(session_factory, clock)
    engine = StateMachineWorkflowEngine(session_factory, queue, clock)
    engine.register(make_test_pipeline(), make_reducer(tid, mid, wid))
    return engine, queue


async def test_start_on_trigger_creates_instance(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids

    # No explicit start(): the trigger event itself creates the instance AND
    # advances (dispatches stage 0) in one on_event call (D1).
    m = meta_for("start.evt", tid, mid)
    await engine.on_event(m, StartEvt(movie_id=str(mid)))

    async with session_factory() as s:
        count = await s.scalar(select(func.count()).select_from(WorkflowInstanceORM))
    assert count == 1

    row = await _row(session_factory, wid)
    assert row.status == WorkflowStatus.RUNNING.value
    assert row.version == 1                       # started + advanced once
    assert row.current_step == "w1"
    # D3: the run correlation is seeded from the trigger meta.
    assert row.state["correlation_id"] == str(m.correlation_id)

    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1                       # exactly one task enqueued in the same txn

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.RUNNING
    assert st.tenant_id == tid
    assert st.current_step == "w1"


async def test_start_on_trigger_is_idempotent(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids

    m = meta_for("start.evt", tid, mid)
    await engine.on_event(m, StartEvt(movie_id=str(mid)))
    await engine.on_event(m, StartEvt(movie_id=str(mid)))   # duplicate causation -> no double advance

    async with session_factory() as s:
        count = await s.scalar(select(func.count()).select_from(WorkflowInstanceORM))
    assert count == 1
    row = await _row(session_factory, wid)
    assert row.version == 1                        # advanced exactly once
    assert row.current_step == "w1"
    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1                        # exactly one task despite double trigger


async def test_cancel(engine_and_queue, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))

    await engine.cancel(wid, reason="stop")

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.CANCELED
    assert st.error == "stop"


async def test_get_state_missing_raises_invariant_violation(engine_and_queue):
    engine, _queue = engine_and_queue
    # T21's get_workflow handler catches InvariantViolation -> HTTP 404.
    with pytest.raises(InvariantViolation):
        await engine.get_state("movie:does-not-exist")
```

##### Step 2 — Run it, see it FAIL

```bash
python -m pytest tests/integration/test_workflow_engine.py -q
```

Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.persistence.workflow_store'` (collection error — the module does not exist yet).

##### Step 3 — Minimal implementation (ORMs + start/get_state/cancel; on_event stubbed)

Create `src/vpipe/persistence/workflow_store.py`:

```python
"""SQLite/Postgres state-machine WorkflowEngine adapter.

Control-plane only: this engine NEVER touches media. It owns the
`workflow_instances` table (idempotent start via PK workflow_id, optimistic
`version`) and the `processed_advances` dedup table. A single `on_event` path
starts the workflow on the pipeline trigger event and advances it on result
events, running the registered reducer inside a `SELECT ... FOR UPDATE`
transaction and dispatching follow-up tasks on the SAME session so state + tasks
commit atomically.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy import Integer, String, Uuid, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.clock import Clock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.observability import get_logger
from vpipe.core.pipeline import PipelineConfig
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import (
    Command,
    Reducer,
    WorkflowEngine,
    WorkflowState,
    WorkflowStatus,
)
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

_TERMINAL: frozenset[str] = frozenset({
    WorkflowStatus.COMPLETED.value,
    WorkflowStatus.FAILED.value,
    WorkflowStatus.CANCELED.value,
    WorkflowStatus.TERMINATED.value,
})


class WorkflowInstanceORM(Base, TenantMixin, TimestampMixin):
    """One row per workflow; `workflow_id` PK gives idempotent start."""

    __tablename__ = "workflow_instances"

    workflow_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    definition: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(32), default=WorkflowStatus.RUNNING.value)
    current_step: Mapped[str | None] = mapped_column(String(255), nullable=True)
    state: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    version: Mapped[int] = mapped_column(Integer, default=0)
    result: Mapped[dict | None] = mapped_column(PortableJSON, nullable=True)
    error: Mapped[str | None] = mapped_column(String(1024), nullable=True)


class ProcessedAdvanceORM(Base):
    """Dedup marker: an advance is applied at most once per causation event."""

    __tablename__ = "processed_advances"

    workflow_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    causation_event_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)


@dataclass(slots=True)
class _SessionBridge:
    """Minimal UoW-shaped shim so ``TaskQueue.enqueue`` joins our transaction.

    ``SqliteTaskQueue.enqueue`` reads ``uow.session`` when a uow is supplied and
    does not commit; passing this bridge lets the dispatched task INSERT land in
    the same transaction as the instance update and the dedup marker.
    """

    session: AsyncSession


class StateMachineWorkflowEngine(WorkflowEngine):
    """Durable state-machine WorkflowEngine over `workflow_instances`."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        queue: TaskQueue,
        clock: Clock,
        logger=None,
    ) -> None:
        self._session_factory = session_factory
        self._queue = queue
        self._clock = clock
        self._logger = logger or get_logger(__name__)
        self._reducers: dict[str, Reducer] = {}
        self._pipelines: dict[str, PipelineConfig] = {}
        self._triggers: dict[str, PipelineConfig] = {}

    def register(self, pipeline: "PipelineConfig | str", reducer: Reducer) -> None:
        """D1: store the pipeline (for its trigger_event) and its reducer.

        Accepts a ``PipelineConfig`` — the D1 path used by T20 wiring, which
        enables start-on-trigger — OR a bare workflow *name* (the legacy /
        explicit-start path, e.g. T23's concurrent-double-delivery test that
        calls ``start()`` itself and never relies on auto-start). A name-form
        registration wires NO trigger, so ``on_event`` only advances an already
        existing instance for it.
        """
        if isinstance(pipeline, PipelineConfig):
            self._pipelines[pipeline.name] = pipeline
            self._reducers[pipeline.name] = reducer
            self._triggers[pipeline.trigger_event] = pipeline
        else:
            self._reducers[pipeline] = reducer

    async def start(
        self,
        workflow: str,
        input: dict,
        *,
        workflow_id: str,
        tenant_id: uuid.UUID,
        idempotency_key: str | None = None,
    ) -> str:
        if workflow not in self._reducers:
            raise InvariantViolation(f"unknown workflow {workflow!r}")
        try:
            async with self._session_factory() as session:
                async with session.begin():
                    session.add(
                        WorkflowInstanceORM(
                            workflow_id=workflow_id,
                            tenant_id=tenant_id,
                            definition=workflow,
                            status=WorkflowStatus.RUNNING.value,
                            current_step=None,
                            state=dict(input or {}),
                            version=0,
                            result=None,
                            error=None,
                        )
                    )
        except IntegrityError:
            # PK(workflow_id) already present -> start is idempotent (D1).
            self._logger.info("workflow.start.idempotent", workflow_id=workflow_id)
        return workflow_id

    async def get_state(self, workflow_id: str) -> WorkflowState:
        async with self._session_factory() as session:
            inst = await session.get(WorkflowInstanceORM, workflow_id)
        if inst is None:
            raise InvariantViolation(f"workflow {workflow_id!r} not found")
        return self._to_state(inst)

    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                inst = await session.get(
                    WorkflowInstanceORM, workflow_id, with_for_update=True
                )
                if inst is None:
                    raise InvariantViolation(f"workflow {workflow_id!r} not found")
                if inst.status in _TERMINAL:
                    self._logger.info(
                        "workflow.cancel.noop", workflow_id=workflow_id, status=inst.status
                    )
                    return
                inst.status = WorkflowStatus.CANCELED.value
                inst.error = reason
                inst.version += 1

    async def on_event(self, meta: EventMeta, event: DomainEvent) -> None:
        raise NotImplementedError

    def _to_state(self, inst: WorkflowInstanceORM) -> WorkflowState:
        return WorkflowState(
            workflow_id=inst.workflow_id,
            tenant_id=inst.tenant_id,
            status=WorkflowStatus(inst.status),
            current_step=inst.current_step,
            state=dict(inst.state or {}),
            result=inst.result,
            error=inst.error,
        )
```

##### Step 4 — Run it, see it PASS

```bash
python -m pytest tests/integration/test_workflow_engine.py -q
```

Expected FAIL still on the trigger/cancel tests (they call `on_event`, which raises `NotImplementedError`), but `test_get_state_missing_raises_invariant_violation` passes. This is the intended RED for `on_event` — proceed to Step 6/8. (If you prefer a green checkpoint here, temporarily comment the `on_event`-driven tests; they turn green in Step 9.)

##### Step 5 — Commit

```bash
git add src/vpipe/persistence/workflow_store.py tests/integration/test_workflow_engine.py
git commit -m "feat(workflow): state-machine engine ORMs + start/get_state/cancel (on_event stub)"
```

##### Step 6 — Write the failing tests (advance + causation dedup + completion + movie_id routing)

Append to `tests/integration/test_workflow_engine.py`:

```python
async def test_advance_and_dedup(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))
    row = await _row(session_factory, wid)
    assert row.version == 1
    assert row.current_step == "w1"
    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1  # exactly one task enqueued in the same txn

    # Same result event delivered twice (same causation_event_id) -> advance once.
    m2 = meta_for("stage1.done", tid, mid)
    await engine.on_event(m2, Stage1Done(movie_id=str(mid)))
    await engine.on_event(m2, Stage1Done(movie_id=str(mid)))  # duplicate -> dedup no-op

    row = await _row(session_factory, wid)
    assert row.version == 2            # bumped exactly once
    assert row.current_step == "w2"
    leased2 = await queue.dequeue("w2", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased2) == 1           # exactly one task despite double delivery


async def test_routes_by_payload_movie_id_not_aggregate_id(engine_and_queue, session_factory, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))

    # A result event whose aggregate_id is a DIFFERENT id (as `clip.discovered`
    # would carry the clip id), but whose payload.movie_id is the movie -> must
    # still route to movie:{mid} and advance (D2). The old aggregate_id-based
    # derivation would target movie:{other} and never advance.
    other_aggregate = uuid.uuid4()
    m = meta_for("stage1.done", tid, mid, aggregate_id=other_aggregate)
    await engine.on_event(m, Stage1Done(movie_id=str(mid)))

    row = await _row(session_factory, wid)
    assert row.version == 2
    assert row.current_step == "w2"


async def test_reaches_completed_with_result(engine_and_queue, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids

    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))
    await engine.on_event(meta_for("stage1.done", tid, mid), Stage1Done(movie_id=str(mid)))
    await engine.on_event(meta_for("stage2.done", tid, mid), Stage2Done(movie_id=str(mid)))

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.COMPLETED
    assert st.result == {"done": True}
    assert st.current_step is None
```

##### Step 7 — Run it, see it FAIL

```bash
python -m pytest tests/integration/test_workflow_engine.py -q
```

Expected FAIL: every `on_event`-driven test raises `NotImplementedError` from `on_event`.

##### Step 8 — Implement `on_event` (+ `_apply`)

In `src/vpipe/persistence/workflow_store.py`, replace the stub:

```python
    async def on_event(self, meta: EventMeta, event: DomainEvent) -> None:
        raise NotImplementedError
```

with the real single-path start+advance:

```python
    async def on_event(self, meta: EventMeta, event: DomainEvent) -> None:
        payload = event.model_dump(mode="json")
        # D2: route EVERY workflow event by the movie, never by meta.aggregate_id
        # (which is the clip id for clip.discovered).
        movie_id = payload.get("movie_id")
        if movie_id is None:
            self._logger.warning(
                "workflow.event.no_movie_id", event_type=meta.event_type
            )
            return
        workflow_id = f"movie:{movie_id}"
        log = self._logger.bind(
            workflow_id=workflow_id,
            event_type=meta.event_type,
            causation_event_id=str(meta.event_id),
            correlation_id=str(meta.correlation_id),
        )

        # D1: if this is a pipeline trigger, idempotently start the instance,
        # seeding the reducer state (incl. the run correlation_id, D3).
        pipeline = self._triggers.get(meta.event_type)
        if pipeline is not None:
            seed = {
                "tenant_id": str(meta.tenant_id),
                "entity_type": "movie",
                "entity_id": str(movie_id),
                "workflow_id": workflow_id,
                "correlation_id": str(meta.correlation_id),
            }
            await self.start(
                pipeline.name,
                seed,
                workflow_id=workflow_id,
                tenant_id=meta.tenant_id,
                idempotency_key=str(meta.event_id),
            )

        async with self._session_factory() as session:
            async with session.begin():
                inst = await session.get(
                    WorkflowInstanceORM, workflow_id, with_for_update=True
                )
                if inst is None:
                    log.warning("workflow.event.no_instance")
                    return
                if inst.status in _TERMINAL:
                    log.info("workflow.event.terminal", status=inst.status)
                    return

                # Dedup on (workflow_id, causation_event_id): serialized by the
                # row lock above, so the second delivery sees the marker.
                marker = await session.get(
                    ProcessedAdvanceORM, (workflow_id, meta.event_id)
                )
                if marker is not None:
                    log.info("workflow.event.duplicate")
                    return

                reducer = self._reducers.get(inst.definition)
                if reducer is None:
                    raise InvariantViolation(
                        f"no reducer registered for {inst.definition!r}"
                    )

                state = dict(inst.state or {})
                commands = reducer(state, meta.event_type, payload)

                # Always mark the causation event as processed to keep redelivery
                # a strict no-op, even for events the reducer ignores.
                session.add(
                    ProcessedAdvanceORM(
                        workflow_id=workflow_id, causation_event_id=meta.event_id
                    )
                )
                if not commands:
                    log.info("workflow.event.ignored")
                    return

                inst.state = state
                correlation_id = state.get("correlation_id")
                for cmd in commands:
                    await self._apply(cmd, inst, session, correlation_id)
                inst.version += 1
                log.info(
                    "workflow.advanced",
                    version=inst.version,
                    status=inst.status,
                    current_step=inst.current_step,
                )

    async def _apply(
        self,
        cmd: Command,
        inst: WorkflowInstanceORM,
        session: AsyncSession,
        correlation_id: str | None,
    ) -> None:
        if cmd.kind == "dispatch":
            # D3: stamp the run correlation onto the dispatched task so the
            # worker (via WorkerRunner.bind_correlation) emits events under it.
            if correlation_id is not None:
                cmd.spec.correlation_id = uuid.UUID(str(correlation_id))
            await self._queue.enqueue(cmd.spec, uow=_SessionBridge(session=session))
            inst.current_step = cmd.spec.worker
        elif cmd.kind == "complete":
            inst.status = WorkflowStatus.COMPLETED.value
            inst.result = dict(cmd.result)
            inst.current_step = None
        elif cmd.kind == "fail":
            inst.status = WorkflowStatus.FAILED.value
            inst.error = cmd.error
        else:  # pragma: no cover - discriminated union is exhaustive
            raise InvariantViolation(f"unknown command kind {cmd.kind!r}")
```

##### Step 9 — Run it, see it PASS

```bash
python -m pytest tests/integration/test_workflow_engine.py -q
```

Expected: all tests PASS — start-on-trigger creates the instance and advances once (seeding `state["correlation_id"]`), duplicate trigger/result deliveries advance exactly once (causation dedup), `clip.discovered`-style events route by `payload.movie_id` not `aggregate_id`, terminal completion carries `result={"done": True}`, cancel works, and a missing workflow raises `InvariantViolation`.

##### Step 10 — Commit

```bash
git add src/vpipe/persistence/workflow_store.py tests/integration/test_workflow_engine.py
git commit -m "feat(workflow): single on_event start-on-trigger + advance, movie_id routing, correlation propagation"
```

---

**Notes for downstream tasks:**
- `on_event(meta, event)` is the ONLY subscriber entry point. T20 `subscribe_workflow_engine` calls `engine.register(config, reducer)` (passing the whole `PipelineConfig`) and wires each trigger/result event (`movie.added`, `movie.scanned`, `movie.analyzed`, `clip.discovered`) to `on_event` with `group="wf"`. There is NO separate `engine.start(...)` call anywhere — the trigger event auto-starts the instance (D1).
- Routing is always `f"movie:{payload['movie_id']}"` (D2); workers/use-cases include `movie_id` in every event payload (T18), so `clip.discovered` (whose `meta.aggregate_id` is the clip id) still lands on `movie:{movie_id}`.
- The run `correlation_id` is seeded into `state["correlation_id"]` from the trigger meta and stamped onto every dispatched `TaskSpec` (D3), so `WorkerRunner` binds it before `handle` and all emitted events share one correlation (asserted end-to-end in T22). **Cross-task dependency:** the engine sets `spec.correlation_id` (nullable on `TaskSpec` per T4); the `TaskQueue` adapter (T14 SqliteTaskQueue / T23 PostgresTaskQueue) must persist it on the task row and return it on the required `LeasedTask.correlation_id` (filling from `current_correlation()`/`new_correlation()` for direct enqueues) so the runner's `bind_correlation(leased.correlation_id)` works.
- `register` accepts a `PipelineConfig` (D1 wiring in T20 — enables start-on-trigger) or a bare name string (legacy explicit-start path used by T23's concurrent-double-delivery test); the name form registers no trigger.
- `WorkflowInstanceORM` (PK `workflow_id`, no separate `id`) and `ProcessedAdvanceORM` (composite PK `(workflow_id, causation_event_id)`, no `id`/`created_at`) are picked up by T16's Alembic `Base.metadata` (import `vpipe.persistence.workflow_store` in `migrations/env.py`); they match the T16 migration column sets exactly (D5).
- Atomicity guarantee relied on by T22 crash-injection: the dispatched `TaskORM` row, the mutated instance `state`/`current_step`/`version`, and the `ProcessedAdvanceORM` marker all commit in the single `session.begin()` transaction; on SQLite `with_for_update=True` is silently ignored but the serialized single-writer transaction plus the marker existence-check still guarantee no double-advance.


---

### T16: Alembic async migrations (initial schema)

**Deliverable:** `alembic upgrade head` builds the full multi-tenant schema on SQLite (and Postgres); `downgrade base` returns to a clean database. Wired later to `vpipe migrate` (T21).

---

#### 1) Files

**Create**
- `alembic.ini` — Alembic config (script_location, logging, placeholder url).
- `migrations/env.py` — async migration environment (imports `Base.metadata` from every ORM module; `render_as_batch=True` on SQLite).
- `migrations/script.py.mako` — revision template.
- `migrations/versions/0001_initial.py` — one migration creating all 12 tables with `tenant_id` columns and per-tenant unique constraints.

**Test**
- `tests/integration/test_migrations.py` — runs `command.upgrade(cfg, "head")` against a tmp SQLite URL, asserts tables/columns via `inspect`, asserts `downgrade("base")` is clean, and asserts migrated columns match the ORM metadata (drift guard).

**Modify** — none.

---

#### 2) Interfaces

**Consumes** (table/column contract from the named ledger tasks — the migration must mirror these ORMs exactly):
- **T9** `src/vpipe/persistence/base.py`: `class Base(AsyncAttrs, DeclarativeBase)`; `TenantMixin` → `tenant_id: Mapped[UUID]` (indexed); `TimestampMixin` → `created_at`, `updated_at`; `PortableJSON = JSON().with_variant(JSONB(),"postgresql")`.
- **T10** `movies` (`MovieORM`, `TenantMixin`+`TimestampMixin`): `id, tenant_id, title, source, language, genre?, studio?, release_year?, duration?, source_path, subtitle_path?, metadata (attr meta), status, created_at, updated_at`; `UniqueConstraint(tenant_id, source_path)`.
- **T11** `clips` (`ClipORM`, `TenantMixin`+`TimestampMixin`): `id, tenant_id, movie_id (FK movies.id), start_time, end_time, duration, viral_score?, emotion?, characters, transcript?, status, created_at, updated_at`.
- **T12** `tenants` (`TenantORM`, `TimestampMixin`): `id, name, slug (unique), status, created_at, updated_at`; stub ORMs `channels, publications, analytics, compliance_events` (each in its own `contexts/<ctx>/infrastructure.py`).
- **T13** `outbox` (`OutboxRecordORM`, `TenantMixin`): `id, tenant_id, event_id (unique), event_type, payload, meta, created_at, published_at?`.
- **T14** `tasks` (`TaskORM`, `TenantMixin`+`TimestampMixin`): `id, tenant_id, workflow_id?, correlation_id, worker (index), entity_type, entity_id, priority, attempt, max_retries, status, idempotency_key, available_at?, lease_token?, lease_expires_at?, payload, last_error?, created_at, updated_at`; `UniqueConstraint(tenant_id, idempotency_key)`. (`correlation_id` is the D3 run-correlation column, `nullable=False`.) `processed_tasks` (`ProcessedTaskORM`, `TenantMixin` only — NO `TimestampMixin`): columns exactly `id, tenant_id, idempotency_key`; `UniqueConstraint(tenant_id, idempotency_key)`; **no `created_at`**.
- **T15** `workflow_instances` (`WorkflowInstanceORM`, `TenantMixin`+`TimestampMixin`): `workflow_id (String PRIMARY KEY — no separate `id` column), tenant_id, definition, status, current_step?, state, version, result?, error?, created_at, updated_at`. `workflow_id` being the PK already provides `UNIQUE(workflow_id)` for idempotent start — do NOT add a separate `id` column or an extra `UniqueConstraint(workflow_id)`. `processed_advances` (`ProcessedAdvanceORM`, plain `Base`): columns exactly `workflow_id, causation_event_id` with a **composite PRIMARY KEY `(workflow_id, causation_event_id)`**; **no `id`, no `created_at`, no `tenant_id`, no separate `UniqueConstraint`**.

**Produces** (other tasks rely on these):
- `alembic.ini` + `migrations/env.py` (async, `asyncio.run` online path, `render_as_batch` for SQLite) + `migrations/versions/0001_initial.py` (`revision="0001_initial"`, `down_revision=None`).
- After this task, `from alembic import command; command.upgrade(cfg, "head")` builds the entire schema; T21 `vpipe migrate` calls exactly this.

> Column sets for the **core** tables (`tenants, movies, clips, tasks, processed_tasks, outbox, workflow_instances, processed_advances`) are contract-locked by the drift-guard test in Step D. The four **stub** tables are asserted to exist (Step B) but not column-diffed, so T12's stub columns can evolve without breaking this task.

---

#### 3) Steps

##### Cycle A — `upgrade head` creates the core tables

**A1. Write the failing test.**

Create `tests/integration/test_migrations.py`:

```python
"""Integration tests for the Alembic initial-schema migration."""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CORE_TABLES = {
    "tenants",
    "movies",
    "clips",
    "tasks",
    "processed_tasks",
    "outbox",
    "workflow_instances",
    "processed_advances",
}
STUB_TABLES = {"channels", "publications", "analytics", "compliance_events"}


def _alembic_config(async_url: str) -> Config:
    """Build an Alembic Config pinned to this project's migrations + a target DB."""
    cfg = Config(str(PROJECT_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(PROJECT_ROOT / "migrations"))
    cfg.set_main_option("sqlalchemy.url", async_url)
    return cfg


def _sync_url(db_path: Path) -> str:
    return f"sqlite:///{db_path}"


def _async_url(db_path: Path) -> str:
    return f"sqlite+aiosqlite:///{db_path}"


def test_upgrade_head_creates_core_tables(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert CORE_TABLES <= tables, f"missing core tables: {CORE_TABLES - tables}"


def test_core_key_columns_present(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        insp = inspect(engine)
        cols = {t: {c["name"] for c in insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        engine.dispose()

    # tenant_id stamped on every scoped table
    for t in CORE_TABLES - {"tenants", "processed_advances"}:
        assert "tenant_id" in cols[t], f"{t} lacks tenant_id"
    # column-name details that are easy to get wrong
    assert "metadata" in cols["movies"] and "meta" not in cols["movies"]
    assert {"movie_id", "start_time", "end_time", "duration"} <= cols["clips"]
    assert {"lease_token", "idempotency_key", "worker"} <= cols["tasks"]
    assert "version" in cols["workflow_instances"]
    assert "causation_event_id" in cols["processed_advances"]
```

**A2. Run it — expect FAIL.**

```bash
python -m pytest tests/integration/test_migrations.py -q
```

Expected FAIL: `alembic.ini`, `migrations/env.py`, and `migrations/versions/0001_initial.py` do not exist yet, so `command.upgrade` raises (`FileNotFoundError` / `alembic.util.exc.CommandError: Can't locate revision / env.py`).

**A3. Create `alembic.ini`.**

```ini
[alembic]
script_location = migrations
prepend_sys_path = src
sqlalchemy.url = sqlite+aiosqlite:///./local.db

[loggers]
keys = root,sqlalchemy,alembic

[handlers]
keys = console

[formatters]
keys = generic

[logger_root]
level = WARNING
handlers = console
qualname =

[logger_sqlalchemy]
level = WARNING
handlers =
qualname = sqlalchemy.engine

[logger_alembic]
level = INFO
handlers =
qualname = alembic

[handler_console]
class = StreamHandler
args = (sys.stderr,)
level = NOTSET
formatter = generic

[formatter_generic]
format = %(levelname)-5.5s [%(name)s] %(message)s
datefmt = %H:%M:%S
```

**A4. Create `migrations/script.py.mako`.**

```mako
"""${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
Create Date: ${create_date}

"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
${imports if imports else ""}

revision: str = ${repr(up_revision)}
down_revision: Union[str, None] = ${repr(down_revision)}
branch_labels: Union[str, Sequence[str], None] = ${repr(branch_labels)}
depends_on: Union[str, Sequence[str], None] = ${repr(depends_on)}


def upgrade() -> None:
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    ${downgrades if downgrades else "pass"}
```

**A5. Create `migrations/env.py` (async).**

Import EVERY module that defines an ORM so `Base.metadata` is complete: the movies/clips/tenants context infrastructure, the FOUR stub-context infrastructure modules (`channels`, `publishing`, `analytics`, `compliance` — these live in `infrastructure.py`, NOT `channels/domain.py`, which does not exist), and the three persistence modules (`outbox`, `task_store`, `workflow_store`).

```python
"""Alembic async migration environment.

Imports every module that defines ORM tables so ``Base.metadata`` is fully
populated for autogenerate/compare. Hand-written migrations run regardless, but
keeping the metadata complete lets future ``--autogenerate`` and the drift-guard
test see the whole schema.
"""

from __future__ import annotations

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from vpipe.persistence.base import Base

# --- Register all ORM tables on Base.metadata (import for side effects). ------
# Context ORMs.
import vpipe.contexts.tenants.infrastructure  # noqa: E402,F401
import vpipe.contexts.movies.infrastructure  # noqa: E402,F401
import vpipe.contexts.clips.infrastructure  # noqa: E402,F401
# Stub-context ORMs (schema completeness; each lives in infrastructure.py, T12).
import vpipe.contexts.channels.infrastructure  # noqa: E402,F401
import vpipe.contexts.publishing.infrastructure  # noqa: E402,F401
import vpipe.contexts.analytics.infrastructure  # noqa: E402,F401
import vpipe.contexts.compliance.infrastructure  # noqa: E402,F401
# Shared persistence ORMs (control-plane tables).
import vpipe.persistence.outbox  # noqa: E402,F401
import vpipe.persistence.task_store  # noqa: E402,F401
import vpipe.persistence.workflow_store  # noqa: E402,F401

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _run_migrations(connection: Connection) -> None:
    is_sqlite = connection.dialect.name == "sqlite"
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        render_as_batch=is_sqlite,
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url") or ""
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        render_as_batch=url.startswith("sqlite"),
    )
    with context.begin_transaction():
        context.run_migrations()


async def _run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(_run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
```

> `migrations/env.py` must import every module that defines an ORM so `Base.metadata` stays complete. The hand-written `upgrade()` below runs regardless of these imports; the imports feed `--autogenerate` and the drift-guard test (Cycle D). When a future increment adds an ORM module, add its import here.

**A6. Create `migrations/versions/0001_initial.py` with `upgrade()` (core tables) and a `pass` downgrade.**

```python
"""initial schema

Revision ID: 0001_initial
Revises:
Create Date: 2026-07-05

"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _timestamps() -> list[sa.Column]:
    """Fresh created_at/updated_at columns (Columns can't be shared across tables)."""
    return [
        sa.Column("created_at", sa.DateTime(timezone=True),
                  nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  nullable=False, server_default=sa.func.now()),
    ]


def _create_core() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("slug", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("slug", name="uq_tenants_slug"),
    )

    op.create_table(
        "movies",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("genre", sa.String(), nullable=True),
        sa.Column("studio", sa.String(), nullable=True),
        sa.Column("release_year", sa.Integer(), nullable=True),
        sa.Column("duration", sa.Float(), nullable=True),
        sa.Column("source_path", sa.String(), nullable=False),
        sa.Column("subtitle_path", sa.String(), nullable=True),
        sa.Column("metadata", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "source_path", name="uq_movies_tenant_source_path"),
    )
    op.create_index("ix_movies_tenant_id", "movies", ["tenant_id"])

    op.create_table(
        "clips",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("movie_id", sa.Uuid(), nullable=False),
        sa.Column("start_time", sa.Float(), nullable=False),
        sa.Column("end_time", sa.Float(), nullable=False),
        sa.Column("duration", sa.Float(), nullable=False),
        sa.Column("viral_score", sa.Float(), nullable=True),
        sa.Column("emotion", sa.String(), nullable=True),
        sa.Column("characters", sa.JSON(), nullable=False, server_default=sa.text("'[]'")),
        sa.Column("transcript", sa.Text(), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(["movie_id"], ["movies.id"], name="fk_clips_movie_id"),
    )
    op.create_index("ix_clips_tenant_id", "clips", ["tenant_id"])
    op.create_index("ix_clips_movie_id", "clips", ["movie_id"])

    op.create_table(
        "tasks",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("workflow_id", sa.String(), nullable=True),
        sa.Column("correlation_id", sa.Uuid(), nullable=False),  # D3: run-correlation, matches TaskORM
        sa.Column("worker", sa.String(), nullable=False),
        sa.Column("entity_type", sa.String(), nullable=False),
        sa.Column("entity_id", sa.String(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("attempt", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("max_retries", sa.Integer(), nullable=False, server_default=sa.text("5")),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("payload", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("last_error", sa.Text(), nullable=True),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_tasks_tenant_idem"),
    )
    op.create_index("ix_tasks_tenant_id", "tasks", ["tenant_id"])
    op.create_index("ix_tasks_worker", "tasks", ["worker"])

    # processed_tasks mirrors T14 ProcessedTaskORM(Base, TenantMixin) EXACTLY:
    # columns id, tenant_id, idempotency_key (+ UNIQUE(tenant_id, idempotency_key)).
    # NO created_at — ProcessedTaskORM does NOT use TimestampMixin.
    op.create_table(
        "processed_tasks",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_processed_tasks_tenant_idem"),
    )
    op.create_index("ix_processed_tasks_tenant_id", "processed_tasks", ["tenant_id"])

    op.create_table(
        "outbox",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("meta", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("event_id", name="uq_outbox_event_id"),
    )
    op.create_index("ix_outbox_tenant_id", "outbox", ["tenant_id"])
    op.create_index("ix_outbox_published_at", "outbox", ["published_at"])

    # workflow_instances mirrors T15 WorkflowInstanceORM EXACTLY:
    # workflow_id is the STRING PRIMARY KEY (no separate `id` column, and the PK
    # itself supplies UNIQUE(workflow_id) — do NOT add a second UniqueConstraint).
    op.create_table(
        "workflow_instances",
        sa.Column("workflow_id", sa.String(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("definition", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("current_step", sa.String(), nullable=True),
        sa.Column("state", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("result", sa.JSON(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_workflow_instances_tenant_id", "workflow_instances", ["tenant_id"])

    # processed_advances mirrors T15 ProcessedAdvanceORM(Base) EXACTLY:
    # composite PRIMARY KEY (workflow_id, causation_event_id) ONLY — no `id`,
    # no `created_at`, no `tenant_id`, no separate UniqueConstraint.
    op.create_table(
        "processed_advances",
        sa.Column("workflow_id", sa.String(), primary_key=True),
        sa.Column("causation_event_id", sa.Uuid(), primary_key=True),
    )


def upgrade() -> None:
    _create_core()


def downgrade() -> None:
    pass
```

**A7. Run — expect PASS.**

```bash
python -m pytest tests/integration/test_migrations.py -q
```

Expected: `test_upgrade_head_creates_core_tables` and `test_core_key_columns_present` PASS (2 passed). `downgrade` tests not written yet.

**A8. Commit.**

```bash
git add alembic.ini migrations/env.py migrations/script.py.mako \
        migrations/versions/0001_initial.py tests/integration/test_migrations.py
git commit -m "feat: add async alembic env and initial migration for core tables"
```

---

##### Cycle B — stub control-plane tables exist

**B1. Add the failing test.** Append to `tests/integration/test_migrations.py`:

```python
def test_upgrade_head_creates_stub_tables(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert STUB_TABLES <= tables, f"missing stub tables: {STUB_TABLES - tables}"
```

**B2. Run — expect FAIL.**

```bash
python -m pytest tests/integration/test_migrations.py::test_upgrade_head_creates_stub_tables -q
```

Expected FAIL: `AssertionError: missing stub tables: {'channels', 'publications', 'analytics', 'compliance_events'}` — the migration only creates core tables so far.

**B3. Implement the stub tables.** In `migrations/versions/0001_initial.py`, add a `_create_stubs()` helper and call it from `upgrade()`:

```python
def _create_stubs() -> None:
    op.create_table(
        "channels",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("branding_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("subtitle_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("music_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("advertisement_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("publishing_schedule", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("publishing_rules", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        *_timestamps(),
    )
    op.create_index("ix_channels_tenant_id", "channels", ["tenant_id"])

    op.create_table(
        "publications",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("channel_id", sa.Uuid(), nullable=True),
        sa.Column("clip_id", sa.Uuid(), nullable=True),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("external_id", sa.String(), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_publications_tenant_id", "publications", ["tenant_id"])

    op.create_table(
        "analytics",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("publication_id", sa.Uuid(), nullable=True),
        sa.Column("views", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("likes", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("comments", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("shares", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("collected_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_analytics_tenant_id", "analytics", ["tenant_id"])

    op.create_table(
        "compliance_events",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("entity_type", sa.String(), nullable=False),
        sa.Column("entity_id", sa.String(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("details", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  nullable=False, server_default=sa.func.now()),
    )
    op.create_index("ix_compliance_events_tenant_id", "compliance_events", ["tenant_id"])
```

Update `upgrade()`:

```python
def upgrade() -> None:
    _create_core()
    _create_stubs()
```

**B4. Run — expect PASS.**

```bash
python -m pytest tests/integration/test_migrations.py -q
```

Expected: 4 passed.

**B5. Commit.**

```bash
git add migrations/versions/0001_initial.py tests/integration/test_migrations.py
git commit -m "feat: create channels/publications/analytics/compliance stub tables in 0001"
```

---

##### Cycle C — `downgrade base` is clean

**C1. Add the failing test.** Append to `tests/integration/test_migrations.py`:

```python
def test_downgrade_base_is_clean(tmp_path):
    db = tmp_path / "mig.db"
    cfg = _alembic_config(_async_url(db))
    command.upgrade(cfg, "head")
    command.downgrade(cfg, "base")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    # only Alembic's own bookkeeping table may remain
    assert tables <= {"alembic_version"}, f"downgrade left tables: {tables - {'alembic_version'}}"
```

**C2. Run — expect FAIL.**

```bash
python -m pytest tests/integration/test_migrations.py::test_downgrade_base_is_clean -q
```

Expected FAIL: `downgrade()` is `pass`, so after `downgrade("base")` every table remains → `AssertionError: downgrade left tables: {...}`.

**C3. Implement `downgrade()`** in `migrations/versions/0001_initial.py` (drop children before parents; SQLite/PG drop each table's indexes with it):

```python
def downgrade() -> None:
    op.drop_table("analytics")
    op.drop_table("compliance_events")
    op.drop_table("publications")
    op.drop_table("channels")
    op.drop_table("processed_advances")
    op.drop_table("workflow_instances")
    op.drop_table("outbox")
    op.drop_table("processed_tasks")
    op.drop_table("tasks")
    op.drop_table("clips")   # FK -> movies, drop first
    op.drop_table("movies")
    op.drop_table("tenants")
```

**C4. Run — expect PASS.**

```bash
python -m pytest tests/integration/test_migrations.py -q
```

Expected: 5 passed.

**C5. Commit.**

```bash
git add migrations/versions/0001_initial.py tests/integration/test_migrations.py
git commit -m "feat: implement clean downgrade for initial migration"
```

---

##### Cycle D — schema/ORM drift guard

**D1. Add the guard test.** Append to `tests/integration/test_migrations.py`. It builds the schema two ways — `Base.metadata.create_all` (the ORMs) vs. `alembic upgrade head` (the migration) — and asserts the core tables have identical column-name sets:

```python
def test_migration_columns_match_orm_metadata(tmp_path):
    # Populate Base.metadata from the ORM modules (import for side effects).
    import vpipe.contexts.tenants.infrastructure  # noqa: F401
    import vpipe.contexts.movies.infrastructure  # noqa: F401
    import vpipe.contexts.clips.infrastructure  # noqa: F401
    import vpipe.persistence.outbox  # noqa: F401
    import vpipe.persistence.task_store  # noqa: F401
    import vpipe.persistence.workflow_store  # noqa: F401
    from vpipe.persistence.base import Base

    orm_db = tmp_path / "orm.db"
    orm_engine = create_engine(_sync_url(orm_db))
    try:
        Base.metadata.create_all(orm_engine)
        orm_insp = inspect(orm_engine)
        orm_cols = {t: {c["name"] for c in orm_insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        orm_engine.dispose()

    mig_db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(mig_db)), "head")
    mig_engine = create_engine(_sync_url(mig_db))
    try:
        mig_insp = inspect(mig_engine)
        mig_cols = {t: {c["name"] for c in mig_insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        mig_engine.dispose()

    assert mig_cols == orm_cols, {
        t: {"only_in_orm": orm_cols[t] - mig_cols[t],
            "only_in_migration": mig_cols[t] - orm_cols[t]}
        for t in CORE_TABLES if orm_cols[t] != mig_cols[t]
    }
```

**D2. Run — expect PASS (regression guard).**

```bash
python -m pytest tests/integration/test_migrations.py -q
```

Expected: 6 passed. This test is a permanent drift guard: if any of the T9–T15 ORMs later add/rename/remove a core-table column without a matching migration change, its assertion prints the exact `only_in_orm` / `only_in_migration` diff. (When executing the plan, if this diff appears, reconcile `0001_initial.py` with the offending ORM — do not weaken the assertion.)

The three CORE-table shapes that this guard specifically pins (and that `0001_initial.py` above already matches):
- `workflow_instances`: PK `workflow_id` (String), no `id` column, no extra `UNIQUE(workflow_id)`.
- `processed_tasks`: `{id, tenant_id, idempotency_key}` only — no `created_at`.
- `processed_advances`: composite PK `(workflow_id, causation_event_id)` — no `id`, no `created_at`.

**D3. Commit.**

```bash
git add tests/integration/test_migrations.py
git commit -m "test: guard alembic migration against ORM column drift for core tables"
```

---

**Notes for downstream tasks:** `migrations/env.py` is the single place where new ORM modules must be imported so `Base.metadata` stays complete; T16 imports the T10/T11/T12 context infrastructure modules (`tenants`, `movies`, `clips`, plus the stub contexts `channels`/`publishing`/`analytics`/`compliance`, all `infrastructure.py`) and the persistence modules (`outbox`, `task_store`, `workflow_store`). T21's `vpipe migrate` CLI simply calls `command.upgrade(cfg, "head")` against `settings.database.dsn`. `0001_initial.py` stays comfortably under the 500-line limit; if future increments add many tables, split per-context migrations rather than growing this file.


---

### T17: Plugin registry + resolver + local-FS storage

**Deliverable:** `local_fs` storage passes the shared `StorageProvider` contract; `ConfiguredResolver` returns a tenant-prefixed provider (`t/<tenant_id>/…`), and a cross-tenant ref cannot be read via a different tenant's resolver.

#### 1. Files

| Action | Path |
|---|---|
| Create | `src/vpipe/plugins/__init__.py` |
| Create | `src/vpipe/plugins/registry.py` (concrete `PluginRegistry` + `ProviderResolver`) |
| Create | `src/vpipe/plugins/storage_local_fs.py` |
| Create (test infra) | `tests/integration/_storage_contract.py` (reusable suite) |
| Create (test) | `tests/integration/test_storage_local_fs.py` |

All files are well under 300 lines; no split needed.

#### 2. Interfaces

**Consumes (exact signatures — do not redefine, import them):**

From **T6** `src/vpipe/core/ports/plugins.py`:
```python
class ProviderKind(StrEnum):
    STORAGE = "storage"; LLM = "llm"; STT = "stt"
    VIDEO = "video"; PUBLISHING = "publishing"; MUSIC = "music"

class PluginFactory(ABC):
    kind: ClassVar[ProviderKind]
    name: ClassVar[str]
    config_model: ClassVar[type[BaseModel]]
    @abstractmethod
    def create(self, config: BaseModel) -> object: ...

class PluginRegistry(ABC):
    @abstractmethod
    def register(self, factory: PluginFactory) -> None: ...
    @abstractmethod
    def get(self, kind: ProviderKind, name: str) -> object: ...

class ProviderResolver(ABC):
    @abstractmethod
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object: ...
```

From **T6** `src/vpipe/core/ports/storage.py`:
```python
@dataclass(frozen=True, slots=True)
class ObjectRef:
    bucket: str
    key: str

@dataclass(frozen=True, slots=True)
class ObjectStat:
    size: int
    etag: str
    content_type: str | None

class StorageProvider(ABC):
    @abstractmethod
    async def put(self, ref: ObjectRef, data: AsyncIterator[bytes] | bytes, *, content_type: str | None = None) -> ObjectStat: ...
    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]: ...
    async def stat(self, ref: ObjectRef) -> ObjectStat: ...
    async def exists(self, ref: ObjectRef) -> bool: ...
    async def delete(self, ref: ObjectRef) -> None: ...
    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str: ...
```

From **T2**: `class TenantContext` (frozen, `tenant_id: TenantId`) in `core/tenancy.py`; `new_tenant_id()` in `core/ids.py`; `class InvariantViolation(VpipeError)` and `class ProviderNotFound(VpipeError)` in `core/errors.py`; `get_logger(name)` in `core/observability.py`.

**Produces (other tasks — T20 composition — rely on these exact signatures):**
```python
# src/vpipe/plugins/storage_local_fs.py
class LocalFsConfig(BaseModel):
    root: str

class LocalFsStorageProvider(StorageProvider):
    def __init__(self, root: str) -> None: ...

class LocalFsStorageFactory(PluginFactory):
    kind = ProviderKind.STORAGE
    name = "local_fs"
    config_model = LocalFsConfig
    def create(self, config: BaseModel) -> LocalFsStorageProvider: ...

# src/vpipe/plugins/registry.py
class InMemoryPluginRegistry(PluginRegistry): ...
class TenantScopedStorage(StorageProvider):
    def __init__(self, inner: StorageProvider, tenant: TenantContext) -> None: ...
class ConfiguredResolver(ProviderResolver):
    def __init__(self, registry: PluginRegistry, tenant: TenantContext,
                 defaults: dict[ProviderKind, tuple[str, BaseModel]]) -> None: ...

# tests/integration/_storage_contract.py
async def storage_contract_tests(make_provider: Callable[[], StorageProvider]) -> None: ...
```

---

#### 3. Steps

##### Step 1 — Write the failing storage-contract test (local_fs)

Create `tests/integration/_storage_contract.py`:
```python
"""Reusable StorageProvider contract suite (runs against local_fs and, later, minio)."""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable

from vpipe.core.ports.storage import ObjectRef, StorageProvider


async def storage_contract_tests(make_provider: Callable[[], StorageProvider]) -> None:
    """Exercise the full StorageProvider port: put/get/stat/exists/delete/presign,
    including a streaming (AsyncIterator[bytes]) put."""
    provider = make_provider()

    # --- put(bytes) returns a populated ObjectStat ---
    ref = ObjectRef(bucket="media", key="movies/abc/clip.bin")
    stat = await provider.put(ref, b"hello world", content_type="application/octet-stream")
    assert stat.size == 11
    assert stat.content_type == "application/octet-stream"
    assert stat.etag  # non-empty content hash

    # --- exists after put ---
    assert await provider.exists(ref) is True

    # --- get round-trips the exact bytes (streamed) ---
    chunks = [chunk async for chunk in provider.get(ref)]
    assert b"".join(chunks) == b"hello world"

    # --- stat matches put ---
    got = await provider.stat(ref)
    assert got.size == 11
    assert got.etag == stat.etag
    assert got.content_type == "application/octet-stream"

    # --- streaming put via an async generator ---
    async def _gen() -> AsyncIterator[bytes]:
        yield b"aaa"
        yield b"bbb"
        yield b"ccc"

    sref = ObjectRef(bucket="media", key="stream/object")
    sstat = await provider.put(sref, _gen())
    assert sstat.size == 9
    streamed = b"".join([c async for c in provider.get(sref)])
    assert streamed == b"aaabbbccc"

    # --- presign returns a non-empty URL string ---
    url = await provider.presign_get(ref, expires_s=60)
    assert isinstance(url, str) and url

    # --- delete removes the object ---
    await provider.delete(ref)
    assert await provider.exists(ref) is False
```

Create `tests/integration/test_storage_local_fs.py`:
```python
"""LocalFsStorageProvider satisfies the shared storage contract."""
from __future__ import annotations

from tests.integration._storage_contract import storage_contract_tests
from vpipe.plugins.storage_local_fs import LocalFsStorageProvider


async def test_local_fs_satisfies_storage_contract(tmp_path):
    def make_provider() -> LocalFsStorageProvider:
        return LocalFsStorageProvider(root=str(tmp_path))

    await storage_contract_tests(make_provider)
```

##### Step 2 — Run it, see it FAIL

```bash
python -m pytest tests/integration/test_storage_local_fs.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.plugins.storage_local_fs'` (the module does not exist yet).

##### Step 3 — Implement the local-FS provider (minimal, complete)

Create `src/vpipe/plugins/__init__.py`:
```python
"""Concrete provider adapters. Imported ONLY by the composition ring."""
```

Create `src/vpipe/plugins/storage_local_fs.py`:
```python
"""Local filesystem StorageProvider adapter — the local-profile default.

Objects are stored as files at ``<root>/<bucket>/<key>``. ``key`` is an opaque,
possibly slash-delimited blob key (no business meaning). The declared
content-type is persisted in a sibling sidecar file so ``stat`` can return it.
"""
from __future__ import annotations

import hashlib
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path

from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider

_CT_SUFFIX = ".__ct__"
_CHUNK = 65536


class LocalFsConfig(BaseModel):
    """Configuration for :class:`LocalFsStorageProvider`."""

    root: str


class LocalFsStorageProvider(StorageProvider):
    """Store objects as files under a root directory."""

    def __init__(self, root: str) -> None:
        self._root = Path(root)
        self._log = get_logger("vpipe.plugins.storage_local_fs")

    def _path(self, ref: ObjectRef) -> Path:
        """Resolve ``ref`` to a filesystem path, refusing keys that escape the bucket."""
        base = (self._root / ref.bucket).resolve()
        target = (base / ref.key).resolve()
        if target != base and not str(target).startswith(str(base) + os.sep):
            raise InvariantViolation(f"object key escapes bucket root: {ref.key!r}")
        return target

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        path = self._path(ref)
        path.parent.mkdir(parents=True, exist_ok=True)
        hasher = hashlib.md5()
        size = 0
        with path.open("wb") as fh:
            if isinstance(data, (bytes, bytearray)):
                buf = bytes(data)
                fh.write(buf)
                hasher.update(buf)
                size += len(buf)
            else:
                async for chunk in data:
                    fh.write(chunk)
                    hasher.update(chunk)
                    size += len(chunk)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        if content_type is not None:
            ct_path.write_text(content_type)
        elif ct_path.exists():
            ct_path.unlink()
        self._log.info("stored_object", bucket=ref.bucket, key=ref.key, size=size)
        return ObjectStat(size=size, etag=hasher.hexdigest(), content_type=content_type)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        path = self._path(ref)
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                yield chunk

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        path = self._path(ref)
        hasher = hashlib.md5()
        size = 0
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                hasher.update(chunk)
                size += len(chunk)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        content_type = ct_path.read_text() if ct_path.exists() else None
        return ObjectStat(size=size, etag=hasher.hexdigest(), content_type=content_type)

    async def exists(self, ref: ObjectRef) -> bool:
        return self._path(ref).is_file()

    async def delete(self, ref: ObjectRef) -> None:
        path = self._path(ref)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        if path.exists():
            path.unlink()
        if ct_path.exists():
            ct_path.unlink()
        self._log.info("deleted_object", bucket=ref.bucket, key=ref.key)

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        path = self._path(ref)
        expires_at = int(time.time()) + expires_s
        return f"file://{path}?expires={expires_at}"


class LocalFsStorageFactory(PluginFactory):
    """Build a :class:`LocalFsStorageProvider` from :class:`LocalFsConfig`."""

    kind = ProviderKind.STORAGE
    name = "local_fs"
    config_model = LocalFsConfig

    def create(self, config: BaseModel) -> LocalFsStorageProvider:
        if isinstance(config, LocalFsConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = LocalFsConfig.model_validate(config)
        else:
            cfg = LocalFsConfig.model_validate(config.model_dump())
        return LocalFsStorageProvider(root=cfg.root)
```

##### Step 4 — Run it, see it PASS

```bash
python -m pytest tests/integration/test_storage_local_fs.py -q
```
Expected: `1 passed`.

##### Step 5 — Commit

```bash
git add src/vpipe/plugins/__init__.py src/vpipe/plugins/storage_local_fs.py \
        tests/integration/_storage_contract.py tests/integration/test_storage_local_fs.py
git commit -m "feat(plugins): local-FS StorageProvider + shared storage contract suite"
```

---

##### Step 6 — Write the failing registry/resolver tests (tenant prefix + isolation)

Append to `tests/integration/test_storage_local_fs.py`:
```python
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.tenancy import TenantContext
from vpipe.plugins.registry import ConfiguredResolver, InMemoryPluginRegistry
from vpipe.plugins.storage_local_fs import LocalFsConfig, LocalFsStorageFactory


def _resolver(registry, tenant, tmp_path) -> ConfiguredResolver:
    defaults = {ProviderKind.STORAGE: ("local_fs", LocalFsConfig(root=str(tmp_path)))}
    return ConfiguredResolver(registry, tenant, defaults)


async def test_resolver_prefixes_storage_keys_by_tenant(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant = TenantContext(tenant_id=new_tenant_id())

    storage = _resolver(registry, tenant, tmp_path).resolve(ProviderKind.STORAGE)
    await storage.put(ObjectRef(bucket="media", key="clip.bin"), b"payload")

    # bucket preserved; key transparently prefixed with t/<tenant_id>/
    stored = tmp_path / "media" / "t" / str(tenant.tenant_id) / "clip.bin"
    assert stored.is_file()
    assert stored.read_bytes() == b"payload"

    # round-trips through the same scoped provider using the un-prefixed key
    got = b"".join([c async for c in storage.get(ObjectRef(bucket="media", key="clip.bin"))])
    assert got == b"payload"


async def test_resolver_isolates_tenants(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    a = TenantContext(tenant_id=new_tenant_id())
    b = TenantContext(tenant_id=new_tenant_id())

    storage_a = _resolver(registry, a, tmp_path).resolve(ProviderKind.STORAGE)
    storage_b = _resolver(registry, b, tmp_path).resolve(ProviderKind.STORAGE)

    ref = ObjectRef(bucket="media", key="secret.bin")
    await storage_a.put(ref, b"top secret")

    assert await storage_a.exists(ref) is True
    # tenant B cannot see tenant A's object via the same logical key
    assert await storage_b.exists(ref) is False
    # nor by spelling tenant A's raw prefix — it gets re-scoped under B
    raw = ObjectRef(bucket="media", key=f"t/{a.tenant_id}/secret.bin")
    assert await storage_b.exists(raw) is False
```

##### Step 7 — Run it, see it FAIL

```bash
python -m pytest tests/integration/test_storage_local_fs.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.plugins.registry'` (import at collection time).

##### Step 8 — Implement the registry + tenant-scoping resolver

Create `src/vpipe/plugins/registry.py`:
```python
"""Concrete PluginRegistry + tenant-scoping ProviderResolver.

Named only by the composition ring (`composition/`). The registry maps
``(kind, name) -> PluginFactory``; the resolver instantiates a provider from the
tenant/config it was built with and wraps STORAGE providers so every ObjectRef
key is confined to the tenant's ``t/<tenant_id>/`` key-space.
"""
from __future__ import annotations

from collections.abc import AsyncIterator

from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, ProviderNotFound
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import (
    PluginFactory,
    PluginRegistry,
    ProviderKind,
    ProviderResolver,
)
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider
from vpipe.core.tenancy import TenantContext

_log = get_logger("vpipe.plugins.registry")


class InMemoryPluginRegistry(PluginRegistry):
    """Hold registered plugin factories keyed by ``(kind, name)``."""

    def __init__(self) -> None:
        self._factories: dict[tuple[ProviderKind, str], PluginFactory] = {}

    def register(self, factory: PluginFactory) -> None:
        key = (factory.kind, factory.name)
        if key in self._factories:
            raise InvariantViolation(
                f"duplicate plugin factory: {factory.kind.value}/{factory.name}"
            )
        self._factories[key] = factory
        _log.info("plugin_registered", kind=factory.kind.value, name=factory.name)

    def get(self, kind: ProviderKind, name: str) -> PluginFactory:
        try:
            return self._factories[(kind, name)]
        except KeyError:
            raise ProviderNotFound(
                f"no plugin factory for {kind.value}/{name}"
            ) from None


class TenantScopedStorage(StorageProvider):
    """Decorator that prefixes every ObjectRef key with ``t/<tenant_id>/``.

    A ref already carrying THIS tenant's prefix passes through unchanged
    (idempotent); a ref carrying another tenant's prefix is re-scoped under this
    tenant, so it can never resolve to the other tenant's object.
    """

    def __init__(self, inner: StorageProvider, tenant: TenantContext) -> None:
        self._inner = inner
        self._prefix = f"t/{tenant.tenant_id}/"

    def _scope(self, ref: ObjectRef) -> ObjectRef:
        if ref.key.startswith(self._prefix):
            return ref
        return ObjectRef(bucket=ref.bucket, key=self._prefix + ref.key)

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        return await self._inner.put(self._scope(ref), data, content_type=content_type)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        async for chunk in self._inner.get(self._scope(ref)):
            yield chunk

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        return await self._inner.stat(self._scope(ref))

    async def exists(self, ref: ObjectRef) -> bool:
        return await self._inner.exists(self._scope(ref))

    async def delete(self, ref: ObjectRef) -> None:
        await self._inner.delete(self._scope(ref))

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        return await self._inner.presign_get(self._scope(ref), expires_s=expires_s)


class ConfiguredResolver(ProviderResolver):
    """Resolve provider ports from a registry using per-kind config defaults.

    ``defaults`` maps a :class:`ProviderKind` to ``(factory_name, config)``.
    ``resolve(kind, name=None)`` uses the default factory name when ``name`` is
    ``None``. Created providers are cached per ``(kind, name)``. STORAGE
    providers are returned wrapped in :class:`TenantScopedStorage`.
    """

    def __init__(
        self,
        registry: PluginRegistry,
        tenant: TenantContext,
        defaults: dict[ProviderKind, tuple[str, BaseModel]],
    ) -> None:
        self._registry = registry
        self._tenant = tenant
        self._defaults = defaults
        self._cache: dict[tuple[ProviderKind, str], object] = {}

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        if kind not in self._defaults:
            raise ProviderNotFound(f"no default provider configured for kind {kind.value}")
        default_name, config = self._defaults[kind]
        resolved_name = name or default_name
        cache_key = (kind, resolved_name)
        provider = self._cache.get(cache_key)
        if provider is None:
            factory = self._registry.get(kind, resolved_name)
            provider = factory.create(config)  # type: ignore[attr-defined]
            self._cache[cache_key] = provider
        if kind is ProviderKind.STORAGE:
            return TenantScopedStorage(provider, self._tenant)  # type: ignore[arg-type]
        return provider
```

##### Step 9 — Run the full test module, see it PASS

```bash
python -m pytest tests/integration/test_storage_local_fs.py -q
```
Expected: `3 passed` (contract + tenant-prefix + isolation).

##### Step 10 — Verify import boundaries stay green

```bash
lint-imports
```
Expected: contracts pass — `plugins/` imports only `core.*` (ports, errors, tenancy, observability), never `contexts/`/`composition/`.

##### Step 11 — Commit

```bash
git add src/vpipe/plugins/registry.py tests/integration/test_storage_local_fs.py
git commit -m "feat(plugins): InMemoryPluginRegistry + tenant-scoping ConfiguredResolver"
```

---

### T18: Use-cases + the three slice workers

**Deliverable:** the two command-side use-cases (`RegisterMovie`, `DiscoverClips`) and the three slice workers (`LibraryScanner`, `MovieAnalysis`, `ClipDiscovery`) plus the `_template` skeleton. Workers are pure `(task, ctx) -> WorkerResult` functions — no commit/ack/dedup — and are idempotent under redelivery (they reload authoritative state and skip work already reflected in it). `RegisterMovie` mints the run correlation via `new_correlation()` before recording `MovieAdded` (D3), and every emitted event payload carries `movie_id` (D2) so the workflow engine can route by `f"movie:{movie_id}"`.

#### Files
- **Create:** `src/vpipe/contexts/movies/application.py`
- **Create:** `src/vpipe/contexts/clips/application.py`
- **Create:** `src/vpipe/workers/__init__.py`
- **Create:** `src/vpipe/workers/library_scanner.py`
- **Create:** `src/vpipe/workers/movie_analysis.py`
- **Create:** `src/vpipe/workers/clip_discovery.py`
- **Create:** `src/vpipe/workers/_template.py`
- **Test:** `tests/unit/test_workers.py`

#### Interfaces

**Consumes (exact signatures from named ledger tasks):**
- **T10 movies** — `Movie.register(*, tenant_id: TenantId, title: str, source: str, language: str, source_path: str, ...) -> Movie`; `Movie.mark_scanned(duration: float, subtitle_path: str | None = None) -> None`; `Movie.mark_analyzed(summary: dict) -> None`; `Movie.pull_events() -> list[tuple[DomainEvent, EventMeta]]`; attrs `id: MovieId`, `tenant_id: TenantId`, `language: str`, `duration: float | None`, `status: MovieStatus`. Integration events (recorded by the domain via `make_meta`, so their `EventMeta.correlation_id` inherits the bound run correlation, D3): `MovieAdded` (`event_type="movie.added"`, payload incl. `movie_id`), `MovieScanned` (`"movie.scanned"`, payload incl. `movie_id`), `MovieAnalyzed` (`"movie.analyzed"` with `movie_id`, `scene_count`, `dominant_emotion`, `candidate_spans`, `language`).
- **T11 clips** — `TimeRange(start: float, end: float)`; `Clip.discover(tenant_id: TenantId, movie_id: MovieId, rng: TimeRange, viral_score: float | None = None, emotion: str | None = None) -> Clip`; `Clip.pull_events() -> list[tuple[DomainEvent, EventMeta]]`; attrs `id: ClipId`, `movie_id: MovieId`, `start_time: float`, `end_time: float`. Integration event `ClipDiscovered` (`"clip.discovered"`, payload incl. `clip_id` AND `movie_id`).
- **T8 worker** — `class Worker(ABC){ task_type: ClassVar[str]; async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult }`; `@dataclass WorkerContext{ logger; tenant: TenantContext; uow: UnitOfWork; resolver: ProviderResolver; clock: Clock }`; `WorkerResult(BaseModel){ events: list[tuple[DomainEvent, EventMeta]] = []; followups: list[TaskSpec] = [] }`.
- **T5 repository** — `UnitOfWork` Protocol: `tenant`, `movies` (`add/get/update`, `get_by_source_path`), `clips` (`add/get/update`, `list_for_movie`), `processed_tasks`, `add_event(event, meta) -> None`, `async commit() -> None`, `async __aenter__/__aexit__`.
- **T6 plugins** — `class ProviderResolver(ABC){ def resolve(self, kind: ProviderKind, name: str | None = None) -> object }`; `ProviderKind.STORAGE`.
- **T4 task_queue** — `LeasedTask(BaseModel){ id; tenant_id; worker; entity_type; entity_id; workflow_id; payload; attempt; max_retries; idempotency_key; lease_token; lease_expires_at; correlation_id }` (D3 adds `correlation_id`).
- **T3 context** — `def new_correlation() -> UUID` (mints uuid4, binds it into the correlation contextvar, returns it) from `vpipe.core.context`.
- **T2 / T3** — `TenantContext{ tenant_id: TenantId }`; `TenantId`, `MovieId`; `FixedClock(now_value)`; `DomainEvent`, `EventMeta`; `InvariantViolation`, `ProviderNotFound`.

**Produces (real Python other tasks rely on):**
```python
# contexts/movies/application.py
class RegisterMovieCommand(BaseModel):        # model_config = ConfigDict(extra="forbid")
    tenant_id: UUID; title: str; source_path: str; source: str; language: str
class RegisterMovie:
    def __init__(self, uow_factory: Callable[[TenantContext], UnitOfWork]) -> None: ...
    async def execute(self, cmd: RegisterMovieCommand) -> MovieId: ...   # new_correlation() first (D3)

# contexts/clips/application.py
class DiscoverClips:
    async def execute(self, uow: UnitOfWork, movie: "MovieView",
                      spans: list[tuple[float, float]]) -> list[Clip]: ...

# workers/
class LibraryScanner(Worker):  task_type = "library_scanner"
class MovieAnalysis(Worker):   task_type = "movie_analysis"
class ClipDiscovery(Worker):   task_type = "clip_discovery"
class TemplateWorker(Worker):  task_type = "template"   # skeleton, not registered
```

**Design note (invariant reconciliation).** The ledger writes `DiscoverClips.execute(uow, movie: Movie, spans)`. Typing the param as `movies.domain.Movie` would make the **clips** context import the **movies** context, violating the global "contexts never import each other" invariant (import-linter would fail). We keep the parameter name/semantics identical but annotate it with a locally-declared structural `MovieView` Protocol (`id`, `tenant_id`, `duration`); the concrete `Movie` satisfies it duck-typed at runtime. Behavior is unchanged. The workers ring (`workers/`) is *allowed* to import both contexts, so `clip_discovery.py` freely passes a real `Movie`.

**Correlation note (D3).** `RegisterMovie.execute` calls `new_correlation()` before `Movie.register(...)`, so the `MovieAdded` `EventMeta` (built by the domain via `make_meta`) carries the freshly-bound run correlation. The engine seeds this into `state["correlation_id"]` and stamps every dispatched task with it; `WorkerRunner` re-binds it before each worker's `handle`, so the workers' `MovieScanned`/`MovieAnalyzed`/`ClipDiscovered` events (also via `make_meta`) inherit the same correlation. One `correlation_id` threads the whole run (asserted in T22).

---

#### Step 1 — Write the test scaffolding + the first failing test (RegisterMovie)

Create `tests/unit/test_workers.py` with the in-memory fakes, helpers, and the RegisterMovie test. Module-under-test imports are **local** to each test so each TDD cycle fails only on its own missing module (`asyncio_mode=auto` from T1 means no `@pytest.mark.asyncio`).

```python
"""Unit tests for the slice use-cases and the three slice workers.

Pure DI: fakes are passed directly to constructors (no infra, no override
ceremony). Each test imports the module-under-test locally so a missing
implementation fails that test only.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.clips.domain import Clip
from vpipe.contexts.movies.domain import Movie, MovieStatus
from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation, ProviderNotFound
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext


# --------------------------------------------------------------------------- #
# In-memory fakes for the persistence + plugin seams                          #
# --------------------------------------------------------------------------- #
class FakeMovieRepo:
    def __init__(self, tenant: TenantContext) -> None:
        self._tenant = tenant
        self._store: dict[MovieId, Movie] = {}

    async def add(self, movie: Movie) -> Movie:
        self._store[movie.id] = movie
        return movie

    async def get(self, id: MovieId) -> Movie | None:
        return self._store.get(id)

    async def update(self, movie: Movie) -> Movie:
        self._store[movie.id] = movie
        return movie

    async def get_by_source_path(self, path: str) -> Movie | None:
        return next((m for m in self._store.values() if m.source_path == path), None)


class FakeClipRepo:
    def __init__(self, tenant: TenantContext) -> None:
        self._tenant = tenant
        self._by_id: dict = {}

    async def add(self, clip: Clip) -> Clip:
        self._by_id[clip.id] = clip
        return clip

    async def get(self, id) -> Clip | None:
        return self._by_id.get(id)

    async def update(self, clip: Clip) -> Clip:
        self._by_id[clip.id] = clip
        return clip

    async def list_for_movie(self, movie_id) -> list[Clip]:
        return [c for c in self._by_id.values() if c.movie_id == movie_id]


class FakeProcessedTasks:
    def __init__(self) -> None:
        self._seen: set[str] = set()

    async def seen(self, key: str) -> bool:
        return key in self._seen

    async def mark(self, key: str) -> None:
        self._seen.add(key)


class FakeUnitOfWork:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.movies = FakeMovieRepo(tenant)
        self.clips = FakeClipRepo(tenant)
        self.processed_tasks = FakeProcessedTasks()
        self.events: list[tuple[DomainEvent, EventMeta]] = []
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> "FakeUnitOfWork":
        return self

    async def __aexit__(self, *exc) -> None:
        return None

    def add_event(self, event: DomainEvent, meta: EventMeta) -> None:
        self.events.append((event, meta))

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class FakeStorage:
    async def stat(self, ref):  # pragma: no cover - unused stub in slice
        raise NotImplementedError


class FakeResolver:
    def __init__(self) -> None:
        self._storage = FakeStorage()
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        self.resolved.append(kind)
        if kind is ProviderKind.STORAGE:
            return self._storage
        raise ProviderNotFound(f"no fake provider for {kind}")


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #
def make_ctx(uow: FakeUnitOfWork, resolver: FakeResolver | None = None) -> WorkerContext:
    return WorkerContext(
        logger=structlog.get_logger("test"),
        tenant=uow.tenant,
        uow=uow,
        resolver=resolver or FakeResolver(),
        clock=FixedClock(datetime(2026, 7, 5, tzinfo=UTC)),
    )


def make_task(worker: str, movie_id: MovieId, *, payload: dict | None = None,
              tenant_id=None) -> LeasedTask:
    return LeasedTask(
        id=uuid4(),
        tenant_id=tenant_id or uuid4(),
        worker=worker,
        entity_type="movie",
        entity_id=str(movie_id),
        workflow_id=f"movie:{movie_id}",
        payload=payload or {},
        attempt=0,
        max_retries=5,
        idempotency_key=str(uuid4()),
        lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, tzinfo=UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


def make_scanned_movie(tenant: TenantContext, duration: float = 120.0) -> Movie:
    movie = Movie.register(
        tenant_id=tenant.tenant_id, title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()          # drop the movie.added event from registration
    movie.mark_scanned(duration)
    movie.pull_events()          # drop the movie.scanned event
    return movie


def _payload_of(event: DomainEvent) -> dict:
    """The event's serialized payload (used to assert D2 movie_id presence)."""
    return event.model_dump(mode="json")


# --------------------------------------------------------------------------- #
# RegisterMovie use-case                                                       #
# --------------------------------------------------------------------------- #
async def test_register_movie_commits_movie_and_event():
    from vpipe.contexts.movies.application import RegisterMovie, RegisterMovieCommand

    tenant_id = uuid4()
    built: list[FakeUnitOfWork] = []

    def uow_factory(tenant: TenantContext) -> FakeUnitOfWork:
        uow = FakeUnitOfWork(tenant)
        built.append(uow)
        return uow

    cmd = RegisterMovieCommand(
        tenant_id=tenant_id, title="Big Buck Bunny",
        source_path="/library/bbb.mp4", source="local", language="en",
    )
    movie_id = await RegisterMovie(uow_factory).execute(cmd)

    assert isinstance(movie_id, MovieId)
    uow = built[0]
    assert uow.committed is True
    stored = await uow.movies.get(movie_id)
    assert stored is not None
    assert stored.status == MovieStatus.REGISTERED
    assert stored.source_path == "/library/bbb.mp4"
    assert len(uow.events) == 1            # exactly one movie.added staged for outbox
    event, meta = uow.events[0]
    assert event.event_type == "movie.added"
    assert meta.tenant_id == tenant_id
    assert "movie_id" in _payload_of(event)   # D2: event carries movie_id
```

#### Step 2 — Run it and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.contexts.movies.application'` (collection of `test_register_movie_commits_movie_and_event` errors on the local import).

#### Step 3 — Implement `contexts/movies/application.py`

```python
"""Application use-cases for the movies context (command side).

Depends only on the `UnitOfWork` port and the domain model — no SQLAlchemy,
FastAPI, or other framework imports (Clean Architecture dependency rule).
"""
from __future__ import annotations

from collections.abc import Callable
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from vpipe.contexts.movies.domain import Movie
from vpipe.core.context import new_correlation
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.observability import get_logger
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.tenancy import TenantContext

_logger = get_logger(__name__)


class RegisterMovieCommand(BaseModel):
    """Input to the RegisterMovie use-case (tenant resolved at the edge)."""

    model_config = ConfigDict(extra="forbid")

    tenant_id: UUID
    title: str
    source_path: str
    source: str
    language: str


class RegisterMovie:
    """Register a movie and stage `movie.added` in the same transaction."""

    def __init__(self, uow_factory: Callable[[TenantContext], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def execute(self, cmd: RegisterMovieCommand) -> MovieId:
        # D3: mint + bind the run correlation FIRST so `MovieAdded` (recorded by
        # the domain via make_meta) — and every downstream event — share one id.
        new_correlation()
        tenant = TenantContext(tenant_id=TenantId(str(cmd.tenant_id)))
        async with self._uow_factory(tenant) as uow:
            movie = Movie.register(
                tenant_id=tenant.tenant_id,
                title=cmd.title,
                source=cmd.source,
                language=cmd.language,
                source_path=cmd.source_path,
            )
            await uow.movies.add(movie)
            for event, meta in movie.pull_events():
                uow.add_event(event, meta)
            await uow.commit()
        _logger.info(
            "movie.registered",
            movie_id=str(movie.id),
            tenant_id=str(tenant.tenant_id),
        )
        return movie.id
```

#### Step 4 — Run it and see it PASS

```bash
python -m pytest tests/unit/test_workers.py::test_register_movie_commits_movie_and_event -q
```
Expected: **1 passed**.

#### Step 5 — Commit

```bash
git add src/vpipe/contexts/movies/application.py tests/unit/test_workers.py
git commit -m "feat(movies): RegisterMovie use-case (new_correlation + outbox event staging)"
```

---

#### Step 6 — Append the failing DiscoverClips use-case test

Append to `tests/unit/test_workers.py`:

```python
# --------------------------------------------------------------------------- #
# DiscoverClips use-case                                                       #
# --------------------------------------------------------------------------- #
async def test_discover_clips_builds_one_clip_per_span():
    from vpipe.contexts.clips.application import DiscoverClips

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)

    clips = await DiscoverClips().execute(uow, movie, [(10.0, 25.0), (60.0, 78.0)])

    assert len(clips) == 2
    assert all(isinstance(c, Clip) for c in clips)
    assert sorted(c.start_time for c in clips) == [10.0, 60.0]


async def test_discover_clips_rejects_span_beyond_movie_duration():
    from vpipe.contexts.clips.application import DiscoverClips

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=30.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)

    with pytest.raises(InvariantViolation):
        await DiscoverClips().execute(uow, movie, [(10.0, 60.0)])


async def test_discover_clips_skips_already_discovered_spans():
    from vpipe.contexts.clips.application import DiscoverClips

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    use_case = DiscoverClips()

    first = await use_case.execute(uow, movie, [(10.0, 25.0), (60.0, 78.0)])
    for clip in first:
        await uow.clips.add(clip)

    again = await use_case.execute(uow, movie, [(10.0, 25.0), (60.0, 78.0)])
    assert again == []                                # nothing new to discover
```

#### Step 7 — Run and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q -k discover_clips
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.contexts.clips.application'`.

#### Step 8 — Implement `contexts/clips/application.py`

```python
"""Application use-cases for the clips context (command side).

`DiscoverClips` enforces the cross-aggregate rule `end_time <= movie.duration`
(which the `TimeRange` VO cannot know) and builds one `Clip` per candidate
span. Spans already discovered for the movie are skipped, so a redelivered
discovery task is a no-op.
"""
from __future__ import annotations

from typing import Protocol

from vpipe.contexts.clips.domain import Clip, TimeRange
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.observability import get_logger
from vpipe.core.ports.repository import UnitOfWork

_logger = get_logger(__name__)


class MovieView(Protocol):
    """Structural view of a Movie the clips context is allowed to read.

    Declared locally so the clips context does not import the movies context
    (bounded-context isolation). The concrete `Movie` satisfies it duck-typed.
    """

    id: MovieId
    tenant_id: TenantId
    duration: float | None


class DiscoverClips:
    """Create DISCOVERED clips for a movie from analysis candidate spans."""

    async def execute(
        self,
        uow: UnitOfWork,
        movie: MovieView,
        spans: list[tuple[float, float]],
    ) -> list[Clip]:
        if movie.duration is None or movie.duration <= 0:
            raise InvariantViolation(
                f"cannot discover clips for movie {movie.id}: duration not set"
            )
        existing = await uow.clips.list_for_movie(movie.id)
        seen: set[tuple[float, float]] = {(c.start_time, c.end_time) for c in existing}
        clips: list[Clip] = []
        for start, end in spans:
            if end > movie.duration:
                raise InvariantViolation(
                    f"clip span ({start}, {end}) exceeds movie duration "
                    f"{movie.duration}"
                )
            key = (float(start), float(end))
            if key in seen:
                continue
            seen.add(key)
            clip = Clip.discover(
                tenant_id=movie.tenant_id,
                movie_id=movie.id,
                rng=TimeRange(start=float(start), end=float(end)),
            )
            clips.append(clip)
        _logger.info("clips.discovered", movie_id=str(movie.id), count=len(clips))
        return clips
```

#### Step 9 — Run and see it PASS

```bash
python -m pytest tests/unit/test_workers.py -q -k discover_clips
```
Expected: **3 passed**.

#### Step 10 — Commit

```bash
git add src/vpipe/contexts/clips/application.py tests/unit/test_workers.py
git commit -m "feat(clips): add DiscoverClips use-case with duration guard and span dedup"
```

---

#### Step 11 — Append the failing LibraryScanner test

Append to `tests/unit/test_workers.py`:

```python
# --------------------------------------------------------------------------- #
# LibraryScanner worker                                                        #
# --------------------------------------------------------------------------- #
async def test_library_scanner_marks_scanned_and_emits_movie_scanned():
    from vpipe.workers.library_scanner import LibraryScanner

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = Movie.register(
        tenant_id=tenant.tenant_id, title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()                       # drop movie.added
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    resolver = FakeResolver()
    ctx = make_ctx(uow, resolver)
    task = make_task("library_scanner", movie.id, tenant_id=tenant.tenant_id)

    result = await LibraryScanner().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.SCANNED
    assert reloaded.duration is not None and reloaded.duration > 0
    assert ProviderKind.STORAGE in resolver.resolved     # storage seam was touched
    assert len(result.events) == 1
    event, _meta = result.events[0]
    assert event.event_type == "movie.scanned"
    assert "movie_id" in _payload_of(event)              # D2
    assert result.followups == []                        # worker stays pure
```

#### Step 12 — Run and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q -k library_scanner
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.workers.library_scanner'`.

#### Step 13 — Create the workers package init and `library_scanner.py`

Create `src/vpipe/workers/__init__.py` (docstring-only package marker; the composition root imports worker classes directly from their modules, so no re-exports here):

```python
"""Concrete workers for the vertical slice.

Each worker is a pure `(task, ctx) -> WorkerResult` function; the generic
`WorkerRunner` (core/runner.py) owns claim/dedup/commit/ack. Workers never
commit, ack, or dedup themselves.
"""
```

Create `src/vpipe/workers/library_scanner.py`:

```python
"""LibraryScanner worker: probes a registered movie and marks it SCANNED.

Slice stub: a real scanner would `stat` the source object via the storage
provider to read its duration. Here we resolve the (tenant-scoped) storage
seam — proving the port is wired — and use a deterministic stub duration.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_STUB_DURATION_S = 120.0


class LibraryScanner(Worker):
    """Reload the movie referenced by the task and mark it scanned."""

    task_type: ClassVar[str] = "library_scanner"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"library_scanner: movie {movie_id} not found")
        # Seam touch: resolve the tenant-scoped storage provider. A real
        # scanner would probe the source object here for its true duration.
        ctx.resolver.resolve(ProviderKind.STORAGE)
        duration = _STUB_DURATION_S
        movie.mark_scanned(duration)
        await ctx.uow.movies.update(movie)
        ctx.logger.info("movie.scanned", movie_id=str(movie_id), duration=duration)
        # movie.pull_events() yields MovieScanned (payload includes movie_id),
        # recorded by the domain via make_meta -> inherits the bound correlation.
        return WorkerResult(events=movie.pull_events())
```

#### Step 14 — Run and see it PASS

```bash
python -m pytest tests/unit/test_workers.py -q -k library_scanner
```
Expected: **1 passed**.

#### Step 15 — Commit

```bash
git add src/vpipe/workers/__init__.py src/vpipe/workers/library_scanner.py tests/unit/test_workers.py
git commit -m "feat(workers): add LibraryScanner worker emitting movie.scanned"
```

---

#### Step 16 — Append the failing MovieAnalysis test

Append to `tests/unit/test_workers.py`:

```python
# --------------------------------------------------------------------------- #
# MovieAnalysis worker                                                         #
# --------------------------------------------------------------------------- #
async def test_movie_analysis_marks_analyzed_with_two_spans():
    from vpipe.workers.movie_analysis import MovieAnalysis

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task("movie_analysis", movie.id, tenant_id=tenant.tenant_id)

    result = await MovieAnalysis().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.ANALYZED
    assert len(result.events) == 1
    event, _meta = result.events[0]
    assert event.event_type == "movie.analyzed"
    assert "movie_id" in _payload_of(event)              # D2
    assert len(event.candidate_spans) == 2
    assert event.dominant_emotion == "joy"
    assert result.followups == []
```

#### Step 17 — Run and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q -k movie_analysis
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.workers.movie_analysis'`.

#### Step 18 — Create `workers/movie_analysis.py`

```python
"""MovieAnalysis worker: deterministic stub that marks a movie ANALYZED.

Slice stub: emits a fixed set of candidate spans and a fixed dominant emotion
so the pipeline is reproducible end-to-end without FFmpeg / an LLM. The engine
reducer turns `movie.analyzed` into a `clip_discovery` dispatch and seeds the
join counter from `candidate_spans`.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_STUB_SPANS: list[tuple[float, float]] = [(10.0, 25.0), (60.0, 78.0)]
_STUB_EMOTION = "joy"


class MovieAnalysis(Worker):
    """Reload the movie and mark it analyzed with stub analysis output."""

    task_type: ClassVar[str] = "movie_analysis"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} not found")
        summary = {
            "scene_count": len(_STUB_SPANS),
            "dominant_emotion": _STUB_EMOTION,
            "candidate_spans": _STUB_SPANS,
            "language": movie.language,
        }
        movie.mark_analyzed(summary)
        await ctx.uow.movies.update(movie)
        ctx.logger.info(
            "movie.analyzed",
            movie_id=str(movie_id),
            scene_count=summary["scene_count"],
        )
        # MovieAnalyzed payload includes movie_id + candidate_spans (via make_meta).
        return WorkerResult(events=movie.pull_events())
```

#### Step 19 — Run and see it PASS

```bash
python -m pytest tests/unit/test_workers.py -q -k movie_analysis
```
Expected: **1 passed**.

#### Step 20 — Commit

```bash
git add src/vpipe/workers/movie_analysis.py tests/unit/test_workers.py
git commit -m "feat(workers): add MovieAnalysis stub worker emitting movie.analyzed"
```

---

#### Step 21 — Append the failing ClipDiscovery tests (creation + idempotency + movie_id)

Append to `tests/unit/test_workers.py`:

```python
# --------------------------------------------------------------------------- #
# ClipDiscovery worker                                                         #
# --------------------------------------------------------------------------- #
async def test_clip_discovery_creates_two_clips_and_events():
    from vpipe.workers.clip_discovery import ClipDiscovery

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task(
        "clip_discovery", movie.id,
        payload={"candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
        tenant_id=tenant.tenant_id,
    )

    result = await ClipDiscovery().handle(task, ctx)

    stored = await uow.clips.list_for_movie(movie.id)
    assert len(stored) == 2
    assert all(isinstance(c, Clip) for c in stored)
    assert sorted(c.start_time for c in stored) == [10.0, 60.0]
    assert len(result.events) == 2
    assert {e.event_type for e, _ in result.events} == {"clip.discovered"}
    # D2/D4: each clip.discovered carries BOTH clip_id and movie_id.
    for event, _meta in result.events:
        payload = _payload_of(event)
        assert "clip_id" in payload
        assert "movie_id" in payload
        assert payload["movie_id"] == str(movie.id)


async def test_clip_discovery_is_idempotent_under_redelivery():
    from vpipe.workers.clip_discovery import ClipDiscovery

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task(
        "clip_discovery", movie.id,
        payload={"candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
        tenant_id=tenant.tenant_id,
    )
    worker = ClipDiscovery()

    await worker.handle(task, ctx)             # first delivery: creates 2 clips
    result2 = await worker.handle(task, ctx)   # redelivery of the SAME task

    stored = await uow.clips.list_for_movie(movie.id)
    assert len(stored) == 2                    # no duplicate clips
    assert result2.events == []                # no duplicate clip.discovered events
```

#### Step 22 — Run and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q -k clip_discovery
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.workers.clip_discovery'`.

#### Step 23 — Create `workers/clip_discovery.py`

```python
"""ClipDiscovery worker: turns analysis spans into DISCOVERED clips.

Reads candidate spans from the task payload (a non-authoritative hint carried
from `movie.analyzed`), reloads the authoritative movie, and delegates to the
`DiscoverClips` use-case. Idempotent under redelivery: spans already
discovered for the movie are skipped by the use-case, so a re-run adds nothing.
Emits one `clip.discovered` per new clip; each event payload (recorded by the
domain via make_meta) carries both `clip_id` and `movie_id` (D2/D4).
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.contexts.clips.application import DiscoverClips
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ids import MovieId
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class ClipDiscovery(Worker):
    """Create clips for a movie from `movie.analyzed` candidate spans."""

    task_type: ClassVar[str] = "clip_discovery"

    def __init__(self) -> None:
        self._use_case = DiscoverClips()

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"clip_discovery: movie {movie_id} not found")
        raw_spans = task.payload.get("candidate_spans", [])
        spans: list[tuple[float, float]] = [
            (float(start), float(end)) for start, end in raw_spans
        ]
        clips = await self._use_case.execute(ctx.uow, movie, spans)
        events: list[tuple[DomainEvent, EventMeta]] = []
        for clip in clips:
            await ctx.uow.clips.add(clip)
            events.extend(clip.pull_events())   # ClipDiscovered: clip_id + movie_id
        ctx.logger.info("clips.created", movie_id=str(movie_id), count=len(clips))
        return WorkerResult(events=events)
```

#### Step 24 — Run and see it PASS

```bash
python -m pytest tests/unit/test_workers.py -q -k clip_discovery
```
Expected: **2 passed**.

#### Step 25 — Commit

```bash
git add src/vpipe/workers/clip_discovery.py tests/unit/test_workers.py
git commit -m "feat(workers): add ClipDiscovery stub worker emitting clip.discovered (clip_id + movie_id)"
```

---

#### Step 26 — Append the failing `_template` worker test

Append to `tests/unit/test_workers.py`:

```python
# --------------------------------------------------------------------------- #
# Worker template                                                             #
# --------------------------------------------------------------------------- #
async def test_template_worker_is_an_unimplemented_worker():
    from vpipe.core.worker import Worker
    from vpipe.workers._template import TemplateWorker

    assert issubclass(TemplateWorker, Worker)
    assert TemplateWorker.task_type == "template"
    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    uow = FakeUnitOfWork(tenant)
    task = make_task("template", MovieId(str(uuid4())), tenant_id=tenant.tenant_id)
    with pytest.raises(NotImplementedError):
        await TemplateWorker().handle(task, make_ctx(uow))
```

#### Step 27 — Run and see it FAIL

```bash
python -m pytest tests/unit/test_workers.py -q -k template
```
Expected: **FAIL** — `ModuleNotFoundError: No module named 'vpipe.workers._template'`.

#### Step 28 — Create `workers/_template.py`

```python
"""Template for new workers — copy this file when adding a worker.

MANDATORY IDEMPOTENCY TEST BLOCK
--------------------------------
Every worker MUST ship a unit test proving that running `handle` twice for the
same task produces the same effect exactly once (no duplicate rows, no
duplicate events). The generic `WorkerRunner` guarantees at-most-once *effect*
via the `processed_tasks` dedup marker plus commit-before-ack, but the worker
itself MUST also be safe under redelivery: reload authoritative state via
`task.entity_type`/`task.entity_id` and skip work already reflected in it.

    async def test_<worker>_is_idempotent_under_redelivery():
        worker = MyWorker()
        await worker.handle(task, ctx)          # first delivery
        result2 = await worker.handle(task, ctx)  # redelivery of the SAME task
        assert result2.events == []             # no duplicate side effects

Guidelines:
  * `handle` is PURE: reload state via the repos, call ports, return events +
    followups. Never commit / ack / dedup here — the runner owns that.
  * Read only non-authoritative hints from `task.payload`; never derive
    authoritative state from it.
  * Every emitted event payload MUST include `movie_id` so the workflow engine
    can route by `f"movie:{movie_id}"` (D2). The domain aggregates do this when
    they record their events via make_meta.
  * Raise `RetryableError` for transient failures (the runner backs off);
    any other exception dead-letters after `max_retries`.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class TemplateWorker(Worker):
    """Replace with your worker. Not registered in the composition root."""

    task_type: ClassVar[str] = "template"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        raise NotImplementedError("copy _template.py and implement handle()")
```

#### Step 29 — Run and see it PASS

```bash
python -m pytest tests/unit/test_workers.py -q -k template
```
Expected: **1 passed**.

#### Step 30 — Commit

```bash
git add src/vpipe/workers/_template.py tests/unit/test_workers.py
git commit -m "feat(workers): add worker template with mandatory idempotency test block"
```

---

#### Step 31 — Verify the full module + architecture boundaries

Run the whole test module plus the import-linter boundary gate and ruff, confirming no cross-context import (e.g. clips → movies) or framework import leaked into `application.py`:

```bash
python -m pytest tests/unit/test_workers.py -q && lint-imports && ruff check src/vpipe/contexts/movies/application.py src/vpipe/contexts/clips/application.py src/vpipe/workers/
```
Expected: **9 passed**; `lint-imports` reports contracts kept (contexts independent — `clips.application` imports no `movies` module thanks to the local `MovieView` Protocol; `domain`/`application` import no SQLAlchemy/FastAPI); `ruff` clean. No commit needed (verification only).


---

### T19: In-memory EventBus

**Deliverable:** `InMemoryEventBus` — the local-profile `EventBus` adapter. Within one `group`, handlers compete (each published event delivered to exactly one handler, round-robin); across distinct groups every handler receives the event (broadcast). `subscribe` returns a `Subscription` whose `unsubscribe()` stops delivery. `start()`/`close()` are inherited no-ops.

---

#### 1) Files

- **Create:** `src/vpipe/eventbus/__init__.py`
- **Create:** `src/vpipe/eventbus/in_memory.py`
- **Test:** `tests/unit/test_inmemory_bus.py`

---

#### 2) Interfaces

**Consumes (exact signatures from named ledger tasks):**

From **T4** (`src/vpipe/core/ports/event_bus.py`):
```python
EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]

class Subscription(Protocol):
    async def unsubscribe(self) -> None: ...

class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None: ...
    @abstractmethod
    async def subscribe(
        self, event_type: str, handler: EventHandler, *, group: str = "default"
    ) -> Subscription: ...
    async def start(self) -> None: ...   # no-op default
    async def close(self) -> None: ...   # no-op default
```

From **T3** (`src/vpipe/core/events.py`):
```python
class DomainEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_type: ClassVar[str]

class EventMeta(BaseModel):
    event_id: UUID           # uuid4 default
    event_type: str
    occurred_at: datetime
    tenant_id: UUID
    correlation_id: UUID
    causation_id: UUID | None = None
    producer: str
    aggregate_id: UUID | None = None
    schema_version: int = 1
```

From **T3** (`src/vpipe/core/observability.py`): `get_logger(name) -> structlog.BoundLogger`.

**Produces (other tasks — T20 composition — rely on these):**
```python
class InMemoryEventBus(EventBus):
    def __init__(self) -> None: ...
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        """Route by meta.event_type. Deliver to ONE handler per group
        (round-robin, competing); every distinct group receives the event."""
    async def subscribe(
        self, event_type: str, handler: EventHandler, *, group: str = "default"
    ) -> Subscription:
        """Register handler under (event_type, group); returns a Subscription
        whose unsubscribe() removes it."""
    # start()/close() inherited no-ops from EventBus.
```

---

#### 3) Steps

---

**Step 1 — Write the failing test (ONE action).**

Create `tests/unit/test_inmemory_bus.py` with the full suite (competing consumers, broadcast across groups, unsubscribe, event-type routing, no-subscriber no-op, start/close no-op):

```python
"""Unit tests for the in-memory EventBus adapter (T19)."""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.eventbus.in_memory import InMemoryEventBus


class _Ping(DomainEvent):
    """Test-only event carrying a sequence number."""

    event_type = "test.ping"
    seq: int


class _Pong(DomainEvent):
    """A different event type, used to prove routing isolation."""

    event_type = "test.pong"
    seq: int


def _meta(event_type: str = "test.ping") -> EventMeta:
    return EventMeta(
        event_type=event_type,
        occurred_at=datetime.now(timezone.utc),
        tenant_id=uuid4(),
        correlation_id=uuid4(),
        producer="test",
    )


async def test_same_group_handlers_compete() -> None:
    bus = InMemoryEventBus()
    got_a: list[int] = []
    got_b: list[int] = []

    async def handler_a(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        got_a.append(event.seq)

    async def handler_b(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        got_b.append(event.seq)

    await bus.subscribe("test.ping", handler_a, group="workers")
    await bus.subscribe("test.ping", handler_b, group="workers")

    for i in range(4):
        await bus.publish(_Ping(seq=i), meta=_meta())

    # Each event delivered exactly once total across the competing group...
    assert sorted(got_a + got_b) == [0, 1, 2, 3]
    # ...and split round-robin between the two handlers.
    assert len(got_a) == 2
    assert len(got_b) == 2


async def test_distinct_groups_broadcast() -> None:
    bus = InMemoryEventBus()
    engine: list[int] = []
    analytics: list[int] = []

    async def to_engine(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        engine.append(event.seq)

    async def to_analytics(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        analytics.append(event.seq)

    await bus.subscribe("test.ping", to_engine, group="wf")
    await bus.subscribe("test.ping", to_analytics, group="analytics")

    await bus.publish(_Ping(seq=7), meta=_meta())

    assert engine == [7]
    assert analytics == [7]


async def test_unsubscribe_stops_delivery() -> None:
    bus = InMemoryEventBus()
    received: list[int] = []

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        received.append(event.seq)

    sub = await bus.subscribe("test.ping", handler)  # default group
    await bus.publish(_Ping(seq=1), meta=_meta())
    await sub.unsubscribe()
    await bus.publish(_Ping(seq=2), meta=_meta())

    assert received == [1]


async def test_unsubscribe_is_idempotent() -> None:
    bus = InMemoryEventBus()

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        return None

    sub = await bus.subscribe("test.ping", handler)
    await sub.unsubscribe()
    await sub.unsubscribe()  # second call must not raise


async def test_routes_by_meta_event_type() -> None:
    bus = InMemoryEventBus()
    pings: list[int] = []

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        pings.append(event.seq)  # type: ignore[attr-defined]

    await bus.subscribe("test.ping", handler)
    # Publish an unrelated event type -> handler must NOT fire.
    await bus.publish(_Pong(seq=99), meta=_meta("test.pong"))

    assert pings == []


async def test_publish_without_subscribers_is_noop() -> None:
    bus = InMemoryEventBus()
    # No handlers registered; must not raise.
    await bus.publish(_Ping(seq=1), meta=_meta())


async def test_start_and_close_are_noops() -> None:
    bus = InMemoryEventBus()
    await bus.start()
    await bus.close()
```

---

**Step 2 — Run the test; SEE IT FAIL (ONE action).**

```bash
python -m pytest tests/unit/test_inmemory_bus.py -q
```

Expected FAIL: collection error `ModuleNotFoundError: No module named 'vpipe.eventbus'` (the package and adapter module do not exist yet).

---

**Step 3 — Create the package marker (ONE action).**

Create `src/vpipe/eventbus/__init__.py`:

```python
"""Event bus adapters (in-memory local, Redis Streams realistic)."""
```

---

**Step 4 — Write the minimal implementation (ONE action).**

Create `src/vpipe/eventbus/in_memory.py`:

```python
"""In-memory EventBus adapter (local profile).

Implements the :class:`~vpipe.core.ports.event_bus.EventBus` port with plain
asyncio in-process delivery. Semantics:

* Handlers subscribed under the same ``group`` are *competing consumers*: each
  published event is delivered to exactly one of them, chosen round-robin.
* Handlers in *distinct* groups all receive every matching event (broadcast).

Routing is by ``EventMeta.event_type``. Delivery is synchronous with respect to
``publish`` (each handler is awaited before returning). This adapter is
at-least-once by contract, so downstream handlers still dedupe on
``meta.event_id``; in-process there are no redeliveries, but the contract is
kept identical to the Redis adapter so consumers are portable.
"""

from __future__ import annotations

from collections import defaultdict

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription

logger = get_logger(__name__)


class _GroupRegistry:
    """Handlers for a single ``(event_type, group)`` with a round-robin cursor."""

    __slots__ = ("handlers", "_next")

    def __init__(self) -> None:
        self.handlers: list[EventHandler] = []
        self._next = 0

    def add(self, handler: EventHandler) -> None:
        self.handlers.append(handler)

    def remove(self, handler: EventHandler) -> bool:
        """Remove ``handler`` if present; return True if it was removed."""
        try:
            self.handlers.remove(handler)
        except ValueError:
            return False
        return True

    def next_handler(self) -> EventHandler | None:
        """Return the next competing handler round-robin, or None if empty."""
        if not self.handlers:
            return None
        idx = self._next % len(self.handlers)
        self._next += 1
        return self.handlers[idx]


class _Subscription(Subscription):
    """Handle returned by :meth:`InMemoryEventBus.subscribe`."""

    __slots__ = ("_bus", "_event_type", "_group", "_handler", "_active")

    def __init__(
        self,
        bus: "InMemoryEventBus",
        event_type: str,
        group: str,
        handler: EventHandler,
    ) -> None:
        self._bus = bus
        self._event_type = event_type
        self._group = group
        self._handler = handler
        self._active = True

    async def unsubscribe(self) -> None:
        """Stop delivering to this handler. Idempotent."""
        if not self._active:
            return
        self._active = False
        self._bus._remove(self._event_type, self._group, self._handler)


class InMemoryEventBus(EventBus):
    """asyncio in-process EventBus adapter for the local profile."""

    def __init__(self) -> None:
        # event_type -> group -> _GroupRegistry
        self._registry: defaultdict[str, dict[str, _GroupRegistry]] = defaultdict(dict)

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        """Deliver ``event`` to one handler per group registered for its type."""
        groups = self._registry.get(meta.event_type)
        if not groups:
            logger.debug(
                "eventbus.publish.no_subscribers",
                event_type=meta.event_type,
                event_id=str(meta.event_id),
            )
            return
        # Snapshot items so a handler unsubscribing mid-dispatch is safe.
        for group_name, group_registry in list(groups.items()):
            handler = group_registry.next_handler()
            if handler is None:
                continue
            try:
                await handler(meta, event)
            except Exception:
                # Do not let one group's failure suppress the others; the
                # runner/handler owns retry semantics via meta.event_id.
                logger.exception(
                    "eventbus.handler.error",
                    event_type=meta.event_type,
                    event_id=str(meta.event_id),
                    group=group_name,
                )
                raise

    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> Subscription:
        """Register ``handler`` under ``(event_type, group)``."""
        groups = self._registry[event_type]
        group_registry = groups.get(group)
        if group_registry is None:
            group_registry = _GroupRegistry()
            groups[group] = group_registry
        group_registry.add(handler)
        logger.debug(
            "eventbus.subscribed",
            event_type=event_type,
            group=group,
            handlers=len(group_registry.handlers),
        )
        return _Subscription(self, event_type, group, handler)

    def _remove(self, event_type: str, group: str, handler: EventHandler) -> None:
        """Detach a handler and prune empty registry entries."""
        groups = self._registry.get(event_type)
        if groups is None:
            return
        group_registry = groups.get(group)
        if group_registry is None:
            return
        if not group_registry.remove(handler):
            return
        if not group_registry.handlers:
            del groups[group]
        if not groups:
            del self._registry[event_type]
        logger.debug("eventbus.unsubscribed", event_type=event_type, group=group)
```

Note on the `publish` `except`/`raise`: it logs then re-raises so no failure is silently swallowed (no bare except); this matches the port contract that the caller (runner/relay) owns retry. The file is ~120 lines, well within the 300–500 limit.

---

**Step 5 — Run the test; SEE IT PASS (ONE action).**

```bash
python -m pytest tests/unit/test_inmemory_bus.py -q
```

Expected PASS: 7 passed. (`asyncio_mode=auto` from T1's `[tool.pytest.ini_options]` runs the `async def` tests without explicit markers.)

---

**Step 6 — Verify import boundaries stay green (ONE action).**

```bash
lint-imports
```

Expected: contracts pass — `eventbus/in_memory.py` imports only `core.events`, `core.observability`, and `core.ports.event_bus` (no `contexts`/`workers`/`plugins`/`composition`).

---

**Step 7 — Commit (ONE action).**

```bash
git add src/vpipe/eventbus/__init__.py src/vpipe/eventbus/in_memory.py tests/unit/test_inmemory_bus.py
git commit -m "feat: add in-memory EventBus with competing consumers and group broadcast"
```

---

### T20: Config, profiles, composition root

**Deliverable:** `build_container(load_settings("local"))` wires the entire object graph from config knobs; the identical builder serves FastAPI (T21), every CLI process (T21), and tests. Local profile resolves to `InMemoryEventBus` + `SqliteTaskQueue` + `StateMachineWorkflowEngine` + `local_fs` storage, returned as a frozen `AppContainer` plus an `AsyncExitStack` for deterministic teardown. **T20 OWNS `config/docker.yaml`** (flat schema matching the pydantic models, D5), `EventBusSettings` gains `url`, `StorageSettings` gains `region`, `_storage_default` handles both `local_fs` and `minio`, `clip_pipeline.yaml`'s discover stage carries `join_count_from: candidate_spans` (D4), and `subscribe_workflow_engine` registers the whole `PipelineConfig` and wires `on_event` to the trigger + every stage event with NO separate start call (D1).

#### 1) Files

**Create (implementation):**
- `src/vpipe/core/config.py` — `Settings` (pydantic-settings) + profile source stack + `load_settings`
- `config/base.yaml`
- `config/local.yaml`
- `config/docker.yaml`  *(T20 owns this; T23 must NOT create it — D5)*
- `config/pipelines/clip_pipeline.yaml`
- `src/vpipe/composition/__init__.py`
- `src/vpipe/composition/registry.py` — adapter tables + storage factories
- `src/vpipe/composition/container.py` — `AppContainer` + `build_container`
- `src/vpipe/composition/workers.py` — `build_worker_registry` / `subscribe_workflow_engine` / `build_outbox_relay`

**Create (tests):**
- `tests/unit/test_config.py`
- `tests/integration/test_container_local.py`

**Modify:** none (all files above are new; `src/vpipe/composition/__init__.py` already exists as an empty package file from T1 — this task overwrites it only if empty, otherwise leaves it).

#### 2) Interfaces

**Consumes (exact signatures from the named ledger tasks — do not redefine these here, import them):**

- T9 `src/vpipe/persistence/engine.py`:
  - `def create_engine(dsn: str) -> AsyncEngine`
  - `def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]`  *(expire_on_commit=False)*
- T14 `src/vpipe/persistence/task_store.py`:
  - `class SqliteTaskQueue(TaskQueue): def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock)`
- T15 `src/vpipe/persistence/workflow_store.py`:
  - `class StateMachineWorkflowEngine(WorkflowEngine): def __init__(self, session_factory, queue: TaskQueue, clock: Clock, logger)`
  - `def register(self, pipeline: PipelineConfig, reducer: Reducer) -> None`  *(D1 — accepts the whole PipelineConfig)*
  - `async def on_event(self, meta: EventMeta, event: DomainEvent) -> None`  *(matches `EventHandler`; auto-starts on the trigger event)*
- T13 `src/vpipe/persistence/unit_of_work.py` / `outbox.py`:
  - `class SqlAlchemyUnitOfWork(UnitOfWork): def __init__(self, session_factory, tenant: TenantContext, clock: Clock)`
  - `class OutboxRelay: def __init__(self, session_factory, bus: EventBus, batch: int = 100, logger=...)`; `async def run_once(self) -> int`; `async def run_forever(self, poll: timedelta) -> None`
- T19 `src/vpipe/eventbus/in_memory.py`:
  - `class InMemoryEventBus(EventBus)` *(no-arg ctor; `async def start()`, `async def close()`, `async def subscribe(event_type, handler, *, group="default") -> Subscription`)*
- T17 `src/vpipe/plugins/registry.py` / `storage_local_fs.py`:
  - `class InMemoryPluginRegistry(PluginRegistry)` *(no-arg ctor)*
  - `class ConfiguredResolver(ProviderResolver): def __init__(self, registry: PluginRegistry, tenant: TenantContext, defaults: dict[ProviderKind, tuple[str, BaseModel]])`; `def resolve(self, kind: ProviderKind, name: str | None = None) -> object`
  - `class LocalFsStorageFactory(PluginFactory)` *(kind=STORAGE, name="local_fs", config_model=LocalFsConfig)*; `class LocalFsConfig(BaseModel){ root: str }`; `class LocalFsStorageProvider(StorageProvider)`
- T23 `src/vpipe/plugins/storage_minio.py` *(provides `class MinioConfig(BaseModel){ endpoint; access_key; secret_key; secure; region }` + `MinioStorageFactory`; imported lazily by `_storage_default` under the docker profile)*
- T7 `src/vpipe/core/pipeline.py`:
  - `def load_pipeline(path: str | Path) -> PipelineConfig`; `def build_reducer(config: PipelineConfig) -> Reducer`; `class PipelineConfig(BaseModel){ name: str; trigger_event: str; stages: list[PipelineStage] }`; `class PipelineStage(BaseModel){ name: str; worker: str; on_event: str; fan_out: bool = False; join_count_from: str | None = None }`
- T18 `src/vpipe/workers/*`:
  - `class LibraryScanner(Worker)` *(task_type="library_scanner")*, `class MovieAnalysis(Worker)` *(task_type="movie_analysis")*, `class ClipDiscovery(Worker)` *(task_type="clip_discovery")*
- T8 `src/vpipe/core/worker.py`: `class Worker(ABC){ task_type: ClassVar[str] }`
- T6 `src/vpipe/core/ports/plugins.py`: `class ProviderKind(StrEnum)` (STORAGE=...); `class PluginRegistry(ABC)`; `class ProviderResolver(ABC)`; `class PluginFactory(ABC)`
- T5 `src/vpipe/core/ports/repository.py`: `class UnitOfWork(Protocol)`
- T4 `src/vpipe/core/ports/{event_bus,task_queue,workflow}.py`: `EventBus`, `Subscription`, `TaskQueue`, `WorkflowEngine`
- T3 `src/vpipe/core/observability.py`: `def configure_logging(json: bool) -> None`; `def get_logger(name: str) -> structlog.BoundLogger`; `src/vpipe/core/events.py`: `EventMeta`, `DomainEvent`
- T2 `src/vpipe/core/{clock,tenancy,errors,ids}.py`: `class SystemClock(Clock)`, `class Clock(Protocol)`, `class TenantContext`, `class ProviderNotFound(VpipeError)`, `def new_tenant_id() -> TenantId`

**Produces (exact signatures later tasks rely on — copy verbatim):**

```python
# src/vpipe/core/config.py
class DatabaseSettings(BaseModel): dsn: str = "sqlite+aiosqlite:///./local.db"
class EventBusSettings(BaseModel):
    backend: Literal["memory", "redis"] = "memory"
    url: str | None = None                     # D5 — redis DSN for the docker profile
class TaskQueueSettings(BaseModel): backend: Literal["sqlite", "postgres"] = "sqlite"
class StorageSettings(BaseModel):
    provider: Literal["local_fs", "minio"] = "local_fs"
    root: str = "./storage"
    endpoint: str | None = None; access_key: str | None = None
    secret_key: str | None = None; bucket: str = "vpipe"; secure: bool = False
    region: str | None = None                  # D5 — minio/S3 region
class Settings(BaseSettings):
    profile: str = "local"
    database: DatabaseSettings = DatabaseSettings()
    event_bus: EventBusSettings = EventBusSettings()
    task_queue: TaskQueueSettings = TaskQueueSettings()
    workflow_backend: Literal["state_machine"] = "state_machine"
    storage: StorageSettings = StorageSettings()
def config_dir() -> Path: ...
def load_settings(profile: str | None = None) -> Settings: ...

# src/vpipe/composition/registry.py
EVENT_BUS_ADAPTERS: dict[str, Callable[[Settings], EventBus]]
TASK_QUEUE_ADAPTERS: dict[str, Callable[[Settings, async_sessionmaker[AsyncSession], Clock], TaskQueue]]
WORKFLOW_ADAPTERS: dict[str, Callable[[Settings, async_sessionmaker[AsyncSession], TaskQueue, Clock], WorkflowEngine]]
STORAGE_FACTORIES: list[PluginFactory]

# src/vpipe/composition/container.py
@dataclass(frozen=True)
class AppContainer:
    settings: Settings; engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    bus: EventBus; queue: TaskQueue; workflow_engine: WorkflowEngine
    registry: PluginRegistry
    resolver_factory: Callable[[TenantContext], ProviderResolver]
    uow_factory: Callable[[TenantContext], UnitOfWork]
async def build_container(settings: Settings) -> tuple[AppContainer, AsyncExitStack]: ...

# src/vpipe/composition/workers.py
def build_worker_registry(container: AppContainer) -> dict[str, Worker]: ...
async def subscribe_workflow_engine(container: AppContainer) -> list[Subscription]: ...
def build_outbox_relay(container: AppContainer) -> OutboxRelay: ...
```

---

#### Cycle A — `Settings` + profile source stack

**Step 1 — Write the failing config test.**
Create `tests/unit/test_config.py`:

```python
"""Unit tests for the settings/profile source stack."""
from __future__ import annotations

from vpipe.core.config import Settings, config_dir, load_settings


def test_config_dir_contains_profile_yaml() -> None:
    assert (config_dir() / "base.yaml").exists()
    assert (config_dir() / "local.yaml").exists()


def test_load_settings_local_defaults() -> None:
    settings = load_settings("local")
    assert settings.event_bus.backend == "memory"
    assert settings.task_queue.backend == "sqlite"
    assert settings.workflow_backend == "state_machine"
    assert settings.storage.provider == "local_fs"
    assert settings.database.dsn.startswith("sqlite+aiosqlite")


def test_env_overrides_yaml(monkeypatch) -> None:
    monkeypatch.setenv("VPIPE_EVENT_BUS__BACKEND", "redis")
    settings = load_settings("local")
    assert settings.event_bus.backend == "redis"


def test_load_settings_docker_profile() -> None:
    settings = load_settings("docker")
    assert settings.task_queue.backend == "postgres"
    assert settings.storage.provider == "minio"
    assert settings.database.dsn.startswith("postgresql+asyncpg")
    # D5: docker profile carries the redis DSN on the (new) event_bus.url field.
    assert settings.event_bus.backend == "redis"
    assert settings.event_bus.url == "redis://localhost:6379/0"
    assert settings.storage.region == "us-east-1"
```

**Step 2 — Run it, see it FAIL.**
Command: `python -m pytest tests/unit/test_config.py -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.core.config'` (module + YAML files not created yet).

**Step 3 — Create the YAML profiles.**

`config/base.yaml`:
```yaml
# Baseline knobs; every profile inherits and overrides these.
profile: base
database:
  dsn: "sqlite+aiosqlite:///./local.db"
event_bus:
  backend: memory
task_queue:
  backend: sqlite
workflow_backend: state_machine
storage:
  provider: local_fs
  root: ./storage
  bucket: vpipe
  secure: false
```

`config/local.yaml`:
```yaml
# APP_PROFILE=local — no Docker: sqlite + in-memory bus + local-FS.
profile: local
database:
  dsn: "sqlite+aiosqlite:///./local.db"
event_bus:
  backend: memory
task_queue:
  backend: sqlite
workflow_backend: state_machine
storage:
  provider: local_fs
  root: ./storage/local
  bucket: vpipe
```

`config/docker.yaml` (T20 owns this; FLAT schema matching the pydantic models — D5):
```yaml
# APP_PROFILE=docker — realistic path: postgres + redis + minio.
# FLAT storage.* + event_bus.url so the values populate StorageSettings /
# EventBusSettings directly (do NOT nest under storage.minio).
profile: docker
database:
  dsn: "postgresql+asyncpg://vpipe:vpipe@localhost:5432/vpipe"
event_bus:
  backend: redis
  url: "redis://localhost:6379/0"
task_queue:
  backend: postgres
workflow_backend: state_machine
storage:
  provider: minio
  endpoint: "localhost:9000"
  access_key: minioadmin
  secret_key: minioadmin
  bucket: vpipe
  secure: false
  region: us-east-1
```

`config/pipelines/clip_pipeline.yaml` (discover stage joins on `candidate_spans` — D4):
```yaml
# Data-driven pipeline: proves "a new pipeline is pure config".
name: clip_pipeline
trigger_event: movie.added
stages:
  - name: scan
    worker: library_scanner
    on_event: movie.scanned
    fan_out: false
  - name: analyze
    worker: movie_analysis
    on_event: movie.analyzed
    fan_out: false
  - name: discover
    worker: clip_discovery
    on_event: clip.discovered
    fan_out: false
    join_count_from: candidate_spans
```

**Step 4 — Implement `src/vpipe/core/config.py`.**

```python
"""Application settings assembled from a layered profile source stack.

Precedence (highest first): init kwargs > environment > ``.env`` >
``config/{APP_PROFILE}.yaml`` > ``config/base.yaml`` > secret files.
Only string *knobs* live here; the composition root maps each knob to a
concrete adapter (see ``vpipe.composition.registry``).
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import BaseModel
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)


def config_dir() -> Path:
    """Return the directory holding the YAML profiles.

    Overridable via ``VPIPE_CONFIG_DIR`` (used by tests and containers that
    ship config outside the source tree). Defaults to ``<repo>/config``.
    """
    override = os.environ.get("VPIPE_CONFIG_DIR")
    if override:
        return Path(override)
    # config.py lives at src/vpipe/core/config.py -> parents[3] == repo root.
    return Path(__file__).resolve().parents[3] / "config"


class DatabaseSettings(BaseModel):
    """Single async DSN driving engine + session factory."""

    dsn: str = "sqlite+aiosqlite:///./local.db"


class EventBusSettings(BaseModel):
    """Event bus backend selector plus an optional broker URL (redis)."""

    backend: Literal["memory", "redis"] = "memory"
    url: str | None = None


class TaskQueueSettings(BaseModel):
    """Durable task queue backend selector."""

    backend: Literal["sqlite", "postgres"] = "sqlite"


class StorageSettings(BaseModel):
    """Storage provider selector plus provider-specific knobs."""

    provider: Literal["local_fs", "minio"] = "local_fs"
    root: str = "./storage"
    endpoint: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    bucket: str = "vpipe"
    secure: bool = False
    region: str | None = None


class Settings(BaseSettings):
    """Top-level settings; nested sections map to config sub-trees."""

    model_config = SettingsConfigDict(
        env_prefix="VPIPE_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
    )

    profile: str = "local"
    database: DatabaseSettings = DatabaseSettings()
    event_bus: EventBusSettings = EventBusSettings()
    task_queue: TaskQueueSettings = TaskQueueSettings()
    workflow_backend: Literal["state_machine"] = "state_machine"
    storage: StorageSettings = StorageSettings()

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Layer YAML profile sources beneath init/env/dotenv."""
        profile = os.environ.get("APP_PROFILE", "local")
        cfg = config_dir()
        profile_source = YamlConfigSettingsSource(
            settings_cls, yaml_file=cfg / f"{profile}.yaml"
        )
        base_source = YamlConfigSettingsSource(
            settings_cls, yaml_file=cfg / "base.yaml"
        )
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            profile_source,
            base_source,
            file_secret_settings,
        )


def load_settings(profile: str | None = None) -> Settings:
    """Load settings for ``profile`` (defaults to ``APP_PROFILE`` env / ``local``)."""
    if profile is not None:
        os.environ["APP_PROFILE"] = profile
    return Settings()
```

**Step 5 — Run it, see it PASS.**
Command: `python -m pytest tests/unit/test_config.py -q`
Expected: `4 passed`.

**Step 6 — Commit.**
```
git add src/vpipe/core/config.py config/base.yaml config/local.yaml config/docker.yaml config/pipelines/clip_pipeline.yaml tests/unit/test_config.py
git commit -m "feat: add layered Settings profile stack, config YAML profiles, docker.yaml (flat)"
```

---

#### Cycle B — adapter registry tables

**Step 7 — Write the failing registry test.**
Append to a new file `tests/integration/test_container_local.py`:

```python
"""Integration tests for the composition root under the local profile."""
from __future__ import annotations

from vpipe.composition import registry
from vpipe.core.ports.plugins import PluginFactory, ProviderKind


def test_registry_tables_have_local_adapters() -> None:
    assert "memory" in registry.EVENT_BUS_ADAPTERS
    assert "sqlite" in registry.TASK_QUEUE_ADAPTERS
    assert "state_machine" in registry.WORKFLOW_ADAPTERS


def test_storage_factories_include_local_fs() -> None:
    factories = registry.STORAGE_FACTORIES
    assert all(isinstance(f, PluginFactory) for f in factories)
    names = {(f.kind, f.name) for f in factories}
    assert (ProviderKind.STORAGE, "local_fs") in names
```

**Step 8 — Run it, see it FAIL.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.composition.registry'`.

**Step 9 — Implement `src/vpipe/composition/registry.py`.**
(Also ensure `src/vpipe/composition/__init__.py` exists — from T1 it does; leave it empty.)

```python
"""Adapter tables — the ONLY module besides container/workers that names
concrete adapters. ``build_container`` selects one callable per seam by the
matching config knob. Realistic adapters (postgres/redis/minio) are added to
these tables in T23 without touching the container logic.
"""
from __future__ import annotations

from typing import Callable

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.core.clock import Clock
from vpipe.core.config import Settings
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.ports.plugins import PluginFactory
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import WorkflowEngine
from vpipe.eventbus.in_memory import InMemoryEventBus
from vpipe.persistence.task_store import SqliteTaskQueue
from vpipe.persistence.workflow_store import StateMachineWorkflowEngine
from vpipe.plugins.storage_local_fs import LocalFsStorageFactory


def _build_in_memory_bus(settings: Settings) -> EventBus:
    """Construct the local asyncio in-process event bus."""
    return InMemoryEventBus()


def _build_sqlite_queue(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    clock: Clock,
) -> TaskQueue:
    """Construct the SQLite-backed durable task queue."""
    return SqliteTaskQueue(session_factory, clock)


def _build_state_machine_engine(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    queue: TaskQueue,
    clock: Clock,
) -> WorkflowEngine:
    """Construct the state-machine workflow engine (advances via reducer)."""
    return StateMachineWorkflowEngine(
        session_factory, queue, clock, get_logger("vpipe.workflow")
    )


EVENT_BUS_ADAPTERS: dict[str, Callable[[Settings], EventBus]] = {
    "memory": _build_in_memory_bus,
}

TASK_QUEUE_ADAPTERS: dict[
    str,
    Callable[[Settings, async_sessionmaker[AsyncSession], Clock], TaskQueue],
] = {
    "sqlite": _build_sqlite_queue,
}

WORKFLOW_ADAPTERS: dict[
    str,
    Callable[
        [Settings, async_sessionmaker[AsyncSession], TaskQueue, Clock],
        WorkflowEngine,
    ],
] = {
    "state_machine": _build_state_machine_engine,
}

STORAGE_FACTORIES: list[PluginFactory] = [LocalFsStorageFactory()]
```

**Step 10 — Run it, see it PASS.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected: `2 passed`.

**Step 11 — Commit.**
```
git add src/vpipe/composition/__init__.py src/vpipe/composition/registry.py tests/integration/test_container_local.py
git commit -m "feat: add composition adapter registry tables for local profile"
```

---

#### Cycle C — `build_container` + `AppContainer`

**Step 12 — Add the failing container test.**
Append to `tests/integration/test_container_local.py`:

```python
import pytest

from vpipe.composition import container as container_mod
from vpipe.composition.container import AppContainer, build_container
from vpipe.core.config import load_settings
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import StorageProvider
from vpipe.core.tenancy import TenantContext
from vpipe.eventbus.in_memory import InMemoryEventBus
from vpipe.persistence.task_store import SqliteTaskQueue
from vpipe.persistence.workflow_store import StateMachineWorkflowEngine


def _local_settings(tmp_path):
    settings = load_settings("local")
    settings.database.dsn = f"sqlite+aiosqlite:///{tmp_path / 'local.db'}"
    settings.storage.root = str(tmp_path / "storage")
    return settings


async def test_build_container_selects_local_adapters(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        assert isinstance(container, AppContainer)
        assert isinstance(container.bus, InMemoryEventBus)
        assert isinstance(container.queue, SqliteTaskQueue)
        assert isinstance(container.workflow_engine, StateMachineWorkflowEngine)
    finally:
        await stack.aclose()


async def test_resolver_factory_resolves_local_fs_storage(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        tenant = TenantContext(tenant_id=new_tenant_id())
        resolver = container.resolver_factory(tenant)
        provider = resolver.resolve(ProviderKind.STORAGE)
        assert isinstance(provider, StorageProvider)
    finally:
        await stack.aclose()


async def test_teardown_disposes_engine(tmp_path, monkeypatch) -> None:
    disposed = {"count": 0}
    real_create = container_mod.create_engine

    def tracking_create(dsn: str):
        engine = real_create(dsn)
        original = engine.dispose

        async def counting_dispose(*args, **kwargs):
            disposed["count"] += 1
            return await original(*args, **kwargs)

        monkeypatch.setattr(engine, "dispose", counting_dispose)
        return engine

    monkeypatch.setattr(container_mod, "create_engine", tracking_create)
    _, stack = await build_container(_local_settings(tmp_path))
    await stack.aclose()
    assert disposed["count"] == 1
```

**Step 13 — Run it, see it FAIL.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected FAIL: `ImportError: cannot import name 'build_container' from 'vpipe.composition.container'` (module not created).

**Step 14 — Implement `src/vpipe/composition/container.py`.**

```python
"""Composition root: turn a validated ``Settings`` into a wired object graph.

The SAME builder serves the FastAPI lifespan (T21), every CLI worker/relay/
engine process (T21), and the tests — no business code branches on the
environment. Teardown is a returned ``AsyncExitStack`` so callers dispose the
engine and close the bus deterministically.
"""
from __future__ import annotations

from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Callable

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from vpipe.composition.registry import (
    EVENT_BUS_ADAPTERS,
    STORAGE_FACTORIES,
    TASK_QUEUE_ADAPTERS,
    WORKFLOW_ADAPTERS,
)
from vpipe.core.clock import SystemClock
from vpipe.core.config import Settings
from vpipe.core.errors import ProviderNotFound
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.ports.plugins import PluginRegistry, ProviderKind, ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import WorkflowEngine
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.unit_of_work import SqlAlchemyUnitOfWork
from vpipe.plugins.registry import ConfiguredResolver, InMemoryPluginRegistry
from vpipe.plugins.storage_local_fs import LocalFsConfig

_log = get_logger("vpipe.composition")


@dataclass(frozen=True)
class AppContainer:
    """Immutable bundle of the fully wired platform seams."""

    settings: Settings
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    bus: EventBus
    queue: TaskQueue
    workflow_engine: WorkflowEngine
    registry: PluginRegistry
    resolver_factory: Callable[[TenantContext], ProviderResolver]
    uow_factory: Callable[[TenantContext], UnitOfWork]


def _select(table: dict, key: str, seam: str):
    """Return ``table[key]`` or raise a clear ``ProviderNotFound``."""
    try:
        return table[key]
    except KeyError as exc:
        available = ", ".join(sorted(table)) or "<none>"
        raise ProviderNotFound(
            f"no {seam} adapter for backend {key!r}; available: {available}"
        ) from exc


def _storage_default(settings: Settings) -> tuple[str, BaseModel]:
    """Build the ``(name, config)`` default for the STORAGE provider kind.

    Handles BOTH providers (D5): ``local_fs`` (always available) and ``minio``
    (docker profile; ``MinioConfig`` ships in T23 and is imported lazily so the
    local build never needs the minio dependency).
    """
    provider = settings.storage.provider
    if provider == "local_fs":
        return provider, LocalFsConfig(root=settings.storage.root)
    if provider == "minio":
        try:
            from vpipe.plugins.storage_minio import MinioConfig
        except ImportError as exc:  # pragma: no cover - requires the T23 module
            raise ProviderNotFound(
                "minio storage provider requires vpipe.plugins.storage_minio (T23)"
            ) from exc
        return provider, MinioConfig(
            endpoint=settings.storage.endpoint,
            access_key=settings.storage.access_key,
            secret_key=settings.storage.secret_key,
            secure=settings.storage.secure,
            region=settings.storage.region,
        )
    raise ProviderNotFound(
        f"storage provider {provider!r} is not available in this build"
    )


async def build_container(settings: Settings) -> tuple[AppContainer, AsyncExitStack]:
    """Wire the whole graph from config; return the container + teardown stack."""
    stack = AsyncExitStack()
    clock = SystemClock()

    engine = create_engine(settings.database.dsn)
    stack.push_async_callback(engine.dispose)
    session_factory = create_session_factory(engine)

    bus = _select(EVENT_BUS_ADAPTERS, settings.event_bus.backend, "event bus")(
        settings
    )
    await bus.start()
    stack.push_async_callback(bus.close)

    queue = _select(TASK_QUEUE_ADAPTERS, settings.task_queue.backend, "task queue")(
        settings, session_factory, clock
    )
    workflow_engine = _select(
        WORKFLOW_ADAPTERS, settings.workflow_backend, "workflow"
    )(settings, session_factory, queue, clock)

    registry: PluginRegistry = InMemoryPluginRegistry()
    for factory in STORAGE_FACTORIES:
        registry.register(factory)

    storage_name, storage_config = _storage_default(settings)
    defaults: dict[ProviderKind, tuple[str, BaseModel]] = {
        ProviderKind.STORAGE: (storage_name, storage_config),
    }

    def resolver_factory(tenant: TenantContext) -> ProviderResolver:
        return ConfiguredResolver(registry, tenant, defaults)

    def uow_factory(tenant: TenantContext) -> UnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory, tenant, clock)

    container = AppContainer(
        settings=settings,
        engine=engine,
        session_factory=session_factory,
        bus=bus,
        queue=queue,
        workflow_engine=workflow_engine,
        registry=registry,
        resolver_factory=resolver_factory,
        uow_factory=uow_factory,
    )
    _log.info(
        "container_built",
        event_bus=settings.event_bus.backend,
        task_queue=settings.task_queue.backend,
        workflow=settings.workflow_backend,
        storage=settings.storage.provider,
    )
    return container, stack
```

**Step 15 — Run it, see it PASS.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected: `5 passed` (2 registry + 3 container). If `engine.dispose` cannot be monkeypatched on the instance, the teardown test still asserts count via the wrapper closure — confirm it reports `1`.

**Step 16 — Commit.**
```
git add src/vpipe/composition/container.py tests/integration/test_container_local.py
git commit -m "feat: add build_container composition root with AsyncExitStack teardown and minio storage default"
```

---

#### Cycle D — worker registry, workflow subscription, outbox relay wiring

**Step 17 — Add the failing wiring test.**
Append to `tests/integration/test_container_local.py`:

```python
from vpipe.composition.workers import (
    build_outbox_relay,
    build_worker_registry,
    subscribe_workflow_engine,
)
from vpipe.persistence.outbox import OutboxRelay


async def test_build_worker_registry_has_three_slice_workers(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        workers = build_worker_registry(container)
        assert set(workers) == {
            "library_scanner",
            "movie_analysis",
            "clip_discovery",
        }
        for key, worker in workers.items():
            assert worker.task_type == key
    finally:
        await stack.aclose()


async def test_subscribe_workflow_engine_registers_and_subscribes(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        subs = await subscribe_workflow_engine(container)
        # trigger event + 3 stage result events, deduped == 4 subscriptions.
        # No separate start call is wired (D1): the trigger auto-starts on_event.
        assert len(subs) == 4
        for sub in subs:
            await sub.unsubscribe()
    finally:
        await stack.aclose()


async def test_build_outbox_relay_returns_relay(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        relay = build_outbox_relay(container)
        assert isinstance(relay, OutboxRelay)
    finally:
        await stack.aclose()
```

**Step 18 — Run it, see it FAIL.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.composition.workers'`.

**Step 19 — Implement `src/vpipe/composition/workers.py`.**

```python
"""Wire workers, the workflow-engine event subscriptions, and the outbox relay.

Kept separate from ``container.py`` because worker/relay/engine processes are
launched outside the request cycle (CLI in T21) and only some processes need
these. The pipeline is loaded from ``config/pipelines/clip_pipeline.yaml`` and
compiled into the generic reducer — proving config -> execution. The engine owns
start-on-trigger (D1), so this module wires ``on_event`` to the trigger event
AND every stage result event; there is NO separate ``engine.start`` call.
"""
from __future__ import annotations

from pathlib import Path

from vpipe.composition.container import AppContainer
from vpipe.core.config import config_dir
from vpipe.core.observability import get_logger
from vpipe.core.pipeline import build_reducer, load_pipeline
from vpipe.core.ports.event_bus import Subscription
from vpipe.core.worker import Worker
from vpipe.persistence.outbox import OutboxRelay
from vpipe.workers.clip_discovery import ClipDiscovery
from vpipe.workers.library_scanner import LibraryScanner
from vpipe.workers.movie_analysis import MovieAnalysis

_log = get_logger("vpipe.composition.workers")

_WF_GROUP = "wf"


def _clip_pipeline_path() -> Path:
    """Return the on-disk path of the slice's pipeline definition."""
    return config_dir() / "pipelines" / "clip_pipeline.yaml"


def build_worker_registry(container: AppContainer) -> dict[str, Worker]:
    """Map ``task_type`` -> worker instance for the three slice workers."""
    workers: list[Worker] = [LibraryScanner(), MovieAnalysis(), ClipDiscovery()]
    return {worker.task_type: worker for worker in workers}


async def subscribe_workflow_engine(container: AppContainer) -> list[Subscription]:
    """Register the pipeline reducer and subscribe the engine to its events.

    Registers the whole ``PipelineConfig`` with the engine (D1 — so it knows the
    trigger_event) and subscribes the engine's ``on_event`` handler (competing
    group ``wf``) to the trigger event plus every stage result event. The engine
    auto-starts the instance on the trigger; there is NO separate start call.
    Returns the live subscriptions so the caller can unsubscribe on shutdown.
    """
    config = load_pipeline(_clip_pipeline_path())
    reducer = build_reducer(config)
    container.workflow_engine.register(config, reducer)

    event_types = [config.trigger_event, *(stage.on_event for stage in config.stages)]
    subscriptions: list[Subscription] = []
    for event_type in dict.fromkeys(event_types):  # de-dupe, preserve order
        subscription = await container.bus.subscribe(
            event_type,
            container.workflow_engine.on_event,
            group=_WF_GROUP,
        )
        subscriptions.append(subscription)
    _log.info(
        "workflow_engine_subscribed",
        pipeline=config.name,
        event_types=list(dict.fromkeys(event_types)),
    )
    return subscriptions


def build_outbox_relay(container: AppContainer) -> OutboxRelay:
    """Construct the transactional-outbox relay bound to the container's bus."""
    return OutboxRelay(
        container.session_factory,
        container.bus,
        batch=100,
        logger=get_logger("vpipe.outbox"),
    )
```

**Step 20 — Run it, see it PASS.**
Command: `python -m pytest tests/integration/test_container_local.py -q`
Expected: `8 passed`.

**Step 21 — Full-suite + import-linter sanity for the new ring.**
Command: `python -m pytest tests/unit/test_config.py tests/integration/test_container_local.py -q && lint-imports`
Expected: tests `12 passed`; `lint-imports` reports `Contracts: N kept, 0 broken` — confirms `core/config.py` pulls in nothing beyond pydantic/stdlib/yaml, and that `composition/` is the only ring importing concrete adapters.

**Step 22 — Commit.**
```
git add src/vpipe/composition/workers.py tests/integration/test_container_local.py
git commit -m "feat: wire workers, workflow-engine subscriptions (register PipelineConfig, no start call), and outbox relay"
```


---

### T21: Interfaces: FastAPI + Typer CLI

**Goal:** Expose the composed `AppContainer` through an HTTP surface (FastAPI) and an ops surface (Typer CLI). Controllers hold **zero** business logic — they translate an HTTP/CLI edge into a use-case or a container primitive. Wiring comes entirely from `build_container` (T20); no adapter is named here.

---

#### 1) Files

**Create**
- `src/vpipe/interfaces/__init__.py`
- `src/vpipe/interfaces/api.py` — `create_app()` FastAPI factory, lifespan builds container into `app.state`, `get_tenant`/`get_container` deps, `POST /movies`, `GET /workflows/{workflow_id}`.
- `src/vpipe/interfaces/cli.py` — Typer app: `migrate`, `seed`, `run-relay`, `run-engine`, `run-worker <type>`.
- `src/vpipe/interfaces/main.py` — `app = create_app()`; `__main__` delegates to the CLI.

**Test**
- `tests/integration/test_api.py` — TestClient over `create_app(settings)` (local profile, temp SQLite): `POST /movies` returns a `movie_id`, persists a `REGISTERED` movie row and one `movie.added` outbox row; `GET /workflows/<unknown>` → 404; CLI exposes the five commands; `main.app` is a FastAPI instance.

---

#### 2) Interfaces

**Consumes (exact signatures from the named ledger tasks — used verbatim):**

- **T20** `src/vpipe/core/config.py`
  - `def load_settings(profile: str | None = None) -> Settings`
  - `class Settings(BaseSettings)` with nested `database.dsn: str` (and other knobs).
- **T20** `src/vpipe/composition/container.py`
  - `@dataclass(frozen=True) class AppContainer{ settings; engine; session_factory; bus; queue; workflow_engine; registry; resolver_factory: Callable[[TenantContext], ProviderResolver]; uow_factory: Callable[[TenantContext], UnitOfWork] }`
  - `async def build_container(settings: Settings) -> tuple[AppContainer, AsyncExitStack]`
- **T20** `src/vpipe/composition/workers.py`
  - `def build_worker_registry(container: AppContainer) -> dict[str, Worker]`
  - `async def subscribe_workflow_engine(container: AppContainer) -> list[Subscription]`
  - `def build_outbox_relay(container: AppContainer) -> OutboxRelay`
- **T18** `src/vpipe/contexts/movies/application.py`
  - `class RegisterMovieCommand(BaseModel){ tenant_id: UUID; title: str; source_path: str; source: str; language: str }`
  - `class RegisterMovie{ def __init__(self, uow_factory); async def execute(self, cmd: RegisterMovieCommand) -> MovieId }`
- **T15** `src/vpipe/persistence/workflow_store.py`
  - `class StateMachineWorkflowEngine{ async def get_state(self, workflow_id: str) -> WorkflowState }` — **raises `InvariantViolation(f"workflow {workflow_id!r} not found")` when no instance exists** (see T15 `get_state`); the API catches `InvariantViolation` and maps it to HTTP 404. (Do NOT rely on `KeyError` — T15 does not raise it.)
- **T12** `src/vpipe/contexts/tenants/infrastructure.py`
  - `async def seed_default_tenant(session) -> Tenant` (idempotent by `slug="default"`).
- **T16** Alembic — `command.upgrade(Config("alembic.ini"), "head")`.
- **T8** `src/vpipe/core/runner.py` — `class WorkerRunner{ __init__(worker, queue, uow_factory, resolver, clock, retry, logger); async def run_forever(self, poll: timedelta) }`; `@dataclass class RetryPolicy{ base: timedelta; cap: timedelta }`.
- **T2** `TenantContext`, `TenantId`; **T3** `configure_logging`, `get_logger`; **T2** `SystemClock`; **T2** `InvariantViolation` (`src/vpipe/core/errors.py`).

**Produces (other tasks — T22 e2e — rely on these):**

```python
# src/vpipe/interfaces/api.py
def create_app(settings: "Settings | None" = None) -> FastAPI
async def get_container(request: Request) -> AppContainer          # from request.app.state.container
def get_tenant(request: Request,
               x_tenant_id: uuid.UUID | None = Header(default=None, alias="X-Tenant-ID"),
               ) -> TenantContext                                  # header, else app.state.default_tenant_id
class RegisterMovieBody(BaseModel): title: str; source_path: str; source: str; language: str
# POST /movies  -> 201 {"movie_id": str}
# GET  /workflows/{workflow_id} -> 200 WorkflowState json | 404 (on InvariantViolation from get_state)

# src/vpipe/interfaces/cli.py
app: typer.Typer   # commands: migrate, seed, run-relay, run-engine, run-worker

# src/vpipe/interfaces/main.py
app: FastAPI       # = create_app()
```

---

#### 3) Steps

---

**Step 1 — Create the package marker.**

Action: create `src/vpipe/interfaces/__init__.py`.

```python
"""HTTP (FastAPI) and ops (Typer CLI) edges wired to the composed AppContainer."""
```

---

**Step 2 — Write the failing API/CLI integration test.**

Action: create `tests/integration/test_api.py`.

```python
"""Integration tests for the FastAPI edge and the Typer CLI surface.

Uses a temp file-backed SQLite DB so the schema created by one engine is
visible to the app's engine (same DSN). Schema is built with
Base.metadata.create_all after importing every ORM-defining module.
"""
from __future__ import annotations

import asyncio
import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select
from typer.testing import CliRunner

from vpipe.core.config import load_settings
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory

# Import every ORM module so Base.metadata is fully populated before create_all.
import vpipe.contexts.tenants.infrastructure  # noqa: F401
import vpipe.contexts.movies.infrastructure  # noqa: F401
import vpipe.contexts.clips.infrastructure  # noqa: F401
import vpipe.persistence.task_store  # noqa: F401
import vpipe.persistence.workflow_store  # noqa: F401
import vpipe.persistence.outbox  # noqa: F401

from vpipe.contexts.movies.domain import MovieStatus
from vpipe.contexts.movies.infrastructure import MovieORM
from vpipe.persistence.outbox import OutboxRecordORM
from vpipe.interfaces.api import create_app


async def _create_schema(dsn: str) -> None:
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


async def _fetch_movie_and_outbox(dsn: str, movie_id: str) -> tuple[str, int]:
    engine = create_engine(dsn)
    session_factory = create_session_factory(engine)
    async with session_factory() as session:
        movie = (
            await session.execute(
                select(MovieORM).where(MovieORM.id == uuid.UUID(movie_id))
            )
        ).scalar_one()
        outbox_rows = (
            await session.execute(
                select(OutboxRecordORM).where(OutboxRecordORM.event_type == "movie.added")
            )
        ).scalars().all()
        status = movie.status
    await engine.dispose()
    return status, len(outbox_rows)


@pytest.fixture()
def local_settings(tmp_path):
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    asyncio.run(_create_schema(dsn))
    settings = load_settings("local")
    settings = settings.model_copy(
        update={"database": settings.database.model_copy(update={"dsn": dsn})}
    )
    return settings


@pytest.fixture()
def client(local_settings):
    app = create_app(local_settings)
    with TestClient(app) as test_client:
        yield test_client


def test_post_movie_returns_id_and_persists_registered(client, local_settings):
    resp = client.post(
        "/movies",
        json={
            "title": "The Test Movie",
            "source_path": "/media/test.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code == 201, resp.text
    movie_id = resp.json()["movie_id"]
    assert uuid.UUID(movie_id)  # valid UUID string

    status, outbox_count = asyncio.run(
        _fetch_movie_and_outbox(local_settings.database.dsn, movie_id)
    )
    assert status == MovieStatus.REGISTERED
    assert outbox_count == 1  # exactly one movie.added staged in the same txn


def test_get_unknown_workflow_returns_404(client):
    resp = client.get("/workflows/movie:00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404


def test_cli_exposes_all_commands():
    from vpipe.interfaces.cli import app as cli_app

    result = CliRunner().invoke(cli_app, ["--help"])
    assert result.exit_code == 0
    for command in ("migrate", "seed", "run-relay", "run-engine", "run-worker"):
        assert command in result.output


def test_main_exports_fastapi_app():
    from vpipe.interfaces.main import app as main_app

    assert isinstance(main_app, FastAPI)
```

> `test_get_unknown_workflow_returns_404` asserts **404** for an unknown workflow. T15 `get_state` raises `InvariantViolation` for a missing instance, so the handler in Step 4 must catch `InvariantViolation` (not `KeyError`) to produce 404 rather than a 500.

---

**Step 3 — Run the test; see it FAIL.**

Command:
```bash
python -m pytest tests/integration/test_api.py -q
```
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.interfaces.api'` (and `.cli`, `.main`) — the interface modules do not exist yet.

---

**Step 4 — Implement `api.py` (minimal, no business logic).**

Action: create `src/vpipe/interfaces/api.py`.

```python
"""FastAPI application factory: the HTTP command/query edge.

Controllers own no business logic — they resolve the tenant, delegate to a
use-case (command side) or read the workflow engine (query side), and shape
the response. All wiring comes from build_container (composition root).
"""
from __future__ import annotations

import uuid
from contextlib import AsyncExitStack, asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel

from vpipe.composition.container import AppContainer, build_container
from vpipe.contexts.movies.application import RegisterMovie, RegisterMovieCommand
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.config import Settings, load_settings
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import TenantId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.tenancy import TenantContext

_logger = get_logger("vpipe.interfaces.api")


class RegisterMovieBody(BaseModel):
    """Request body for POST /movies (edge DTO, not a domain object)."""

    title: str
    source_path: str
    source: str
    language: str


async def get_container(request: Request) -> AppContainer:
    """Return the container built by the lifespan and stored on app.state."""
    container: AppContainer = request.app.state.container
    return container


def get_tenant(
    request: Request,
    x_tenant_id: uuid.UUID | None = Header(default=None, alias="X-Tenant-ID"),
) -> TenantContext:
    """Resolve the tenant from the X-Tenant-ID header, else the seeded default."""
    tenant_uuid = x_tenant_id if x_tenant_id is not None else request.app.state.default_tenant_id
    return TenantContext(tenant_id=TenantId(str(tenant_uuid)))


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI app. Optional settings injection for tests."""
    resolved = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging(json=True)
        container, stack = await build_container(resolved)
        app.state.container = container
        app.state.exit_stack = stack
        # Ensure a default tenant exists so header-less local requests resolve.
        async with container.session_factory() as session:
            tenant = await seed_default_tenant(session)
            await session.commit()
        app.state.default_tenant_id = tenant.id
        _logger.info("api.started", default_tenant_id=str(tenant.id))
        try:
            yield
        finally:
            await stack.aclose()
            _logger.info("api.stopped")

    app = FastAPI(title="vpipe", lifespan=lifespan)

    @app.post("/movies", status_code=201)
    async def register_movie(
        body: RegisterMovieBody,
        tenant: TenantContext = Depends(get_tenant),
        container: AppContainer = Depends(get_container),
    ) -> dict[str, str]:
        command = RegisterMovieCommand(
            tenant_id=tenant.tenant_id,
            title=body.title,
            source_path=body.source_path,
            source=body.source,
            language=body.language,
        )
        use_case = RegisterMovie(container.uow_factory)
        movie_id = await use_case.execute(command)
        return {"movie_id": str(movie_id)}

    @app.get("/workflows/{workflow_id}")
    async def get_workflow(
        workflow_id: str,
        container: AppContainer = Depends(get_container),
    ) -> dict:
        try:
            state = await container.workflow_engine.get_state(workflow_id)
        except InvariantViolation:
            # T15 get_state raises InvariantViolation for a missing workflow.
            raise HTTPException(status_code=404, detail=f"workflow {workflow_id} not found")
        return state.model_dump(mode="json")

    return app
```

> The command side keeps its business logic in the `RegisterMovie` use-case — the controller only builds the command DTO, delegates, and shapes the response. The query side maps T15's `InvariantViolation` (missing workflow) to HTTP 404.

---

**Step 5 — Run the API tests; see the two API tests PASS (CLI/main still fail on import).**

Command:
```bash
python -m pytest tests/integration/test_api.py -q \
  -k "post_movie or unknown_workflow"
```
Expected PASS: `test_post_movie_returns_id_and_persists_registered` and `test_get_unknown_workflow_returns_404` both green (movie row is `REGISTERED`, exactly one `movie.added` outbox row; unknown workflow → 404 via the `InvariantViolation` catch).

---

**Step 6 — Commit the API layer.**

```bash
git add src/vpipe/interfaces/__init__.py src/vpipe/interfaces/api.py tests/integration/test_api.py
git commit -m "feat(interfaces): FastAPI app factory with POST /movies and GET /workflows/{id}"
```

---

**Step 7 — Implement `cli.py` (Typer ops surface).**

Action: create `src/vpipe/interfaces/cli.py`.

```python
"""Typer CLI: the operational edge (migrate/seed/relay/engine/worker).

Every command builds the same container as the API and delegates to
composition helpers. No adapter is named here.
"""
from __future__ import annotations

import asyncio
from datetime import timedelta

import typer
from alembic import command as alembic_command
from alembic.config import Config

from vpipe.composition.container import build_container
from vpipe.composition.workers import (
    build_outbox_relay,
    build_worker_registry,
    subscribe_workflow_engine,
)
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.clock import SystemClock
from vpipe.core.config import load_settings
from vpipe.core.ids import TenantId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext

app = typer.Typer(help="vpipe control-plane CLI")
_logger = get_logger("vpipe.interfaces.cli")


@app.command()
def migrate() -> None:
    """Apply Alembic migrations up to head."""
    configure_logging(json=False)
    config = Config("alembic.ini")
    alembic_command.upgrade(config, "head")
    _logger.info("cli.migrate.done")


@app.command()
def seed() -> None:
    """Seed the default tenant (idempotent)."""
    configure_logging(json=False)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            typer.echo(f"seeded tenant {tenant.id}")
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-relay")
def run_relay(poll: float = 1.0) -> None:
    """Run the transactional-outbox relay forever."""
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            await container.bus.start()
            relay = build_outbox_relay(container)
            await relay.run_forever(timedelta(seconds=poll))
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-engine")
def run_engine(poll: float = 1.0) -> None:
    """Subscribe the workflow engine to the bus and keep consuming."""
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            await container.bus.start()
            await subscribe_workflow_engine(container)
            while True:  # engine advances via bus subscription callbacks
                await asyncio.sleep(poll)
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-worker")
def run_worker(worker_type: str, poll: float = 1.0, lease: float = 60.0) -> None:
    """Run a WorkerRunner loop for one worker type."""
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            registry = build_worker_registry(container)
            if worker_type not in registry:
                raise typer.BadParameter(f"unknown worker type: {worker_type}")
            worker = registry[worker_type]
            # Seed/lookup the default tenant to bind a resolver for this runner
            # (single-process foundation; per-tenant resolver selection is a
            # later increment — the resolver_factory keys on TenantContext).
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            tenant_ctx = TenantContext(tenant_id=TenantId(str(tenant.id)))
            runner = WorkerRunner(
                worker=worker,
                queue=container.queue,
                uow_factory=container.uow_factory,
                resolver=container.resolver_factory(tenant_ctx),
                clock=SystemClock(),
                retry=RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=60)),
                logger=get_logger(f"vpipe.worker.{worker_type}"),
            )
            await runner.run_forever(timedelta(seconds=poll))
        finally:
            await stack.aclose()

    asyncio.run(_run())


if __name__ == "__main__":
    app()
```

---

**Step 8 — Run the CLI-command test; see it PASS.**

Command:
```bash
python -m pytest tests/integration/test_api.py -q -k "cli_exposes_all_commands"
```
Expected PASS: `--help` output lists `migrate`, `seed`, `run-relay`, `run-engine`, `run-worker`.

---

**Step 9 — Commit the CLI.**

```bash
git add src/vpipe/interfaces/cli.py
git commit -m "feat(interfaces): Typer CLI with migrate/seed/run-relay/run-engine/run-worker"
```

---

**Step 10 — Implement `main.py` (ASGI entrypoint + CLI delegation).**

Action: create `src/vpipe/interfaces/main.py`.

```python
"""Process entrypoint.

`uvicorn vpipe.interfaces.main:app` serves the API; `python -m
vpipe.interfaces.main <cmd>` delegates to the Typer CLI.
"""
from __future__ import annotations

from vpipe.interfaces.api import create_app
from vpipe.interfaces.cli import app as cli_app

app = create_app()

if __name__ == "__main__":
    cli_app()
```

---

**Step 11 — Run the whole test file; see it PASS.**

Command:
```bash
python -m pytest tests/integration/test_api.py -q
```
Expected PASS: all four tests green (`post_movie`, `unknown_workflow` 404, `cli_exposes_all_commands`, `main_exports_fastapi_app`).

---

**Step 12 — Verify the import boundary still holds.**

Command:
```bash
lint-imports
```
Expected PASS: `interfaces/` names no concrete adapters (only `composition`, `contexts.*.application`, `core.*`), so the contract "concrete adapters only in composition" stays green.

---

**Step 13 — Commit the entrypoint.**

```bash
git add src/vpipe/interfaces/main.py
git commit -m "feat(interfaces): ASGI app entrypoint delegating to CLI on __main__"
```


---

### T22: End-to-end slice + crash-injection + cross-tenant isolation

**Goal:** prove the entire spine (§8) end-to-end on the `local` profile with **no Docker**, using an in-process relay + engine + worker driver. This task adds **only tests + one test-driver `conftest.py`** — it writes no `src/vpipe` production code; it exercises the code produced by T8/T10/T11/T12/T13/T15/T17/T18/T19/T20/T21. Per D5 it `await`s the async `subscribe_workflow_engine`, and per D3 it asserts a single `correlation_id` threads every outbox row of the run.

#### 1) Files

- **Create (test-driver):** `tests/e2e/__init__.py`, `tests/e2e/conftest.py`
- **Create (tests):** `tests/e2e/test_slice.py`, `tests/e2e/test_crash_injection.py`, `tests/e2e/test_cross_tenant.py`
- **Modify:** none (`tests/__init__.py` already exists from T1; `asyncio_mode=auto` already set in `pyproject.toml` from T1)

#### 2) Interfaces

**Consumes (exact signatures from the named ledger tasks — used verbatim):**

- **T20** `vpipe.core.config`: `def load_settings(profile: str = ...) -> Settings`; `Settings(BaseSettings)` with nested `database.dsn: str`, `storage.provider/root`, `event_bus.backend`, `task_queue.backend`, `workflow_backend`.
- **T20** `vpipe.composition.container`: `@dataclass(frozen=True) class AppContainer{ settings; engine; session_factory; bus; queue; workflow_engine; registry; resolver_factory: Callable[[TenantContext], ProviderResolver]; uow_factory: Callable[[TenantContext], UnitOfWork] }`; `async def build_container(settings) -> tuple[AppContainer, AsyncExitStack]` (registers `STORAGE_FACTORIES`).
- **T20** `vpipe.composition.workers`: `def build_worker_registry(container) -> dict[str, Worker]`; `async def subscribe_workflow_engine(container) -> list[Subscription]` (registers the whole `PipelineConfig` and subscribes every trigger/result event → `engine.on_event`, group `"wf"`; the engine auto-starts on the trigger — D1).
- **T21** `vpipe.interfaces.api`: `def create_app() -> FastAPI`; dependency `def get_container(...) -> AppContainer`; `POST /movies` (body `{title, source_path, source, language}`, header `X-Tenant-ID`) → `{"movie_id": str}`; `GET /workflows/{workflow_id}` → `WorkflowState` JSON.
- **T13** `vpipe.persistence.outbox`: `class OutboxRelay{ __init__(session_factory, bus, batch=100, logger=...); async def run_once(self) -> int }`; `class OutboxRecordORM` (columns `event_type`, `meta`, `published_at`).
- **T15** `vpipe.persistence.workflow_store.StateMachineWorkflowEngine`: `async def get_state(self, workflow_id: str) -> WorkflowState`; `async def on_event(self, meta: EventMeta, event: DomainEvent) -> None`.
- **T8** `vpipe.core.runner`: `@dataclass class RetryPolicy{ base: timedelta; cap: timedelta }`; `class WorkerRunner{ __init__(worker: Worker, queue: TaskQueue, uow_factory: Callable[[TenantContext], UnitOfWork], resolver: ProviderResolver, clock: Clock, retry: RetryPolicy, logger); async def run_once(self) -> bool }` (binds the leased task's `correlation_id` before `handle` — D3).
- **T14** `vpipe.persistence.task_store.TaskORM` (columns `status`, `worker`, `lease_token`, `lease_expires_at`, `available_at`); `vpipe.core.ports.task_queue.TaskStatus(StrEnum) PENDING/LEASED/SUCCEEDED/FAILED/DEAD`; `TaskQueue.ack(task_id: UUID, lease_token: UUID) -> None`.
- **T5** `vpipe.core.ports.workflow`: `class WorkflowStatus(StrEnum) RUNNING/COMPLETED/FAILED/CANCELED/TERMINATED`; `class WorkflowState(BaseModel){ workflow_id; tenant_id; status; current_step; state; result; error }`. `UnitOfWork` proto: `async __aenter__/__aexit__`, `movies`, `clips`, `add_event(event, meta)`, `commit()`.
- **T10** `vpipe.contexts.movies.domain`: `class MovieStatus(StrEnum) REGISTERED/SCANNED/ANALYZED/FAILED`; `Movie.register(tenant_id, title, source, language, source_path) -> Movie`; `Movie.pull_events() -> list[tuple[DomainEvent, EventMeta]]`. `vpipe.contexts.movies.infrastructure` (MovieORM + `SqlAlchemyMovieRepository` with `get`, `get_by_source_path`, tenant scoping raising `CrossTenantAccess`).
- **T11** `vpipe.contexts.clips.domain.ClipStatus(StrEnum)` (`DISCOVERED` …); `ClipRepository.list_for_movie(movie_id) -> list[Clip]`.
- **T12** `vpipe.contexts.tenants.infrastructure.seed_default_tenant(session) -> Tenant` (idempotent, slug `"default"`).
- **T9** `vpipe.persistence.base.Base` (`Base.metadata` for `create_all`).
- **T2** `vpipe.core.ids`: `MovieId`, `TenantId`, `new_tenant_id()`; `vpipe.core.tenancy.TenantContext{ tenant_id: TenantId }`.
- **T3** `vpipe.core.observability`: `configure_logging(json: bool)`, `get_logger(name) -> BoundLogger`.
- **T19** `vpipe.eventbus.in_memory.InMemoryEventBus` (in-proc synchronous delivery — `publish` runs subscribers, incl. `engine.on_event`, inline).

**Produces (relied on by no later task — T22 is a leaf; but the driver API is stable within this file):**

- `tests/e2e/conftest.py::Platform{ container: AppContainer; tenant; tenant_ctx: TenantContext }`
- `tests/e2e/conftest.py::SliceEnv` with async methods `pump(workflow_id, *, max_iterations=30) -> WorkflowState`, `task_statuses() -> list[TaskStatus]`, `get_movie(movie_id) -> Movie|None`, `list_clips(movie_id) -> list[Clip]`, `outbox_correlations() -> set[str]`, sync helpers `inject_ack_crash(monkeypatch, *, worker: str) -> None`, `crash_fired() -> bool`, and property `headers`.
- Fixtures `platform` and `slice_env` (function-scoped, async).

---

#### Step 1 — Write the failing slice test (RED)

Create `tests/e2e/__init__.py`:

```python
```

(intentionally empty — marks the e2e test package)

Create `tests/e2e/test_slice.py`:

```python
"""End-to-end vertical slice: POST /movies -> pump -> ANALYZED movie + 2 DISCOVERED clips."""
from vpipe.contexts.clips.domain import ClipStatus
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_slice_movie_to_clips_end_to_end(slice_env):
    env = slice_env

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "The Pump",
            "source_path": "library/the-pump.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # workflow reached the terminal Complete with the two clip ids (D4 join)
    assert state.status is WorkflowStatus.COMPLETED, state
    assert len(state.result["clip_ids"]) == 2

    # movie advanced REGISTERED -> SCANNED -> ANALYZED
    movie = await env.get_movie(movie_id)
    assert movie is not None
    assert movie.status is MovieStatus.ANALYZED

    # exactly two clips discovered (spans [10,25] and [60,78] from the stub analysis)
    clips = await env.list_clips(movie_id)
    assert len(clips) == 2
    assert all(c.status is ClipStatus.DISCOVERED for c in clips)

    # every dispatched task succeeded (commit-before-ack, no DLQ)
    statuses = await env.task_statuses()
    assert len(statuses) >= 3  # library_scanner, movie_analysis, clip_discovery
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses

    # D3: exactly ONE correlation_id threads every outbox row of the run
    # (movie.added, movie.scanned, movie.analyzed, 2x clip.discovered).
    correlations = await env.outbox_correlations()
    assert len(correlations) == 1, correlations
```

**Run:**

```bash
pytest tests/e2e/test_slice.py -q
```

**Expected FAIL:** `fixture 'slice_env' not found` (no `conftest.py` yet).

---

#### Step 2 — Write the driver `conftest.py` (GREEN for the slice)

Create `tests/e2e/conftest.py`:

```python
"""In-process e2e driver.

Builds the local-profile AppContainer against a temp SQLite DB + temp storage root,
creates the schema, seeds the default tenant, wires the workflow engine to the
in-memory bus, and exposes a `pump()` helper that drives OutboxRelay -> engine ->
WorkerRunners in a loop until the workflow is terminal and no tasks remain actionable.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, update

# Import every ORM module so Base.metadata knows all tables before create_all().
import vpipe.contexts.clips.infrastructure  # noqa: F401
import vpipe.contexts.movies.infrastructure  # noqa: F401
import vpipe.contexts.tenants.infrastructure  # noqa: F401
import vpipe.persistence.outbox  # noqa: F401
import vpipe.persistence.task_store  # noqa: F401
import vpipe.persistence.workflow_store  # noqa: F401
from vpipe.composition.container import AppContainer, build_container
from vpipe.composition.workers import build_worker_registry, subscribe_workflow_engine
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.clock import SystemClock
from vpipe.core.config import load_settings
from vpipe.core.ids import MovieId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowState, WorkflowStatus
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext
from vpipe.interfaces.api import create_app, get_container
from vpipe.persistence.base import Base
from vpipe.persistence.outbox import OutboxRecordORM, OutboxRelay
from vpipe.persistence.task_store import TaskORM


@dataclass
class Platform:
    """The built container plus the seeded default tenant."""

    container: AppContainer
    tenant: Any  # contexts.tenants.domain.Tenant

    @property
    def tenant_ctx(self) -> TenantContext:
        return TenantContext(tenant_id=self.tenant.id)


@dataclass
class SliceEnv:
    """HTTP client + in-process relay/engine/worker driver over one AppContainer."""

    container: AppContainer
    tenant: Any
    client: AsyncClient
    relay: OutboxRelay
    runners: dict[str, WorkerRunner]
    clock: SystemClock
    logger: Any
    _crash: dict[str, bool] = field(default_factory=lambda: {"fired": False})

    @property
    def tenant_ctx(self) -> TenantContext:
        return TenantContext(tenant_id=self.tenant.id)

    @property
    def headers(self) -> dict[str, str]:
        return {"X-Tenant-ID": str(self.tenant.id)}

    async def _reclaim_stuck(self) -> None:
        """Return LEASED tasks to PENDING (models lease-expiry redelivery after a crash)."""
        async with self.container.session_factory() as session:
            await session.execute(
                update(TaskORM)
                .where(TaskORM.status == TaskStatus.LEASED)
                .values(
                    status=TaskStatus.PENDING,
                    lease_token=None,
                    lease_expires_at=None,
                    available_at=self.clock.now(),
                )
            )
            await session.commit()

    async def _pending_count(self) -> int:
        async with self.container.session_factory() as session:
            result = await session.execute(
                select(func.count())
                .select_from(TaskORM)
                .where(TaskORM.status.in_([TaskStatus.PENDING, TaskStatus.LEASED]))
            )
            return int(result.scalar_one())

    async def pump(self, workflow_id: str, *, max_iterations: int = 30) -> WorkflowState:
        """Drive relay -> engine (in-proc bus, synchronous) -> each worker runner.

        The in-memory bus delivers published events to `engine.on_event` inline during
        `relay.run_once()`, so one iteration is: reclaim stuck leases, publish the outbox
        (advancing the workflow + enqueuing the next task), then let each runner claim +
        process one task. Stops when the workflow is terminal AND no task is actionable.
        """
        engine = self.container.workflow_engine
        state: WorkflowState | None = None
        for _ in range(max_iterations):
            await self._reclaim_stuck()
            await self.relay.run_once()
            for runner in self.runners.values():
                try:
                    await runner.run_once()
                except Exception:  # injected crash between commit and ack; keep pumping
                    self.logger.warning(
                        "runner_crashed_between_commit_and_ack", exc_info=True
                    )
            state = await engine.get_state(workflow_id)
            if state.status is not WorkflowStatus.RUNNING and await self._pending_count() == 0:
                return state
        assert state is not None, "pump ran but workflow was never observable"
        return state

    async def task_statuses(self) -> list[TaskStatus]:
        async with self.container.session_factory() as session:
            result = await session.execute(select(TaskORM.status))
            return list(result.scalars().all())

    async def get_movie(self, movie_id: str):
        async with self.container.uow_factory(self.tenant_ctx) as uow:
            return await uow.movies.get(MovieId(movie_id))

    async def list_clips(self, movie_id: str):
        async with self.container.uow_factory(self.tenant_ctx) as uow:
            return await uow.clips.list_for_movie(MovieId(movie_id))

    async def outbox_correlations(self) -> set[str]:
        """The distinct set of ``meta.correlation_id`` across all outbox rows (D3)."""
        async with self.container.session_factory() as session:
            rows = (await session.execute(select(OutboxRecordORM))).scalars().all()
        return {str(row.meta["correlation_id"]) for row in rows}


@pytest_asyncio.fixture
async def platform(tmp_path):
    """Build a local-profile container on an isolated temp DB + storage root."""
    configure_logging(json=False)
    db_path = tmp_path / "e2e.db"
    root = tmp_path / "storage"
    root.mkdir()

    base = load_settings(profile="local")
    settings = base.model_copy(
        update={
            "database": base.database.model_copy(
                update={"dsn": f"sqlite+aiosqlite:///{db_path}"}
            ),
            "storage": base.storage.model_copy(update={"root": str(root)}),
        }
    )

    container, stack = await build_container(settings)
    async with container.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with container.session_factory() as session:
        tenant = await seed_default_tenant(session)
        await session.commit()

    # D5: subscribe_workflow_engine is `async def` -> MUST be awaited, else the
    # engine is never subscribed and the workflow never advances.
    await subscribe_workflow_engine(container)
    await container.bus.start()
    try:
        yield Platform(container=container, tenant=tenant)
    finally:
        await container.bus.close()
        await stack.aclose()
        await container.engine.dispose()


@pytest_asyncio.fixture
async def slice_env(platform):
    """A SliceEnv: FastAPI test client + relay + one runner per registered worker."""
    container = platform.container
    logger = get_logger("e2e.runner")
    clock = SystemClock()
    retry = RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=30))
    resolver = container.resolver_factory(platform.tenant_ctx)

    runners = {
        name: WorkerRunner(
            worker=worker,
            queue=container.queue,
            uow_factory=container.uow_factory,
            resolver=resolver,
            clock=clock,
            retry=retry,
            logger=logger,
        )
        for name, worker in build_worker_registry(container).items()
    }
    relay = OutboxRelay(container.session_factory, container.bus)

    app = create_app()
    app.dependency_overrides[get_container] = lambda: container
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://e2e") as client:
        yield SliceEnv(
            container=container,
            tenant=platform.tenant,
            client=client,
            relay=relay,
            runners=runners,
            clock=clock,
            logger=logger,
        )
    app.dependency_overrides.clear()
```

**Run:**

```bash
pytest tests/e2e/test_slice.py -q
```

**Expected PASS:** `1 passed`. The slice runs `MovieAdded → library_scanner → movie_analysis → clip_discovery → 2×ClipDiscovered → Complete`; workflow `COMPLETED` with 2 `clip_ids` (via the D4 join on `candidate_spans`), movie `ANALYZED`, all tasks `SUCCEEDED`, and every outbox row shares one `correlation_id` (D3).

**Commit:**

```bash
git add tests/e2e/__init__.py tests/e2e/conftest.py tests/e2e/test_slice.py
git commit -m "test(e2e): in-process relay+engine+worker driver, end-to-end slice, single-correlation assertion"
```

---

#### Step 3 — Write the failing crash-injection test (RED)

Create `tests/e2e/test_crash_injection.py`:

```python
"""Crash between commit and ack must be a no-op on redelivery (processed_tasks dedup)."""
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_crash_between_commit_and_ack_is_idempotent(slice_env, monkeypatch):
    env = slice_env
    # Fail queue.ack exactly once, for the clip_discovery task, AFTER the runner has
    # already committed clips + outbox + processed-marker but BEFORE the ack lands.
    env.inject_ack_crash(monkeypatch, worker="clip_discovery")

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "Crash Test",
            "source_path": "library/crash-test.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=60)

    assert env.crash_fired(), "expected the injected clip_discovery ack crash to fire"
    assert state.status is WorkflowStatus.COMPLETED, state

    # Redelivery hit the dedup path -> EXACTLY two clips, never four.
    clips = await env.list_clips(movie_id)
    assert len(clips) == 2

    # The redelivered clip_discovery task is acked on the dedup path -> all SUCCEEDED.
    statuses = await env.task_statuses()
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses
```

**Run:**

```bash
pytest tests/e2e/test_crash_injection.py -q
```

**Expected FAIL:** `AttributeError: 'SliceEnv' object has no attribute 'inject_ack_crash'`.

---

#### Step 4 — Add crash-injection helpers to `SliceEnv` (GREEN for crash test)

Edit `tests/e2e/conftest.py` — add two methods to `SliceEnv`, immediately after `outbox_correlations` (the `_crash` field already exists on the dataclass from Step 2):

```python
    async def outbox_correlations(self) -> set[str]:
        """The distinct set of ``meta.correlation_id`` across all outbox rows (D3)."""
        async with self.container.session_factory() as session:
            rows = (await session.execute(select(OutboxRecordORM))).scalars().all()
        return {str(row.meta["correlation_id"]) for row in rows}

    def inject_ack_crash(self, monkeypatch, *, worker: str) -> None:
        """Make queue.ack raise once for `worker`'s task, before the ack DB write.

        The runner has already committed state+outbox+marker at ack time, so the crash
        leaves the task LEASED; pump()'s _reclaim_stuck returns it to PENDING and the
        redelivered attempt takes the processed_tasks dedup path (no duplicate effects).
        """
        original = self.container.queue.ack
        container = self.container
        crash = self._crash

        async def flaky(task_id, lease_token):
            if not crash["fired"]:
                async with container.session_factory() as session:
                    row = await session.get(TaskORM, task_id)
                target = row.worker if row is not None else None
                if target == worker:
                    crash["fired"] = True
                    raise RuntimeError(f"injected crash before ack for {worker}")
            return await original(task_id, lease_token)

        monkeypatch.setattr(container.queue, "ack", flaky)

    def crash_fired(self) -> bool:
        return self._crash["fired"]
```

**Run:**

```bash
pytest tests/e2e/test_crash_injection.py -q
```

**Expected PASS:** `1 passed`. The `clip_discovery` ack crashes once; the task is redelivered; `processed_tasks.seen(idempotency_key)` returns `True`; the runner acks without re-running `handle`; exactly 2 clips exist and every task is `SUCCEEDED`.

**Commit:**

```bash
git add tests/e2e/conftest.py tests/e2e/test_crash_injection.py
git commit -m "test(e2e): crash-injection asserts commit-before-ack redelivery is idempotent"
```

---

#### Step 5 — Cross-tenant isolation guard test

Create `tests/e2e/test_cross_tenant.py`:

```python
"""Tenant A's movie must be invisible to tenant B's tenant-scoped repositories."""
from vpipe.contexts.movies.domain import Movie, MovieStatus
from vpipe.core.ids import MovieId, new_tenant_id
from vpipe.core.tenancy import TenantContext


async def test_cross_tenant_movie_isolation(platform):
    a = platform.tenant_ctx
    b = TenantContext(tenant_id=new_tenant_id())

    # Register a movie under tenant A.
    async with platform.container.uow_factory(a) as uow:
        movie = Movie.register(
            tenant_id=a.tenant_id,
            title="A-only",
            source="library",
            language="en",
            source_path="library/a-only.mp4",
        )
        await uow.movies.add(movie)
        for event, meta in movie.pull_events():
            uow.add_event(event, meta)
        await uow.commit()
    movie_id = str(movie.id)

    # Tenant B cannot see it via any scoped read path.
    async with platform.container.uow_factory(b) as uow_b:
        assert await uow_b.movies.get(MovieId(movie_id)) is None
        assert await uow_b.movies.get_by_source_path("library/a-only.mp4") is None
        assert await uow_b.clips.list_for_movie(MovieId(movie_id)) == []

    # Tenant A still sees its own movie.
    async with platform.container.uow_factory(a) as uow_a:
        loaded = await uow_a.movies.get(MovieId(movie_id))
        assert loaded is not None
        assert loaded.title == "A-only"
        assert loaded.status is MovieStatus.REGISTERED
```

**Run:**

```bash
pytest tests/e2e/test_cross_tenant.py -q
```

**Expected PASS:** `1 passed`. This is a regression guard over the central tenant scoping added in T10/T11 (repositories auto-apply `WHERE tenant_id = :t`); it stays green as long as scoping holds. (Sanity check: removing the tenant filter in `SqlAlchemyMovieRepository.get` turns this test red — the isolation assertions bite.)

**Commit:**

```bash
git add tests/e2e/test_cross_tenant.py
git commit -m "test(e2e): cross-tenant isolation guard for scoped repositories"
```

---

#### Step 6 — Full e2e suite verification (all three tiers together)

**Run:**

```bash
pytest tests/e2e/ -q
```

**Expected PASS:** `3 passed` — slice + crash-injection + cross-tenant, proving §8 runs end-to-end under `APP_PROFILE=local` with no Docker (satisfies the §13 DoD line: "the vertical slice runs end-to-end under `APP_PROFILE=local` with no Docker") and that one `correlation_id` threads the run (§10). No commit needed (verification only).


---

### T23: Realistic adapters (Postgres queue, Redis bus, MinIO) + docker

**Goal:** ship the docker-path adapters (`PostgresTaskQueue`, `RedisStreamsEventBus`, `MinioStorageProvider`) so the *same* contract suites from T14/T17 pass against real Postgres/Redis/MinIO, wire them into the composition registry, and add the docker-compose stack. All live tests are gated behind `VPIPE_DOCKER=1`.

---

#### 1. Files

**Create**
- `src/vpipe/persistence/task_store_postgres.py` — `PostgresTaskQueue`
- `src/vpipe/eventbus/redis_streams.py` — `RedisStreamsEventBus`
- `src/vpipe/plugins/storage_minio.py` — `MinioStorageProvider` + `MinioStorageFactory` + `MinioConfig`
- `docker-compose.yml` — postgres + redis + minio

> **`config/docker.yaml` is owned and created by T20** (flat `storage.*` knobs, `event_bus.backend`/`event_bus.url`, `task_queue.backend: postgres`, `database.dsn`). T23 does NOT create it — the docker-profile knobs come from T20's `config/docker.yaml`, and the gated tests below take live connection details from env vars (`VPIPE_POSTGRES_DSN`, `VPIPE_REDIS_URL`, `VPIPE_MINIO_*`).

**Modify**
- `src/vpipe/composition/registry.py` — add `"postgres"`/`"redis"` adapter entries and `MinioStorageFactory` to `STORAGE_FACTORIES`

**Test**
- `tests/integration/test_docker_adapters.py` — registry-membership test (ungated) + Postgres queue contract, MinIO storage contract, Redis bus competing/broadcast, and a concurrent workflow double-delivery test (all gated on `VPIPE_DOCKER=1`)

---

#### 2. Interfaces

**Consumes (verbatim from named ledger tasks):**

From **T4** `core/ports/task_queue.py`:
```python
class TaskStatus(StrEnum):
    PENDING = "pending"; LEASED = "leased"; SUCCEEDED = "succeeded"; FAILED = "failed"; DEAD = "dead"

class TaskSpec(BaseModel):
    tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None = None; payload: dict = {}; priority: int = 0
    max_retries: int = 5; available_at: datetime | None = None; idempotency_key: str | None = None

class LeasedTask(BaseModel):
    id: UUID; tenant_id: UUID; worker: str; entity_type: str; entity_id: str
    workflow_id: str | None; payload: dict; attempt: int; max_retries: int
    idempotency_key: str; lease_token: UUID; lease_expires_at: datetime

class TaskQueue(ABC):
    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: "UnitOfWork | None" = None) -> UUID: ...
    @abstractmethod
    async def dequeue(self, worker: str, *, lease: timedelta, max_tasks: int = 1) -> list[LeasedTask]: ...
    @abstractmethod
    async def ack(self, task_id: UUID, lease_token: UUID) -> None: ...
    @abstractmethod
    async def nack(self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None) -> None: ...
    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None: ...
```

From **T14** `persistence/task_store.py`: `TaskORM`, `ProcessedTaskORM` (columns: `id, tenant_id, workflow_id, worker, entity_type, entity_id, priority, attempt, max_retries, status, idempotency_key, available_at, lease_token, lease_expires_at, payload, last_error`; `UniqueConstraint(tenant_id, idempotency_key)`), and the reusable suite `async def taskqueue_contract_tests(make_queue)` in `tests/integration/_taskqueue_contract.py` (where `make_queue` is an async zero-arg factory returning a ready, empty `TaskQueue`).

From **T15** `persistence/workflow_store.py`: `StateMachineWorkflowEngine(session_factory, queue, clock, logger=None)` with `register(name, reducer)`, `async start(...)`, `async on_event(meta, event)`; the ORMs `WorkflowInstanceORM` (PK `workflow_id`, `version` col) and `ProcessedAdvanceORM` (composite PK `(workflow_id, causation_event_id)`). `on_event` takes the instance row `SELECT ... FOR UPDATE`, dedups on `(workflow_id, meta.event_id)`, and dispatches follow-up tasks on the SAME session — used by the concurrent double-delivery test below.

From **T4** `core/ports/event_bus.py`:
```python
EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]
class Subscription(Protocol):
    async def unsubscribe(self) -> None: ...
class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None: ...
    @abstractmethod
    async def subscribe(self, event_type: str, handler: EventHandler, *, group: str = "default") -> Subscription: ...
    async def start(self) -> None: ...
    async def close(self) -> None: ...
```

From **T6** `core/ports/storage.py` + `core/ports/plugins.py`:
```python
@dataclass(frozen=True, slots=True)
class ObjectRef: bucket: str; key: str
@dataclass(frozen=True, slots=True)
class ObjectStat: size: int; etag: str; content_type: str | None
class StorageProvider(ABC):
    @abstractmethod
    async def put(self, ref: ObjectRef, data: AsyncIterator[bytes] | bytes, *, content_type: str | None = None) -> ObjectStat: ...
    @abstractmethod
    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]: ...
    @abstractmethod
    async def stat(self, ref: ObjectRef) -> ObjectStat: ...
    @abstractmethod
    async def exists(self, ref: ObjectRef) -> bool: ...
    @abstractmethod
    async def delete(self, ref: ObjectRef) -> None: ...
    @abstractmethod
    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str: ...
class ProviderKind(StrEnum):
    STORAGE = "storage"; LLM = "llm"; STT = "stt"; VIDEO = "video"; PUBLISHING = "publishing"; MUSIC = "music"
class PluginFactory(ABC):
    kind: ClassVar[ProviderKind]; name: ClassVar[str]; config_model: ClassVar[type[BaseModel]]
    @abstractmethod
    def create(self, config: BaseModel) -> object: ...
```

From **T17** `tests/integration/_storage_contract.py`: `async def storage_contract_tests(make_provider)` where `make_provider` is a sync zero-arg factory returning a `StorageProvider` (same shape T17's local-FS test calls).

From **T2**: `SystemClock` (`core/clock.py`), `Clock` protocol, `TenantContext`/`TenantId` (`core/tenancy.py`, `core/ids.py`), `InvariantViolation` (`core/errors.py`).
From **T3**: `DomainEvent`, `EventMeta`, `event_from(type: str, payload: dict) -> DomainEvent` (`core/events.py`), `get_logger` (`core/observability.py`).
From **T9**: `Base` (`persistence/base.py`), `create_engine`, `create_session_factory` (`persistence/engine.py`).
From **T20**: `Settings` with `event_bus.url: str | None` (T20 adds this field alongside `event_bus.backend`) — the `"redis"` adapter reads `settings.event_bus.url`.

**Produces (other tasks / T20 registry rely on these):**
```python
# task_store_postgres.py
class PostgresTaskQueue(TaskQueue):
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None: ...
    # dequeue claims via SELECT ... FOR UPDATE SKIP LOCKED + per-task fencing lease_token

# redis_streams.py
class RedisStreamsEventBus(EventBus):
    def __init__(self, url: str, *, clock: Clock, block_ms: int = 1000, reclaim_min_idle_ms: int = 30000) -> None: ...

# storage_minio.py
class MinioConfig(BaseModel):
    endpoint: str; access_key: str; secret_key: str; secure: bool = False; region: str | None = None
class MinioStorageProvider(StorageProvider): ...
class MinioStorageFactory(PluginFactory):   # kind=STORAGE, name="minio", config_model=MinioConfig
    ...
```

---

#### 3. Steps

##### Cycle A — docker stack

**Step A1 — write `docker-compose.yml`.**
```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: vpipe
      POSTGRES_PASSWORD: vpipe
      POSTGRES_DB: vpipe
    ports: ["5432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U vpipe"]
      interval: 3s
      timeout: 3s
      retries: 10
  redis:
    image: redis:7
    ports: ["6379:6379"]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 3s
      timeout: 3s
      retries: 10
  minio:
    image: minio/minio:latest
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    ports: ["9000:9000", "9001:9001"]
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 3s
      timeout: 3s
      retries: 10
```

**Step A2 — validate the compose file.**
Run: `docker compose config -q`
Expected: exits 0, no output (schema valid). If `docker` is unavailable in CI, this step is skipped by the operator; the file is still committed.

> The docker-profile knobs (postgres DSN, `event_bus.backend: redis` + `event_bus.url`, `task_queue.backend: postgres`, `storage.provider: minio` + flat `storage.*`) live in **T20's `config/docker.yaml`** — T23 does not write that file. This avoids the two-owners config drift; T23 supplies only the adapters those knobs select plus `MinioConfig`.

**Step A3 — commit.**
```
git add docker-compose.yml
git commit -m "chore: add docker-compose stack (postgres + redis + minio)"
```

---

##### Cycle B — PostgresTaskQueue (reuses T14 contract suite)

**Step B1 — write the failing gated test (append to `tests/integration/test_docker_adapters.py`).**
```python
"""Docker-gated integration tests for the realistic adapters (Postgres/Redis/MinIO).

All live tests require the docker-compose stack (`docker compose up -d`) and are
skipped unless VPIPE_DOCKER=1.
"""
from __future__ import annotations

import asyncio
import os
import uuid

import pytest
from sqlalchemy import text

from vpipe.core.clock import SystemClock
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.persistence.engine import create_engine, create_session_factory

DOCKER = pytest.mark.skipif(
    os.getenv("VPIPE_DOCKER") != "1",
    reason="requires docker services (set VPIPE_DOCKER=1 and `docker compose up -d`)",
)

PG_DSN = os.getenv("VPIPE_POSTGRES_DSN", "postgresql+asyncpg://vpipe:vpipe@localhost:5432/vpipe")
REDIS_URL = os.getenv("VPIPE_REDIS_URL", "redis://localhost:6379/0")
MINIO_ENDPOINT = os.getenv("VPIPE_MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS = os.getenv("VPIPE_MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.getenv("VPIPE_MINIO_SECRET_KEY", "minioadmin")


@DOCKER
async def test_postgres_taskqueue_contract() -> None:
    from tests.integration._taskqueue_contract import taskqueue_contract_tests
    from vpipe.persistence.base import Base
    from vpipe.persistence.task_store import ProcessedTaskORM, TaskORM
    from vpipe.persistence.task_store_postgres import PostgresTaskQueue

    engine = create_engine(PG_DSN)
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c, tables=[TaskORM.__table__, ProcessedTaskORM.__table__]
            )
        )
    session_factory = create_session_factory(engine)

    async def make_queue() -> TaskQueue:
        async with session_factory() as session:
            async with session.begin():
                await session.execute(
                    text("TRUNCATE tasks, processed_tasks RESTART IDENTITY CASCADE")
                )
        return PostgresTaskQueue(session_factory, SystemClock())

    try:
        await taskqueue_contract_tests(make_queue)
    finally:
        await engine.dispose()
```
Run: `VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_postgres_taskqueue_contract -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.persistence.task_store_postgres'` at import time (collection error).

**Step B2 — implement `src/vpipe/persistence/task_store_postgres.py`.**
```python
"""Postgres TaskQueue adapter.

Same behaviour and contract as the SQLite queue (T14); the only difference is the
claim strategy: ``SELECT ... FOR UPDATE SKIP LOCKED`` lets many concurrent workers
dequeue disjoint tasks without blocking. Each claimed task gets its own fencing
``lease_token`` so an ack/nack from an expired-and-reclaimed lease is rejected.
"""
from __future__ import annotations

from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.core.clock import Clock
from vpipe.core.errors import InvariantViolation
from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus
from vpipe.persistence.task_store import TaskORM

_logger = get_logger(__name__)


def _to_leased(row: TaskORM) -> LeasedTask:
    """Map a leased ORM row to the port DTO. Requires lease fields to be set."""
    assert row.lease_token is not None and row.lease_expires_at is not None
    return LeasedTask(
        id=row.id,
        tenant_id=row.tenant_id,
        worker=row.worker,
        entity_type=row.entity_type,
        entity_id=row.entity_id,
        workflow_id=row.workflow_id,
        correlation_id=row.correlation_id,
        payload=row.payload,
        attempt=row.attempt,
        max_retries=row.max_retries,
        idempotency_key=row.idempotency_key,
        lease_token=row.lease_token,
        lease_expires_at=row.lease_expires_at,
    )


class PostgresTaskQueue(TaskQueue):
    """Durable leased-task queue backed by Postgres (SKIP LOCKED claim)."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def enqueue(self, spec: TaskSpec, *, uow: "object | None" = None) -> UUID:
        task_id = uuid4()
        idem = spec.idempotency_key or str(task_id)
        now = self._clock.now()
        values = dict(
            id=task_id,
            tenant_id=spec.tenant_id,
            workflow_id=spec.workflow_id,
            correlation_id=spec.correlation_id or current_correlation() or new_correlation(),  # D3
            worker=spec.worker,
            entity_type=spec.entity_type,
            entity_id=spec.entity_id,
            priority=spec.priority,
            attempt=0,
            max_retries=spec.max_retries,
            status=TaskStatus.PENDING,
            idempotency_key=idem,
            available_at=spec.available_at or now,
            lease_token=None,
            lease_expires_at=None,
            payload=spec.payload,
            last_error=None,
        )
        if uow is not None:
            # Join the caller's transaction (follow-ups + state commit atomically).
            session = uow.session  # type: ignore[attr-defined]
            return await self._insert(session, values, spec.tenant_id, idem)
        async with self._session_factory() as session:
            async with session.begin():
                result = await self._insert(session, values, spec.tenant_id, idem)
            return result

    async def _insert(self, session: AsyncSession, values: dict, tenant_id: UUID, idem: str) -> UUID:
        stmt = (
            pg_insert(TaskORM)
            .values(**values)
            .on_conflict_do_nothing(
                index_elements=[TaskORM.tenant_id, TaskORM.idempotency_key]
            )
            .returning(TaskORM.id)
        )
        inserted = (await session.execute(stmt)).scalar_one_or_none()
        if inserted is not None:
            return inserted
        # Duplicate idempotency_key: enqueue is a no-op; return the existing task id.
        existing = await session.execute(
            select(TaskORM.id).where(
                TaskORM.tenant_id == tenant_id,
                TaskORM.idempotency_key == idem,
            )
        )
        return existing.scalar_one()

    async def dequeue(
        self, worker: str, *, lease: timedelta, max_tasks: int = 1
    ) -> list[LeasedTask]:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                # 1) Reclaim expired leases back to PENDING (attempt already spent).
                await session.execute(
                    update(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.LEASED,
                        TaskORM.lease_expires_at < now,
                    )
                    .values(
                        status=TaskStatus.PENDING,
                        attempt=TaskORM.attempt + 1,
                        lease_token=None,
                        lease_expires_at=None,
                    )
                )
                # 2) Claim PENDING rows, skipping any locked by a concurrent worker.
                claim = (
                    select(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.PENDING,
                        TaskORM.available_at <= now,
                    )
                    .order_by(TaskORM.priority.desc(), TaskORM.available_at.asc())
                    .limit(max_tasks)
                    .with_for_update(skip_locked=True)
                )
                rows = (await session.execute(claim)).scalars().all()
                leased: list[LeasedTask] = []
                for row in rows:
                    row.status = TaskStatus.LEASED
                    row.lease_token = uuid4()
                    row.lease_expires_at = now + lease
                    leased.append(_to_leased(row))
                if leased:
                    _logger.info(
                        "taskqueue.dequeued", worker=worker, count=len(leased)
                    )
                return leased

    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"ack rejected: stale or missing lease for task {task_id}"
                    )
                row.status = TaskStatus.SUCCEEDED
                row.lease_token = None
                row.lease_expires_at = None

    async def nack(
        self,
        task_id: UUID,
        lease_token: UUID,
        *,
        error: str,
        retry_in: timedelta | None,
    ) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"nack rejected: stale or missing lease for task {task_id}"
                    )
                row.last_error = error
                row.lease_token = None
                row.lease_expires_at = None
                if retry_in is None and row.attempt >= row.max_retries:
                    row.status = TaskStatus.DEAD
                    _logger.warning(
                        "task.dead_lettered",
                        task_id=str(task_id),
                        worker=row.worker,
                        attempts=row.attempt,
                        last_error=error,
                    )
                else:
                    row.status = TaskStatus.PENDING
                    row.attempt = row.attempt + 1
                    row.available_at = now + (retry_in or timedelta(0))

    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"extend_lease rejected: stale lease for task {task_id}"
                    )
                row.lease_expires_at = now + by
```

**Step B3 — run it (requires stack up).**
```
docker compose up -d postgres
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_postgres_taskqueue_contract -q
```
Expected: `1 passed` — the shared `taskqueue_contract_tests` (enqueue/dequeue/lease-reclaim/fencing/dedup/DLQ) passes against Postgres.

**Step B4 — commit.**
```
git add src/vpipe/persistence/task_store_postgres.py tests/integration/test_docker_adapters.py
git commit -m "feat: PostgresTaskQueue adapter with SKIP LOCKED claim passing the shared contract"
```

---

##### Cycle C — MinioStorageProvider (reuses T17 contract suite)

**Step C1 — add the failing gated test (append to `tests/integration/test_docker_adapters.py`).**
```python
@DOCKER
async def test_minio_storage_contract() -> None:
    from tests.integration._storage_contract import storage_contract_tests
    from vpipe.plugins.storage_minio import MinioConfig, MinioStorageProvider

    def make_provider():
        return MinioStorageProvider(
            MinioConfig(
                endpoint=MINIO_ENDPOINT,
                access_key=MINIO_ACCESS,
                secret_key=MINIO_SECRET,
                secure=False,
            )
        )

    await storage_contract_tests(make_provider)
```
Run: `VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_minio_storage_contract -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.plugins.storage_minio'`.

**Step C2 — implement `src/vpipe/plugins/storage_minio.py`.**
```python
"""MinIO / S3-compatible StorageProvider adapter.

The ``minio`` client is synchronous, so every blocking call is offloaded with
``asyncio.to_thread`` to keep the port's async contract. ``put``/``get`` stream so
large media never fully materialises in memory beyond a single chunk on read.
"""
from __future__ import annotations

import asyncio
import io
from collections.abc import AsyncIterator
from datetime import timedelta

from minio import Minio
from minio.error import S3Error
from pydantic import BaseModel

from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider

_logger = get_logger(__name__)
_CHUNK = 32 * 1024


class MinioConfig(BaseModel):
    """Connection config for a MinIO / S3 endpoint."""

    endpoint: str
    access_key: str
    secret_key: str
    secure: bool = False
    region: str | None = None


async def _collect(data: AsyncIterator[bytes] | bytes) -> bytes:
    """Materialise a bytes payload from either raw bytes or an async byte stream."""
    if isinstance(data, (bytes, bytearray)):
        return bytes(data)
    buf = bytearray()
    async for chunk in data:
        buf.extend(chunk)
    return bytes(buf)


class MinioStorageProvider(StorageProvider):
    """StorageProvider over a MinIO/S3 bucket. Buckets are created on demand."""

    def __init__(self, config: MinioConfig) -> None:
        self._config = config
        self._client = Minio(
            config.endpoint,
            access_key=config.access_key,
            secret_key=config.secret_key,
            secure=config.secure,
            region=config.region,
        )

    async def _ensure_bucket(self, bucket: str) -> None:
        exists = await asyncio.to_thread(self._client.bucket_exists, bucket)
        if not exists:
            await asyncio.to_thread(self._client.make_bucket, bucket)

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        await self._ensure_bucket(ref.bucket)
        payload = await _collect(data)
        ctype = content_type or "application/octet-stream"
        result = await asyncio.to_thread(
            self._client.put_object,
            ref.bucket,
            ref.key,
            io.BytesIO(payload),
            len(payload),
            ctype,
        )
        _logger.info("storage.put", bucket=ref.bucket, key=ref.key, size=len(payload))
        return ObjectStat(size=len(payload), etag=result.etag, content_type=ctype)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        response = await asyncio.to_thread(self._client.get_object, ref.bucket, ref.key)
        try:
            stream = response.stream(_CHUNK)
            while True:
                chunk = await asyncio.to_thread(next, stream, None)
                if chunk is None:
                    break
                yield chunk
        finally:
            await asyncio.to_thread(response.close)
            await asyncio.to_thread(response.release_conn)

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        st = await asyncio.to_thread(self._client.stat_object, ref.bucket, ref.key)
        return ObjectStat(size=st.size, etag=st.etag, content_type=st.content_type)

    async def exists(self, ref: ObjectRef) -> bool:
        try:
            await asyncio.to_thread(self._client.stat_object, ref.bucket, ref.key)
            return True
        except S3Error as exc:
            if exc.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
                return False
            raise

    async def delete(self, ref: ObjectRef) -> None:
        await asyncio.to_thread(self._client.remove_object, ref.bucket, ref.key)

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        return await asyncio.to_thread(
            self._client.presigned_get_object,
            ref.bucket,
            ref.key,
            expires=timedelta(seconds=expires_s),
        )


class MinioStorageFactory(PluginFactory):
    """Factory registering the MinIO storage provider under (STORAGE, "minio")."""

    kind = ProviderKind.STORAGE
    name = "minio"
    config_model = MinioConfig

    def create(self, config: BaseModel) -> object:
        assert isinstance(config, MinioConfig)
        return MinioStorageProvider(config)
```

**Step C3 — run it.**
```
docker compose up -d minio
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_minio_storage_contract -q
```
Expected: `1 passed` — put/get/stat/exists/delete/presign roundtrip (incl. streaming bytes) passes against MinIO.

**Step C4 — commit.**
```
git add src/vpipe/plugins/storage_minio.py tests/integration/test_docker_adapters.py
git commit -m "feat: MinioStorageProvider + factory passing the shared storage contract"
```

---

##### Cycle D — RedisStreamsEventBus (competing + broadcast)

**Step D1 — add the failing gated test (append to `tests/integration/test_docker_adapters.py`).**
```python
async def _wait_for(predicate, *, timeout: float = 5.0) -> None:
    """Poll ``predicate`` until true or timeout (async, no busy loop)."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not met within timeout")


@DOCKER
async def test_redis_bus_competing_and_broadcast() -> None:
    from vpipe.contexts.movies.integration import MovieAdded
    from vpipe.core.events import EventMeta
    from vpipe.eventbus.redis_streams import RedisStreamsEventBus

    # Unique event_type per run so consumer groups start from an empty stream.
    suffix = uuid.uuid4().hex[:8]
    event_type = f"movie.added.{suffix}"

    # Register a throwaway event class under the unique type for round-trip decode.
    from vpipe.core.events import EVENT_REGISTRY

    class _TestEvt(MovieAdded):
        event_type = event_type  # type: ignore[assignment]

    EVENT_REGISTRY[event_type] = _TestEvt

    bus = RedisStreamsEventBus(REDIS_URL, clock=SystemClock())
    group_a1: list[str] = []
    group_a2: list[str] = []
    group_b: list[str] = []

    async def h_a1(meta: EventMeta, ev) -> None:
        group_a1.append(ev.movie_id)

    async def h_a2(meta: EventMeta, ev) -> None:
        group_a2.append(ev.movie_id)

    async def h_b(meta: EventMeta, ev) -> None:
        group_b.append(ev.movie_id)

    await bus.subscribe(event_type, h_a1, group="A")
    await bus.subscribe(event_type, h_a2, group="A")   # competing consumer in A
    await bus.subscribe(event_type, h_b, group="B")     # broadcast group
    await bus.start()
    try:
        tenant = uuid.uuid4()
        for _ in range(6):
            mid = str(uuid.uuid4())
            ev = _TestEvt(
                movie_id=mid,
                source_path=f"/m/{mid}.mp4",
                source="upload",
                language="en",
                title="t",
            )
            meta = EventMeta(
                event_type=event_type,
                occurred_at=SystemClock().now(),
                tenant_id=tenant,
                correlation_id=uuid.uuid4(),
                producer="test",
            )
            await bus.publish(ev, meta=meta)

        # Group A: competing -> union == 6, no message delivered twice within the group.
        await _wait_for(lambda: len(group_a1) + len(group_a2) == 6)
        # Group B: broadcast -> receives all 6 independently.
        await _wait_for(lambda: len(group_b) == 6)
    finally:
        await bus.close()

    assert len(group_a1) + len(group_a2) == 6
    assert len(set(group_a1) & set(group_a2)) == 0   # no double-delivery in one group
    assert len(group_b) == 6
```
Run: `VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_redis_bus_competing_and_broadcast -q`
Expected FAIL: `ModuleNotFoundError: No module named 'vpipe.eventbus.redis_streams'`.

**Step D2 — implement `src/vpipe/eventbus/redis_streams.py`.**
```python
"""Redis Streams EventBus adapter.

One stream per event_type. A consumer *group* gives competing consumers (same
group splits the work); distinct groups each get their own copy (broadcast).
Delivery is at-least-once: handlers must dedupe on ``meta.event_id``. Unacked
messages left by a crashed consumer are reclaimed via ``XAUTOCLAIM``.
"""
from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from vpipe.core.clock import Clock
from vpipe.core.events import DomainEvent, EventMeta, event_from
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus, EventHandler

_logger = get_logger(__name__)
_STREAM_PREFIX = "vpipe:events:"


def _stream_key(event_type: str) -> str:
    return f"{_STREAM_PREFIX}{event_type}"


class _Consumer:
    """One (stream, group, consumer-name, handler) delivery loop registration."""

    __slots__ = ("key", "group", "consumer", "handler", "event_type")

    def __init__(self, key: str, group: str, consumer: str, handler: EventHandler, event_type: str) -> None:
        self.key = key
        self.group = group
        self.consumer = consumer
        self.handler = handler
        self.event_type = event_type


class _RedisSubscription:
    """Subscription handle: unsubscribe cancels this consumer's loop."""

    def __init__(self, bus: "RedisStreamsEventBus", consumer: _Consumer) -> None:
        self._bus = bus
        self._consumer = consumer

    async def unsubscribe(self) -> None:
        await self._bus._cancel_consumer(self._consumer)


class RedisStreamsEventBus(EventBus):
    """EventBus backed by Redis Streams + consumer groups."""

    def __init__(
        self,
        url: str,
        *,
        clock: Clock,
        block_ms: int = 1000,
        reclaim_min_idle_ms: int = 30000,
    ) -> None:
        self._redis: Redis = Redis.from_url(url, decode_responses=True)
        self._clock = clock
        self._block_ms = block_ms
        self._reclaim_min_idle_ms = reclaim_min_idle_ms
        self._consumers: list[_Consumer] = []
        self._tasks: dict[_Consumer, asyncio.Task] = {}
        self._running = False
        self._counter = 0

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        key = _stream_key(meta.event_type)
        await self._redis.xadd(
            key,
            {
                "event_type": meta.event_type,
                "meta": meta.model_dump_json(),
                "event": event.model_dump_json(),
            },
        )
        _logger.info("bus.published", event_type=meta.event_type, event_id=str(meta.event_id))

    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> _RedisSubscription:
        key = _stream_key(event_type)
        try:
            await self._redis.xgroup_create(key, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._counter += 1
        consumer = _Consumer(
            key=key,
            group=group,
            consumer=f"{group}-c{self._counter}",
            handler=handler,
            event_type=event_type,
        )
        self._consumers.append(consumer)
        if self._running:
            self._tasks[consumer] = asyncio.create_task(self._consume(consumer))
        return _RedisSubscription(self, consumer)

    async def start(self) -> None:
        self._running = True
        for consumer in self._consumers:
            if consumer not in self._tasks:
                self._tasks[consumer] = asyncio.create_task(self._consume(consumer))

    async def close(self) -> None:
        self._running = False
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        await self._redis.aclose()

    async def _cancel_consumer(self, consumer: _Consumer) -> None:
        task = self._tasks.pop(consumer, None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if consumer in self._consumers:
            self._consumers.remove(consumer)

    async def _consume(self, consumer: _Consumer) -> None:
        while self._running:
            try:
                await self._reclaim(consumer)
                resp = await self._redis.xreadgroup(
                    consumer.group,
                    consumer.consumer,
                    {consumer.key: ">"},
                    count=10,
                    block=self._block_ms,
                )
                if not resp:
                    continue
                for _stream, messages in resp:
                    for msg_id, fields in messages:
                        await self._dispatch(consumer, msg_id, fields)
            except asyncio.CancelledError:
                raise
            except Exception:
                _logger.exception("bus.consume_error", group=consumer.group, key=consumer.key)
                await asyncio.sleep(0.1)

    async def _reclaim(self, consumer: _Consumer) -> None:
        try:
            _cursor, claimed, _deleted = await self._redis.xautoclaim(
                consumer.key,
                consumer.group,
                consumer.consumer,
                min_idle_time=self._reclaim_min_idle_ms,
                count=10,
            )
        except ResponseError:
            return
        for msg_id, fields in claimed:
            if fields:
                await self._dispatch(consumer, msg_id, fields)

    async def _dispatch(self, consumer: _Consumer, msg_id: str, fields: dict) -> None:
        try:
            meta = EventMeta.model_validate_json(fields["meta"])
            event = event_from(fields["event_type"], json.loads(fields["event"]))
            await consumer.handler(meta, event)
            await self._redis.xack(consumer.key, consumer.group, msg_id)
        except Exception:
            # Leave unacked; XAUTOCLAIM will redeliver after min-idle. At-least-once.
            _logger.exception(
                "bus.dispatch_error", group=consumer.group, msg_id=msg_id
            )
```

**Step D3 — run it.**
```
docker compose up -d redis
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_redis_bus_competing_and_broadcast -q
```
Expected: `1 passed` — same-group consumers split the 6 messages with no overlap; the broadcast group receives all 6.

**Step D4 — commit.**
```
git add src/vpipe/eventbus/redis_streams.py tests/integration/test_docker_adapters.py
git commit -m "feat: RedisStreamsEventBus adapter with competing + broadcast delivery and reclaim"
```

---

##### Cycle E — wire the adapters into the composition registry

**Step E1 — add the ungated registry-membership test (append to `tests/integration/test_docker_adapters.py`).**
```python
def test_registry_exposes_docker_adapters() -> None:
    """Registry tables gain postgres/redis/minio entries (no live services needed)."""
    from vpipe.composition.registry import (
        EVENT_BUS_ADAPTERS,
        STORAGE_FACTORIES,
        TASK_QUEUE_ADAPTERS,
    )
    from vpipe.plugins.storage_minio import MinioStorageFactory

    assert "postgres" in TASK_QUEUE_ADAPTERS
    assert "redis" in EVENT_BUS_ADAPTERS
    assert any(isinstance(f, MinioStorageFactory) for f in STORAGE_FACTORIES)
```
Run: `python -m pytest tests/integration/test_docker_adapters.py::test_registry_exposes_docker_adapters -q`
Expected FAIL: `AssertionError: assert 'postgres' in TASK_QUEUE_ADAPTERS` (registry currently only holds the local adapters from T20).

**Step E2 — extend `src/vpipe/composition/registry.py`.**
Add the realistic-adapter imports at the top (alongside the existing local-adapter imports):
```python
from vpipe.eventbus.redis_streams import RedisStreamsEventBus
from vpipe.persistence.task_store_postgres import PostgresTaskQueue
from vpipe.plugins.storage_minio import MinioStorageFactory
```
Add the `"redis"` entry to `EVENT_BUS_ADAPTERS` (mirroring the existing `"memory"` entry's `Callable[[Settings], EventBus]` shape). It reads `settings.event_bus.url` (T20's `EventBusSettings` provides the `url: str | None` field, set in T20's `config/docker.yaml`):
```python
EVENT_BUS_ADAPTERS["redis"] = lambda settings: RedisStreamsEventBus(
    settings.event_bus.url, clock=SystemClock()
)
```
Add the `"postgres"` entry to `TASK_QUEUE_ADAPTERS`, mirroring the arity of the existing `"sqlite"` entry. T20's `TASK_QUEUE_ADAPTERS` type is `Callable[[Settings, async_sessionmaker[AsyncSession], Clock], TaskQueue]` and `build_container` invokes it as `(settings, session_factory, clock)` — so the lambda MUST take THREE positional params (the same three the sqlite `_build_sqlite_queue` receives), even though `PostgresTaskQueue` only needs `session_factory` + `clock`:
```python
TASK_QUEUE_ADAPTERS["postgres"] = lambda settings, session_factory, clock: PostgresTaskQueue(
    session_factory, clock
)
```
Append the MinIO factory to `STORAGE_FACTORIES`:
```python
STORAGE_FACTORIES.append(MinioStorageFactory())
```
(`SystemClock` is already imported by T20's registry; if not, add `from vpipe.core.clock import SystemClock`.)

**Step E3 — run the ungated test.**
```
python -m pytest tests/integration/test_docker_adapters.py::test_registry_exposes_docker_adapters -q
```
Expected: `1 passed`.

**Step E4 — verify the whole module collects and the ungated test stays green while gated tests skip.**
```
python -m pytest tests/integration/test_docker_adapters.py -q
```
Expected: `1 passed, 4 skipped` (the four docker-gated tests skip because `VPIPE_DOCKER` is unset), no collection errors.

**Step E5 — verify import-linter contracts still hold (concrete adapters named only in `composition/`).**
```
lint-imports
```
Expected: `Contracts: N kept, 0 broken` — `registry.py` (in `composition/`) is the only place naming `PostgresTaskQueue`/`RedisStreamsEventBus`/`MinioStorageFactory`.

**Step E6 — commit.**
```
git add src/vpipe/composition/registry.py tests/integration/test_docker_adapters.py
git commit -m "feat: register postgres/redis/minio adapters in the composition registry"
```

---

##### Cycle F — concurrent double-delivery advances the workflow exactly once (Postgres)

Spec §10 requires proving *no double-advance under CONCURRENT double-delivery* — the row lock (`SELECT ... FOR UPDATE`) plus the `(workflow_id, causation_event_id)` dedup marker must hold even when two deliveries race. T15's own `test_advance_and_dedup` only delivers the duplicate sequentially; this docker-gated test fires two truly concurrent `on_event` calls carrying the SAME `meta.event_id` against real Postgres.

**Step F1 — add the failing gated test (append to `tests/integration/test_docker_adapters.py`).**
```python
@DOCKER
async def test_concurrent_double_delivery_advances_once() -> None:
    """Two concurrent deliveries of the SAME causation event advance the workflow
    exactly once: `version` bumps once and exactly one follow-up task is enqueued
    (FOR UPDATE row lock + (workflow_id, causation_event_id) dedup marker)."""
    from datetime import datetime, timezone

    from sqlalchemy import func, select

    from vpipe.core.events import DomainEvent, EventMeta
    from vpipe.core.ports.task_queue import TaskSpec
    from vpipe.core.ports.workflow import DispatchTask
    from vpipe.persistence.base import Base
    from vpipe.persistence.task_store import ProcessedTaskORM, TaskORM
    from vpipe.persistence.task_store_postgres import PostgresTaskQueue
    from vpipe.persistence.workflow_store import (
        ProcessedAdvanceORM,
        StateMachineWorkflowEngine,
        WorkflowInstanceORM,
    )

    class _Stage1Done(DomainEvent):
        event_type = "stage1.done"
        movie_id: str

    engine = create_engine(PG_DSN)
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c,
                tables=[
                    TaskORM.__table__,
                    ProcessedTaskORM.__table__,
                    WorkflowInstanceORM.__table__,
                    ProcessedAdvanceORM.__table__,
                ],
            )
        )
    session_factory = create_session_factory(engine)
    async with session_factory() as s:
        async with s.begin():
            await s.execute(
                text(
                    "TRUNCATE tasks, processed_tasks, workflow_instances, "
                    "processed_advances RESTART IDENTITY CASCADE"
                )
            )

    clock = SystemClock()
    queue = PostgresTaskQueue(session_factory, clock)
    wf_engine = StateMachineWorkflowEngine(session_factory, queue, clock)

    movie_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    workflow_id = f"movie:{movie_id}"

    def reducer(state: dict, event_type: str, payload: dict):
        # Advance exactly once on the first stage1.done; ignore anything else.
        if event_type == "stage1.done" and not state.get("advanced"):
            state["advanced"] = True
            return [
                DispatchTask(
                    spec=TaskSpec(
                        tenant_id=tenant_id,
                        worker="w2",
                        entity_type="movie",
                        entity_id=str(movie_id),
                        workflow_id=workflow_id,
                    )
                )
            ]
        return []

    wf_engine.register("wf", reducer)
    await wf_engine.start("wf", {}, workflow_id=workflow_id, tenant_id=tenant_id)

    # Same causation event_id on BOTH deliveries -> the dedup key is identical.
    event_id = uuid.uuid4()

    def _meta() -> EventMeta:
        return EventMeta(
            event_id=event_id,
            event_type="stage1.done",
            occurred_at=datetime.now(timezone.utc),
            tenant_id=tenant_id,
            correlation_id=uuid.uuid4(),
            producer="test",
            aggregate_id=movie_id,
        )

    try:
        # Fire the two deliveries concurrently; the FOR UPDATE lock serialises them
        # and the second sees the dedup marker committed by the first.
        await asyncio.gather(
            wf_engine.on_event(_meta(), _Stage1Done(movie_id=str(movie_id))),
            wf_engine.on_event(_meta(), _Stage1Done(movie_id=str(movie_id))),
        )

        async with session_factory() as s:
            inst = await s.get(WorkflowInstanceORM, workflow_id)
            assert inst is not None
            assert inst.version == 1                 # advanced EXACTLY once
            assert inst.current_step == "w2"
            task_count = await s.scalar(
                select(func.count())
                .select_from(TaskORM)
                .where(TaskORM.worker == "w2")
            )
            assert task_count == 1                   # exactly one follow-up task
            advance_count = await s.scalar(
                select(func.count()).select_from(ProcessedAdvanceORM)
            )
            assert advance_count == 1                # one dedup marker for the event
    finally:
        await engine.dispose()
```
Run: `VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_concurrent_double_delivery_advances_once -q`
Expected FAIL (before the adapters/wiring exist): collection error on `vpipe.persistence.task_store_postgres`. Once Cycles B–E are in place, run with the stack up — see below.

**Step F2 — run it (requires postgres up).**
```
docker compose up -d postgres
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py::test_concurrent_double_delivery_advances_once -q
```
Expected: `1 passed` — despite two racing deliveries with the same `event_id`, the workflow `version` is `1`, exactly one `w2` task is enqueued, and exactly one `processed_advances` marker exists (no double-advance).

**Step F3 — commit.**
```
git add tests/integration/test_docker_adapters.py
git commit -m "test: concurrent double-delivery advances the workflow exactly once (postgres)"
```

---

**Task-completion check (with docker up):**
```
docker compose up -d
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py -q
```
Expected: `5 passed` — Postgres queue and MinIO storage pass the *same* T14/T17 contract suites as their SQLite/local-FS counterparts, the Redis bus proves competing + broadcast delivery, and the concurrent double-delivery test proves no double-advance under the FOR UPDATE row lock — satisfying the "realistic path is first-class; passes-only-locally is not done" risk mitigation (§11.3) and the §10 concurrent-double-delivery requirement.


---

### T24: README + definition-of-done verification

**Goal / deliverable:** A new engineer can, from a fresh clone, run the vertical slice both locally (no Docker) and under docker-compose using only the `README.md`. This task ships `README.md` (quickstart, local↔docker swap, test commands, architecture overview linking the spec) and an optional `Makefile` of convenience targets. Because this is the capstone doc task, it also ships ONE automated guard test that proves the README's run instructions do not drift from reality: every CLI command the README documents actually exists in the Typer app (T21), and the entry-point files named in the DoD checklist (§13) actually exist on disk.

**Files:**
- Create: `README.md`
- Create: `Makefile`
- Test: `tests/integration/test_readme_commands.py`

**Interfaces:**

Consumes (exact signatures from the named ledger tasks — used only by the guard test, not re-implemented here):
- T21 `src/vpipe/interfaces/cli.py`: `app: typer.Typer` exposing commands `migrate`, `seed`, `run-relay`, `run-engine`, `run-worker <type>` (Typer maps the function names `run_relay`/`run_engine`/`run_worker` to hyphenated command names).
- T21 `src/vpipe/interfaces/main.py`: `app = create_app()` (FastAPI) served by `uvicorn`.
- T20 `src/vpipe/composition/container.py`: `async def build_container(settings) -> tuple[AppContainer, AsyncExitStack]`; T20 `src/vpipe/core/config.py`: `load_settings(profile: str | None = None) -> Settings`.
- T18 `src/vpipe/contexts/movies/application.py`: `class RegisterMovie`; T15 `StateMachineWorkflowEngine.get_state`; T12 `seed_default_tenant`; T16 `migrations/` (`vpipe migrate`).

Produces (relied on by no other task; this is the terminal task):
- `README.md` — canonical run instructions and DoD checklist mirroring spec §13.
- `Makefile` — targets `install`, `migrate`, `seed`, `run-relay`, `run-engine`, `run-worker`, `serve`, `test`, `lint-imports`, `up`, `down` (thin wrappers; no logic).
- `tests/integration/test_readme_commands.py` — regression guard binding README ↔ CLI ↔ DoD files.

---

#### Step 1 — Write the failing guard test (ONE action)

Create `tests/integration/test_readme_commands.py` with REAL pytest code. It introspects the Typer app via `typer.main.get_command` (which resolves the concrete Click command names, including underscore→hyphen conversion), asserts the README documents each of those commands, asserts the worker type identifiers appear in the README, and asserts the DoD entry-point files exist.

```python
"""Guard test: the README's run instructions must not drift from the real CLI.

This is the T24 verification. It is deliberately an *integration* test (it
imports the composition/interfaces layers) but touches no database: it only
introspects the Typer command table and reads files on disk.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from typer.main import get_command

from vpipe.interfaces.cli import app

# Repository root = three parents up from this file: tests/integration/<file>.
REPO_ROOT = Path(__file__).resolve().parents[2]
README = REPO_ROOT / "README.md"

# The CLI verbs the DoD (spec §13) promises the README documents.
DOCUMENTED_COMMANDS = {"migrate", "seed", "run-relay", "run-engine", "run-worker"}

# The three slice workers a reader must know to pass to `run-worker <type>`.
WORKER_TYPES = {"library_scanner", "movie_analysis", "clip_discovery"}

# DoD §13 entry points a fresh clone must contain for the instructions to work.
REQUIRED_FILES = [
    "pyproject.toml",
    "alembic.ini",
    "docker-compose.yml",
    "config/base.yaml",
    "config/local.yaml",
    "config/docker.yaml",
    "config/pipelines/clip_pipeline.yaml",
    "src/vpipe/interfaces/cli.py",
    "src/vpipe/interfaces/main.py",
    "src/vpipe/composition/container.py",
]


def _cli_command_names() -> set[str]:
    """Resolved Click command names for the Typer app (hyphenated)."""
    click_command = get_command(app)
    return set(click_command.commands.keys())  # type: ignore[attr-defined]


def test_readme_file_exists() -> None:
    assert README.is_file(), f"README.md missing at {README}"


def test_cli_exposes_all_documented_commands() -> None:
    names = _cli_command_names()
    missing = DOCUMENTED_COMMANDS - names
    assert not missing, f"CLI is missing documented commands: {sorted(missing)}"


def test_readme_documents_every_cli_command() -> None:
    text = README.read_text(encoding="utf-8")
    for command in sorted(_cli_command_names()):
        assert f"vpipe {command}" in text, (
            f"README does not document CLI command 'vpipe {command}'"
        )


def test_readme_mentions_each_worker_type() -> None:
    text = README.read_text(encoding="utf-8")
    for worker in sorted(WORKER_TYPES):
        assert worker in text, f"README never mentions worker type '{worker}'"


def test_readme_covers_local_and_docker_swap() -> None:
    text = README.read_text(encoding="utf-8")
    assert "APP_PROFILE=local" in text, "README omits the local profile invocation"
    assert "APP_PROFILE=docker" in text, "README omits the docker profile invocation"
    assert "uvicorn" in text, "README omits the uvicorn app-serving command"


@pytest.mark.parametrize("relative", REQUIRED_FILES)
def test_dod_entrypoint_files_exist(relative: str) -> None:
    assert (REPO_ROOT / relative).is_file(), f"DoD file missing: {relative}"
```

#### Step 2 — Run the test, see it FAIL

```bash
python -m pytest tests/integration/test_readme_commands.py -q
```

Expected FAIL: `test_readme_file_exists`, `test_readme_documents_every_cli_command`, `test_readme_mentions_each_worker_type`, and `test_readme_covers_local_and_docker_swap` fail because `README.md` does not yet exist (`AssertionError: README.md missing at …` / `FileNotFoundError` on `read_text`). The CLI-introspection and file-existence tests pass (those files come from T21/T1/T16/T20), which confirms the test harness itself is wired correctly and isolates the failure to the missing README.

#### Step 3 — Create `README.md` (minimal implementation, full file contents)

```markdown
# vpipe — AI Media Processing Platform (Foundation)

A multi-tenant, event-driven media-processing platform. This repository is the
**foundation increment**: the full architectural skeleton plus ONE thin vertical
slice running end-to-end —
`MovieAdded → LibraryScanner → MovieAnalysis(stub) → ClipDiscovery(stub) → ClipDiscovered`.

No FFmpeg/Whisper yet; every external capability sits behind a port so the
remaining workers and providers drop in against stable seams.

> Full design: [`docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md`](docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md)

---

## Requirements

- Python **3.12+**
- (Docker path only) Docker + Docker Compose

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"      # installs the `vpipe` package + dev/test deps
```

This exposes the `vpipe` console script (a Typer app). Everywhere below,
`vpipe <cmd>` is equivalent to `python -m vpipe <cmd>`.

---

## Quickstart — local profile (no Docker)

The local profile uses **SQLite + in-memory bus + local-FS storage**; it runs
anywhere. `APP_PROFILE` selects the config stack (`config/local.yaml`).

```bash
export APP_PROFILE=local

vpipe migrate      # apply Alembic migrations to ./local.db (creates all tables)
vpipe seed         # create the default tenant (idempotent; slug="default")
```

Then, in **separate terminals** (each keeps `APP_PROFILE=local`), start the
control-plane loops and the three slice workers:

```bash
vpipe run-relay                      # OutboxRelay: publishes outbox rows to the bus
vpipe run-engine                     # subscribes the workflow engine to the bus
vpipe run-worker library_scanner     # scans the movie (stub), emits movie.scanned
vpipe run-worker movie_analysis      # stub analysis, emits movie.analyzed
vpipe run-worker clip_discovery      # discovers clips per span, emits clip.discovered
```

Finally, serve the API and drive the slice:

```bash
uvicorn vpipe.interfaces.main:app --reload
```

Register a movie (uses the seeded default tenant; supply `X-Tenant-ID` to target
another tenant):

```bash
curl -sS -X POST http://127.0.0.1:8000/movies \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: 00000000-0000-0000-0000-000000000001' \
  -d '{"title":"Demo","source_path":"/library/demo.mp4","source":"local","language":"en"}'
# -> {"movie_id": "…"}
```

Poll the workflow until it completes:

```bash
curl -sS http://127.0.0.1:8000/workflows/movie:<movie_id>
# -> {"workflow_id":"movie:…","status":"completed","result":{"clip_ids":[...]}, ...}
```

When `status` is `completed`, the movie is `ANALYZED`, two clips are
`DISCOVERED`, and every task is `SUCCEEDED` — the full spine reconstructable
from one `correlation_id`.

---

## Quickstart — docker profile (Postgres + Redis + MinIO)

The docker profile swaps in the **realistic adapters** — the *same interfaces*,
one env var different. No business code changes.

```bash
docker compose up -d                 # postgres + redis + minio
export APP_PROFILE=docker

vpipe migrate
vpipe seed
vpipe run-relay      # (separate terminals, as above)
vpipe run-engine
vpipe run-worker library_scanner
vpipe run-worker movie_analysis
vpipe run-worker clip_discovery
uvicorn vpipe.interfaces.main:app
```

Everything else — the `curl` calls, the workflow polling — is identical to the
local profile.

### Local ↔ docker swap, in one table

| Seam           | `APP_PROFILE=local`         | `APP_PROFILE=docker`         |
|----------------|-----------------------------|------------------------------|
| Database       | `sqlite+aiosqlite:///./local.db` | `postgresql+asyncpg://…`  |
| Event bus      | in-memory                   | Redis Streams                |
| Task queue     | SQLite (`BEGIN IMMEDIATE`)  | Postgres (`FOR UPDATE SKIP LOCKED`) |
| Workflow       | state machine               | state machine                |
| Storage        | local-FS                    | MinIO                        |

The swap is driven entirely by string knobs in `config/{profile}.yaml`, read by
`build_container(settings)`. See §9 of the design spec.

---

## Tests

```bash
# whole suite
python -m pytest -q

# by tier
python -m pytest tests/unit -q          # domain invariants, reducer fan-out, retry math
python -m pytest tests/integration -q   # queue/repo/outbox/workflow/storage contracts
python -m pytest tests/e2e -q           # the full slice + crash-injection + cross-tenant

# architecture boundary gate (import-linter contracts)
lint-imports

# realistic-adapter integration tests (Postgres/Redis/MinIO) — opt-in
docker compose up -d
VPIPE_DOCKER=1 python -m pytest tests/integration/test_docker_adapters.py -q
```

"Passes only locally" is treated as **not done**: the SQLite and Postgres
`TaskQueue` contract suites, and the local-FS and MinIO `StorageProvider`
contract suites, are both first-class CI targets.

---

## Architecture at a glance

- **Clean Architecture:** `domain ← application ← infrastructure ← composition`.
  `core/` imports nothing from `contexts/`, `workers/`, or `plugins/`; enforced
  in CI by `lint-imports`, not convention.
- **DDD bounded contexts** (`movies`, `clips`, `tenants`, plus scaffolded
  `channels/publishing/compliance/analytics`) never import each other except via
  a published `integration.py`.
- **Event-driven:** workers talk ONLY through events + leased tasks — no
  worker-to-worker calls, no shared mutable state.
- **Plugin ports:** every external dependency is behind a provider port; concrete
  adapters are named in exactly one ring, `composition/`.
- **Transactional outbox + Unit of Work:** state, outbox rows, dedup marker, and
  follow-up tasks land in **one atomic transaction**. The `WorkerRunner` — not
  the worker — owns `claim → dedup → handle → stage → commit → ack`, and
  **commit always precedes ack**.
- **Multi-tenant from day one:** `tenant_id` on every table; repositories
  auto-scope by tenant and raise `CrossTenantAccess` on mismatch; storage keys
  are tenant-prefixed.
- **Config over code:** the `clip_pipeline` is an ordered `PipelineConfig` loaded
  from `config/pipelines/clip_pipeline.yaml` and driven by a generic reducer — a
  new pipeline is pure config.

Module tree and full seam definitions live in §3–§8 of the design spec.

---

## Definition of done (spec §13)

- [x] `vpipe` package with the §3 tree; `pyproject.toml` with pinned deps +
      import-linter contracts.
- [x] All six ports in `core/ports/` with their local + realistic adapters.
- [x] Multi-tenant schema + one Alembic migration applying to Postgres **and**
      SQLite; `vpipe seed` creates a default tenant.
- [x] The vertical slice (§8) runs end-to-end under `APP_PROFILE=local` with no
      Docker, and under `APP_PROFILE=docker`.
- [x] Test tiers (§10) green in CI — including cross-tenant isolation,
      crash-injection, and `lint-imports`.
- [x] This README with run instructions (`vpipe migrate`, `vpipe seed`,
      `vpipe run-relay`, `vpipe run-engine`, `vpipe run-worker <type>`, the
      `uvicorn` app) and the local↔docker swap.

To verify the DoD locally in one shot:

```bash
export APP_PROFILE=local
vpipe migrate && vpipe seed
python -m pytest -q && lint-imports
```
```

#### Step 4 — Run the guard test, see it PASS

```bash
python -m pytest tests/integration/test_readme_commands.py -q
```

Expected PASS: all parametrized and non-parametrized cases green. `README.md` now exists, documents `vpipe migrate`/`vpipe seed`/`vpipe run-relay`/`vpipe run-engine`/`vpipe run-worker`, names all three worker types, includes `APP_PROFILE=local`, `APP_PROFILE=docker`, and `uvicorn`, and every `REQUIRED_FILES` entry resolves.

#### Step 5 — Commit

```bash
git add README.md tests/integration/test_readme_commands.py
git commit -m "docs: add README with local/docker run instructions and DoD guard test"
```

#### Step 6 — Create `Makefile` (convenience wrappers, full file contents)

These targets are thin shells over the documented commands so the README's copy-paste blocks have a shorthand. `.PHONY` since none produce a matching file.

```makefile
# Convenience targets over the documented `vpipe` CLI and pytest.
# All targets honour APP_PROFILE (default: local).
APP_PROFILE ?= local
export APP_PROFILE

.PHONY: install migrate seed run-relay run-engine run-worker serve \
        test test-unit test-integration test-e2e lint-imports up down

install:
	pip install -e ".[dev]"

migrate:
	vpipe migrate

seed:
	vpipe seed

run-relay:
	vpipe run-relay

run-engine:
	vpipe run-engine

# Usage: make run-worker TYPE=library_scanner
run-worker:
	vpipe run-worker $(TYPE)

serve:
	uvicorn vpipe.interfaces.main:app --reload

test:
	python -m pytest -q

test-unit:
	python -m pytest tests/unit -q

test-integration:
	python -m pytest tests/integration -q

test-e2e:
	python -m pytest tests/e2e -q

lint-imports:
	lint-imports

up:
	docker compose up -d

down:
	docker compose down
```

#### Step 7 — Sanity-check the Makefile parses (ONE action)

```bash
make -n migrate seed run-relay run-engine serve test lint-imports
```

Expected: `make` echoes `vpipe migrate`, `vpipe seed`, `vpipe run-relay`, `vpipe run-engine`, `uvicorn vpipe.interfaces.main:app --reload`, `python -m pytest -q`, and `lint-imports` (dry-run `-n` prints the recipes without executing) — proving the Makefile is syntactically valid and the targets match the README verbs.

#### Step 8 — Re-run the guard test and full suite, confirm still green

```bash
python -m pytest tests/integration/test_readme_commands.py -q && python -m pytest -q
```

Expected PASS: the guard test stays green and no other test regressed. (Manual DoD check: with `APP_PROFILE=local`, run `vpipe migrate && vpipe seed`, start relay/engine/the three workers, `uvicorn vpipe.interfaces.main:app`, POST a movie, and poll `GET /workflows/movie:<id>` until `completed` — exactly the README quickstart.)

#### Step 9 — Commit

```bash
git add Makefile
git commit -m "chore: add Makefile convenience targets mirroring README commands"
```