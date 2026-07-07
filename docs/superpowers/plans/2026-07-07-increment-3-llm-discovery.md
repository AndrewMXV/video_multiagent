# Increment 3 — LLM Clip Discovery + Lease Heartbeat Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Each task is a sequence of numbered **Step** actions (write failing test → run/see it fail → minimal implementation → run/pass → commit); one task per fresh worker, review between tasks.

**Goal:** Replace the stub `MovieAnalysis` with a real LLM worker (OpenAI `gpt-4o-mini`, fake adapter as CI default) that selects viral clip candidates from the transcript, ship the lease heartbeat so a paid API call can never be double-paid, and relocate the repository Protocols so the import-linter whitelist is deleted.

**Architecture:** New one-method `LlmProvider` port (`complete_structured` with a pydantic model as the schema; returns output + usage + model). A pure `contexts/movies/analysis.py` module owns the LLM output schema, prompt, token guard, and a deterministic `validate_candidates` clamp/de-overlap/cap function. `MovieAnalyzed.candidate_spans` becomes `list[CandidateSpan]` (schema_version 2); `ClipDiscovery`/`DiscoverClips` consume enriched spans; clips gain `viral_score`/`emotion`/`transcript`. The runner gains a heartbeat task (`extend_lease` every `lease/3`), `handle_timeout`, and fenced ack/nack wrappers (fixes a pre-existing crash). The reducer gains a zero-join guard (fixes a pre-existing deadlock).

**Tech Stack:** Python 3.12 async, Pydantic v2, `openai>=1.40` (installed: 2.44 — `client.chat.completions.parse` is first-class), pytest + pytest-asyncio, SQLAlchemy 2.x async.

## Global Constraints

Every task's requirements implicitly include this section.

- **Ports are pure:** `core/ports/*` import only stdlib + pydantic (+ other core). No SQLAlchemy/openai/subprocess.
- **`core` imports nothing from outer rings.** Contexts stay mutually independent. **Concrete adapters named only by `composition/`** (import-linter contract 3; Task 3 adds `vpipe.plugins.llm_openai` to it). After Task 6, `lint-imports` must be green with **ZERO `ignore_imports`**.
- **CI default = fakes:** the default `pytest` run uses `llm.provider=fake` — no network, no cost. Real OpenAI tests are gated (`VPIPE_OPENAI=1` + `OPENAI_API_KEY`). No secret literals anywhere; key via env only.
- **Resilience taxonomy (verbatim from inc 2):** `openai.RateLimitError/APITimeoutError/InternalServerError/APIConnectionError → RetryableError`; refusal/content-filter/truncation/schema-invalid → `LlmOutputError` (NEW, terminal); BadRequest/auth fall through terminal → DLQ.
- **Workers are pure** `(task, ctx) -> WorkerResult` (no commit/ack/dedup) and **idempotent** — a post-commit redelivery must never re-pay the API (status guard precedes any provider resolution).
- **Never cancel a paid in-flight call:** on lost lease the heartbeat logs and stops; handle continues; fencing + dedup marker arbitrate.
- **ruff clean** (`datetime.UTC`, no bare except), **lint-imports green**, full suite green at increment end.
- **KNOWN RED WINDOW (declared, mirrors inc 2):** Task 7 changes the `movie.analyzed` payload shape; from Task 7 until Task 13 these tests are EXPECTED red: `tests/unit/test_workers.py` movie-analysis stub tests (fixed T12), `tests/e2e/test_slice.py`, `tests/e2e/test_crash_injection.py`, `tests/e2e/test_transcription_e2e.py` (fixed T13). Each task in the window gates on ITS OWN tests + "no NEW failures beyond the declared set". Everything else stays green throughout.
- **TDD:** every Step is one action; real test + real implementation code in every code step. **Commits:** conventional, no attribution trailers.

---

### Task 1: `LlmProvider` port + `LlmOutputError`

**Files:**
- Create: `src/vpipe/core/ports/llm.py`
- Modify: `src/vpipe/core/errors.py` (add `LlmOutputError`)
- Test: `tests/unit/test_ports_llm.py`

**Interfaces:**
- Consumes: nothing new (stdlib + pydantic).
- Produces (later tasks rely on these VERBATIM): `LlmMessage{role: Literal["system","user","assistant"], content: str}`; `LlmUsage{input_tokens: int = 0, output_tokens: int = 0}`; `StructuredCompletion[TModel]{output: TModel, usage: LlmUsage, model: str}`; `LlmProvider(ABC)` with `async def complete_structured(self, messages: Sequence[LlmMessage], *, schema: type[TModel], max_output_tokens: int | None = None, temperature: float | None = None) -> StructuredCompletion[TModel]`; `LlmOutputError(VpipeError)` in `vpipe.core.errors`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_ports_llm.py`

```python
"""LLM port: pure ABC + message/usage/completion models."""
from __future__ import annotations

import pytest
from pydantic import BaseModel

from vpipe.core.errors import LlmOutputError, VpipeError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion


class _Out(BaseModel):
    answer: str


def test_message_roles_are_constrained() -> None:
    assert LlmMessage(role="system", content="x").role == "system"
    with pytest.raises(ValueError):
        LlmMessage(role="tool", content="x")  # type: ignore[arg-type]


def test_structured_completion_is_generic_and_forbids_extra() -> None:
    sc = StructuredCompletion[_Out](output=_Out(answer="a"), usage=LlmUsage(), model="fake")
    assert sc.output.answer == "a" and sc.usage.input_tokens == 0
    with pytest.raises(ValueError):
        LlmUsage(bogus=1)  # type: ignore[call-arg]


def test_port_is_abstract_with_one_method() -> None:
    with pytest.raises(TypeError):
        LlmProvider()  # type: ignore[abstract]
    assert LlmProvider.complete_structured.__isabstractmethod__


def test_llm_output_error_is_terminal_vpipe_error() -> None:
    from vpipe.core.errors import RetryableError

    assert issubclass(LlmOutputError, VpipeError)
    assert not issubclass(LlmOutputError, RetryableError)
```

- [ ] **Step 2: Run it, see it FAIL**

Run: `.venv/bin/python -m pytest tests/unit/test_ports_llm.py -q`
Expected: FAIL — `ImportError: cannot import name 'LlmOutputError'` / no module `vpipe.core.ports.llm`.

- [ ] **Step 3: Add `LlmOutputError` to `src/vpipe/core/errors.py`** (alongside the existing classes; add to `__all__` if present)

```python
class LlmOutputError(VpipeError):
    """LLM produced unusable output (refusal, content filter, truncation, schema-invalid).

    Terminal by design — retrying a refusal or an undersized output budget
    re-pays for the same failure, so the runner dead-letters it.
    """
```

- [ ] **Step 4: Implement `src/vpipe/core/ports/llm.py`**

```python
"""LLM provider port: one structured-completion method, pydantic-model-typed.

The schema parameter is a pydantic model TYPE (not a JSON-schema dict):
OpenAI-compatible adapters hand it to ``chat.completions.parse``; a
non-compatible backend can self-implement (inject ``model_json_schema()``
into the prompt and ``model_validate_json`` the reply). ``usage``/``model``
on the return make per-call spend observable at every call site.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict

TModel = TypeVar("TModel", bound=BaseModel)


class LlmMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: Literal["system", "user", "assistant"]
    content: str


class LlmUsage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input_tokens: int = 0
    output_tokens: int = 0


class StructuredCompletion(BaseModel, Generic[TModel]):
    model_config = ConfigDict(extra="forbid")

    output: TModel
    usage: LlmUsage
    model: str  # the model that actually served the call ("fake" for the fake)


class LlmProvider(ABC):
    """Completes a chat exchange into an instance of the given pydantic schema."""

    @abstractmethod
    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,
        temperature: float | None = None,
    ) -> StructuredCompletion[TModel]:
        """Raises RetryableError on transient provider failure; LlmOutputError on
        terminal output failure (refusal, content filter, truncation, invalid
        schema). ``None`` knobs fall back to adapter config defaults."""
```

- [ ] **Step 5: Run tests + lint**

Run: `.venv/bin/python -m pytest tests/unit/test_ports_llm.py -q && .venv/bin/ruff check src/vpipe/core tests/unit/test_ports_llm.py && .venv/bin/lint-imports`
Expected: 4 passed; ruff clean; `Contracts: 3 kept, 0 broken`.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/core/ports/llm.py src/vpipe/core/errors.py tests/unit/test_ports_llm.py
git commit -m "feat(ports): add LlmProvider port and LlmOutputError"
```

---

### Task 2: `FakeLlmProvider` + factory

**Files:**
- Create: `src/vpipe/plugins/llm_fake.py`
- Test: `tests/unit/test_llm_fake.py`

**Interfaces:**
- Consumes: T1 port; `PluginFactory`/`ProviderKind` from `vpipe.core.ports.plugins` (`ProviderKind.LLM` already exists).
- Produces: `FakeLlmConfig{canned: dict[str, dict]}` (keyed by `schema.__name__`; built-in default for `"ClipSelection"`); `FakeLlmProvider(LlmProvider)` (validates canned payload THROUGH the caller's schema type; unknown schema name → `LlmOutputError`); `FakeLlmFactory(PluginFactory)` `kind=LLM, name="fake", config_model=FakeLlmConfig`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_llm_fake.py`

```python
from __future__ import annotations

import pytest
from pydantic import BaseModel

from vpipe.core.errors import LlmOutputError
from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.plugins import ProviderKind
from vpipe.plugins.llm_fake import FakeLlmConfig, FakeLlmFactory, FakeLlmProvider

pytestmark = pytest.mark.asyncio

_MSGS = [LlmMessage(role="user", content="hi")]


class ClipSelection(BaseModel):  # same __name__ as the real schema -> default canned hit
    dominant_emotion: str
    candidates: list[dict]


class _Unknown(BaseModel):
    x: int


async def test_default_canned_clip_selection_validates_through_schema() -> None:
    p = FakeLlmProvider(FakeLlmConfig())
    sc = await p.complete_structured(_MSGS, schema=ClipSelection)
    assert sc.model == "fake" and sc.usage.input_tokens == 0
    assert len(sc.output.candidates) == 2
    assert sc.output.candidates[0]["start"] == 0.0 and sc.output.candidates[0]["end"] == 16.0
    assert sc.output.candidates[1]["viral_score"] == 0.7


async def test_unknown_schema_raises_llm_output_error() -> None:
    p = FakeLlmProvider(FakeLlmConfig())
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Unknown)


async def test_config_canned_override_wins() -> None:
    p = FakeLlmProvider(FakeLlmConfig(canned={"_Unknown": {"x": 7}}))
    sc = await p.complete_structured(_MSGS, schema=_Unknown)
    assert sc.output.x == 7


def test_factory_declares_kind_and_name() -> None:
    assert FakeLlmFactory.kind is ProviderKind.LLM and FakeLlmFactory.name == "fake"
    assert isinstance(FakeLlmFactory().create(FakeLlmConfig()), FakeLlmProvider)
```

- [ ] **Step 2: Run it, see it FAIL** — `.venv/bin/python -m pytest tests/unit/test_llm_fake.py -q` → `ModuleNotFoundError`.

- [ ] **Step 3: Implement `src/vpipe/plugins/llm_fake.py`**

```python
"""Deterministic offline LlmProvider for local/CI (no network, no cost).

Canned payloads are validated THROUGH the caller's schema type, so schema
drift between a worker's expectations and the fake fails loudly in CI.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import ClassVar, TypeVar

from pydantic import BaseModel, Field, ValidationError

from vpipe.core.errors import LlmOutputError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion
from vpipe.core.ports.plugins import PluginFactory, ProviderKind

TModel = TypeVar("TModel", bound=BaseModel)

# Coherent with the OTHER fakes: FakeVideo duration=90.0 (both spans inside);
# durations 16s/18s >= min_clip_s=15; span 1 [0,16) overlaps both FakeStt
# segments [0,2)+[2,4) so its derived excerpt is the full fake transcript;
# span 2 [30,48) overlaps nothing so its excerpt is "" (e2e asserts that).
_DEFAULT_CANNED: dict[str, dict] = {
    "ClipSelection": {
        "dominant_emotion": "joy",
        "candidates": [
            {"start": 0.0, "end": 16.0, "viral_score": 0.9, "emotion": "joy",
             "reason": "fake: deterministic top candidate"},
            {"start": 30.0, "end": 48.0, "viral_score": 0.7, "emotion": "surprise",
             "reason": "fake: deterministic second candidate"},
        ],
    },
}


class FakeLlmConfig(BaseModel):
    canned: dict[str, dict] = Field(default_factory=dict)  # keyed by schema.__name__


class FakeLlmProvider(LlmProvider):
    def __init__(self, config: FakeLlmConfig) -> None:
        self._canned = {**_DEFAULT_CANNED, **config.canned}

    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],  # noqa: ARG002 - deterministic stub
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,  # noqa: ARG002
        temperature: float | None = None,  # noqa: ARG002
    ) -> StructuredCompletion[TModel]:
        payload = self._canned.get(schema.__name__)
        if payload is None:
            raise LlmOutputError(f"FakeLlm has no canned payload for schema {schema.__name__!r}")
        try:
            output = schema.model_validate(payload)
        except ValidationError as exc:
            raise LlmOutputError(f"FakeLlm canned payload invalid for {schema.__name__!r}: {exc}") from exc
        return StructuredCompletion(output=output, usage=LlmUsage(), model="fake")


class FakeLlmFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.LLM
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = FakeLlmConfig

    def create(self, config: BaseModel) -> object:
        cfg = config if isinstance(config, FakeLlmConfig) else FakeLlmConfig.model_validate(config)
        return FakeLlmProvider(cfg)
```

- [ ] **Step 4: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_llm_fake.py -q && .venv/bin/ruff check src/vpipe/plugins/llm_fake.py tests/unit/test_llm_fake.py && .venv/bin/lint-imports` → 4 passed / clean / 3 kept.

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/plugins/llm_fake.py tests/unit/test_llm_fake.py
git commit -m "feat(plugins): add fake LLM adapter (CI default)"
```

---

### Task 3: `OpenAiLlmProvider` + factory (mocked-SDK tests)

**Files:**
- Create: `src/vpipe/plugins/llm_openai.py`
- Modify: `pyproject.toml` (add `vpipe.plugins.llm_openai` to contract-3 `forbidden_modules`)
- Test: `tests/unit/test_llm_openai.py`

**Interfaces:**
- Consumes: T1 port; `RetryableError`, `InvariantViolation`, `LlmOutputError`; installed `openai` SDK (dep exists since inc 2).
- Produces: `OpenAiLlmConfig{api_key: str, model: str = "gpt-4o-mini", base_url: str | None = None, temperature: float = 0.0, max_output_tokens: int = 1500, timeout_s: float = 120.0, sdk_max_retries: int = 2}`; `OpenAiLlmProvider(LlmProvider)`; `OpenAiLlmFactory(PluginFactory)` `kind=LLM, name="openai"` whose `create` raises `InvariantViolation` on empty `api_key`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_llm_openai.py`. Mock the SDK client; mirror `tests/unit/*stt_openai*` patterns if present (structure below is self-contained):

```python
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import openai
import pytest
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, LlmOutputError, RetryableError
from vpipe.core.ports.llm import LlmMessage
from vpipe.plugins.llm_openai import OpenAiLlmConfig, OpenAiLlmFactory, OpenAiLlmProvider

pytestmark = pytest.mark.asyncio

_MSGS = [LlmMessage(role="system", content="s"), LlmMessage(role="user", content="u")]


class _Out(BaseModel):
    answer: str


def _provider(**cfg) -> OpenAiLlmProvider:
    return OpenAiLlmProvider(OpenAiLlmConfig(api_key="sk-test", **cfg))


def _completion(parsed=_Out(answer="a"), refusal=None, usage=SimpleNamespace(prompt_tokens=10, completion_tokens=5)):
    msg = SimpleNamespace(parsed=parsed, refusal=refusal)
    return SimpleNamespace(choices=[SimpleNamespace(message=msg)], usage=usage, model="gpt-4o-mini-2024")


def _mock_request() -> httpx.Request:
    return httpx.Request("POST", "https://api.openai.com/v1/chat/completions")


def _mock_response(status: int) -> httpx.Response:
    return httpx.Response(status, request=_mock_request())


async def test_happy_path_returns_output_usage_model() -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    sc = await p.complete_structured(_MSGS, schema=_Out)
    assert sc.output.answer == "a"
    assert sc.usage.input_tokens == 10 and sc.usage.output_tokens == 5
    assert sc.model == "gpt-4o-mini-2024"
    kwargs = p._client.chat.completions.parse.call_args.kwargs
    assert kwargs["response_format"] is _Out
    assert kwargs["messages"][0] == {"role": "system", "content": "s"}
    assert kwargs["temperature"] == 0.0 and kwargs["max_completion_tokens"] == 1500


@pytest.mark.parametrize(
    "exc",
    [
        openai.RateLimitError("r", response=_mock_response(429), body=None),
        openai.InternalServerError("i", response=_mock_response(500), body=None),
        openai.APITimeoutError(request=_mock_request()),
        openai.APIConnectionError(request=_mock_request()),
    ],
)
async def test_transient_sdk_errors_map_to_retryable(exc: Exception) -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(RetryableError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_bad_request_falls_through_terminal() -> None:
    p = _provider()
    exc = openai.BadRequestError("b", response=_mock_response(400), body=None)
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(openai.BadRequestError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_refusal_and_parsed_none_raise_llm_output_error() -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(return_value=_completion(parsed=None, refusal="no"))  # type: ignore[method-assign]
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_length_finish_reason_maps_to_llm_output_error() -> None:
    p = _provider()
    exc = openai.LengthFinishReasonError(completion=SimpleNamespace(choices=[], usage=None))  # type: ignore[arg-type]
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_knob_overrides_pass_through() -> None:
    p = _provider(temperature=0.3, max_output_tokens=999)
    p._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    await p.complete_structured(_MSGS, schema=_Out, temperature=0.9, max_output_tokens=42)
    kwargs = p._client.chat.completions.parse.call_args.kwargs
    assert kwargs["temperature"] == 0.9 and kwargs["max_completion_tokens"] == 42


def test_factory_rejects_empty_api_key() -> None:
    with pytest.raises(InvariantViolation):
        OpenAiLlmFactory().create(OpenAiLlmConfig(api_key=""))
```

(If `openai.LengthFinishReasonError`'s constructor differs on the installed SDK, adapt the construction — the assertion under test is the MAPPING, not the exception's internals.)

- [ ] **Step 2: Run it, see it FAIL** — `ModuleNotFoundError: vpipe.plugins.llm_openai`.

- [ ] **Step 3: Implement `src/vpipe/plugins/llm_openai.py`** (structural clone of `src/vpipe/plugins/stt_openai.py` — read it first and mirror its layout/docstrings)

```python
"""OpenAI LLM adapter (gated): chat.completions.parse with a pydantic schema."""
from __future__ import annotations

from collections.abc import Sequence
from typing import ClassVar, TypeVar

import openai
from openai import AsyncOpenAI
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, LlmOutputError, RetryableError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion
from vpipe.core.ports.plugins import PluginFactory, ProviderKind

TModel = TypeVar("TModel", bound=BaseModel)

_RETRYABLE_EXCEPTIONS = (
    openai.RateLimitError,
    openai.APITimeoutError,
    openai.InternalServerError,
    openai.APIConnectionError,
)


class OpenAiLlmConfig(BaseModel):
    api_key: str
    model: str = "gpt-4o-mini"
    base_url: str | None = None  # vLLM/Ollama story: OpenAI-compatible server = config, not code
    temperature: float = 0.0
    max_output_tokens: int = 1500
    timeout_s: float = 120.0
    sdk_max_retries: int = 2  # worst in-flight ~= 3 x 120s + backoff ~= 7min < handle_timeout 15min


class OpenAiLlmProvider(LlmProvider):
    def __init__(self, config: OpenAiLlmConfig) -> None:
        self._config = config
        self._client = AsyncOpenAI(
            api_key=config.api_key,
            base_url=config.base_url,
            timeout=config.timeout_s,
            max_retries=config.sdk_max_retries,
        )

    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,
        temperature: float | None = None,
    ) -> StructuredCompletion[TModel]:
        try:
            completion = await self._client.chat.completions.parse(
                model=self._config.model,
                messages=[{"role": m.role, "content": m.content} for m in messages],
                response_format=schema,
                temperature=self._config.temperature if temperature is None else temperature,
                max_completion_tokens=(
                    self._config.max_output_tokens if max_output_tokens is None else max_output_tokens
                ),
            )
        except _RETRYABLE_EXCEPTIONS as exc:
            raise RetryableError(f"openai llm transiently failed: {exc}") from exc
        except (openai.LengthFinishReasonError, openai.ContentFilterFinishReasonError) as exc:
            # OpenAIError subclasses but NOT APIError — must be caught explicitly.
            raise LlmOutputError(f"openai llm terminal output failure: {exc!r}") from exc
        # BadRequestError/AuthenticationError etc. deliberately fall through -> terminal -> DLQ.
        msg = completion.choices[0].message
        if msg.refusal or msg.parsed is None:  # refusal channel does NOT raise in SDK 2.x
            raise LlmOutputError(f"openai llm refused structured output: {msg.refusal!r}")
        u = completion.usage
        usage = LlmUsage(
            input_tokens=u.prompt_tokens if u else 0,
            output_tokens=u.completion_tokens if u else 0,
        )
        return StructuredCompletion(output=msg.parsed, usage=usage, model=completion.model)


class OpenAiLlmFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.LLM
    name: ClassVar[str] = "openai"
    config_model: ClassVar[type[BaseModel]] = OpenAiLlmConfig

    def create(self, config: BaseModel) -> object:
        cfg = config if isinstance(config, OpenAiLlmConfig) else OpenAiLlmConfig.model_validate(config)
        if not cfg.api_key:
            raise InvariantViolation("openai llm provider selected but api_key is empty")
        return OpenAiLlmProvider(cfg)
```

- [ ] **Step 4: Extend contract 3** — in `pyproject.toml`, add `"vpipe.plugins.llm_openai",` to the `forbidden_modules` list of the "realistic adapters are named only by the composition root" contract.

- [ ] **Step 5: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_llm_openai.py -q && .venv/bin/ruff check src/vpipe/plugins/llm_openai.py tests/unit/test_llm_openai.py && .venv/bin/lint-imports` → all pass / clean / 3 kept.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/plugins/llm_openai.py tests/unit/test_llm_openai.py pyproject.toml
git commit -m "feat(plugins): OpenAI LLM adapter with resilience mapping (gated)"
```

---

### Task 4: `SqliteTaskQueue.extend_lease` + shared contract scenarios

**Files:**
- Modify: `src/vpipe/persistence/task_store.py` (add `extend_lease` to `SqliteTaskQueue`, mirroring its fenced `ack`/`nack`)
- Modify: `tests/integration/_taskqueue_contract.py` (5 new scenarios wired into `taskqueue_contract_tests`)

**Interfaces:**
- Consumes: `TaskQueue.extend_lease(task_id: UUID, lease_token: UUID, by: timedelta) -> None` (declared on the ABC; default raises `NotImplementedError`); `PostgresTaskQueue.extend_lease` already exists in `src/vpipe/persistence/task_store_postgres.py` — READ it first; it gets its FIRST coverage via these shared scenarios.
- Produces: fenced, absolute-renewal `extend_lease` on SQLite; 5 contract scenarios run against BOTH adapters (Postgres docker-gated as today).

- [ ] **Step 1: Write the failing contract scenarios** — append to `tests/integration/_taskqueue_contract.py` (follow the existing `_scenario(make_queue)` style; `MakeQueue` yields `(queue, FixedClock)`), and call all five from `taskqueue_contract_tests`:

```python
async def _extend_lease_prolongs_lease(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=20))
    await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=30))
    clock.advance(timedelta(seconds=15))          # past ORIGINAL expiry (t=35), inside extended (t=50)
    assert await queue.dequeue("w", lease=timedelta(seconds=30)) == []
    clock.advance(timedelta(seconds=20))          # past extended expiry (t=55)
    [reclaimed] = await queue.dequeue("w", lease=timedelta(seconds=30))
    assert reclaimed.id == leased.id and reclaimed.attempt == leased.attempt + 1
    assert reclaimed.lease_token != leased.lease_token


async def _extend_lease_wrong_token_rejected(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(leased.id, uuid4(), by=timedelta(seconds=60))
    clock.advance(timedelta(seconds=31))          # original expiry unchanged -> reclaimable
    [reclaimed] = await queue.dequeue("w", lease=timedelta(seconds=30))
    assert reclaimed.id == leased.id


async def _extend_lease_after_reclaim_rejected(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [first] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=31))
    [second] = await queue.dequeue("w", lease=timedelta(seconds=30))  # reclaims, new token
    assert second.lease_token != first.lease_token
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(first.id, first.lease_token, by=timedelta(seconds=60))


async def _extend_lease_on_terminal_task_rejected(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    await queue.ack(leased.id, leased.lease_token)
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=60))


async def _extend_lease_expired_but_unreclaimed_succeeds(make_queue: MakeQueue) -> None:
    # Reclamation is lazy (inside dequeue): a lease is live until reclaimed.
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=45))          # expired, but NO intervening dequeue
    await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=30))
    assert await queue.dequeue("w", lease=timedelta(seconds=30)) == []  # live again
```

Add the five calls at the end of `taskqueue_contract_tests` (after the existing scenarios), and any missing imports (`pytest`, `InvariantViolation`).

- [ ] **Step 2: Run, see the SQLite binding FAIL** — `.venv/bin/python -m pytest tests/integration/test_taskqueue_sqlite.py -q` → FAIL with `NotImplementedError` (ABC default).

- [ ] **Step 3: Implement `SqliteTaskQueue.extend_lease`** in `src/vpipe/persistence/task_store.py` (exact structural mirror of its fenced `ack`):

```python
async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
    """Renew a live lease (fenced). Absolute renewal: expiry becomes now + by."""
    now = self._clock.now()
    async with self._session_factory() as session:
        async with session.begin():
            row = await session.get(TaskORM, task_id)
            if row is None:
                raise InvariantViolation(f"extend_lease: task {task_id} not found")
            if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                raise InvariantViolation(f"extend_lease: stale lease token for task {task_id}")
            row.lease_expires_at = now + by
```

- [ ] **Step 4: Run both bindings** — `.venv/bin/python -m pytest tests/integration/test_taskqueue_sqlite.py tests/integration/test_taskqueue_uow_dedup.py -q` → pass. (Postgres binding runs under `VPIPE_DOCKER=1` in CI; read `PostgresTaskQueue.extend_lease` and confirm its predicate matches these scenarios — status+token fencing, absolute renewal. If it diverges, fix IT to match the contract and note it.)

- [ ] **Step 5: Full suite + lint** — `.venv/bin/python -m pytest -q && .venv/bin/ruff check src/vpipe/persistence tests/integration && .venv/bin/lint-imports` → green (docker skips) / clean / 3 kept.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/persistence/task_store.py tests/integration/_taskqueue_contract.py
git commit -m "feat(taskqueue): fenced extend_lease on sqlite + shared contract coverage"
```

---

### Task 5: Runner heartbeat + `handle_timeout` + fenced ack/nack

**Files:**
- Modify: `src/vpipe/core/runner.py`
- Test: `tests/unit/test_runner_heartbeat.py` (new; existing `tests/unit/test_runner.py` must stay green)

**Interfaces:**
- Consumes: T4 `extend_lease`. Current runner structure (READ `src/vpipe/core/runner.py` first): ctor takes `lease: timedelta = timedelta(seconds=60)` (line ~72); `_process` does dedup fast-path ack at ~line 123, `handle` in try at ~134, `commit` at ~151, ack after.
- Produces: `WorkerRunner.__init__` gains `heartbeat_every: timedelta | None = None` and `handle_timeout: timedelta = timedelta(minutes=15)`; `_heartbeat(leased, log)` task; `_safe_ack(leased, log)` / fenced nack in `_fail`; `asyncio.timeout` around `handle`.

- [ ] **Step 1: Write the failing tests** — `tests/unit/test_runner_heartbeat.py`. Reuse the fake queue/uow/worker patterns from `tests/unit/test_runner.py` (read it; import or re-declare locally). Real small intervals; assert `>= N` beats, never exact counts:

```python
"""Heartbeat/timeout/fencing behavior of WorkerRunner (real tiny intervals)."""
from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from vpipe.core.errors import InvariantViolation, RetryableError
from vpipe.core.runner import RetryPolicy, WorkerRunner
# ...import/copy the FakeQueue/FakeUoW/uow_factory/resolver/clock test doubles used by tests/unit/test_runner.py

pytestmark = pytest.mark.asyncio


class _SlowWorker:            # sleeps long enough for several beats
    task_type = "w"
    async def handle(self, task, ctx):  # noqa: ANN001
        await asyncio.sleep(0.2)
        return WorkerResult()


async def test_heartbeat_extends_lease_while_handle_runs(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30))
    await env.runner.run_once()
    assert env.queue.extend_calls, "expected at least one lease extension"
    task_id, token, by = env.queue.extend_calls[0]
    assert token == env.leased_token and by == timedelta(milliseconds=100)
    assert env.queue.acked                       # commit-then-ack still happened
    assert not env.queue.extends_after_ack       # no beats after completion


async def test_lost_lease_stops_beating_but_handle_completes(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30),
                     extend_raises=InvariantViolation("stale"))
    await env.runner.run_once()                  # must NOT raise (fenced-ack wrapper)
    assert env.uow.committed                     # effects still committed
    assert len(env.queue.extend_calls) == 1      # stopped after the first failure


async def test_ack_fenced_after_lost_lease_does_not_crash_run_once(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), ack_raises=InvariantViolation("stale"))
    await env.runner.run_once()                  # pre-existing bug: this used to propagate
    assert env.uow.committed


async def test_transient_extend_error_keeps_beating(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30),
                     extend_raises=RuntimeError("blip"), extend_raises_once=True)
    await env.runner.run_once()
    assert len(env.queue.extend_calls) >= 2      # beat again after the blip


async def test_handle_timeout_nacks_retryable(runner_env) -> None:
    class _Hung:
        task_type = "w"
        async def handle(self, task, ctx):  # noqa: ANN001
            await asyncio.sleep(10)
    env = runner_env(worker=_Hung(), handle_timeout=timedelta(milliseconds=50))
    await env.runner.run_once()
    assert env.queue.nacked and env.queue.nacked[0].retry_in is not None
    assert not env.queue.acked


async def test_no_heartbeat_on_dedup_fast_path(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), already_processed=True,
                     heartbeat_every=timedelta(milliseconds=10))
    await env.runner.run_once()
    assert env.queue.extend_calls == []
```

Build a `runner_env` fixture in this file that wires the fakes and exposes `.runner/.queue/.uow/.leased_token` (extend the FakeQueue with `extend_lease` recording + configurable raising, `ack` raising, and an `extends_after_ack` flag).

- [ ] **Step 2: Run, see FAIL** — `WorkerRunner.__init__` has no `heartbeat_every`/`handle_timeout`; FakeQueue has no `extend_lease` recording.

- [ ] **Step 3: Implement in `src/vpipe/core/runner.py`** — ctor additions:

```python
def __init__(self, ..., lease: timedelta = timedelta(seconds=60),
             heartbeat_every: timedelta | None = None,
             handle_timeout: timedelta = timedelta(minutes=15)) -> None:
    ...
    self._heartbeat_every = heartbeat_every
    self._handle_timeout = handle_timeout
```

The heartbeat coroutine (plain `create_task`, NEVER TaskGroup — an ExceptionGroup would break the `except RetryableError` dispatch, and a heartbeat bug must never cancel a paid in-flight call):

```python
async def _heartbeat(self, leased: LeasedTask, log: Any) -> None:
    interval = max(self._heartbeat_every or self._lease / 3, timedelta(seconds=0.005))
    while True:
        await asyncio.sleep(interval.total_seconds())   # sleep-first: lease is fresh at claim
        try:
            await self._queue.extend_lease(leased.id, leased.lease_token, by=self._lease)
            log.debug("task.lease.extended")
        except InvariantViolation:
            log.warning("task.lease.lost")              # reclaimed elsewhere: stop; do NOT cancel handle
            return
        except Exception as exc:  # noqa: BLE001 - transient store blip; beat again next tick
            log.warning("task.lease.heartbeat_error", error=repr(exc))
```

Restructure `_process`: keep the dedup fast-path FIRST (use `_safe_ack` there too); then start the heartbeat and cover handle THROUGH commit; `finally` guarantees no orphan:

```python
hb = asyncio.create_task(self._heartbeat(leased, log))
try:
    try:
        async with asyncio.timeout(self._handle_timeout.total_seconds()):
            result = await self._worker.handle(leased, ctx)
    except RetryableError as exc:
        await uow.rollback(); await self._fail(leased, str(exc), retryable=True, log=log); return
    except TimeoutError as exc:
        await uow.rollback(); await self._fail(leased, f"handle timeout: {exc!r}", retryable=True, log=log); return
    except Exception as exc:  # noqa: BLE001
        await uow.rollback(); await self._fail(leased, repr(exc), retryable=False, log=log); return
    for event, meta in result.events:
        uow.add_event(event, meta)
    for followup in result.followups:
        await self._queue.enqueue(followup, uow=uow)
    await uow.processed_tasks.mark(leased.idempotency_key)
    await uow.commit()  # atomic: state + outbox + followups + marker
finally:
    hb.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await hb
await self._safe_ack(leased, log)
```

(`return` statements inside the try run the `finally` first — the heartbeat never outlives `_process`. Note the failure paths return BEFORE the post-`finally` ack, exactly as today.)

```python
async def _safe_ack(self, leased: LeasedTask, log: Any) -> None:
    try:
        await self._queue.ack(leased.id, leased.lease_token)
        log.info("task.succeeded")
    except InvariantViolation:
        log.warning("task.ack.fenced")  # lease reclaimed mid-run; effects committed; dedup marker protects redelivery
```

In `_fail`, wrap the nack the same way (`except InvariantViolation: log.warning("task.nack.fenced")`). Add `import asyncio, contextlib`.

- [ ] **Step 4: Run new + old runner tests** — `.venv/bin/python -m pytest tests/unit/test_runner_heartbeat.py tests/unit/test_runner.py -q` → all pass (old tests unmodified; if a FakeQueue there lacks `extend_lease`, the ABC default `NotImplementedError` must not be hit — heartbeat first fires after `lease/3 = 20s`, far beyond unit-test runtime; verify, don't assume).

- [ ] **Step 5: Full suite + lint** — `.venv/bin/python -m pytest -q && .venv/bin/ruff check src/vpipe/core/runner.py tests/unit/test_runner_heartbeat.py && .venv/bin/lint-imports` → green / clean / 3 kept.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/core/runner.py tests/unit/test_runner_heartbeat.py
git commit -m "feat(runner): lease heartbeat, handle timeout, fenced ack/nack"
```

---

### Task 6: Repository-Protocol relocation (delete the whitelist)

**Files:**
- Create: `src/vpipe/contexts/movies/repository.py`, `src/vpipe/contexts/clips/repository.py`, `src/vpipe/workers/uow.py`
- Modify: `src/vpipe/core/ports/repository.py` (narrow), `src/vpipe/contexts/clips/application.py` (uow type), `pyproject.toml` (DELETE both `ignore_imports` blocks + NOTE)
- Test: existing suite + `lint-imports`; update any test importing the moved Protocols (grep first: `grep -rn "MovieRepository\|ClipRepository\|TranscriptRepository" src tests`)

**Interfaces:**
- Produces: `contexts/movies/repository.py`: `MovieRepository(Repository["Movie"], Protocol)` (`get_by_source_path`), `TranscriptRepository(Protocol)` (`add`, `get_for_movie`), `MoviesUnitOfWork(UnitOfWork, Protocol)` with `movies`/`transcripts` attrs (all `@runtime_checkable`, plain runtime imports of own-context domain types). `contexts/clips/repository.py`: `ClipRepository(Repository["Clip"], Protocol)` (`list_for_movie`), `ClipsUnitOfWork(UnitOfWork, Protocol)` with `clips`. `workers/uow.py`: `PipelineUnitOfWork(MoviesUnitOfWork, ClipsUnitOfWork, Protocol)`. Core `UnitOfWork` narrowed to `tenant, processed_tasks, session, __aenter__/__aexit__, commit, rollback, add_event`.

- [ ] **Step 1: Write the failing test** — a boundary assertion: delete both `ignore_imports` blocks (and the explanatory NOTE comment) from `pyproject.toml` FIRST, run `.venv/bin/lint-imports` → **BROKEN** (this is the RED state: the type-only edges still exist in core).

- [ ] **Step 2: Create the context repository modules.** `src/vpipe/contexts/movies/repository.py`:

```python
"""Movies-context persistence Protocols (moved from core so core stays domain-agnostic)."""
from __future__ import annotations

from typing import Protocol, runtime_checkable
from uuid import UUID

from vpipe.contexts.movies.domain import Movie, TranscriptRecord
from vpipe.core.ports.repository import Repository, UnitOfWork


@runtime_checkable
class MovieRepository(Repository[Movie], Protocol):
    async def get_by_source_path(self, path: str) -> Movie | None: ...


@runtime_checkable
class TranscriptRepository(Protocol):
    async def add(self, rec: TranscriptRecord) -> TranscriptRecord: ...
    async def get_for_movie(self, movie_id: UUID) -> TranscriptRecord | None: ...


@runtime_checkable
class MoviesUnitOfWork(UnitOfWork, Protocol):
    movies: MovieRepository
    transcripts: TranscriptRepository
```

`src/vpipe/contexts/clips/repository.py`:

```python
"""Clips-context persistence Protocols (ISP: clips declares exactly what it consumes)."""
from __future__ import annotations

from typing import Protocol, runtime_checkable
from uuid import UUID

from vpipe.contexts.clips.domain import Clip
from vpipe.core.ports.repository import Repository, UnitOfWork


@runtime_checkable
class ClipRepository(Repository[Clip], Protocol):
    async def list_for_movie(self, movie_id: UUID) -> list[Clip]: ...


@runtime_checkable
class ClipsUnitOfWork(UnitOfWork, Protocol):
    clips: ClipRepository
```

`src/vpipe/workers/uow.py`:

```python
"""Composed persistence surface for workers that touch both contexts."""
from __future__ import annotations

from typing import Protocol, runtime_checkable

from vpipe.contexts.clips.repository import ClipsUnitOfWork
from vpipe.contexts.movies.repository import MoviesUnitOfWork


@runtime_checkable
class PipelineUnitOfWork(MoviesUnitOfWork, ClipsUnitOfWork, Protocol):
    pass
```

- [ ] **Step 3: Narrow `src/vpipe/core/ports/repository.py`** — delete the `MovieRepository`/`ClipRepository`/`TranscriptRepository` Protocol definitions, the `movies`/`clips`/`transcripts` attribute declarations on `UnitOfWork`, and the `TYPE_CHECKING` imports of `Movie`/`Clip`/`TranscriptRecord` (keep the `AsyncSession` one). Keep `Repository[T]`, `ProcessedTaskRepository`, and the narrowed `UnitOfWork` (`tenant, processed_tasks, session, __aenter__/__aexit__, commit, rollback, add_event`). Update the module docstring.

- [ ] **Step 4: Repoint consumers.** In `src/vpipe/contexts/clips/application.py`: `from vpipe.contexts.clips.repository import ClipsUnitOfWork` and type `DiscoverClips.execute(self, uow: ClipsUnitOfWork, ...)`. Grep for any other importer of the moved names (`src/`, `tests/`) and repoint to the new modules. Worker bodies keep duck-typed `ctx.uow.movies` (WorkerContext stays typed as core `UnitOfWork`).

- [ ] **Step 5: Verify GREEN** — `.venv/bin/lint-imports` → `Contracts: 3 kept, 0 broken` with **zero** `ignore_imports` in pyproject; `.venv/bin/python -m pytest -q` → full suite green (structural typing: concrete `SqlAlchemyUnitOfWork` satisfies all Protocols unchanged); `.venv/bin/ruff check src tests` clean.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/contexts/movies/repository.py src/vpipe/contexts/clips/repository.py \
        src/vpipe/workers/uow.py src/vpipe/core/ports/repository.py \
        src/vpipe/contexts/clips/application.py pyproject.toml
git commit -m "refactor(arch): relocate repository Protocols into contexts; delete import-linter whitelist"
```

---

### Task 7: `CandidateSpan` + `MovieAnalyzed` v2 + `mark_analyzed` guard fix — **[RED WINDOW OPENS]**

**Files:**
- Modify: `src/vpipe/contexts/movies/integration.py` (add `CandidateSpan`; evolve `MovieAnalyzed`)
- Modify: `src/vpipe/contexts/movies/domain.py` (`mark_analyzed` validation)
- Test: `tests/unit/test_movie_domain.py` (update helpers + new cases)

**Interfaces:**
- Produces (VERBATIM for T8/T10/T12): `CandidateSpan(BaseModel, extra="forbid"){start: float, end: float, viral_score: float = Field(ge=0.0, le=1.0), emotion: str, excerpt: str}`; `MovieAnalyzed{schema_version: int = 2, movie_id, scene_count, dominant_emotion, candidate_spans: list[CandidateSpan], language}`; `mark_analyzed` accepts spans as dicts OR `CandidateSpan` instances, guard-first.
- **DECLARED BREAKAGE (expected, fixed T12/T13):** the stub `movie_analysis` worker still emits tuple spans → its unit tests + the three e2e files go red. Gate on THIS task's tests; assert no NEW failures beyond the declared set.

- [ ] **Step 1: Write the failing tests** — in `tests/unit/test_movie_domain.py`, update the existing analyzed-path helpers to dict spans and add:

```python
_SPAN = {"start": 10.0, "end": 25.0, "viral_score": 0.8, "emotion": "joy", "excerpt": "hello"}
_ANALYSIS = {"scene_count": 1, "dominant_emotion": "joy", "candidate_spans": [_SPAN]}


def test_mark_analyzed_accepts_dict_and_instance_spans() -> None:
    m = _transcribed_movie()   # existing helper (REGISTERED->SCANNED->TRANSCRIBED)
    m.pull_events()
    m.mark_analyzed({**_ANALYSIS, "candidate_spans": [CandidateSpan.model_validate(_SPAN), _SPAN]})
    [(ev, _meta)] = m.pull_events()
    assert ev.event_type == "movie.analyzed" and ev.schema_version == 2
    assert all(isinstance(s, CandidateSpan) for s in ev.candidate_spans)
    assert ev.candidate_spans[0].excerpt == "hello"


def test_mark_analyzed_rejects_malformed_span_without_transitioning() -> None:
    m = _transcribed_movie()
    with pytest.raises(InvariantViolation):
        m.mark_analyzed({**_ANALYSIS, "candidate_spans": [(10.0, 25.0)]})  # legacy tuple: loud failure
    assert m.status is MovieStatus.TRANSCRIBED  # guard-first: no transition


def test_mark_analyzed_allows_empty_spans() -> None:
    # The DOMAIN stays permissive (zero-clip policy lives in the worker).
    m = _transcribed_movie()
    m.mark_analyzed({**_ANALYSIS, "candidate_spans": []})
    assert m.status is MovieStatus.ANALYZED
```

Update every other test in the file that passes tuple spans to use `_SPAN`-style dicts.

- [ ] **Step 2: Run, see FAIL** — `CandidateSpan` unknown / `mark_analyzed` coerces tuples.

- [ ] **Step 3: Add `CandidateSpan` + evolve `MovieAnalyzed`** in `integration.py`:

```python
class CandidateSpan(BaseModel):
    """An LLM-selected clip candidate. Published event vocabulary (movies context owns it)."""

    model_config = ConfigDict(extra="forbid")

    start: float
    end: float
    viral_score: float = Field(ge=0.0, le=1.0)  # worker pre-clamps; bounds enforced OUTSIDE the LLM strict boundary
    emotion: str                                 # plain str on the wire; the Emotion Literal lives at the LLM boundary
    excerpt: str                                 # may be "" when no segment overlaps
```

In `MovieAnalyzed`: change `candidate_spans: list[tuple[float, float]]` → `candidate_spans: list[CandidateSpan]` and add the field `schema_version: int = 2` (check how `EventMeta`/`DomainEvent` carries `schema_version` — if it lives on `EventMeta`, set it there via `make_meta`/`_record` for this event instead; match the existing mechanism, do not invent a second one).

- [ ] **Step 4: Fix `mark_analyzed`** in `domain.py` — replace the coercion block (current lines ~179-186):

```python
        try:
            scene_count = int(summary["scene_count"])
            dominant_emotion = str(summary["dominant_emotion"])
            candidate_spans = [CandidateSpan.model_validate(s) for s in summary["candidate_spans"]]
        except (TypeError, ValueError, ValidationError) as exc:
            raise InvariantViolation(
                f"summary has invalid field types for mark_analyzed: {exc}"
            ) from exc
```

(`ValidationError` is a `ValueError` subclass but list it explicitly for clarity; import it from `pydantic`. `model_validate` accepts instances AND dicts. The old `tuple(span)` would have silently coerced a dict into a tuple of its KEYS — that latent bug dies here.)

- [ ] **Step 5: Run this task's tests + record the red set** — `.venv/bin/python -m pytest tests/unit/test_movie_domain.py -q` → pass. Run `.venv/bin/python -m pytest -q` and CONFIRM the failures are exactly the declared set (stub movie-analysis worker tests + 3 e2e files); list them in the report.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/contexts/movies/integration.py src/vpipe/contexts/movies/domain.py tests/unit/test_movie_domain.py
git commit -m "feat(movies)!: MovieAnalyzed v2 with enriched CandidateSpan payload"
```

---

### Task 8: Clips side — `Clip.discover(transcript=)`, `SpanView`, `DiscoverClips`, `ClipDiscovery` parse

**Files:**
- Modify: `src/vpipe/contexts/clips/domain.py` (`Clip.discover` kwarg)
- Modify: `src/vpipe/contexts/clips/application.py` (`SpanView` Protocol; `execute` over spans)
- Modify: `src/vpipe/workers/clip_discovery.py` (parse `CandidateSpan`)
- Test: `tests/unit/test_clip_domain.py`, `tests/integration/test_clip_repository.py` (only if touched), `tests/unit/test_workers.py` (clip-discovery cases)

**Interfaces:**
- Consumes: T7 `CandidateSpan`.
- Produces: `SpanView(Protocol){start: float, end: float, viral_score: float, emotion: str, excerpt: str}`; `DiscoverClips.execute(self, uow: ClipsUnitOfWork, movie: MovieView, spans: Sequence[SpanView]) -> list[Clip]`; `Clip.discover(..., transcript: str | None = None)`.

- [ ] **Step 1: Write the failing tests.** In `tests/unit/test_clip_domain.py`:

```python
def test_discover_with_transcript_sets_field_and_event() -> None:
    clip = Clip.discover(tenant_id=_TENANT, movie_id=_MOVIE, rng=TimeRange(start=1.0, end=20.0),
                         viral_score=0.5, emotion="joy", transcript="what was said")
    assert clip.transcript == "what was said"
    [(ev, _meta)] = clip.pull_events()
    assert ev.transcript == "what was said"   # event built AT construction, not stale
```

In `tests/unit/test_workers.py` (clip-discovery section) — update the task payload to enriched dicts and assert enrichment lands:

```python
_SPANS = [
    {"start": 10.0, "end": 25.0, "viral_score": 0.9, "emotion": "joy", "excerpt": "aa"},
    {"start": 60.0, "end": 78.0, "viral_score": 0.4, "emotion": "awe", "excerpt": ""},
]

async def test_clip_discovery_persists_enrichment() -> None:
    movie = _scanned_and_analyzed_movie()      # whatever helper exists; movie.duration >= 78
    ctx = _fake_ctx(movie)
    result = await ClipDiscovery().handle(_task_for(movie, payload={"candidate_spans": _SPANS}), ctx)
    clips = ctx.uow.clips.added
    assert clips[0].viral_score == 0.9 and clips[0].emotion == "joy" and clips[0].transcript == "aa"
    assert clips[1].transcript is None         # excerpt "" -> None
    assert len(result.events) == 2


async def test_clip_discovery_rejects_legacy_tuple_payload() -> None:
    movie = _scanned_and_analyzed_movie()
    ctx = _fake_ctx(movie)
    with pytest.raises(InvariantViolation):
        await ClipDiscovery().handle(_task_for(movie, payload={"candidate_spans": [[10.0, 25.0]]}), ctx)
```

- [ ] **Step 2: Run, see FAIL.**

- [ ] **Step 3: Implement.** `clips/domain.py` — `Clip.discover` signature gains `transcript: str | None = None`, passed into the `cls(...)` constructor **before** the `ClipDiscovered` event is built (the event already reads `clip.transcript` — construction-time is what keeps it non-stale). `clips/application.py`:

```python
class SpanView(Protocol):
    """Structural view of an enriched candidate span (movies context owns the model)."""

    start: float
    end: float
    viral_score: float
    emotion: str
    excerpt: str
```

`DiscoverClips.execute(self, uow: ClipsUnitOfWork, movie: MovieView, spans: Sequence[SpanView]) -> list[Clip]` — keep the duration guard and the `(float(s.start), float(s.end))` dedup; clip construction becomes:

```python
            clip = Clip.discover(
                tenant_id=movie.tenant_id,
                movie_id=movie.id,
                rng=TimeRange(start=float(s.start), end=float(s.end)),
                viral_score=s.viral_score,
                emotion=s.emotion,
                transcript=s.excerpt or None,
            )
```

`workers/clip_discovery.py` — replace the tuple parse:

```python
        raw = task.payload.get("candidate_spans", [])
        try:
            spans = [CandidateSpan.model_validate(s) for s in raw]
        except ValidationError as exc:
            raise InvariantViolation(f"clip_discovery: invalid candidate_spans payload: {exc}") from exc
        clips = await self._use_case.execute(ctx.uow, movie, spans)
```

(`from vpipe.contexts.movies.integration import CandidateSpan` — workers may import both contexts; `from pydantic import ValidationError`.)

- [ ] **Step 4: Run this task's tests** — `.venv/bin/python -m pytest tests/unit/test_clip_domain.py tests/unit/test_workers.py -k "clip" -q` and the clips integration file → pass. Full-suite failures must still be exactly the declared red set.

- [ ] **Step 5: Lint + commit**

```bash
.venv/bin/ruff check src/vpipe/contexts/clips src/vpipe/workers/clip_discovery.py && .venv/bin/lint-imports
git add src/vpipe/contexts/clips src/vpipe/workers/clip_discovery.py tests/unit/test_clip_domain.py tests/unit/test_workers.py
git commit -m "feat(clips): enriched span consumption — viral_score/emotion/transcript on discovery"
```

---

### Task 9: Reducer zero-join guard (deadlock fix)

**Files:**
- Modify: `src/vpipe/core/pipeline.py` (`_dispatch`)
- Test: `tests/unit/test_pipeline_reducer.py`

**Interfaces:** consumes/produces nothing new — a 4-line behavior fix: advancing INTO a join stage with an EMPTY join-source list completes the workflow immediately instead of dispatching a stage that can never join (today: workflow stuck RUNNING forever).

- [ ] **Step 1: Write the failing test** — in `tests/unit/test_pipeline_reducer.py` (reuse the existing join-pipeline fixtures):

```python
def test_empty_join_source_completes_immediately_with_no_dispatch() -> None:
    reducer, state = _join_pipeline_reducer_and_state()   # existing helper style: 2-stage w/ join_count_from
    _advance_to_pre_join_stage(reducer, state)            # drive to the stage BEFORE the join stage
    cmds = reducer(state, "movie.analyzed", {"movie_id": str(uuid4()), "candidate_spans": []})
    assert len(cmds) == 1 and isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_ids": []}
    # terminal: further events are ignored
    assert reducer(state, "clip.discovered", {"clip_id": "x"}) == []
```

(Adapt helper names to the file's actual fixtures — read it first; the assertion set is what matters.)

- [ ] **Step 2: Run, see FAIL** — today it returns a `DispatchTask`.

- [ ] **Step 3: Implement** — in `_dispatch` (src/vpipe/core/pipeline.py, the `if stage.join_count_from is not None:` block at ~lines 80-83):

```python
        if stage.join_count_from is not None:
            items = payload.get(stage.join_count_from) or []
            if not items:
                # Nothing will ever emit the join events: complete now instead of
                # dispatching a stage that can never join (deadlock otherwise).
                state[_STAGE_INDEX] = len(stages)
                return [Complete(result={"clip_ids": []})]
            state[_JOIN_EXPECTED] = len(items)
            state[_JOIN_IDS] = []
```

- [ ] **Step 4: Run** — `.venv/bin/python -m pytest tests/unit/test_pipeline_reducer.py -q` → pass; full suite: red set unchanged.

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/core/pipeline.py tests/unit/test_pipeline_reducer.py
git commit -m "fix(pipeline): empty join source completes workflow instead of deadlocking"
```

---

### Task 10: Pure analysis module (`contexts/movies/analysis.py`)

**Files:**
- Create: `src/vpipe/contexts/movies/analysis.py`
- Test: `tests/unit/test_movie_analysis_selection.py`

**Interfaces:**
- Consumes: T1 `LlmMessage`; `TranscriptSegment` (`core/ports/stt.py`); T7 `CandidateSpan`; `InvariantViolation`.
- Produces (VERBATIM for T12): `Emotion = Literal["joy","surprise","anger","sadness","fear","tension","humor","awe"]`; `ClipCandidate{start: float, end: float, viral_score: float, emotion: Emotion, reason: str}`; `ClipSelection{dominant_emotion: Emotion, candidates: list[ClipCandidate]}` (both `extra="forbid"`); `ClipRules(BaseModel, frozen){min_clip_s: float = 15.0, max_clip_s: float = 60.0, max_clips: int = 8}`; `build_discovery_prompt(*, title: str, language: str, duration: float, segments: Sequence[TranscriptSegment], rules: ClipRules) -> list[LlmMessage]`; `estimate_tokens(messages) -> int`; `guard_prompt_size(messages, *, max_input_tokens: int) -> None`; `validate_candidates(selection: ClipSelection, *, segments: Sequence[TranscriptSegment], movie_duration: float, rules: ClipRules) -> list[CandidateSpan]`.

- [ ] **Step 1: Write the failing table-driven tests** — `tests/unit/test_movie_analysis_selection.py`:

```python
"""Table-driven tests for the deterministic candidate validation pipeline."""
from __future__ import annotations

import math
import random

import pytest

from vpipe.contexts.movies.analysis import (
    ClipCandidate, ClipRules, ClipSelection,
    build_discovery_prompt, estimate_tokens, guard_prompt_size, validate_candidates,
)
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.stt import TranscriptSegment

_RULES = ClipRules()   # 15/60/8
_SEGS = [
    TranscriptSegment(start=0.0, end=10.0, text="alpha"),
    TranscriptSegment(start=10.0, end=20.0, text="bravo"),
    TranscriptSegment(start=20.0, end=30.0, text="charlie"),
]


def _cand(start: float, end: float, score: float = 0.5, emotion: str = "joy") -> ClipCandidate:
    return ClipCandidate(start=start, end=end, viral_score=score, emotion=emotion, reason="r")


def _sel(*cands: ClipCandidate) -> ClipSelection:
    return ClipSelection(dominant_emotion="joy", candidates=list(cands))


def _run(sel: ClipSelection, duration: float = 100.0, rules: ClipRules = _RULES):
    return validate_candidates(sel, segments=_SEGS, movie_duration=duration, rules=rules)


def test_in_bounds_passthrough_with_derived_excerpt() -> None:
    [span] = _run(_sel(_cand(0.0, 16.0, 0.9)))
    assert (span.start, span.end, span.viral_score) == (0.0, 16.0, 0.9)
    assert span.excerpt == "alpha bravo"      # [0,16) overlaps segs 1+2, not 3


def test_clamps_then_drops_and_trims() -> None:
    assert _run(_sel(_cand(-5.0, 20.0))) [0].start == 0.0            # start clamped
    assert _run(_sel(_cand(90.0, 130.0)), duration=100.0) == []      # 10s after end-clamp -> too short -> drop
    long = _run(_sel(_cand(0.0, 90.0)))[0]
    assert long.end == 60.0                                          # trimmed to start+max, hook kept
    assert _run(_sel(_cand(50.0, 40.0))) == []                       # inverted -> drop
    assert _run(_sel(_cand(0.0, 10.0))) == []                        # too short -> DROP, never padded
    assert _run(_sel(ClipCandidate(start=math.nan, end=20.0, viral_score=0.5, emotion="joy", reason="r"))) == []


def test_score_clamped_both_directions() -> None:
    assert _run(_sel(_cand(0.0, 20.0, 1.7)))[0].viral_score == 1.0
    assert _run(_sel(_cand(0.0, 20.0, -0.2)))[0].viral_score == 0.0


def test_overlap_keeps_higher_score_and_duplicates_collapse() -> None:
    spans = _run(_sel(_cand(0.0, 20.0, 0.5), _cand(10.0, 30.0, 0.9), _cand(10.0, 30.0, 0.9)))
    assert [(s.start, s.end) for s in spans] == [(10.0, 30.0)]


def test_adjacent_half_open_spans_do_not_overlap() -> None:
    spans = _run(_sel(_cand(0.0, 20.0, 0.5), _cand(20.0, 40.0, 0.9)))
    assert len(spans) == 2 and spans[0].start == 0.0                 # returned sorted by start


def test_cap_by_score_not_input_order() -> None:
    cands = [_cand(i * 20.0, i * 20.0 + 16.0, score=i / 10) for i in range(10)]  # scores 0.0..0.9
    spans = _run(_sel(*cands), duration=400.0)
    assert len(spans) == _RULES.max_clips
    assert min(s.viral_score for s in spans) == pytest.approx(0.2)   # lowest two dropped


def test_shuffled_input_is_deterministic() -> None:
    cands = [_cand(i * 20.0, i * 20.0 + 16.0, score=(i % 5) / 5) for i in range(10)]
    a = _run(_sel(*cands), duration=400.0)
    shuffled = list(cands); random.Random(7).shuffle(shuffled)
    b = _run(_sel(*shuffled), duration=400.0)
    assert a == b


def test_empty_selection_returns_empty() -> None:
    assert _run(_sel()) == []


def test_prompt_renders_segments_and_rules() -> None:
    msgs = build_discovery_prompt(title="T", language="en", duration=30.0, segments=_SEGS, rules=_RULES)
    assert msgs[0].role == "system" and "15" in msgs[0].content and "60" in msgs[0].content
    assert "[0.0-10.0] alpha" in msgs[1].content and "[20.0-30.0] charlie" in msgs[1].content


def test_guard_prompt_size() -> None:
    msgs = [build_discovery_prompt(title="T", language="en", duration=30.0, segments=_SEGS, rules=_RULES)[1]]
    guard_prompt_size(msgs, max_input_tokens=10_000)   # fine
    with pytest.raises(InvariantViolation):
        guard_prompt_size(msgs, max_input_tokens=1)
```

- [ ] **Step 2: Run, see FAIL** — module missing.

- [ ] **Step 3: Implement `src/vpipe/contexts/movies/analysis.py`** (pure: stdlib + pydantic + `vpipe.core` + own-context `integration`):

```python
"""Clip-discovery analysis: LLM schema, prompt, token guard, deterministic validation.

Pure module — the MovieAnalysis worker is thin orchestration around these
functions. The LLM returns raw seconds against a prompt that renders every
segment as "[start-end] text"; validate_candidates() arbitrates on our side
(clamp/trim/drop/de-overlap/cap) so no LLM misbehavior can violate ClipRules.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Literal

from pydantic import BaseModel, ConfigDict

from vpipe.contexts.movies.integration import CandidateSpan
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.stt import TranscriptSegment

Emotion = Literal["joy", "surprise", "anger", "sadness", "fear", "tension", "humor", "awe"]


class ClipCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start: float          # raw seconds; bounds prompt-instructed, ENFORCED by validate_candidates
    end: float
    viral_score: float
    emotion: Emotion      # Literal -> enum IS strict-mode enforced by OpenAI
    reason: str           # one line; goes to movie.meta only, never on Clip or the event


class ClipSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dominant_emotion: Emotion
    candidates: list[ClipCandidate]


class ClipRules(BaseModel):
    model_config = ConfigDict(frozen=True)

    min_clip_s: float = 15.0
    max_clip_s: float = 60.0
    max_clips: int = 8


def build_discovery_prompt(
    *, title: str, language: str, duration: float,
    segments: Sequence[TranscriptSegment], rules: ClipRules,
) -> list[LlmMessage]:
    system = (
        "You select the most viral short-form clip candidates from a movie transcript.\n"
        f"Rules: each span must be {rules.min_clip_s:.0f}-{rules.max_clip_s:.0f} seconds long; "
        f"return at most {rules.max_clips} candidates; spans must not overlap; "
        f"spans must lie within [0, {duration:.1f}] seconds; viral_score is in [0, 1]; "
        "reason is one short line. Prefer self-contained, high-emotion moments with a strong hook."
    )
    lines = "\n".join(f"[{s.start:.1f}-{s.end:.1f}] {s.text}" for s in segments)
    user = f"Title: {title}\nLanguage: {language}\nDuration: {duration:.1f}s\n\nTranscript:\n{lines}"
    return [LlmMessage(role="system", content=system), LlmMessage(role="user", content=user)]


def estimate_tokens(messages: Sequence[LlmMessage]) -> int:
    return sum(len(m.content) for m in messages) // 4   # chars/4 heuristic; no tiktoken dep


def guard_prompt_size(messages: Sequence[LlmMessage], *, max_input_tokens: int) -> None:
    est = estimate_tokens(messages)
    if est > max_input_tokens:
        raise InvariantViolation(f"transcript too large for llm: ~{est} tokens > {max_input_tokens}")


def _excerpt(segments: Sequence[TranscriptSegment], start: float, end: float) -> str:
    return " ".join(s.text for s in segments if s.start < end and s.end > start)


def validate_candidates(
    selection: ClipSelection, *, segments: Sequence[TranscriptSegment],
    movie_duration: float, rules: ClipRules,
) -> list[CandidateSpan]:
    """Deterministic clamp -> trim/drop -> rank -> de-overlap -> cap -> excerpt."""
    cleaned: list[tuple[float, float, float, str]] = []
    for c in selection.candidates:
        if not (math.isfinite(c.start) and math.isfinite(c.end) and math.isfinite(c.viral_score)):
            continue
        start = max(0.0, c.start)
        end = min(movie_duration, c.end)
        if end <= start:
            continue
        if end - start > rules.max_clip_s:
            end = start + rules.max_clip_s          # trim: keep the hook at the start
        if end - start < rules.min_clip_s:
            continue                                 # DROP: padding would manufacture unselected content
        score = min(1.0, max(0.0, c.viral_score))
        cleaned.append((round(start, 3), round(end, 3), score, c.emotion))

    cleaned.sort(key=lambda t: (-t[2], t[0], t[1]))  # total deterministic order
    kept: list[tuple[float, float, float, str]] = []
    for start, end, score, emotion in cleaned:
        if any(start < k_end and end > k_start for k_start, k_end, _, _ in kept):
            continue                                 # higher score already holds the ground
        kept.append((start, end, score, emotion))
        if len(kept) >= rules.max_clips:
            break

    kept.sort(key=lambda t: t[0])                    # stable event/join order
    return [
        CandidateSpan(start=start, end=end, viral_score=score, emotion=emotion,
                      excerpt=_excerpt(segments, start, end))
        for start, end, score, emotion in kept
    ]
```

- [ ] **Step 4: Run + lint** — `.venv/bin/python -m pytest tests/unit/test_movie_analysis_selection.py -q && .venv/bin/ruff check src/vpipe/contexts/movies/analysis.py tests/unit/test_movie_analysis_selection.py && .venv/bin/lint-imports` → all pass / clean / 3 kept.

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/contexts/movies/analysis.py tests/unit/test_movie_analysis_selection.py
git commit -m "feat(movies): pure LLM analysis module — schema, prompt, deterministic validation"
```

---

### Task 11: Config + composition (LLM knobs, factories, runner knobs)

**Files:**
- Modify: `src/vpipe/core/config.py` (`LlmSettings`, `ClipRulesSettings`, `WorkerRuntimeSettings`)
- Modify: `src/vpipe/composition/registry.py` (`LLM_FACTORIES`)
- Modify: `src/vpipe/composition/container.py` (`_llm_default`, register factories, defaults entry)
- Modify: `src/vpipe/composition/workers.py` (construct `MovieAnalysis(rules=..., max_input_tokens=...)` — the STUB still takes no args until T12; pass nothing yet if its ctor is unchanged, or land this line in T12; decide by reading the file — the REQUIREMENT is that after T12 the registry passes settings-derived values)
- Modify: `src/vpipe/interfaces/cli.py` (thread `Settings.workers` lease/heartbeat/handle_timeout into `WorkerRunner`)
- Modify: `config/base.yaml`, `config/docker.yaml`
- Test: `tests/integration/test_container_media.py` (extend), `tests/unit/test_config.py` (extend if present)

**Interfaces:**
- Consumes: T2/T3 factories; T5 runner knobs; T10 `ClipRules`.
- Produces (VERBATIM):

```python
class LlmSettings(BaseModel):
    provider: Literal["fake", "openai"] = "fake"
    openai_model: str = "gpt-4o-mini"
    openai_api_key: str | None = Field(default_factory=lambda: os.environ.get("OPENAI_API_KEY"))
    temperature: float = 0.0
    max_output_tokens: int = 1500
    max_input_tokens: int = 100_000
    timeout_s: float = 120.0
    sdk_max_retries: int = 2

class ClipRulesSettings(BaseModel):
    min_clip_s: float = 15.0
    max_clip_s: float = 60.0
    max_clips: int = 8

class WorkerRuntimeSettings(BaseModel):
    lease_s: float = 60.0
    heartbeat_every_s: float | None = None    # None -> lease/3
    handle_timeout_s: float = 900.0
```

plus `Settings.llm/clip_rules/workers` fields; `LLM_FACTORIES = [FakeLlmFactory(), OpenAiLlmFactory()]`; `_llm_default(settings)` mirroring `_stt_default` (fake → `FakeLlmConfig()`; openai → lazy-import `OpenAiLlmConfig(api_key=settings.llm.openai_api_key or "", model=..., temperature=..., max_output_tokens=..., timeout_s=..., sdk_max_retries=...)`); `ProviderKind.LLM` in the container defaults dict.

- [ ] **Step 1: Write the failing tests** — extend `tests/integration/test_container_media.py`:

```python
async def test_local_container_resolves_fake_llm() -> None:
    container, stack = await build_container(load_settings("local"))
    try:
        resolver = container.resolver_factory(TenantContext(tenant_id=new_tenant_id()))
        from vpipe.plugins.llm_fake import FakeLlmProvider
        assert isinstance(resolver.resolve(ProviderKind.LLM), FakeLlmProvider)
    finally:
        await stack.aclose()


def test_settings_have_llm_clip_rules_and_worker_knobs() -> None:
    s = load_settings("local")
    assert s.llm.provider == "fake" and s.llm.openai_model == "gpt-4o-mini"
    assert s.clip_rules.max_clips == 8 and s.clip_rules.min_clip_s == 15.0
    assert s.workers.lease_s == 60.0 and s.workers.handle_timeout_s == 900.0
```

- [ ] **Step 2: Run, see FAIL.**

- [ ] **Step 3: Implement** — settings classes exactly as in Produces (in `core/config.py`, following the existing `SttSettings` placement/pattern, `import os` if missing); registry `LLM_FACTORIES`; container `_llm_default` mirroring `_stt_default` including the lazy import + note that the factory's empty-key guard fires at resolve-time; add `ProviderKind.LLM: _llm_default(settings)` to the defaults dict and `*LLM_FACTORIES` to the registration list; YAML — `config/base.yaml` gains:

```yaml
llm:
  provider: fake
clip_rules:
  min_clip_s: 15
  max_clip_s: 60
  max_clips: 8
```

`config/docker.yaml` gains:

```yaml
llm:
  provider: openai
  openai_model: gpt-4o-mini
```

(API key NEVER in YAML.) In `interfaces/cli.py`, where `run-worker` constructs `WorkerRunner`, thread:

```python
lease=timedelta(seconds=settings.workers.lease_s),
heartbeat_every=(timedelta(seconds=settings.workers.heartbeat_every_s)
                 if settings.workers.heartbeat_every_s else None),
handle_timeout=timedelta(seconds=settings.workers.handle_timeout_s),
```

(Read the current `run-worker` body first — it may already take a `--lease` option; settings become the default, the CLI option overrides if present.)

- [ ] **Step 4: Run + lint** — targeted tests + `.venv/bin/python -m pytest -q` (red set unchanged) + ruff + `lint-imports` (3 kept).

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/core/config.py src/vpipe/composition config/ src/vpipe/interfaces/cli.py \
        tests/integration/test_container_media.py tests/unit/test_config.py
git commit -m "feat(composition): LLM provider wiring, clip rules, worker runtime knobs"
```

---

### Task 12: `MovieAnalysis` worker rewrite — **[stub tests go GREEN]**

**Files:**
- Rewrite: `src/vpipe/workers/movie_analysis.py`
- Modify: `src/vpipe/composition/workers.py` (construct with settings-derived `rules`/`max_input_tokens`)
- Test: rewrite the movie-analysis section of `tests/unit/test_workers.py`

**Interfaces:**
- Consumes: T10 module (`build_discovery_prompt`, `guard_prompt_size`, `validate_candidates`, `ClipRules`, `ClipSelection`); T1/T2 LLM port + fake; T7 `mark_analyzed`; `TranscriptRecord` repo (`ctx.uow.transcripts`); `Transcript` model + tenant-scoped storage read (mirror the `Transcription` worker's `_download`/read pattern — read `src/vpipe/workers/transcription.py` first).
- Produces: `MovieAnalysis(Worker)` with `def __init__(self, *, rules: ClipRules | None = None, max_input_tokens: int = 100_000)` (defaults keep composition working pre-wiring), `task_type="movie_analysis"`.

- [ ] **Step 1: Write the failing tests** — replace the stub-era movie-analysis tests in `tests/unit/test_workers.py`:

```python
class _CountingLlm:
    def __init__(self, selection=None, raises=None):
        self.calls = 0
        self._selection = selection
        self._raises = raises
    async def complete_structured(self, messages, *, schema, **_kw):
        self.calls += 1
        if self._raises:
            raise self._raises
        return StructuredCompletion(output=self._selection, usage=LlmUsage(input_tokens=100, output_tokens=20), model="stub")


def _selection_two_spans() -> ClipSelection:
    return ClipSelection(dominant_emotion="joy", candidates=[
        ClipCandidate(start=0.0, end=16.0, viral_score=0.9, emotion="joy", reason="hook"),
        ClipCandidate(start=30.0, end=48.0, viral_score=0.7, emotion="surprise", reason="twist"),
    ])


async def test_movie_analysis_happy_path_enriched_event_and_meta() -> None:
    movie, ctx, llm = _transcribed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    result = await MovieAnalysis().handle(_task_for(movie), ctx)
    assert movie.status is MovieStatus.ANALYZED
    [(ev, _)] = [e for e in result.events if e[0].event_type == "movie.analyzed"]
    assert len(ev.candidate_spans) == 2 and ev.candidate_spans[0].viral_score == 0.9
    assert ev.candidate_spans[0].excerpt          # derived from transcript segments
    assert movie.meta["analysis"]["model"] == "stub"
    assert movie.meta["analysis"]["reasons"] == ["hook", "twist"]


async def test_movie_analysis_idempotent_skip_never_touches_llm() -> None:
    movie, ctx, llm = _analyzed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    result = await MovieAnalysis().handle(_task_for(movie), ctx)
    assert result.events == [] and llm.calls == 0     # the never-re-pay guarantee


async def test_movie_analysis_missing_transcript_record_is_terminal() -> None:
    movie, ctx, _ = _transcribed_env(llm=_CountingLlm(), transcript_record=None)
    with pytest.raises(InvariantViolation):
        await MovieAnalysis().handle(_task_for(movie), ctx)


async def test_movie_analysis_retryable_and_output_errors_propagate() -> None:
    movie, ctx, _ = _transcribed_env(llm=_CountingLlm(raises=RetryableError("429")))
    with pytest.raises(RetryableError):
        await MovieAnalysis().handle(_task_for(movie), ctx)
    movie2, ctx2, _ = _transcribed_env(llm=_CountingLlm(raises=LlmOutputError("refused")))
    with pytest.raises(LlmOutputError):
        await MovieAnalysis().handle(_task_for(movie2), ctx2)


async def test_movie_analysis_all_invalid_candidates_is_terminal() -> None:
    bad = ClipSelection(dominant_emotion="joy", candidates=[
        ClipCandidate(start=0.0, end=5.0, viral_score=0.9, emotion="joy", reason="too short")])
    movie, ctx, _ = _transcribed_env(llm=_CountingLlm(selection=bad))
    with pytest.raises(InvariantViolation, match="no valid candidate spans"):
        await MovieAnalysis().handle(_task_for(movie), ctx)


async def test_movie_analysis_oversized_prompt_fails_before_llm() -> None:
    movie, ctx, llm = _transcribed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    with pytest.raises(InvariantViolation):
        await MovieAnalysis(max_input_tokens=1).handle(_task_for(movie), ctx)
    assert llm.calls == 0
```

Build `_transcribed_env(...)`/`_analyzed_env(...)` helpers: a TRANSCRIBED movie (duration 90.0), a `TranscriptRecord` in the fake `uow.transcripts`, the transcript object bytes in the fake storage under the record's bucket/key, and a fake resolver whose `resolve(LLM)` returns the counting stub (extend the existing fake-resolver used by the transcription-worker tests).

- [ ] **Step 2: Run, see FAIL** — the stub worker has no LLM path.

- [ ] **Step 3: Rewrite `src/vpipe/workers/movie_analysis.py`:**

```python
"""MovieAnalysis worker: transcript -> LLM clip selection -> enriched candidate spans."""
from __future__ import annotations

import tempfile  # not needed if storage read is buffered; mirror transcription.py's read helper
from typing import ClassVar

from vpipe.contexts.movies.analysis import (
    ClipRules, ClipSelection, build_discovery_prompt, guard_prompt_size, validate_candidates,
)
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.llm import LlmProvider
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.ports.stt import Transcript
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class MovieAnalysis(Worker):
    task_type: ClassVar[str] = "movie_analysis"

    def __init__(self, *, rules: ClipRules | None = None, max_input_tokens: int = 100_000) -> None:
        self._rules = rules or ClipRules()
        self._max_input_tokens = max_input_tokens

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} not found")
        if movie.status != MovieStatus.TRANSCRIBED:
            # Idempotent skip BEFORE any provider resolution: a post-commit
            # redelivery never re-pays the API.
            ctx.logger.info("movie_analysis.skip_already_done",
                            movie_id=str(movie_id), status=movie.status.value)
            return WorkerResult()
        record = await ctx.uow.transcripts.get_for_movie(movie.id)
        if record is None:
            raise InvariantViolation(f"movie_analysis: no transcript record for movie {movie_id}")
        if movie.duration is None or movie.duration <= 0:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} has no duration")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        raw = bytearray()
        async for chunk in storage.get(ObjectRef(bucket=record.bucket, key=record.key)):
            raw.extend(chunk)
        transcript = Transcript.model_validate_json(bytes(raw))

        messages = build_discovery_prompt(
            title=movie.title, language=transcript.language,
            duration=movie.duration, segments=transcript.segments, rules=self._rules,
        )
        guard_prompt_size(messages, max_input_tokens=self._max_input_tokens)

        llm: LlmProvider = ctx.resolver.resolve(ProviderKind.LLM)
        result = await llm.complete_structured(messages, schema=ClipSelection)
        ctx.logger.info("movie_analysis.llm_usage", model=result.model,
                        input_tokens=result.usage.input_tokens,
                        output_tokens=result.usage.output_tokens)

        spans = validate_candidates(result.output, segments=transcript.segments,
                                    movie_duration=movie.duration, rules=self._rules)
        dropped = len(result.output.candidates) - len(spans)
        if dropped:
            ctx.logger.info("movie_analysis.candidates_dropped", count=dropped)
        if not spans:
            raise InvariantViolation("movie_analysis: no valid candidate spans")

        movie.meta = {**movie.meta, "analysis": {
            "model": result.model,
            "input_tokens": result.usage.input_tokens,
            "output_tokens": result.usage.output_tokens,
            "reasons": [c.reason for c in result.output.candidates],
        }}
        movie.mark_analyzed({
            "scene_count": len(spans),
            "dominant_emotion": result.output.dominant_emotion,
            "candidate_spans": spans,
            "language": transcript.language,
        })
        await ctx.uow.movies.update(movie)
        return WorkerResult(events=movie.pull_events())
```

(Drop the `tempfile` import if unused. If `movie.meta` mutation conflicts with the Movie model's config, follow whatever pattern `Transcription`/`LibraryScanner` use for updating movie fields.)

In `composition/workers.py`, construct with settings: `MovieAnalysis(rules=ClipRules(**container.settings.clip_rules.model_dump()), max_input_tokens=container.settings.llm.max_input_tokens)`.

- [ ] **Step 4: Run** — `.venv/bin/python -m pytest tests/unit/test_workers.py -q` → ALL worker tests green (stub-era red closes). Full suite: only the 3 e2e files remain red (stale assertions — T13).

- [ ] **Step 5: Lint + commit**

```bash
.venv/bin/ruff check src/vpipe/workers src/vpipe/composition && .venv/bin/lint-imports
git add src/vpipe/workers/movie_analysis.py src/vpipe/composition/workers.py tests/unit/test_workers.py
git commit -m "feat(workers): real LLM MovieAnalysis — transcript to enriched candidate spans"
```

---

### Task 13: E2E + zero-span variant + gated real test + docs — **[RED WINDOW CLOSES]**

**Files:**
- Modify: `tests/e2e/test_slice.py`, `tests/e2e/test_crash_injection.py`, `tests/e2e/test_transcription_e2e.py` (new lifecycle + enriched assertions)
- Create: `tests/e2e/test_zero_span_dlq.py`, `tests/integration/test_llm_real.py` (gated)
- Modify: `README.md`, `.env.example`
- Test: full suite green.

**Interfaces:**
- Consumes: everything. FakeLlm canned spans `[0,16] 0.9 joy` + `[30,48] 0.7 surprise` against FakeVideo duration 90.0 and FakeStt segments `[0,2)+[2,4)`.

- [ ] **Step 1: Update the slice assertions.** In `tests/e2e/test_slice.py` (and mirror in `test_transcription_e2e.py`/`test_crash_injection.py` where they assert clips): expect exactly 2 clips with the FakeLlm-derived enrichment:

```python
    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    assert [(c.start_time, c.end_time) for c in clips] == [(0.0, 16.0), (30.0, 48.0)]
    assert clips[0].viral_score == 0.9 and clips[0].emotion == "joy"
    assert clips[0].transcript == "This is a fake transcript. It is deterministic for tests."
    assert clips[1].viral_score == 0.7 and clips[1].emotion == "surprise"
    assert clips[1].transcript is None      # no overlapping segments -> excerpt "" -> None (asserted honestly)
    movie = await env.get_movie(movie_id)
    assert movie.meta["analysis"]["reasons"]  # observability landed on the aggregate
```

Crash-injection keeps its exactly-once core UNCHANGED (still exactly 2 clips, never 4) — only the expected clip values update.

- [ ] **Step 2: Zero-span DLQ variant** — `tests/e2e/test_zero_span_dlq.py`: build the app/container with FakeLlm canned override `{"ClipSelection": {"dominant_emotion": "joy", "candidates": []}}` (thread it via the container's LLM default config or a test-profile Settings override — read how `test_container_media` builds containers and reuse), run the slice, and assert: the `movie_analysis` task dead-letters (status DEAD with `no valid candidate spans` in `last_error`), the movie stays `TRANSCRIBED`, the workflow is NOT completed. This pins decision #5.

- [ ] **Step 3: Gated real test** — `tests/integration/test_llm_real.py` (mirror `test_media_real.py` gating):

```python
openai_only = pytest.mark.skipif(
    os.getenv("OPENAI_API_KEY") is None or os.getenv("VPIPE_OPENAI") != "1",
    reason="requires OPENAI_API_KEY and VPIPE_OPENAI=1",
)

@openai_only
async def test_real_openai_selects_valid_spans() -> None:
    segments = [TranscriptSegment(start=i * 10.0, end=(i + 1) * 10.0, text=t) for i, t in enumerate([
        "We open on a quiet street.", "Suddenly a car flips over!", "The crowd gasps in shock.",
        "Our hero walks away slowly.", "An explosion rocks the block.", "Sirens wail in the distance.",
        "A child laughs, breaking the tension.", "The mayor gives a speech.",
        "Fireworks light the sky.", "Credits roll over applause.",
    ])]
    rules = ClipRules()
    messages = build_discovery_prompt(title="Synthetic", language="en", duration=100.0,
                                      segments=segments, rules=rules)
    provider = OpenAiLlmFactory().create(OpenAiLlmConfig(api_key=os.environ["OPENAI_API_KEY"]))
    result = await provider.complete_structured(messages, schema=ClipSelection)
    assert result.usage.input_tokens > 0
    spans = validate_candidates(result.output, segments=segments, movie_duration=100.0, rules=rules)
    assert len(spans) <= rules.max_clips
    for s in spans:      # schema/bounds only — never exact content
        assert 0.0 <= s.start < s.end <= 100.0
        assert 0.0 <= s.viral_score <= 1.0
        assert rules.min_clip_s <= (s.end - s.start) <= rules.max_clip_s
```

- [ ] **Step 4: Docs** — `README.md`: add `llm`/`clip_rules`/`workers` knobs to the config table; note the LLM stage in the pipeline description; gated-test instructions (`VPIPE_OPENAI=1 OPENAI_API_KEY=… pytest tests/integration/test_llm_real.py`); update the test count. `.env.example`: note `OPENAI_API_KEY` now serves BOTH STT and LLM. Keep the README-drift guard test green.

- [ ] **Step 5: FULL SUITE GREEN** — `.venv/bin/python -m pytest -q` → all pass (gated/docker skips only); `.venv/bin/ruff check src tests` clean; `.venv/bin/lint-imports` → 3 kept, **zero ignore_imports**.

- [ ] **Step 6: Commit**

```bash
git add tests/e2e tests/integration/test_llm_real.py README.md .env.example
git commit -m "test(e2e): LLM-discovered enriched clips end-to-end; zero-span DLQ; gated real LLM test"
```

---

## Definition of done (mirrors spec §8/§10)

- `LlmProvider` port + `LlmOutputError`; fake (CI default) + OpenAI (gated) adapters; `base_url` self-host knob; usage/model logged per call.
- `extend_lease` fenced on SQLite; 5 shared contract scenarios × both queues (Postgres coverage closed); runner heartbeat + `handle_timeout` + fenced ack/nack (pre-existing crash fixed).
- Reducer zero-join guard (pre-existing deadlock fixed).
- `CandidateSpan`/`MovieAnalyzed` v2; `mark_analyzed` guard-first (dict-coercion bug fixed); clips persist `viral_score`/`emotion`/`transcript`.
- Pure `analysis.py` (prompt/token-guard/deterministic validation, table-driven-tested).
- Real `MovieAnalysis` worker: idempotent (LLM never resolved on skip), resilient, spend-logged, zero-span → DLQ.
- Repository Protocols relocated; **import-linter green with ZERO `ignore_imports`**.
- Config knobs (`llm`, `clip_rules`, `workers`); e2e green on fakes with enriched assertions + zero-span DLQ variant; gated real-LLM test; README/.env.example updated; full suite green.
