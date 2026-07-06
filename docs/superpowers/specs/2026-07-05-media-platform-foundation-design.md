# AI Media Processing Platform — Foundation Design (Increment 0 + 1)

- **Status:** Approved design, pending spec review
- **Date:** 2026-07-05
- **Scope:** Architecture foundation (docs + skeleton + core seams) plus ONE thin vertical slice running end-to-end.
- **Out of scope:** Real media processing (FFmpeg/Whisper), the other 15 workers, real plugin providers beyond storage, publishing, analytics ingestion, compliance logic, monitoring stack. All are *seam-ready* but not built here.

This spec covers only what makes increments 2..N (all 18 workers + all plugins) drop in against stable seams. It is deliberately the **smallest foundation that still has the right seams**.

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Deliverable altitude | Foundation + one thin vertical slice, end-to-end. |
| 2 | Workflow engine | Abstract `WorkflowEngine` seam, backed by a Postgres/SQLite **state machine**. Temporal & Celery are future adapters behind the seam. |
| 3 | Runtime | Ports + **dual adapters**. Local default: SQLite + in-memory bus + local-FS. Realistic: docker-compose Postgres + Redis + MinIO. Same interfaces. |
| 4 | First slice | Pure spine, no FFmpeg/Whisper: `MovieAdded → LibraryScanner → MovieAnalysis(stub) → ClipDiscovery(stub) → ClipDiscovered`. |
| 5 | Tenancy | **Multi-tenant from day one.** `tenant_id` in every table, tenant-scoped storage, auto-scoped repositories. |
| 6 | Channel↔pipeline | **One workflow per movie** (`workflow_id = movie:{uuid}`); channel-agnostic clips. Per-channel fan-out deferred (seam supports it). |
| 7 | Topology | Workflow engine is **DAG-ready** (`reduce() → list[Command]`, dict state) though the first slice is a linear chain. |

### Design verdict (how it was chosen)

Three independent architectures were produced (replaceability-first, DDD-purity-first, pragmatic-YAGNI) and scored. Pragmatic-YAGNI won as the **base skeleton** (~40 files vs ~120) and was grafted with:

- **From replaceability-first (correctness machinery, non-negotiable):** the `WorkerRunner` — not the worker — owns `claim → dedup-check → handle → stage(outbox+followups+marker) → commit → ack`, in that order; fencing lease tokens; capability ports shaped against the *hardest* real adapter (MinIO streaming + presign), not the local-FS stub; import-linter contracts as the CI boundary gate.
- **From DDD-purity-first (orchestration safety):** workflow advance guarded by `UNIQUE(workflow_id)` + optimistic `version` column + `SELECT … FOR UPDATE` on the instance row + dedup on `(workflow_id, causation_event_id)`; integration-event contracts owned by the producing context.

**Load-bearing invariant, enforced once by the runner for all 18 workers:** *commit always precedes ack*, and state + outbox + dedup-marker + follow-up tasks land in **one atomic transaction**. This is what turns three at-least-once hops (outbox→bus, bus→engine, queue→worker) into effectively-exactly-once effects.

---

## 2. Architecture principles applied

- **Clean Architecture / dependency rule:** `domain ← application ← infrastructure ← composition`. `core/` is domain-agnostic and imports nothing from `contexts/`, `workers/`, or `plugins/`. Enforced in CI by **import-linter** (`lint-imports`), not by convention.
- **DDD:** bounded contexts (`movies`, `clips`, `channels`, `publishing`, `compliance`, `analytics`) are the primary structuring axis; each is 4 files (`domain / application / infrastructure / integration`). Contexts never import each other except through a published `integration.py` contract.
- **Event-driven:** workers communicate ONLY through events + tasks. No worker-to-worker calls. No shared mutable state.
- **Plugin architecture:** every external dependency (LLM, STT, storage, video, publishing, music) sits behind a provider port; business logic imports the port, never a concrete provider. Concrete adapters are named in exactly one ring: `composition/`.
- **Repository pattern + Unit of Work:** domain/application never import SQLAlchemy; the UoW owns the single `commit()` and stages outbox rows in the same transaction (transactional outbox).
- **CQRS (light):** command side (`POST /movies` → use-case) is separated from the query side (`GET /workflows/{id}` reads projections). Full read-model projections deferred.
- **Config over hardcoding:** channels and pipelines are validated Pydantic **config objects** (DB-backed), not folders or code. A new pipeline/channel is pure config.
- **Single source of truth:** the database. Business state is NEVER derived from folder structure; object storage holds media only, with opaque keys.

---

## 3. Module tree

```
vpipe/                              # single dist now; splittable to microservices later (src-layout)
  pyproject.toml                    # deps + [tool.importlinter] contracts + ruff + alembic
  docker-compose.yml                # postgres + redis + minio (realistic path)
  config/
    base.yaml  local.yaml  docker.yaml
    pipelines/clip_pipeline.yaml    # DATA-DRIVEN pipeline: ordered stages (proves config = channel)
  alembic.ini
  migrations/                       # alembic async env (render_as_batch for sqlite) + versions
  src/vpipe/
    core/                           # domain-agnostic platform; imports NOTHING from contexts/workers/plugins
      config.py                     # Settings (pydantic-settings) + profile source stack
      ids.py                        # TenantId/MovieId/ClipId/TaskId/WorkflowId typed-UUID VOs
      events.py                     # DomainEvent base + EventMeta envelope + EVENT_REGISTRY (type->class)
      tenancy.py                    # TenantContext VO + tenant contextvar binding
      clock.py                      # Clock protocol
      errors.py                     # RetryableError, ProviderNotFound, InvariantViolation, InvalidStateTransition, CrossTenantAccess
      observability.py              # structlog config + correlation_id/causation_id/tenant_id contextvars
      ports/                        # THE SEAM FOLDER — pure ABCs/Protocols, zero infra imports
        event_bus.py                # EventBus ABC + Subscription
        task_queue.py               # TaskQueue ABC + TaskSpec/LeasedTask/TaskStatus
        workflow.py                 # WorkflowEngine ABC + WorkflowState + Command + Reducer proto
        repository.py               # Repository[T] Protocol + UnitOfWork Protocol
        plugins.py                  # ProviderKind + PluginFactory + PluginRegistry ABC + ProviderResolver
        storage.py                  # StorageProvider ABC + ObjectRef/ObjectStat (only capability port built now)
      pipeline.py                   # PipelineConfig/PipelineStage models + generic stage-advancing reducer
      worker.py                     # Worker ABC + WorkerContext + WorkerResult
      runner.py                     # WorkerRunner: claim/dedup/handle/outbox/commit/ack/retry/DLQ + RetryPolicy
    contexts/
      tenants/    { __init__, domain, application, infrastructure }         # minimal Tenant root + seed
      movies/     { __init__, domain, application, infrastructure, integration }
      clips/      { __init__, domain, application, infrastructure, integration }
      channels/ publishing/ compliance/ analytics/   # ORM+domain stubs for schema completeness; not wired in slice
    persistence/                    # SHARED infra (one DB, one UoW) — not duplicated per context
      base.py                       # DeclarativeBase(AsyncAttrs) + PortableJSON + Uuid/utcnow + sqlite pragmas + TenantMixin
      engine.py                     # create_engine(dsn) + create_session_factory (expire_on_commit=False)
      unit_of_work.py               # SqlAlchemyUnitOfWork (holds tenant-scoped repos, outbox staging, processed_tasks)
      outbox.py                     # OutboxRecord ORM + stage_outbox() + OutboxRelay (control-plane loop)
      task_store.py                 # TaskORM + ProcessedTaskORM + SqliteTaskQueue + PostgresTaskQueue (SKIP LOCKED)
      workflow_store.py             # WorkflowInstanceORM (+version col) + StateMachineWorkflowEngine
    eventbus/    { in_memory.py, redis_streams.py }
    plugins/     storage_local_fs.py  storage_minio.py    llm/ stt/ video/ publishing/ music/  (dirs; ports written when needed)
    workers/     library_scanner.py  movie_analysis.py  clip_discovery.py  _template.py
    composition/ registry.py  container.py  workers.py     # THE ONLY ring that names concrete adapters
    interfaces/  api.py (FastAPI)  cli.py (typer)  main.py
  tests/  unit/  integration/  e2e/
```

Files stay ~300–500 lines; where a seam grows, it splits (e.g. `task_store.py` → `task_store/{sqlite,postgres}.py`) without touching consumers.

---

## 4. Core seams (ports)

All are pure ABC/Protocol in `core/ports/`, each with a local + realistic adapter.

### 4.1 EventBus
- **Purpose:** fan-out of immutable past-tense facts. Publishers never know subscribers. Same `group` = competing consumers; distinct groups = broadcast. **At-least-once**, so handlers dedupe on `meta.event_id`.
- **Adapters:** `InMemoryEventBus` (local, asyncio dict of group→handlers); `RedisStreamsEventBus` (docker; `XADD` / `XREADGROUP` / `XACK` / `XAUTOCLAIM` reclaimer).

```python
EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]

class Subscription(Protocol):
    async def unsubscribe(self) -> None: ...

class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None: ...
    @abstractmethod
    async def subscribe(self, event_type: str, handler: EventHandler, *, group: str = "default") -> Subscription: ...
    async def start(self) -> None: ...   # begin consuming; no-op in-proc
    async def close(self) -> None: ...
```

### 4.2 TaskQueue
- **Purpose:** durable, leased unit-of-work dispatch that drives workers. `lease_token` is a **fencing token**: ack/nack from an expired-and-reclaimed lease fails, preventing double-completion. `enqueue` may join the caller's UoW txn so follow-ups + state commit atomically.
- **Adapters:** `SqliteTaskQueue` (local; `BEGIN IMMEDIATE` single-writer claim); `PostgresTaskQueue` (docker; `UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED)`).

```python
class TaskStatus(StrEnum):
    PENDING="pending"; LEASED="leased"; SUCCEEDED="succeeded"; FAILED="failed"; DEAD="dead"

class TaskSpec(BaseModel):
    tenant_id: UUID
    worker: str                       # routing key == Worker.task_type
    entity_type: str; entity_id: str  # reference only; worker reloads authoritative state
    workflow_id: str | None = None
    payload: dict = {}                # small non-authoritative hints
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
    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None: ...  # default deferred impl
```

### 4.3 WorkflowEngine
- **Purpose:** control-plane lifecycle surface; **NEVER processes media**. Modeled 1:1 on Temporal's `WorkflowHandle` so a future Temporal adapter is a pass-through. The advance-on-result mechanism is deliberately **not** on the port — the state-machine adapter subscribes to result events and runs a generic reducer internally; Temporal would advance its own durable code.
- **Adapters:** `StateMachineWorkflowEngine` (local+docker; `workflow_instances` table + version col; reduce inside `FOR UPDATE` txn); future `TemporalWorkflowEngine`, `CeleryWorkflowEngine`.

```python
class WorkflowStatus(StrEnum):
    RUNNING="running"; COMPLETED="completed"; FAILED="failed"; CANCELED="canceled"; TERMINATED="terminated"

class WorkflowState(BaseModel):
    workflow_id: str; tenant_id: UUID; status: WorkflowStatus
    current_step: str | None = None
    state: dict = {}                  # arbitrary reducer state: branch counters, pending-set (DAG-ready)
    result: dict | None = None; error: str | None = None

class Command(BaseModel): ...          # DispatchTask(spec) | Complete(result) | Fail(error)
Reducer = Callable[[dict, str, dict], list[Command]]   # (state, event_type, payload) -> commands (LIST -> fan-out capable)

class WorkflowEngine(ABC):
    def register(self, name: str, reducer: Reducer) -> None: ...
    @abstractmethod
    async def start(self, workflow: str, input: dict, *, workflow_id: str, tenant_id: UUID,
                    idempotency_key: str | None = None) -> str: ...
    @abstractmethod
    async def get_state(self, workflow_id: str) -> WorkflowState: ...   # folds Temporal query/describe
    @abstractmethod
    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None: ...
    # signal/terminate/result(timeout=) deferred — added when a worker needs human-in-the-loop
```

### 4.4 Repository + UnitOfWork
- **Purpose:** persistence ports as Pydantic-only Protocols (domain/application never import SQLAlchemy). Repos `flush()` only; the UoW owns the single `commit()` and stages outbox rows in the SAME transaction. **Repositories are tenant-scoped** (see §5): the UoW is built with a `TenantContext`, and the repository base auto-applies `WHERE tenant_id = :tenant` and stamps `tenant_id` on `add`.
- **Adapters:** `SqlAlchemyUnitOfWork` over `sqlite+aiosqlite` (local) and `postgresql+asyncpg` (docker) — identical repo code via portable types.

```python
class Repository(Protocol[T]):
    async def add(self, entity: T) -> T: ...          # stamps tenant_id from UoW scope
    async def get(self, id: UUID) -> T | None: ...     # auto-filtered by tenant
    async def update(self, entity: T) -> T: ...

class MovieRepository(Repository[Movie], Protocol):
    async def get_by_source_path(self, path: str) -> Movie | None: ...   # scoped to tenant

class UnitOfWork(Protocol):
    tenant: "TenantContext"
    movies: MovieRepository
    clips: "ClipRepository"
    processed_tasks: "ProcessedTaskRepository"
    async def __aenter__(self) -> "UnitOfWork": ...
    async def __aexit__(self, *exc) -> None: ...
    async def commit(self) -> None: ...     # stage_outbox(events) then session.commit() — one atomic write
    async def rollback(self) -> None: ...
    def add_event(self, event: DomainEvent, meta: EventMeta) -> None: ...  # stage for outbox (tenant on meta)
```

### 4.5 PluginRegistry + StorageProvider (exemplar capability port)
- **Purpose:** two layers — use-cases depend on the provider **port** (`StorageProvider`); the **registry** maps `(kind, name) → factory` and is touched only by the composition root; the **resolver** picks the provider for a given tenant/channel config. The port is designed against the **hardest** adapter (MinIO streaming + presign), not the local-FS stub, so no breaking port change is forced later. `ObjectRef.key` is an **opaque** blob key carrying no business meaning; tenant scoping is applied by the resolver (§5).
- **Built now:** `StorageProvider` only (the slice touches it). The other five kinds are named in `ProviderKind`; their ABCs are written in the increment that needs them.

```python
class ProviderKind(StrEnum):
    STORAGE="storage"; LLM="llm"; STT="stt"; VIDEO="video"; PUBLISHING="publishing"; MUSIC="music"

class PluginFactory(ABC):
    kind: ClassVar[ProviderKind]
    name: ClassVar[str]                       # unique within kind, e.g. "minio"
    config_model: ClassVar[type[BaseModel]]
    @abstractmethod
    def create(self, config: BaseModel) -> object: ...

class PluginRegistry(ABC):
    @abstractmethod
    def register(self, factory: PluginFactory) -> None: ...
    @abstractmethod
    def get(self, kind: ProviderKind, name: str) -> object: ...

@dataclass(frozen=True, slots=True)
class ObjectRef:
    bucket: str; key: str                     # opaque, tenant-scoped key (NOT a business path)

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
```

### 4.6 Worker + WorkerRunner
- **Purpose:** a `Worker` is a PURE function `(task, ctx) → WorkerResult`: it reloads authoritative state via repos keyed on `task.entity`, calls ports, returns events + follow-ups, and does **zero** commit/dedup/ack itself. The generic `WorkerRunner` (identical for all 18 workers) owns `claim → dedup-check → handle → stage(outbox+followups+marker) → commit → ack`, plus retry/DLQ. **Commit always precedes ack.**

```python
class WorkerContext:                          # per-task deps, read-only to the worker
    logger: BoundLogger                       # pre-bound task_id/workflow_id/worker/correlation_id/tenant_id
    tenant: TenantContext
    uow: UnitOfWork                           # already tenant-scoped
    resolver: ProviderResolver                # config-selected provider ports (profile default in slice; channel-overridable later)
    clock: Clock

class WorkerResult(BaseModel):
    events: list[tuple[DomainEvent, EventMeta]] = []   # published via outbox
    followups: list[TaskSpec] = []                     # enqueued in same txn

class Worker(ABC):
    task_type: ClassVar[str]                  # the Task.worker value this handles
    @abstractmethod
    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        """Idempotent. Reload state via task.entity. No self-mutation, no direct commit."""

# Runner loop (core/runner.py; workers never see it):
#   leased = queue.dequeue(worker, lease=60s)                # atomic claim, reclaims expired
#   ctx.uow = uow_for(tenant=leased.tenant_id)               # tenant-scoped UoW
#   async with uow:
#       if uow.processed_tasks.seen(leased.idempotency_key): queue.ack(...); commit; return
#       try:
#           result = worker.handle(leased, ctx)
#           for e,m in result.events:    uow.add_event(e, m)
#           for f in result.followups:   queue.enqueue(f, uow=uow)
#           uow.processed_tasks.mark(leased.idempotency_key)
#           commit()                                          # state+events+followups+marker atomic
#           queue.ack(leased.id, leased.lease_token)          # AFTER commit
#       except RetryableError as e: rollback(); queue.nack(..., retry_in=backoff(attempt))
#       except Exception as e:      rollback(); queue.nack(..., retry_in=None)  # attempt>=max -> DEAD
```

---

## 5. Multi-tenancy model

Multi-tenant is baked in now because retrofitting a tenant dimension later is a migration touching every table and every query.

- **Tenant root:** `contexts/tenants/` — minimal `Tenant(id, name, slug, status, created_at, updated_at)`. A default tenant is seeded (`vpipe seed`) so local runs and tests have one.
- **`TenantContext`** (`core/tenancy.py`): frozen VO `{tenant_id: TenantId}`, bound to a `contextvar` and to structlog. Threaded through:
  - **API:** resolved by a FastAPI dependency from the `X-Tenant-ID` header (or auth claim later); in local profile defaults to the seeded tenant.
  - **Command → use-case:** receives the tenant via the scoped UoW.
  - **Task → worker:** `TaskSpec`/`LeasedTask` carry `tenant_id`; the runner builds a tenant-scoped UoW and binds `tenant_id` to the logger.
  - **Events:** `EventMeta.tenant_id` is set; outbox rows and the workflow engine carry it forward.
- **Repository scoping (central enforcement):** the SQLAlchemy repository base is constructed with the UoW's `TenantContext`; every `get`/`list`/`get_by_*` auto-applies `WHERE tenant_id = :tenant`, and `add` stamps `tenant_id`. A use-case **cannot** forget the filter. Attempting to load an entity whose `tenant_id` differs raises `CrossTenantAccess`.
- **Uniqueness is per-tenant:** e.g. `UNIQUE(tenant_id, source_path)` on movies; `UNIQUE(tenant_id, idempotency_key)` on tasks.
- **Control-plane tables** (`tasks`, `workflow_instances`, `outbox`, `processed_tasks`) also carry `tenant_id` for isolation and observability.
- **Storage:** the `ProviderResolver` produces tenant-scoped `ObjectRef`s — key prefix `t/{tenant_id}/…` inside a configured bucket (bucket-per-tenant is a config option). A call for tenant A can never address tenant B's prefix.
- **Test:** a **cross-tenant isolation** integration test asserts tenant A cannot read/enumerate tenant B's movies/clips/tasks.

---

## 6. Domain model (in scope)

### Movie (`contexts/movies`)
- **Fields:** `id: MovieId`, `tenant_id`, `title`, `source`, `language`, `genre?`, `studio?`, `release_year?`, `duration?` (None until SCANNED), `source_path`, `subtitle_path?`, `meta: dict` (maps to column `metadata`), `status: MovieStatus`, `created_at/updated_at`.
- **Invariants:** `source_path` non-empty, unique per tenant; `release_year ∈ [1888, current_year+2]` when present; `duration` set only on `mark_scanned` and `> 0`; status is forward-only `REGISTERED → SCANNED → ANALYZED`, any → `FAILED`, illegal transition raises `InvalidStateTransition`; only mutator methods (`mark_scanned`/`mark_analyzed`/`mark_failed`) change state, each recording its event.
- **Events:** `MovieAdded` (register), `MovieScanned` (mark_scanned), `MovieAnalyzed` (mark_analyzed).

### Clip (`contexts/clips`)
- **Fields:** `id: ClipId`, `tenant_id`, `movie_id`, `start_time`, `end_time`, `duration` (derived), `viral_score?` (0..1), `emotion?`, `characters: list[str]`, `transcript?`, `status: ClipStatus`, `created_at/updated_at`.
- **Invariants:** `TimeRange` VO enforces `0 ≤ start < end`; `duration == end − start` (model_validator, never client-supplied); `viral_score ∈ [0,1]` when set; `end_time ≤ movie.duration` checked in the `DiscoverClips` use-case (cross-aggregate rule lives in application, not the VO); no duplicate `(movie_id, start, end)` within one discovery run.
- **Events:** `ClipDiscovered` (on creation).

### Task (control-plane, owned by `persistence/`)
- **Fields:** `id: TaskId`, `tenant_id`, `workflow_id`, `worker`, `entity_type/entity_id` (reference only), `priority`, `attempt/max_retries`, `status`, `idempotency_key` (unique per tenant; default `str(id)`), `available_at`, `lease_token?`, `lease_expires_at?`, `payload: dict`, `last_error?`, `created_at/updated_at`.
- **Invariants:** duplicate enqueue by `idempotency_key` is a no-op; `attempt ≤ max_retries` (exceed on failure → `DEAD`, not requeued); ack/nack require a matching live `lease_token` (fencing); authoritative state is never derived from `payload`; runner emits a `task.dead_lettered` observability signal on DLQ.

### WorkflowInstance (control-plane, owned by `persistence/`)
- **Fields:** `workflow_id` (`movie:{uuid}` for the slice), `tenant_id`, `definition` (pipeline name), `status`, `current_step?`, `state: dict` (DAG-ready branch counters / pending-set), `version` (optimistic), `result?`, `error?`, `created_at/updated_at`.
- **Invariants:** `UNIQUE(workflow_id)` → idempotent start; advance reduces inside `SELECT … FOR UPDATE` + optimistic version bump → no double-advance across engine replicas; advance deduped on `(workflow_id, causation_event_id)`; `COMPLETED/FAILED/CANCELED/TERMINATED` are terminal.

### Channel / Publication / Analytics / ComplianceEvent (scaffolded stubs)
- Modeled as ORM + domain stubs for **schema completeness only**; no behavior in this increment. Fields per the product spec, plus `tenant_id`. Channel/Pipeline are validated Pydantic config objects (DB is the source of truth), not folders or code.

---

## 7. Event catalog (first slice)

| Event (v1) | Payload | Emitted by | Consumed by |
|---|---|---|---|
| `movie.added` | `movie_id, source_path, source, language, title?` (+ `tenant_id` on meta) | `RegisterMovie` use-case (API/CLI), via outbox | `StateMachineWorkflowEngine` (starts `clip_pipeline`, group=`wf`) |
| `movie.scanned` | `movie_id, duration, subtitle_path?` | `LibraryScanner` (after `mark_scanned`) | engine reducer → dispatch `movie_analysis` |
| `movie.analyzed` | `movie_id, scene_count, dominant_emotion, candidate_spans:[[start,end]…], language` | `MovieAnalysis` (stub) | engine reducer → dispatch `clip_discovery` |
| `clip.discovered` | `clip_id, movie_id, start_time, end_time, viral_score, emotion?, transcript?` | `ClipDiscovery` (stub, one per span) | engine reducer → `Complete` (terminal); analytics later |
| `task.dead_lettered` | `task_id, worker, entity_type, entity_id, attempts, last_error` | `WorkerRunner` (on DLQ) | observability/alerting (future) |

All events carry an `EventMeta` envelope: `event_id`, `event_type`, `occurred_at`, `tenant_id`, `correlation_id`, `causation_id`, `producer`, `aggregate_id`, `schema_version`. `EVENT_REGISTRY` maps `event_type → class`; events are Pydantic with `extra="forbid"` to catch schema drift.

---

## 8. Vertical slice execution path

```
0. POST /movies {title, source_path, source, language}   [X-Tenant-ID header]
   RegisterMovie: Movie(REGISTERED) → uow.movies.add → uow.add_event(MovieAdded, meta{corr=new, tenant})
   → uow.commit()          # movies row + outbox row, ATOMIC
1. OutboxRelay (cli run-relay): publish MovieAdded to EventBus, stamp published_at   # at-least-once
2. StateMachineWorkflowEngine (subscriber, group=wf): start clip_pipeline
   workflow_id=movie:{id}, idempotency_key=event_id; reducer → DispatchTask(library_scanner)
   → workflow_instances(RUNNING, step=library_scanner, v=1) + tasks(PENDING), ATOMIC
3. WorkerRunner(library_scanner): dequeue→LEASED; dedup-check; handle() reloads Movie,
   stub file-probe via resolver.resolve(STORAGE)=local_fs (profile default), mark_scanned(duration)
   → WorkerResult(events=[MovieScanned]); runner stages movie+outbox+marker, commit, THEN ack
4. Engine advances on movie.scanned (FOR UPDATE + causation dedup) → DispatchTask(movie_analysis)
5. WorkerRunner(movie_analysis): stub analysis (candidate_spans=[[10,25],[60,78]], emotion='joy'),
   mark_analyzed → MovieAnalyzed; commit; ack
6. Engine advances on movie.analyzed → DispatchTask(clip_discovery, payload={candidate_spans})
7. WorkerRunner(clip_discovery) → DiscoverClips: for each span, Clip.discover(...) DISCOVERED,
   uow.clips.add → WorkerResult(events=[ClipDiscovered × N]); commit; ack
8. Engine advances on clip.discovered → Complete(result={clip_ids}).
   GET /workflows/movie:{id} → COMPLETED {clip_ids}
```

The whole spine is reconstructable from one `correlation_id` threaded through structlog + the `movies/clips/tasks/workflow_instances` tables — never from folders.

---

## 9. Config & adapter swap

One env var `APP_PROFILE` selects a YAML profile via pydantic-settings `settings_customise_sources` (precedence: init > env > `.env` > `config/{profile}.yaml` > `config/base.yaml` > secret files). `Settings` carries only string **knobs**: `database.dsn`, `event_bus.backend ∈ {memory, redis}`, `task_queue.backend ∈ {sqlite, postgres}`, `workflow_backend ∈ {state_machine, temporal}`, `storage.provider ∈ {local_fs, minio}`.

`build_container(settings)` reads each knob, builds the async engine + session factory from the single `dsn`, selects one adapter per seam from an adapter table (`EVENT_BUS_ADAPTERS`, `TASK_QUEUE_ADAPTERS`, `WORKFLOW_ADAPTERS`, plus storage factories registered into the `PluginRegistry`), registers plugin factories, and returns a **frozen `AppContainer` + `AsyncExitStack`** for deterministic teardown. The **identical builder** serves the FastAPI lifespan, every CLI worker/relay/engine process, and tests — no business code branches on environment.

Portability solved once in `persistence/base.py`: `JSON().with_variant(JSONB(), "postgresql")`, `Enum(native_enum=False)`, generic `Uuid()`, `DateTime(timezone=True)`, `expire_on_commit=False`, SQLite FK+WAL pragmas; one Alembic history authored against Postgres (stricter) and applied to SQLite via `render_as_batch`.

- `local.yaml` = `sqlite+aiosqlite:///./local.db` + memory bus + sqlite queue + `state_machine` + local_fs (runs anywhere, no Docker; relay/engine can run in-process for the e2e test).
- `docker.yaml` = `postgresql+asyncpg` + redis + postgres queue + `state_machine` (Temporal a future one-knob flip) + minio.

FastAPI `Depends` is used only as an edge bridge (`get_container` from `app.state`); the 18 workers run outside the request cycle and are wired by the same `build_container`.

---

## 10. Test strategy

- **Unit (no infra, the bulk):** Movie/Clip invariants + illegal-transition raises; the **generic reducer including a fan-out case** (one event → multiple `DispatchTask`) proving the seam is DAG-ready before 15 workers depend on it; `RetryPolicy` backoff math; event envelope/registry round-trip with `extra="forbid"`.
- **Integration (both SQLite and Postgres in CI — realistic path is first-class):** one shared contract suite per `TaskQueue` adapter (claim / lease-expiry-reclaim / fencing-token-rejection / dedupe-on-idempotency-key); Repository+UoW+outbox atomicity; `OutboxRelay` publish-and-stamp; `StateMachineWorkflowEngine` advance under concurrent double-delivery asserts **no double-advance**; `StorageProvider` contract suite against local_fs AND minio; **cross-tenant isolation** test.
- **E2E (one slice test, local profile, in-process relay+engine):** `POST /movies` → poll `GET /workflows/{id}` until `COMPLETED`; assert movie `ANALYZED`, N clips `DISCOVERED`, all tasks `SUCCEEDED`, one `correlation_id` threads every structlog line.
- **Crash-injection:** kill a worker between commit and ack; assert redelivery hits the `processed_tasks` dedup path and is a no-op (no duplicate clips, no stuck workflow).
- **Boundary test:** `lint-imports` (import-linter) in CI — contexts independent, workers independent, no frameworks in domain/application, core knows no business, plugins importable only by composition.

Test doubles: wired runs call `build_container(Settings(profile="local"))`; unit tests pass fakes (`FakeBus`/`FakeStorage`/fake UoW) directly to constructors — pure DI, no override ceremony.

---

## 11. Risks & mitigations

1. **Workflow engine over-fitting to a linear chain.** *Mitigation:* reducer `state` is an arbitrary dict and `decide()` returns a `list[Command]` from day one; one fan-out unit test ships in the slice; the advance mechanism stays adapter-internal; a compile-only `temporal.py` stub catches drift against the real `WorkflowHandle` surface.
2. **At-least-once everywhere (three redelivering hops).** *Mitigation:* the `WorkerRunner` — not the worker — owns marker+outbox+ack in one txn and commits **before** ack; engine advance dedupes on `(workflow_id, causation_event_id)`; provider ports take an idempotency key; `_template` worker ships a mandatory idempotency test; crash-injection test asserts redelivery is a no-op.
3. **Local defaults hide distributed bugs.** *Mitigation:* the Postgres/Redis/MinIO path is a first-class CI target; the same `TaskQueue`/`StorageProvider` contract suites run against both adapters; "passes only locally" is treated as not done.
4. **"Config-driven pipeline" claimed but not compiled.** *Mitigation:* `clip_pipeline` is an ordered `PipelineConfig` loaded from `config/pipelines/clip_pipeline.yaml`, driven by the generic reducer — config→execution proven end-to-end in the slice.
5. **Multi-tenant isolation is easy to get subtly wrong.** *Mitigation:* tenant scoping is enforced **centrally** in the repository base (not per use-case); cross-tenant access raises; a dedicated isolation test guards it.

---

## 12. Deferred decisions (seams already accommodate them)

These were surfaced during design; the foundation is shaped for them, and each gets decided in the increment that needs it:

- **Pipeline topology per channel** (how much DAG/join machinery `WorkflowInstance.state` carries) — seam is DAG-ready; the first *real* reducer is sized in increment 2.
- **Idempotency window for external publishing** (platform-supplied key vs. `platform_video_id` reconciliation) — provider ports already take an idempotency key.
- **Per-worker retry/backoff & DLQ policy** (uniform vs. media-heavy vs. human-review DLQ) — `RetryPolicy` is per-worker-configurable at the runner.
- **Movie source ingestion contract** (path already in storage vs. external URL/upload that `LibraryScanner` must copy into MinIO) — `StorageProvider.put()` supports the copy path.
- **Analytics read model** (pull/poll vs. push/webhook, freshness SLA) — CQRS query side is stubbed and event-fed.

---

## 13. Definition of done (this increment)

- `vpipe` package with the tree in §3; `pyproject.toml` with pinned deps + import-linter contracts.
- All six ports in `core/ports/` with the local + realistic adapters listed.
- Multi-tenant schema + one Alembic migration applying to Postgres and SQLite; `vpipe seed` creates a default tenant.
- The vertical slice (§8) runs end-to-end under `APP_PROFILE=local` with no Docker, and under `docker.yaml`.
- Test tiers in §10 green in CI, including cross-tenant isolation, crash-injection, and `lint-imports`.
- `README` with run instructions (`vpipe migrate`, `vpipe seed`, `vpipe run-relay`, `vpipe run-engine`, `vpipe run-worker <type>`, `uvicorn` app) and the local↔docker swap.
