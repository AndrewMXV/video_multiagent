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
from vpipe.contexts.movies.analysis import ClipCandidate, ClipSelection
from vpipe.contexts.movies.domain import Movie, MovieStatus, TranscriptRecord
from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation, LlmOutputError, ProviderNotFound, RetryableError
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.ports.llm import LlmUsage, StructuredCompletion
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.stt import Transcript, TranscriptSegment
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


class FakeTranscriptRepo:
    def __init__(self) -> None:
        self._store: dict[MovieId, TranscriptRecord] = {}

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        self._store[rec.movie_id] = rec
        return rec

    async def get_for_movie(self, movie_id: MovieId) -> TranscriptRecord | None:
        return self._store.get(movie_id)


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
        self.transcripts = FakeTranscriptRepo()
        self.processed_tasks = FakeProcessedTasks()
        self.events: list[tuple[DomainEvent, EventMeta]] = []
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> FakeUnitOfWork:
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


class _FakeStorageWithObject:
    """Fake storage whose `get()` streams bytes for one known object key."""

    def __init__(self, key: str, chunk: bytes = b"FAKE-MEDIA-BYTES") -> None:
        self._key = key
        self._chunk = chunk

    async def get(self, ref):
        assert ref.key == self._key, f"unexpected object key {ref.key!r}"
        yield self._chunk


class FakeResolver:
    def __init__(
        self, *, video: object | None = None, storage: object | None = None,
        llm: object | None = None,
    ) -> None:
        self._storage = storage if storage is not None else FakeStorage()
        self._video = video
        self._llm = llm
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        self.resolved.append(kind)
        if kind is ProviderKind.STORAGE:
            return self._storage
        if kind is ProviderKind.VIDEO and self._video is not None:
            return self._video
        if kind is ProviderKind.LLM and self._llm is not None:
            return self._llm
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


def make_transcribed_movie(tenant: TenantContext, duration: float = 120.0) -> Movie:
    """Build a movie advanced REGISTERED -> SCANNED -> TRANSCRIBED."""
    movie = make_scanned_movie(tenant, duration)
    movie.mark_transcribed(
        bucket="media", key="transcripts/x.json", language="en", segment_count=2,
    )
    movie.pull_events()          # drop the transcript.generated event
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


# --------------------------------------------------------------------------- #
# DiscoverClips use-case                                                       #
# --------------------------------------------------------------------------- #
def _candidate_spans(*pairs: tuple[float, float]):
    """Build CandidateSpan fixtures (movies' wire model) satisfying clips' SpanView."""
    from vpipe.contexts.movies.integration import CandidateSpan

    return [
        CandidateSpan(start=start, end=end, viral_score=0.5, emotion="joy", excerpt="")
        for start, end in pairs
    ]


async def test_discover_clips_builds_one_clip_per_span():
    from vpipe.contexts.clips.application import DiscoverClips

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)

    spans = _candidate_spans((10.0, 25.0), (60.0, 78.0))
    clips = await DiscoverClips().execute(uow, movie, spans)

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
        await DiscoverClips().execute(uow, movie, _candidate_spans((10.0, 60.0)))


async def test_discover_clips_skips_already_discovered_spans():
    from vpipe.contexts.clips.application import DiscoverClips

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    use_case = DiscoverClips()

    spans = _candidate_spans((10.0, 25.0), (60.0, 78.0))
    first = await use_case.execute(uow, movie, spans)
    for clip in first:
        await uow.clips.add(clip)

    again = await use_case.execute(uow, movie, spans)
    assert again == []                                # nothing new to discover


# --------------------------------------------------------------------------- #
# LibraryScanner worker                                                        #
# --------------------------------------------------------------------------- #
async def test_library_scanner_marks_scanned_and_emits_movie_scanned():
    from vpipe.plugins.video_fake import FakeVideoProcessor
    from vpipe.workers.library_scanner import LibraryScanner

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = Movie.register(
        tenant_id=tenant.tenant_id, title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()                       # drop movie.added
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    resolver = FakeResolver(
        video=FakeVideoProcessor(),
        storage=_FakeStorageWithObject(movie.source_path),
    )
    ctx = make_ctx(uow, resolver)
    task = make_task("library_scanner", movie.id, tenant_id=tenant.tenant_id)

    result = await LibraryScanner().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.SCANNED
    assert reloaded.duration is not None and reloaded.duration > 0
    assert ProviderKind.STORAGE in resolver.resolved     # storage seam was touched
    assert ProviderKind.VIDEO in resolver.resolved       # video seam was touched
    assert len(result.events) == 1
    event, _meta = result.events[0]
    assert event.event_type == "movie.scanned"
    assert "movie_id" in _payload_of(event)              # D2
    assert result.followups == []                        # worker stays pure


async def test_library_scanner_sets_duration_from_probe() -> None:
    """The scanner reports the real probed duration, not a hardcoded stub."""
    from vpipe.plugins.video_fake import FakeVideoProcessor
    from vpipe.workers.library_scanner import LibraryScanner

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = Movie.register(
        tenant_id=tenant.tenant_id, title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()                       # drop movie.added -> status REGISTERED
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    resolver = FakeResolver(
        video=FakeVideoProcessor(),
        storage=_FakeStorageWithObject(movie.source_path),
    )
    ctx = make_ctx(uow, resolver)
    task = make_task("library_scanner", movie.id, tenant_id=tenant.tenant_id)

    result = await LibraryScanner().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.duration == 90.0            # FakeVideoProcessor stub duration
    assert any(e.event_type == "movie.scanned" for e, _ in result.events)


async def test_library_scanner_idempotent_on_already_scanned():
    from vpipe.workers.library_scanner import LibraryScanner

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)   # already SCANNED
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task("library_scanner", movie.id, tenant_id=tenant.tenant_id)

    result = await LibraryScanner().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.SCANNED       # unchanged, no re-transition
    assert result.events == []
    assert result.followups == []


# --------------------------------------------------------------------------- #
# MovieAnalysis worker                                                         #
# --------------------------------------------------------------------------- #
class _CountingLlm:
    """Fake LlmProvider that counts calls -- proves the never-re-pay guarantee."""

    def __init__(
        self, selection: ClipSelection | None = None, raises: Exception | None = None,
    ) -> None:
        self.calls = 0
        self._selection = selection
        self._raises = raises

    async def complete_structured(self, messages, *, schema, **_kw):  # noqa: ARG002
        self.calls += 1
        if self._raises:
            raise self._raises
        return StructuredCompletion(
            output=self._selection, usage=LlmUsage(input_tokens=100, output_tokens=20),
            model="stub",
        )


def _selection_two_spans() -> ClipSelection:
    return ClipSelection(sponsor_spans=[], dominant_emotion="joy", candidates=[
        ClipCandidate(start=0.0, end=30.0, viral_score=0.9, emotion="joy", reason="hook"),
        ClipCandidate(start=30.0, end=60.0, viral_score=0.7, emotion="surprise", reason="twist"),
    ])


_TRANSCRIPT_KEY = "transcripts/fake.json"
_UNSET = object()   # distinguishes "no transcript_record kwarg given" from an explicit None


def _fake_transcript_bytes() -> bytes:
    """A tiny transcript whose segments overlap both `_selection_two_spans` spans."""
    transcript = Transcript(
        language="en",
        text="hello world plot twist",
        segments=[
            TranscriptSegment(start=0.0, end=20.0, text="hello world"),
            TranscriptSegment(start=30.0, end=50.0, text="plot twist"),
        ],
    )
    return transcript.model_dump_json().encode("utf-8")


def _transcribed_env(
    *, llm: object, transcript_record: TranscriptRecord | None = _UNSET,  # type: ignore[assignment]
    duration: float = 90.0,
) -> tuple[Movie, WorkerContext, object]:
    """A TRANSCRIBED movie + ctx wired with a fake LLM resolver and a transcript
    object sitting in fake storage. Pass ``transcript_record=None`` explicitly
    to simulate a movie with no persisted TranscriptRecord (terminal error case);
    omit it to get a record that matches the storage fixture's key."""
    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_transcribed_movie(tenant, duration=duration)
    uow = FakeUnitOfWork(tenant)
    uow.movies._store[movie.id] = movie
    if transcript_record is _UNSET:
        transcript_record = TranscriptRecord(
            id=uuid4(), tenant_id=tenant.tenant_id, movie_id=movie.id,
            language="en", segment_count=2, bucket="media", key=_TRANSCRIPT_KEY,
            created_at=datetime(2026, 7, 5, tzinfo=UTC),
        )
    if transcript_record is not None:
        uow.transcripts._store[movie.id] = transcript_record
    resolver = FakeResolver(
        storage=_FakeStorageWithObject(_TRANSCRIPT_KEY, _fake_transcript_bytes()),
        llm=llm,
    )
    ctx = make_ctx(uow, resolver)
    return movie, ctx, llm


def _analyzed_env(*, llm: object) -> tuple[Movie, WorkerContext, object]:
    """An already-ANALYZED movie + ctx wired the same way (idempotency case)."""
    movie, ctx, llm = _transcribed_env(llm=llm)
    movie.mark_analyzed({
        "scene_count": 2, "dominant_emotion": "joy",
        "candidate_spans": _candidate_spans((10.0, 25.0), (60.0, 78.0)),
    })
    movie.pull_events()          # drop movie.analyzed from setup
    return movie, ctx, llm


def _task_for(movie: Movie) -> LeasedTask:
    return make_task("movie_analysis", movie.id, tenant_id=movie.tenant_id)


async def test_movie_analysis_happy_path_enriched_event_and_meta() -> None:
    from vpipe.workers.movie_analysis import MovieAnalysis

    movie, ctx, llm = _transcribed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    result = await MovieAnalysis().handle(_task_for(movie), ctx)

    assert movie.status is MovieStatus.ANALYZED
    [(ev, _)] = [e for e in result.events if e[0].event_type == "movie.analyzed"]
    assert "movie_id" in _payload_of(ev)                  # D2
    assert len(ev.candidate_spans) == 2 and ev.candidate_spans[0].viral_score == 0.9
    assert ev.candidate_spans[0].excerpt          # derived from transcript segments
    assert movie.meta["analysis"]["model"] == "stub"
    assert movie.meta["analysis"]["reasons"] == ["hook", "twist"]
    assert llm.calls == 1
    assert result.followups == []


async def test_movie_analysis_idempotent_skip_never_touches_llm() -> None:
    from vpipe.workers.movie_analysis import MovieAnalysis

    movie, ctx, llm = _analyzed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    result = await MovieAnalysis().handle(_task_for(movie), ctx)

    assert result.events == [] and llm.calls == 0     # the never-re-pay guarantee
    assert movie.status is MovieStatus.ANALYZED        # unchanged, no re-transition


async def test_movie_analysis_missing_transcript_record_is_terminal() -> None:
    from vpipe.workers.movie_analysis import MovieAnalysis

    movie, ctx, _ = _transcribed_env(llm=_CountingLlm(), transcript_record=None)
    with pytest.raises(InvariantViolation):
        await MovieAnalysis().handle(_task_for(movie), ctx)


async def test_movie_analysis_retryable_and_output_errors_propagate() -> None:
    from vpipe.workers.movie_analysis import MovieAnalysis

    movie, ctx, _ = _transcribed_env(llm=_CountingLlm(raises=RetryableError("429")))
    with pytest.raises(RetryableError):
        await MovieAnalysis().handle(_task_for(movie), ctx)

    movie2, ctx2, _ = _transcribed_env(llm=_CountingLlm(raises=LlmOutputError("refused")))
    with pytest.raises(LlmOutputError):
        await MovieAnalysis().handle(_task_for(movie2), ctx2)


async def test_movie_analysis_all_invalid_candidates_is_terminal() -> None:
    from vpipe.workers.movie_analysis import _MAX_LLM_ROLLS, MovieAnalysis

    bad = ClipSelection(sponsor_spans=[], dominant_emotion="joy", candidates=[
        ClipCandidate(start=0.0, end=5.0, viral_score=0.9, emotion="joy", reason="too short"),
    ])
    llm = _CountingLlm(selection=bad)
    movie, ctx, _ = _transcribed_env(llm=llm)
    with pytest.raises(InvariantViolation, match="no valid candidate spans"):
        await MovieAnalysis().handle(_task_for(movie), ctx)
    # every bounded re-roll was spent before going terminal
    assert llm.calls == _MAX_LLM_ROLLS


class _FlakyLlm:
    """Returns zero-usable selections first, then a good one (live NIM mode)."""

    def __init__(self, outputs: list[ClipSelection]) -> None:
        self.calls = 0
        self._outputs = outputs

    async def complete_structured(self, messages, *, schema, **_kw):  # noqa: ARG002
        out = self._outputs[self.calls]
        self.calls += 1
        return StructuredCompletion(output=out, usage=LlmUsage(), model="stub")


async def test_movie_analysis_rerolls_a_zero_valid_response() -> None:
    """Live-probe regression: identical requests nondeterministically return an
    unusable selection ~1/3 of the time — one bad roll must not DLQ the movie."""
    from vpipe.workers.movie_analysis import MovieAnalysis

    empty = ClipSelection(sponsor_spans=[], dominant_emotion="joy", candidates=[])
    llm = _FlakyLlm([empty, _selection_two_spans()])
    movie, ctx, _ = _transcribed_env(llm=llm)

    await MovieAnalysis().handle(_task_for(movie), ctx)

    assert llm.calls == 2
    assert movie.status is MovieStatus.ANALYZED


async def test_movie_analysis_oversized_prompt_fails_before_llm() -> None:
    from vpipe.workers.movie_analysis import MovieAnalysis

    movie, ctx, llm = _transcribed_env(llm=_CountingLlm(selection=_selection_two_spans()))
    with pytest.raises(InvariantViolation):
        await MovieAnalysis(max_input_tokens=1).handle(_task_for(movie), ctx)
    assert llm.calls == 0


async def test_movie_analysis_skips_scanned_but_not_yet_transcribed():
    """A movie still SCANNED (transcription pending) is a no-op, not an error."""
    from vpipe.workers.movie_analysis import MovieAnalysis

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)   # SCANNED, not transcribed
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task("movie_analysis", movie.id, tenant_id=tenant.tenant_id)

    result = await MovieAnalysis().handle(task, ctx)

    reloaded = await uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.SCANNED        # unchanged, no transition
    assert result.events == []
    assert result.followups == []


# --------------------------------------------------------------------------- #
# ClipDiscovery worker                                                         #
# --------------------------------------------------------------------------- #
_CLIP_DISCOVERY_SPANS = [
    {"start": 10.0, "end": 25.0, "viral_score": 0.9, "emotion": "joy", "excerpt": "aa"},
    {"start": 60.0, "end": 78.0, "viral_score": 0.4, "emotion": "awe", "excerpt": ""},
]


async def test_clip_discovery_creates_two_clips_and_events():
    from vpipe.workers.clip_discovery import ClipDiscovery

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task(
        "clip_discovery", movie.id,
        payload={"candidate_spans": _CLIP_DISCOVERY_SPANS},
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
        payload={"candidate_spans": _CLIP_DISCOVERY_SPANS},
        tenant_id=tenant.tenant_id,
    )
    worker = ClipDiscovery()

    await worker.handle(task, ctx)             # first delivery: creates 2 clips
    result2 = await worker.handle(task, ctx)   # redelivery of the SAME task

    stored = await uow.clips.list_for_movie(movie.id)
    assert len(stored) == 2                    # no duplicate clips
    assert result2.events == []                # no duplicate clip.discovered events


async def test_clip_discovery_persists_enrichment():
    from vpipe.workers.clip_discovery import ClipDiscovery

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task(
        "clip_discovery", movie.id,
        payload={"candidate_spans": _CLIP_DISCOVERY_SPANS},
        tenant_id=tenant.tenant_id,
    )

    result = await ClipDiscovery().handle(task, ctx)

    stored = sorted(await uow.clips.list_for_movie(movie.id), key=lambda c: c.start_time)
    assert stored[0].viral_score == 0.9
    assert stored[0].emotion == "joy"
    assert stored[0].transcript == "aa"
    assert stored[1].transcript is None         # excerpt "" -> None
    assert len(result.events) == 2


async def test_clip_discovery_rejects_legacy_tuple_payload():
    from vpipe.workers.clip_discovery import ClipDiscovery

    tenant = TenantContext(tenant_id=TenantId(str(uuid4())))
    movie = make_scanned_movie(tenant, duration=120.0)
    uow = FakeUnitOfWork(tenant)
    await uow.movies.add(movie)
    ctx = make_ctx(uow)
    task = make_task(
        "clip_discovery", movie.id,
        payload={"candidate_spans": [[10.0, 25.0]]},
        tenant_id=tenant.tenant_id,
    )

    with pytest.raises(InvariantViolation):
        await ClipDiscovery().handle(task, ctx)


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
