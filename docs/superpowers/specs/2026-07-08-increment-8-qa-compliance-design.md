# Increment 8 — QA + Compliance (READY → APPROVED | REJECTED)

- **Status:** Approved design, pending spec review
- **Builds on:** increments 0–7. 397 tests passing at start. The `compliance_events` table + `ComplianceEventORM` have existed as a schema stub since the foundation — this increment brings them to life.
- **Scope:** every READY clip passes an automated **QA gate** before publishing: deterministic technical checks of the FINAL bundle (video + thumbnail + metadata) plus **LLM moderation of the metadata text**. Verdict is a first-class outcome: `APPROVED` (publishing consumes these) or `REJECTED` (with recorded reasons) — the workflow COMPLETES either way. Every verdict is recorded as a compliance event (audit trail).
- **Out of scope:** frame-level visual content moderation (a later increment; needs a vision model); auto-repair of rejected clips; per-channel QA rules (channels increment).

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Failed-QA posture | **REJECTED + recorded reasons**: a verdict is a legitimate OUTCOME, not an error. One event `clip.checked` fires for BOTH outcomes, so the QA join always completes and the workflow finishes with the honest funnel (N discovered → M approved). Publishing (inc 9) consumes only `APPROVED`. |
| 2 | Check suite | **Technical QA + LLM metadata moderation**: ffprobe/ffmpeg-deterministic checks of the bundle AND an LLM verdict on title/description/hashtags (clickbait lies, disallowed content). Both must pass for APPROVED. |
| 3 | Lifecycle position | **After metadata**: `READY → [qa] → APPROVED | REJECTED` — the FIFTH chained fan-out-join stage (pure YAML, reducer untouched). The whole publishable bundle is checked at once. |
| 4 | Verdict semantics | Terminal statuses via guard-first mutators: `mark_approved()` / `mark_rejected(reasons)` from `READY` only. `ClipChecked{clip_id, movie_id, approved}` (D2). QA reasons land BOTH on the clip (`qa_reasons` JSON column — quick funnel queries) and in `compliance_events` (audit log: `entity_type="clip"`, `event_type="qa.approved"/"qa.rejected"`, `details={checks: [...]}`). |
| 5 | LLM failure vs verdict | An LLM *verdict* of "not approved" → REJECTED (an outcome). An LLM *failure* (terminal `LlmOutputError`) → DLQ (an error, money-path: paid exactly once); transient → runner retry. The moderation prompt uses the same thinking=false NIM recipe proven for discovery/metadata. |
| 6 | Fake-vs-QA coherence | Technical checks are written to be TRUE of the fake pipeline's artifacts (canned bytes, fake probe/audio stats), so the default e2e passes the gate honestly; rejection paths are exercised by targeted monkeypatching (silent audio) and unit tests. |

---

## 2. Port extensions (additive, `core/ports/video.py`)

- **`MediaInfo` gains `width: int | None = None`, `height: int | None = None`** — ffprobe already parses streams (adds two fields); fake returns 1080×1920. Needed for the geometry check.
- **New `VideoProcessor.measure_audio(src) -> AudioStats`** — `AudioStats{mean_volume_db: float, max_volume_db: float}` frozen dataclass. FFmpeg: `-af volumedetect -f null -`, parse stderr. Fake: canned `(-18.0, -5.0)` (coherent with a real voiced clip). Gated real test: measure the sample render, assert plausible negative dB values.

## 3. Pure QA module — `contexts/clips/qa.py`

```python
class QaRules(BaseModel):             # frozen; fixed baseline, per-channel later
    width: int = 1080; height: int = 1920
    video_codec: str = "h264"; audio_codec: str = "aac"
    min_duration_s: float = 5.0       # sanity floor, NOT equality with clip span:
                                      # fake probe reports its canned duration and a
                                      # truncated real file reports ~0 — both handled
    min_video_bytes: int = 1024
    min_thumb_bytes: int = 128
    silence_mean_db: float = -55.0    # quieter mean than this = silent clip

class CheckResult(BaseModel):         # name, passed, detail (one line)

def run_technical_checks(*, media, audio, video_bytes_len, thumb_bytes_len,
                         seo_title, hashtags, rules) -> list[CheckResult]
    # geometry / codecs / duration-floor / has_audio+not-silent / sizes /
    # metadata completeness (non-empty title, >=1 hashtag). Pure, total.

class ModerationVerdict(BaseModel):   # REASONS-FIRST field order (empirically required:
    violations_hate: str              # with a bare approved-flag schema the no-think model
    violations_adult: str             # rubber-stamps approved=true even on "watch the actual
    violations_violence_or_death: str # death" — enumerating categories BEFORE the verdict
    violations_clickbait_lie: str     # fixed it: TOXIC rejected 2/2, CLEAN approved).
    violations_scam_or_dangerous: str # Each field: 'none' or one line quoting the violation.
    approved: bool                    # the VERDICT source (3/3 correct in probes; the raw
                                      # category fields are noisier -> they feed the AUDIT
                                      # trail/reasons, not the decision).

def build_moderation_prompt(*, title, description, hashtags, excerpt, language) -> list[LlmMessage]
    # system: per-category checklist; 'none' or quote; approved=true ONLY if all none;
    #         style/hype/emojis explicitly ALLOWED (judge TEXT ONLY, no false positives).

def combine_verdict(technical: list[CheckResult], moderation: ModerationVerdict)
    -> tuple[bool, list[str]]         # approved = all(technical) AND moderation.approved;
                                      # reasons = failed check details + moderation reasons
```

## 4. Domain + persistence

- `ClipStatus` += `APPROVED`, `REJECTED` (terminal pair after `READY`; `PUBLISHED` will later follow `APPROVED`).
- `Clip.mark_approved()` / `Clip.mark_rejected(reasons: list[str])` — guard-first (from `READY` only; rejected requires >=1 reason), both record **`ClipChecked{clip_id, movie_id, approved}`**; `qa_reasons: list[str]` column (JSON, default `[]`).
- Migration `0007`: `qa_reasons` on `clips`. Drift-guard auto-covers.
- **Compliance comes alive**: `ComplianceRepo` (insert-only: `record(entity_type, entity_id, event_type, details)`) over the existing `ComplianceEventORM`; wired into the worker `UnitOfWork` (`uow.compliance`). The QA worker records `qa.approved`/`qa.rejected` with the full check list in `details`.

## 5. `Qa` worker (9th)

`task_type="qa"`, entity = clip. Guard order: reload → idempotent (`APPROVED`/`REJECTED` → empty result BEFORE any resolve) → precondition `READY` + `branded_key` + `thumb_key` → load movie (language for the moderation prompt) → resolve STORAGE+VIDEO: download branded (bytes len) + thumb (bytes len), `probe(branded)`, `measure_audio(branded)` → `run_technical_checks` → resolve LLM: `complete_structured(ModerationVerdict)` (same extra_body recipe) → `combine_verdict` → `mark_approved()` or `mark_rejected(reasons)` → `uow.compliance.record(...)` → events.

- Ordering note: technical checks run BEFORE the LLM call — a technically-broken clip skips the paid moderation call entirely (short-circuit: if technical failed, moderation is skipped and verdict is rejected on technical grounds alone).
- Resilience: unchanged semantics (transient → retry; terminal → DLQ, one paid attempt).

## 6. Pipeline & config

- `clip_pipeline.yaml` += stage 9: `{name: qa, worker: qa, on_event: clip.checked, fan_out: false, fan_out_from_join: true, entity_type: clip}` — FIFTH chained fan-out-join, `core/pipeline.py` byte-unchanged. The workflow completes at the QA join with the same `{"clip_ids": [...]}` shape (both verdicts advance the join — no starvation on rejection).
- `build_worker_registry` += `Qa()`; subscriptions 9 → 10. `QaRules` fixed constants.

## 7. Tests

- **Unit (bulk):** `run_technical_checks` per-check pass/fail matrices; `combine_verdict`; moderation prompt pins (language + policy checklist + HARD RULE); `AudioStats` fake; domain `mark_approved`/`mark_rejected` guard-first + `ClipChecked.approved` flag; worker — approved path (compliance recorded, technical-then-LLM order), REJECTED path (technical fail → LLM NOT called → reasons persisted + compliance recorded), moderation-reject path, idempotency (no resolve), terminal LLM DLQ propagation.
- **Integration:** migration 0007 drift-guard; ComplianceRepo insert/roundtrip; registry/stage/subscriptions 10.
- **Declared red window (wiring → e2e):** `test_slice` & siblings (terminal READY → APPROVED; counts).
- **E2E:** slice — both clips `APPROVED` (fake artifacts pass the gate honestly), compliance events recorded 2×`qa.approved`, funnel intact; NEW rejected-variant — monkeypatch `measure_audio` to silence for clip A → A `REJECTED` with reasons + `qa.rejected` compliance event, B `APPROVED`, **workflow COMPLETED** (the checked-join advances on both outcomes — THE key semantic of this increment); crash-injection extended (one compliance event per clip, no dup verdicts); qa-DEAD isolation (terminal probe failure → DEAD task, workflow RUNNING).
- **Gated real:** `measure_audio` on the real sample render (plausible dB); the full real-video run then exercises real probe/volumedetect + real NVIDIA moderation.

## 8. Definition of done

Port additions (MediaInfo w/h + measure_audio, fake+ffmpeg+gated RUN); pure qa.py exhaustively tested; APPROVED/REJECTED lifecycle + qa_reasons + migration 0007; ComplianceRepo alive and wired (foundation stub → real); Qa worker with technical-before-LLM short-circuit; stage config-only (pipeline.py byte-unchanged); e2e incl. rejected-still-COMPLETES variant; README (9 workers, funnel semantics, compliance section); ruff/lint-imports clean.

## 9. Risks

1. **volumedetect parsing** (stderr text) — gated real test + tolerant regex; a parse failure is terminal (visible), never a silent pass.
2. **Moderation subjectivity/flakiness** — EMPIRICALLY resolved at design time: a bare approved-flag schema rubber-stamped everything (approved=true on "watch the actual death", 12 tokens); the REASONS-FIRST category schema fixed it (TOXIC rejected 2/2 with correct categories, CLEAN approved; llama-70b control over-flagged everything and was discarded). Verdict comes from the model's `approved` (3/3 correct); category fields feed the audit trail. Technical-first short-circuit halves the call volume; full reasons persist in compliance_events for human review.
3. **Fake/QA coherence drift** — decision #6: the default e2e runs the REAL gate over fake artifacts; any future fake change that breaks a check fails loudly in CI.
