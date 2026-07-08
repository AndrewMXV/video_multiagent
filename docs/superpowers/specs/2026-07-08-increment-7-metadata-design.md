# Increment 7 — Metadata + Thumbnails (clip becomes publish-READY)

- **Status:** Approved design, pending spec review
- **Builds on:** increments 0–6 + real-run enablement + presentation v2 + grouped renders. 372 tests passing at start.
- **Scope:** every branded clip gets LLM-generated **SEO metadata** (title, description, hashtags — in the VIDEO's language) and a **cover thumbnail** (auto-picked representative frame with the title burned on top). One new `Metadata` worker; clip transitions `BRANDED → READY` — the state publishing (inc 9) will consume. The pipeline gains a FOURTH chained fan-out-join stage — pure YAML, zero reducer changes.
- **Out of scope:** publishing itself (inc 9); per-channel metadata/thumbnail styles (channels increment); A/B titles; word-level karaoke.

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Metadata language | **The video's language** (whisper's detected `transcript.language` — English video → English metadata, Russian → Russian). |
| 2 | Thumbnail | **Auto-picked frame + burned title**: ffmpeg `thumbnail` filter selects the most representative frame from the clip's first seconds, then the LLM title is burned over it (big channel style). |
| 3 | Worker shape | **One `Metadata` worker** (LLM call + thumbnail render in one pass): `clip.branded → [metadata] → clip.ready`. Both operations are fast; fewer moving parts. |
| 4 | Lifecycle | `ClipStatus.READY` added between `BRANDED` and `PUBLISHED`; `mark_ready(...)` guard-first; `ClipReady{clip_id, movie_id, bucket, key}` (D2: movie_id required). |
| 5 | Storage | Thumbnail lands NEXT TO the clip's other artifacts (grouped renders): key DERIVED from `branded_key` → `renders/{folder}/{clip_id}.thumb.jpg`. Metadata lands as clip COLUMNS (1:1, queried by publishing): `seo_title`, `seo_description`, `hashtags` (JSON list), `thumb_bucket`, `thumb_key`. Migration `0006`. |
| 6 | Reasoning mode | Same recipe as discovery (proven on the real endpoint): works with `thinking=false` — the metadata task is generative, not analytical; structured output enforced; deterministic normalization on our side. |
| 7 | Failure posture | Unchanged: DEAD-metadata is per-branch (sibling clips proceed), workflow stays RUNNING. |

---

## 2. Pure domain module — `contexts/clips/metadata.py`

Mirrors `analysis.py`/`subtitles.py`: no I/O, deterministic, exhaustively unit-testable.

```python
class ClipMeta(BaseModel):            # the LLM output schema (structured output)
    model_config = ConfigDict(extra="forbid")
    title: str                        # catchy, <= ~90 chars target
    description: str                  # 1-3 sentences + CTA
    hashtags: list[str]               # 5-10 tags


@dataclass(frozen=True, slots=True)
class ThumbStyle:
    """Fixed cover-title baseline; per-channel styles come with channels."""
    font_file: str = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
    font_size: int = 88               # on the 1080x1920 canvas
    font_colour: str = "white"
    border_colour: str = "black"
    border_w: int = 6
    margin_top: int = 160          # title sits in the TOP third: never collides
                                   # with the burned captions (bottom third)
    max_line_chars: int = 20          # wrap budget per line
    max_lines: int = 3


def build_metadata_prompt(*, title, language, emotion, viral_score, excerpt, rules) -> list[LlmMessage]
    # system: "You write YouTube Shorts metadata IN {language}... HARD RULES: title <= N chars,
    #          5-10 hashtags each starting with # and no spaces, description 1-3 sentences."
    # user: movie title + clip excerpt (clip.transcript) + emotion/score context.

def normalize_metadata(meta: ClipMeta, *, rules) -> ClipMeta
    # deterministic clamp (the LLM can never violate limits): strip/collapse whitespace,
    # cap title length (word-boundary cut + ellipsis), force '#' prefix / strip inner spaces /
    # dedupe / cap hashtags to 10 / drop empties (min 1 tag guaranteed by fallback '#shorts'),
    # cap description; empty title falls back to the movie title.

def wrap_title(title: str, *, style: ThumbStyle) -> str
    # STRIPS emoji/non-font glyphs (DejaVu renders them as boxes — verified empirically;
    # emoji stay in seo_title for platforms), then word-wraps to <= max_line_chars per
    # line, <= max_lines (last line ellipsised), newline-joined for multiline drawtext.
```

---

## 3. Port extension — `VideoProcessor.make_thumbnail` (additive, 5th reuse)

```python
    @abstractmethod
    async def make_thumbnail(
        self, src: Path, dst: Path, *, title_text: Path, style: ThumbStyle
    ) -> None:
        """Pick a representative frame of ``src`` and burn the (pre-wrapped)
        title from the text file at ``title_text`` over it, writing JPEG ``dst``."""
```

- **Fake**: `b"FAKE-THUMB-" + sha1(title_text bytes).hexdigest()[:8] + b"-" + src[:16]` (established content-derived pattern — tests prove the exact wrapped title reached the port).
- **FFmpeg**: two-step in ONE invocation: `-i src -vf "thumbnail=n=90,drawtext=textfile=<basename>:fontfile=<abs>:fontsize=...:fontcolor=white:borderw=6:bordercolor=black:x=(w-text_w)/2:y=<margin_top>" -frames:v 1 -update 1 dst.jpg`.
  - **lavfi-escaping lesson from inc 5 APPLIED**: the title goes through `textfile=` with a PLAIN CONTROLLED BASENAME (`title.txt`, cwd-relative — same `_SAFE_BASENAME_RE` + `cwd=` mechanism as `burn_subtitles`); the title text itself NEVER enters the filter string. `fontfile` is an absolute path but contains no lavfi metacharacters (verified: no `:',;[]=` in dejavu paths); `src`/`dst` are plain argv items.
  - `thumbnail=n=90` scans the first ~3s (30fps) for the most representative frame.
- Gated real test (`VPIPE_FFMPEG=1`): render sample → make_thumbnail with a multi-line title → assert JPEG exists, correct dimensions (1080×1920), non-trivial size; run here for real.

---

## 4. Domain + persistence (clips context)

- `ClipStatus.READY` between `BRANDED` and `PUBLISHED`; forward-only `BRANDED → READY`.
- `Clip` gains: `seo_title: str | None`, `seo_description: str | None`, `hashtags: list[str]` (default empty), `thumb_bucket/thumb_key: str | None`.
- `Clip.mark_ready(*, title, description, hashtags, thumb_bucket, thumb_key)` — guard-first (non-empty title + thumb ref BEFORE transition), records `ClipReady`.
- `ClipReady` (event_type `clip.ready`): `clip_id, movie_id, bucket, key` (thumb ref).
- Migration `0006`: 5 new columns on `clips` (`hashtags` as PortableJSON default `[]`); drift-guard auto-covers.

---

## 5. `Metadata` worker (8th worker)

`task_type="metadata"`, entity = clip. Guard order (established): reload → idempotent (`READY` → empty result BEFORE any resolve) → precondition `BRANDED` + `branded_key` → load transcript language (`uow.transcripts.get_for_movie` → its `language` column if present, else parse the transcript object) → resolve LLM → `build_metadata_prompt` (uses `clip.transcript` excerpt — NO storage read needed for text) → `complete_structured(ClipMeta)` → `normalize_metadata` → resolve STORAGE + VIDEO → download branded clip → `wrap_title` → write `title.txt` (temp, plain basename) → `make_thumbnail` → put `renders/{folder}/{clip_id}.thumb.jpg` (key derived from `branded_key`: `.removesuffix(".branded.mp4") + ".thumb.jpg"`, `content_type="image/jpeg"`) → `mark_ready(...)` → events.

- LLM resilience identical to movie_analysis: `RetryableError` retries, `LlmOutputError` terminal; one paid call per attempt.
- Transcript language: cheapest correct source — check what `TranscriptRecord` stores at plan time; fall back to reading the transcript JSON's `language` field.

## 6. Pipeline & config

- `clip_pipeline.yaml` appends stage 8: `{name: metadata, worker: metadata, on_event: clip.ready, fan_out: false, fan_out_from_join: true, entity_type: clip}` — FOURTH chained fan-out-join, **zero `core/pipeline.py` changes** (chaining proven arbitrary-depth). Workflow completes at the metadata join, same `{"clip_ids": [...]}` shape.
- `build_worker_registry` gains `Metadata()`; subscriptions 8 → 9.
- `MetaRules` knobs (title/description/hashtag caps) — fixed constants in the pure module (per-channel later); NO new Settings surface except none needed (LLM settings shared with discovery).

## 7. Tests

- Unit (bulk): `normalize_metadata` (caps, hashtag normalization `Foo Bar`→`#foobar`, dedupe, fallbacks), `wrap_title` (word wrap, max lines, ellipsis, unicode), prompt (language + HARD RULES pinned), fake `make_thumbnail` bytes, `ThumbStyle` frozen; domain `mark_ready` (guard-first, event movie_id); worker (happy: exact wrapped title reaches the port via fake bytes + thumb key derived; idempotent-no-resolve; precondition; LLM terminal/retryable propagation; metadata normalized before persist).
- Integration: migration 0006 drift-guard; registry/stage shape; subscriptions 9.
- Declared red window (wiring → e2e): `test_slice` + siblings (clips end READY; counts).
- E2E: clips READY with seo_title/hashtags persisted, `.thumb.jpg` present next to artifacts (fake bytes derivation), crash exactly-once extended, metadata-DEAD isolation variant; zero-span unaffected.
- Gated real: ffmpeg thumbnail with multiline unicode title (run here); NVIDIA empirical check of the metadata prompt on the REAL transcript before the plan is finalized (same discipline as discovery).

## 8. Definition of done

Port+adapters (gated test RUN); pure module exhaustively tested; READY lifecycle + migration 0006; worker idempotent/pure with derived thumb key; stage config-only (pipeline.py byte-unchanged); e2e incl. isolation + exactly-once; README (8 workers, artifact tree + `.thumb.jpg`, metadata section); ruff/lint-imports clean.

## 9. Risks

1. **drawtext rendering** (fonts, multiline, unicode) — mitigated: textfile+cwd mechanism reuses the PROVEN burn_subtitles path-escaping solution; gated real test with unicode multiline title runs before merge.
2. **LLM metadata quality/format drift** — mitigated: structured output (proven), deterministic `normalize_metadata` (LLM can never violate caps), empirical pre-check on the real transcript.
3. **Thumbnail frame may contain burned captions** — verified empirically; mitigated by placing the title in the TOP third (captions live in the bottom third), so they never collide. The logo in the top-right corner is authentic branding and stays. Channels increment can switch the frame source to the clean render if desired.
