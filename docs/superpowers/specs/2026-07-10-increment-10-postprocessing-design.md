# Increment 10 — Render post-processing + background music

**Goal (user):** (1) mirror the video to dodge Content-ID strikes and apply a
high-resolution look; (2) mix in background music from user-provided
no-copyright files (no moderation of the music itself).

**User decisions (2026-07-10 brainstorm):** mirror = config toggle, default
ON; HQ filter = light sharpen + contrast; track choice = deterministic from
clip_id; music level = sidechain ducking under speech.

## Empirical pre-checks (done BEFORE code, live ffmpeg + real video)

1. **Mirror + HQ composes with the blur-pad graph.** Appending
   `,hflip,unsharp=5:5:0.8:5:5:0.0,eq=contrast=1.06:saturation=1.15` after the
   `[bg][fg]overlay` produced a mirrored, visibly crisper 1080x1920 frame
   (verified by eye); 10s window encoded in ~15s (veryfast) — acceptable.
   Inherent artifact, accepted: the ORIGINAL's burned-in text (counters,
   watermarks) mirrors too. OUR subtitles/logo burn AFTER the mirror and stay
   readable — pipeline order guarantees it (render -> subtitle -> branding).
2. **Sidechain ducking works and is measurable.** Graph
   `[1:a]volume=-12dB[m];[m][0:a]sidechaincompress=threshold=0.02:ratio=12:`
   `attack=25:release=350[duck];[0:a][duck]amix=inputs=2:duration=first:`
   `normalize=0[aout]` on a real speech clip + synthetic 4s track:
   plain music branch mean −30.1 dB vs ducked mean **−42.3 dB** (≈12 dB
   suppressed under dense speech), max −26.0 (recovers in pauses).
   `-stream_loop -1` loops a short track across the whole clip;
   `duration=first` trims a long one.
3. **QA silence-gate design consequence (no live check needed):** once music
   is mixed, the FINAL file is never silent, so the silence check would go
   blind. The silence probe moves to the SUBTITLED artifact (speech-only);
   geometry/codec/size/duration checks stay on the branded final.

## Design

### Stage placement (no pipeline topology change)
- **Mirror + HQ:** inside `render_clip` (video_cutter stage) — BEFORE
  subtitles, so burned text is never mirrored.
- **Music:** inside the branding worker, after the logo overlay, as a second
  ffmpeg pass with `-c:v copy` (audio-only re-encode — cheap). Branding stays
  the "final look" stage; `.branded.mp4` remains THE publishable artifact.

### Port changes (`core/ports/video.py`)
- `RenderProfile` += `mirror: bool = True`, `sharpen: bool = True` (one knob
  for the light unsharp+eq look).
- `VideoProcessor.mix_music(src, dst, *, music: Path, music_gain_db: float,
  duck: bool) -> None` — new op; ffmpeg impl per pre-check #2 graph; fake
  writes `b"FAKE-MUSIC-" + track-name + src bytes` for e2e discrimination.
- Edge: source clip WITHOUT an audio stream -> mix music alone at the bed
  level (no sidechain input); empirically the `-c:a copy`-on-no-audio lesson
  from increment 4 says probe first, branch explicitly.

### Storage port
- `StorageProvider.list_keys(bucket, prefix) -> list[str]` — new op (needed to
  discover `assets/music/*`; also unblocks future `upload-asset`/channels).
  local_fs: `Path.glob`; minio: `list_objects`; tenant-scoped wrapper prefixes
  as usual. Fake: dict-key scan.

### Music selection (pure, in `contexts/clips/`)
- `pick_music_track(clip_id, tracks: Sequence[str]) -> str | None`:
  `sha1(clip_id) % len(sorted(tracks))` — deterministic (retry-safe), spreads
  tracks across clips. Empty list -> None -> skip mixing with a warning
  (`branding.music_absent`), mirroring the logo_absent pattern.
- Location: `assets/music/*` in tenant storage (any of .mp3/.m4a/.wav/.ogg).
  Documented in README real-run (same place as the logo gotcha).

### Config
- `RenderSettings` (new section `VPIPE_RENDER__*`): `mirror: bool = True`,
  `sharpen: bool = True`, `music: bool = True`, `music_gain_db: float = -12.0`.
  Threaded: video_cutter builds RenderProfile from it; branding reads the
  music knobs.

### QA change
- Silence check moves to the subtitled artifact: QA downloads `.sub.mp4` in
  addition to branded (+1 storage get, ffprobe volumedetect on it); all other
  checks unchanged. Check name stays `audio_silence` (reasons stay stable).

### Migrations
- None (no schema change).

## Tests
- Unit: RenderProfile knobs -> ffmpeg argv (mirror/sharpen present/absent);
  pick_music_track determinism + empty list; mix_music fake bytes; branding
  worker with/without music assets (music_absent warning); QA probes sub
  artifact for silence (new fake storage key); list_keys on local_fs tmpdir +
  fake.
- e2e: branded bytes now carry the FAKE-MUSIC marker when a fake music asset
  is seeded; crash/isolation suites updated only if byte-pins break.
- Integration (gated ffmpeg): real mix_music on a rendered clip + tiny wav.

## Real-run verification
- **Feature verification (done, 2026-07-10):** the render + branding stages
  were driven through the REAL `FfmpegVideoProcessor` on the user's own video
  (`How I Tricked The Internet.mp4`, span 239.6-277.1) with a seeded track —
  no LLM. Result: mirrored frame (on-screen text reversed), 1080x1920 h264
  preserved, music mixed under speech (final mean -17.9 dB / max -4.0 dB).
  Plus 8/8 gated ffmpeg integration tests and the e2e music-wiring slice.
- **Full-pipeline run: DEFERRED.** The end-to-end run on the user's video
  dead-lettered at `movie_analysis` because NVIDIA NIM inference was
  unresponsive (auth/routing 200 OK, chat completions hung >90 s on direct
  curl) — an external outage at a stage unrelated to increment 10; the same
  setup ran green earlier the same day. Re-run `vpipe ingest` + monitor once
  NIM recovers to confirm mirror/subs/logo/music/QA together; publish stays
  behind the user gate.

## Rollback
All three features behind `VPIPE_RENDER__*` toggles; defaults ON per user
decision, `false` restores increment-9 output byte-for-byte (same graphs).
