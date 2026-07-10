"""Real VideoProcessor adapter over the ffmpeg/ffprobe CLI (no dependency, subprocess only).

Every invocation runs via ``asyncio.create_subprocess_exec`` with an explicit
argument list -- never ``shell=True`` -- so paths cannot be shell-injected. A
missing binary or a nonzero exit is a plain (terminal) exception; a timeout is
the one condition mapped to :class:`RetryableError` so the runner backs off
and retries instead of dead-lettering a merely-slow probe/encode.
"""
from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, RetryableError
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.video import (
    AudioStats,
    BrandProfile,
    MediaInfo,
    RenderProfile,
    ThumbStyle,
    VideoProcessor,
)

_logger = get_logger(__name__)

_PROBE_TIMEOUT_S = 30.0
_EXTRACT_TIMEOUT_S = 600.0
_RENDER_TIMEOUT_S = 600.0

_BLURPAD = (
    "[0:v]scale={w}:{h}:force_original_aspect_ratio=increase,"
    "crop={w}:{h},boxblur=20[bg];"
    "[0:v]scale={w}:{h}:force_original_aspect_ratio=decrease[fg];"
    "[bg][fg]overlay=(W-w)/2:(H-h)/2"
)
# Post-processing appended AFTER the blur-pad compose (increment 10, both
# verified empirically on the real video at design time): hflip mirrors the
# COMPOSED frame; the light unsharp+eq "HQ look" crisps it without artifacts.
_MIRROR = ",hflip"
_SHARPEN = ",unsharp=5:5:0.8:5:5:0.0,eq=contrast=1.06:saturation=1.15"

# Music bed under speech (increment 10). Ducked variant: music enters at the
# configured gain and is sidechain-compressed BY the speech, so it recedes
# while someone talks (~-12 dB under dense speech, measured) and swells in
# pauses; duration=first trims a long track, -stream_loop -1 loops a short one.
_MUSIC_DUCKED = (
    "[1:a]volume={gain:.1f}dB[m];"
    "[m][0:a]sidechaincompress=threshold=0.02:ratio=12:attack=25:release=350[duck];"
    "[0:a][duck]amix=inputs=2:duration=first:normalize=0[aout]"
)
_MUSIC_PLAIN = (
    "[1:a]volume={gain:.1f}dB[m];"
    "[0:a][m]amix=inputs=2:duration=first:normalize=0[aout]"
)

_LOGO_OVERLAY = (
    "[1:v]scale={w}:-1,format=rgba,colorchannelmixer=aa={aa:.2f}[logo];"
    "[0:v][logo]overlay=W-w-{m}:{m}"
)


class _FfmpegVideoConfig(BaseModel):
    """The ffmpeg adapter needs no connection knobs; kept for registry symmetry."""


_SAFE_BASENAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")


async def _run_subprocess(
    argv: list[str], *, timeout_s: float, cwd: str | None = None
) -> tuple[int, bytes, bytes]:
    """Run ``argv`` (no shell) and collect (returncode, stdout, stderr).

    Raises:
        RetryableError: the process did not finish within ``timeout_s``.
        FileNotFoundError: the binary named by ``argv[0]`` is not on PATH
            (propagates as-is -- a plain, terminal exception).
    """
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=cwd,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError as exc:
        proc.kill()
        await proc.wait()
        raise RetryableError(
            f"{argv[0]} timed out after {timeout_s}s running {argv!r}"
        ) from exc
    assert proc.returncode is not None
    return proc.returncode, stdout, stderr


class FfmpegVideoProcessor(VideoProcessor):
    """Probes + extracts audio via the ffmpeg/ffprobe CLI."""

    def __init__(
        self,
        *,
        probe_timeout_s: float = _PROBE_TIMEOUT_S,
        extract_timeout_s: float = _EXTRACT_TIMEOUT_S,
        render_timeout_s: float = _RENDER_TIMEOUT_S,
    ) -> None:
        self._probe_timeout_s = probe_timeout_s
        self._extract_timeout_s = extract_timeout_s
        self._render_timeout_s = render_timeout_s

    async def probe(self, path: Path) -> MediaInfo:
        argv = [
            "ffprobe",
            "-v", "quiet",
            "-print_format", "json",
            "-show_format",
            "-show_streams",
            str(path),
        ]
        code, stdout, stderr = await _run_subprocess(argv, timeout_s=self._probe_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffprobe exited {code} probing {path}: {stderr.decode(errors='replace')}"
            )
        data = json.loads(stdout)
        fmt = data.get("format", {}) or {}
        streams = data.get("streams", []) or []
        has_audio = any(s.get("codec_type") == "audio" for s in streams)
        video_stream = next(
            (s for s in streams if s.get("codec_type") == "video"), None
        )
        video_codec = video_stream.get("codec_name") if video_stream else None
        audio_codec = next(
            (s.get("codec_name") for s in streams if s.get("codec_type") == "audio"), None
        )
        duration_raw = fmt.get("duration")
        duration = float(duration_raw) if duration_raw is not None else 0.0
        return MediaInfo(
            duration=duration,
            has_audio=has_audio,
            container=fmt.get("format_name"),
            video_codec=video_codec,
            audio_codec=audio_codec,
            width=video_stream.get("width") if video_stream else None,
            height=video_stream.get("height") if video_stream else None,
        )

    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:
        codec = "libmp3lame" if fmt == "mp3" else fmt
        argv = ["ffmpeg", "-y", "-i", str(src), "-vn", "-acodec", codec, str(dst)]
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._extract_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} extracting audio from {src}: "
                f"{stderr.decode(errors='replace')}"
            )

    @staticmethod
    def _render_filter(profile: RenderProfile) -> str:
        """The full render graph: blur-pad compose + optional mirror/HQ tail."""
        graph = _BLURPAD.format(w=profile.width, h=profile.height)
        if profile.mirror:
            graph += _MIRROR
        if profile.sharpen:
            graph += _SHARPEN
        return graph

    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:
        info = await self.probe(src)
        argv = [
            "ffmpeg", "-y", "-ss", f"{start:.3f}", "-to", f"{end:.3f}", "-i", str(src),
            "-filter_complex", self._render_filter(profile),
            "-c:v", profile.video_codec, "-crf", str(profile.crf), "-preset", profile.preset,
        ]
        if info.has_audio:
            argv += ["-c:a", profile.audio_codec]
        else:
            argv += ["-an"]
        if profile.faststart:
            argv += ["-movflags", "+faststart"]
        argv.append(str(dst))
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._render_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} rendering clip from {src}: "
                f"{stderr.decode(errors='replace')}"
            )

    async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None:
        # The ass= filter parses lavfi syntax, where quoting/escaping a path is
        # unreliable outside a real shell (no shell is used here -- see module
        # docstring). Side-step the parser entirely: run ffmpeg with cwd set to
        # the subtitles file's directory and pass only its bare basename to the
        # filter, so the directory (which may contain ANY characters) never
        # enters the filter string. ``src``/``dst`` remain absolute argv items,
        # which create_subprocess_exec passes verbatim -- no parser involved.
        basename = subtitles.name
        if not _SAFE_BASENAME_RE.match(basename):
            raise InvariantViolation(
                "ass filename must be a plain basename matching "
                f"{_SAFE_BASENAME_RE.pattern!r} (got {basename!r}); "
                "callers control the temp filename"
            )
        ass_arg = "ass=" + basename
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-vf", ass_arg,
            "-c:v", "libx264", "-crf", "23", "-preset", "veryfast",
            "-c:a", "copy", "-movflags", "+faststart", str(dst),
        ]
        code, _stdout, stderr = await _run_subprocess(
            argv, timeout_s=self._render_timeout_s, cwd=str(subtitles.parent)
        )
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} burning subtitles into {src}: "
                f"{stderr.decode(errors='replace')}"
            )

    async def measure_audio(self, src: Path) -> AudioStats:
        argv = ["ffmpeg", "-i", str(src), "-af", "volumedetect", "-f", "null", "-"]
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._probe_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} measuring audio of {src}: "
                f"{stderr.decode(errors='replace')}"
            )
        text = stderr.decode(errors="replace")
        mean = re.search(r"mean_volume:\s*(-?[\d.]+)\s*dB", text)
        peak = re.search(r"max_volume:\s*(-?[\d.]+)\s*dB", text)
        if not mean or not peak:
            # A parse failure is terminal and VISIBLE — never a silent pass.
            raise RuntimeError(f"volumedetect output not recognized for {src}")
        return AudioStats(
            mean_volume_db=float(mean.group(1)), max_volume_db=float(peak.group(1))
        )

    async def make_thumbnail(
        self, src: Path, dst: Path, *, title_text: Path, style: ThumbStyle
    ) -> None:
        # Same lavfi-path discipline as burn_subtitles: the TITLE travels via
        # textfile= with a plain controlled basename (cwd-relative), so user
        # text never enters the filter string; fontfile is an absolute path
        # with no lavfi metacharacters; src/dst are plain argv items.
        basename = title_text.name
        if not _SAFE_BASENAME_RE.match(basename):
            raise InvariantViolation(
                "thumbnail title filename must be a plain basename matching "
                f"{_SAFE_BASENAME_RE.pattern!r} (got {basename!r})"
            )
        draw = (
            f"thumbnail=n=90,drawtext=textfile={basename}"
            f":fontfile={style.font_file}"
            f":fontsize={style.font_size}"
            f":fontcolor={style.font_colour}"
            f":borderw={style.border_w}"
            f":bordercolor={style.border_colour}"
            f":x=(w-text_w)/2:y={style.margin_top}"
        )
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-vf", draw,
            "-frames:v", "1", "-update", "1", str(dst),
        ]
        code, _stdout, stderr = await _run_subprocess(
            argv, timeout_s=self._render_timeout_s, cwd=str(title_text.parent)
        )
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} making thumbnail from {src}: "
                f"{stderr.decode(errors='replace')}"
            )

    async def overlay_logo(
        self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile
    ) -> None:
        # ``logo`` is an INPUT file (-i str(logo)) -- a plain argv item, not a
        # filter-string path -- so there is no lavfi escaping concern here,
        # unlike burn_subtitles. -c:a copy is used unconditionally: it is a
        # silent no-op on video-only (-an) inputs, mirroring burn_subtitles.
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-i", str(logo),
            "-filter_complex",
            _LOGO_OVERLAY.format(
                w=profile.logo_width_px, aa=profile.opacity, m=profile.margin_px
            ),
            "-c:v", "libx264", "-crf", "23", "-preset", "veryfast",
            "-c:a", "copy", "-movflags", "+faststart", str(dst),
        ]
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._render_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} overlaying logo onto {src}: "
                f"{stderr.decode(errors='replace')}"
            )

    async def mix_music(
        self, src: Path, dst: Path, *, music: Path, music_gain_db: float, duck: bool
    ) -> None:
        # Audio-only pass: the video stream is COPIED (cheap). Probe first —
        # a src without an audio track has no [0:a] pad to reference, so the
        # music alone becomes the output audio at the bed level (increment-4
        # lesson: never assume an audio stream exists).
        info = await self.probe(src)
        if info.has_audio:
            graph = (_MUSIC_DUCKED if duck else _MUSIC_PLAIN).format(gain=music_gain_db)
        else:
            graph = f"[1:a]volume={music_gain_db:.1f}dB[aout]"
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-stream_loop", "-1", "-i", str(music),
            "-filter_complex", graph,
            "-map", "0:v", "-map", "[aout]",
            "-c:v", "copy", "-c:a", "aac", "-shortest",
            "-movflags", "+faststart", str(dst),
        ]
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._render_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} mixing music into {src}: "
                f"{stderr.decode(errors='replace')}"
            )


class FfmpegVideoFactory(PluginFactory):
    """Registers :class:`FfmpegVideoProcessor` under ``(VIDEO, 'ffmpeg')``."""

    kind: ClassVar[ProviderKind] = ProviderKind.VIDEO
    name: ClassVar[str] = "ffmpeg"
    config_model: ClassVar[type[BaseModel]] = _FfmpegVideoConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002 - no knobs to read
        return FfmpegVideoProcessor()
