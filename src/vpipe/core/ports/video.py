"""Video-processing port. Inc 2 subset: probe + audio extraction on local files.

Cut/render methods are added behind THIS same port in increment 4. Adapters
operate on local temp Paths; the Transcription worker owns the storage I/O.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class MediaInfo:
    """Result of probing a media file."""

    duration: float
    has_audio: bool
    container: str | None = None
    video_codec: str | None = None
    audio_codec: str | None = None
    width: int | None = None
    height: int | None = None


@dataclass(frozen=True, slots=True)
class AudioStats:
    """Loudness measurement of a media file's audio track (volumedetect)."""

    mean_volume_db: float
    max_volume_db: float


@dataclass(frozen=True, slots=True)
class RenderProfile:
    """Fixed Shorts baseline; becomes per-channel config in a later increment.

    ``mirror`` flips the composed frame horizontally (anti-Content-ID); it
    runs in the RENDER stage — before subtitle/logo burn-in — so OUR text is
    never mirrored. ``sharpen`` is the light unsharp+contrast "HQ" look. Both
    graphs verified empirically at design time (increment 10 pre-checks).
    """

    width: int = 1080
    height: int = 1920
    video_codec: str = "libx264"
    audio_codec: str = "aac"
    crf: int = 23
    preset: str = "veryfast"
    faststart: bool = True
    mirror: bool = True
    sharpen: bool = True


@dataclass(frozen=True, slots=True)
class BrandProfile:
    """Fixed logo-watermark baseline; becomes per-channel config in a later increment."""

    logo_key: str = "assets/logo.png"
    logo_width_px: int = 200  # ~18.5% of the 1080-wide frame (presentation v2)
    margin_px: int = 48
    opacity: float = 0.7


@dataclass(frozen=True, slots=True)
class ThumbStyle:
    """Fixed cover-title baseline (sits beside RenderProfile/BrandProfile: these
    are the mechanical filter knobs the adapter consumes; the TEXT itself is
    domain-produced and travels via a text file, never the filter string).
    Becomes per-channel config in a later increment."""

    font_file: str = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
    font_size: int = 88  # on the 1080x1920 canvas
    font_colour: str = "white"
    border_colour: str = "black"
    border_w: int = 6
    # Title sits in the TOP third: burned captions live in the bottom third,
    # so the two can never collide (verified empirically at design time).
    margin_top: int = 160
    max_line_chars: int = 20  # wrap budget per line (domain wraps, port burns)
    max_lines: int = 3


class VideoProcessor(ABC):
    """Extracts information and audio from a media file on the local filesystem."""

    @abstractmethod
    async def probe(self, path: Path) -> MediaInfo:
        """Return container/stream info for the media file at ``path``."""

    @abstractmethod
    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:
        """Extract the audio track of ``src`` into ``dst`` in ``fmt``."""

    @abstractmethod
    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:
        """Cut ``[start, end]`` from ``src`` and render a vertical blur-pad clip to ``dst``."""

    @abstractmethod
    async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None:
        """Re-encode ``src`` with the ASS file at ``subtitles`` burned in, writing ``dst``."""

    @abstractmethod
    async def measure_audio(self, src: Path) -> AudioStats:
        """Measure the audio track's mean/max loudness in dB (QA silence check)."""

    @abstractmethod
    async def make_thumbnail(
        self, src: Path, dst: Path, *, title_text: Path, style: ThumbStyle
    ) -> None:
        """Pick a representative frame of ``src`` and burn the pre-wrapped title
        from the text file at ``title_text`` over it, writing a JPEG to ``dst``."""

    @abstractmethod
    async def overlay_logo(
        self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile
    ) -> None:
        """Re-encode ``src`` with the image at ``logo`` watermarked on top, writing ``dst``."""

    @abstractmethod
    async def mix_music(
        self, src: Path, dst: Path, *, music: Path, music_gain_db: float, duck: bool
    ) -> None:
        """Mix the ``music`` file under ``src``'s speech into ``dst``.

        The music enters at ``music_gain_db``; with ``duck`` it is sidechain-
        compressed by the speech so it recedes while someone talks and swells
        in pauses (~-12 dB under dense speech, verified empirically). A short
        track loops to cover the clip; a long one is trimmed. Video stream is
        stream-copied — this is an audio-only pass. When ``src`` has NO audio
        track, the music alone becomes the output audio at the bed level.
        """
