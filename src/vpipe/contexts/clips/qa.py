"""Pure QA: deterministic technical checks + LLM moderation schema + verdict.

Mirrors ``metadata.py``'s discipline. Technical checks are TOTAL functions over
already-measured data (no I/O here); the moderation schema is REASONS-FIRST —
empirically required: with a bare approved-flag schema the no-think model
rubber-stamps ``approved=true`` even on "watch the actual death"; forcing it to
fill per-category violation fields BEFORE the verdict fixed it (design-time
probes: TOXIC rejected 2/2 with correct categories, CLEAN approved). The
model's ``approved`` flag is the VERDICT source (3/3 correct in probes); the
category fields are noisier and feed the AUDIT trail only.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.video import AudioStats, MediaInfo

_MODERATION_CATEGORIES = (
    "hate",
    "adult",
    "violence_or_death",
    "clickbait_lie",
    "scam_or_dangerous",
    "sponsored_ad",
)


class QaRules(BaseModel):
    """Deterministic QA thresholds (fixed baseline; per-channel later)."""

    model_config = ConfigDict(frozen=True)

    width: int = 1080
    height: int = 1920
    video_codec: str = "h264"
    audio_codec: str = "aac"
    # Sanity FLOOR, not equality with the clip span: the fake probe reports its
    # canned duration and a truncated real file reports ~0 — both handled.
    min_duration_s: float = 5.0
    # Emptiness floors, not size expectations (decision #6: the REAL gate runs
    # over the fake pipeline's ~36-byte artifacts in e2e): they catch zero-byte
    # and truncated-to-nothing files, which is the actual failure mode.
    min_video_bytes: int = 16
    min_thumb_bytes: int = 16
    silence_mean_db: float = -55.0  # quieter mean than this = silent clip


class CheckResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    passed: bool
    detail: str


class ModerationVerdict(BaseModel):
    """LLM output schema. REASONS-FIRST field order is load-bearing (see module doc)."""

    model_config = ConfigDict(extra="forbid")

    violations_hate: str
    violations_adult: str
    violations_violence_or_death: str
    violations_clickbait_lie: str
    violations_scam_or_dangerous: str
    violations_sponsored_ad: str
    approved: bool


def run_technical_checks(
    *,
    media: MediaInfo,
    audio: AudioStats,
    video_bytes_len: int,
    thumb_bytes_len: int,
    seo_title: str | None,
    hashtags: list[str],
    rules: QaRules,
) -> list[CheckResult]:
    """Deterministic bundle checks; every check always reports (pure, total)."""

    def check(name: str, passed: bool, detail: str) -> CheckResult:
        return CheckResult(name=name, passed=passed, detail=detail)

    return [
        check(
            "geometry",
            media.width == rules.width and media.height == rules.height,
            f"{media.width}x{media.height} (want {rules.width}x{rules.height})",
        ),
        check(
            "video_codec",
            media.video_codec == rules.video_codec,
            f"{media.video_codec!r} (want {rules.video_codec!r})",
        ),
        check(
            "audio_codec",
            media.has_audio and media.audio_codec == rules.audio_codec,
            f"has_audio={media.has_audio} codec={media.audio_codec!r} "
            f"(want {rules.audio_codec!r})",
        ),
        check(
            "duration_floor",
            media.duration >= rules.min_duration_s,
            f"{media.duration:.2f}s (floor {rules.min_duration_s:.2f}s)",
        ),
        check(
            "audio_silence",
            media.has_audio and audio.mean_volume_db > rules.silence_mean_db,
            f"mean {audio.mean_volume_db:.1f}dB (floor {rules.silence_mean_db:.1f}dB)",
        ),
        check(
            "video_size",
            video_bytes_len >= rules.min_video_bytes,
            f"{video_bytes_len} bytes (min {rules.min_video_bytes})",
        ),
        check(
            "thumb_size",
            thumb_bytes_len >= rules.min_thumb_bytes,
            f"{thumb_bytes_len} bytes (min {rules.min_thumb_bytes})",
        ),
        check(
            "seo_title",
            bool(seo_title and seo_title.strip()),
            f"title={'set' if seo_title and seo_title.strip() else 'EMPTY'}",
        ),
        check(
            "hashtags",
            len(hashtags) >= 1,
            f"{len(hashtags)} tags (min 1)",
        ),
    ]


def build_moderation_prompt(
    *,
    title: str,
    description: str,
    hashtags: list[str],
    excerpt: str | None,
    language: str,
) -> list[LlmMessage]:
    system = (
        "You review YouTube Shorts METADATA (text only) against content policy. "
        "For EACH category write either 'none' or ONE line quoting the violating "
        f"text. Categories: {', '.join(_MODERATION_CATEGORIES)} "
        "(violence_or_death includes death claims / gore; clickbait_lie means the "
        "title/description claims something the excerpt contradicts; sponsored_ad "
        "means the clip IS advertising — a sponsor read, brand integration, promo "
        "code or product pitch; merely mentioning a brand inside a story is fine). "
        "Style, hype and emojis are ALLOWED — judge content, not tone. "
        "approved=true ONLY if every category is 'none'."
    )
    user = (
        f"Title: {title}\nDescription: {description}\n"
        f"Hashtags: {' '.join(hashtags)}\nLanguage: {language}\n"
        f"Clip excerpt: {excerpt or '(no transcript excerpt)'}"
    )
    return [
        LlmMessage(role="system", content=system),
        LlmMessage(role="user", content=user),
    ]


def combine_verdict(
    technical: list[CheckResult], moderation: ModerationVerdict
) -> tuple[bool, list[str]]:
    """approved = ALL technical pass AND the model's approved flag AND no ad.

    Reasons: failed technical checks always; the model's category fields only
    when the model itself REJECTED (on approval they are audit-noise, never a
    rejection source — the flag beat the raw fields 3/3 vs 2/3 in probes).

    EXCEPTION — sponsored_ad is authoritative on its own: "no ads pass" is a
    business rule, not a moderation judgment call. Probe-proven necessity: on
    the real Shopify read the model QUOTED the ad verbatim in
    violations_sponsored_ad yet still set approved=true, so trusting the flag
    alone lets every sponsor clip through.
    """
    reasons = [f"{r.name}: {r.detail}" for r in technical if not r.passed]
    sponsored = moderation.violations_sponsored_ad.strip()
    if sponsored and sponsored.lower() != "none":
        reasons.append(f"moderation.sponsored_ad: {sponsored}")
    if not moderation.approved:
        for category in _MODERATION_CATEGORIES:
            value = getattr(moderation, f"violations_{category}").strip()
            if value and value.lower() != "none":
                reason = f"moderation.{category}: {value}"
                if reason not in reasons:
                    reasons.append(reason)
        if not any(r.startswith("moderation.") for r in reasons):
            reasons.append("moderation: rejected without category detail")
    approved = not reasons and moderation.approved
    return approved, reasons
