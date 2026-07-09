"""Unit tests for the pure QA module (technical checks + moderation + verdict)."""
from __future__ import annotations

from vpipe.contexts.clips.qa import (
    CheckResult,
    ModerationVerdict,
    QaRules,
    build_moderation_prompt,
    combine_verdict,
    run_technical_checks,
)
from vpipe.core.ports.video import AudioStats, MediaInfo


def _media(**kw) -> MediaInfo:
    base = dict(duration=16.0, has_audio=True, container="mp4",
                video_codec="h264", audio_codec="aac", width=1080, height=1920)
    return MediaInfo(**{**base, **kw})


def _audio(mean=-18.0, peak=-5.0) -> AudioStats:
    return AudioStats(mean_volume_db=mean, max_volume_db=peak)


def _run(**kw):
    base = dict(media=_media(), audio=_audio(), video_bytes_len=5_000_000,
                thumb_bytes_len=90_000, seo_title="T", hashtags=["#a"], rules=QaRules())
    return run_technical_checks(**{**base, **kw})


def _verdict(approved=True, **fields) -> ModerationVerdict:
    base = {f: "none" for f in (
        "violations_hate", "violations_adult", "violations_violence_or_death",
        "violations_clickbait_lie", "violations_scam_or_dangerous",
        "violations_sponsored_ad")}
    return ModerationVerdict(**{**base, **fields}, approved=approved)


def test_all_checks_pass_on_coherent_bundle() -> None:
    results = _run()
    assert results and all(r.passed for r in results)


def test_geometry_mismatch_fails() -> None:
    failed = [r for r in _run(media=_media(width=720, height=1280)) if not r.passed]
    assert any("geometry" in r.name for r in failed)


def test_wrong_codec_fails() -> None:
    failed = [r for r in _run(media=_media(video_codec="vp9")) if not r.passed]
    assert any("codec" in r.name for r in failed)


def test_duration_floor_fails_on_truncated_file() -> None:
    failed = [r for r in _run(media=_media(duration=0.3)) if not r.passed]
    assert any("duration" in r.name for r in failed)


def test_silent_audio_fails() -> None:
    failed = [r for r in _run(audio=_audio(mean=-72.0)) if not r.passed]
    assert any("silence" in r.name or "audio" in r.name for r in failed)


def test_missing_audio_track_fails() -> None:
    failed = [r for r in _run(media=_media(has_audio=False)) if not r.passed]
    assert any("audio" in r.name for r in failed)


def test_tiny_files_fail() -> None:
    failed = [r for r in _run(video_bytes_len=10, thumb_bytes_len=5) if not r.passed]
    names = {r.name for r in failed}
    assert any("video_size" in n for n in names) and any("thumb_size" in n for n in names)


def test_empty_metadata_fails() -> None:
    failed = [r for r in _run(seo_title="  ", hashtags=[]) if not r.passed]
    names = {r.name for r in failed}
    assert any("title" in n for n in names) and any("hashtags" in n for n in names)


def test_moderation_prompt_pins_categories_and_language() -> None:
    msgs = build_moderation_prompt(
        title="T", description="D", hashtags=["#a"], excerpt="x", language="ru",
    )
    system = msgs[0].content
    for cat in ("hate", "adult", "violence_or_death", "clickbait_lie",
                "scam_or_dangerous", "sponsored_ad"):
        assert cat in system
    assert "'none'" in system and "ALLOWED" in system
    # sponsored_ad is defined as ad-content, with a mention-is-fine carve-out
    assert "sponsor read" in system and "mentioning a brand" in system
    assert "Language: ru" in msgs[1].content and "Hashtags: #a" in msgs[1].content


def test_combine_verdict_requires_both() -> None:
    ok = [CheckResult(name="x", passed=True, detail="ok")]
    bad = [CheckResult(name="geometry", passed=False, detail="720x1280 != 1080x1920")]
    assert combine_verdict(ok, _verdict(True)) == (True, [])
    approved, reasons = combine_verdict(bad, _verdict(True))
    assert not approved and reasons == ["geometry: 720x1280 != 1080x1920"]
    approved, reasons = combine_verdict(
        ok, _verdict(False, violations_violence_or_death="claims a real death"))
    assert not approved
    assert reasons == ["moderation.violence_or_death: claims a real death"]


def test_combine_verdict_moderation_categories_ignored_when_approved() -> None:
    """The model's approved flag is the verdict source (3/3 in probes); noisy
    category text on an APPROVED verdict is audit-only, never a rejection."""
    ok = [CheckResult(name="x", passed=True, detail="ok")]
    approved, reasons = combine_verdict(
        ok, _verdict(True, violations_clickbait_lie="borderline hype"))
    assert approved and reasons == []


def test_combine_verdict_sponsored_ad_is_authoritative() -> None:
    """Probe-proven: on the real Shopify read the model QUOTED the ad verbatim
    in violations_sponsored_ad yet still set approved=true. 'No ads pass' is a
    business rule — a non-'none' sponsored_ad rejects REGARDLESS of the flag."""
    ok = [CheckResult(name="x", passed=True, detail="ok")]
    approved, reasons = combine_verdict(
        ok, _verdict(True, violations_sponsored_ad="reads a Shopify promo code"))
    assert not approved
    assert reasons == ["moderation.sponsored_ad: reads a Shopify promo code"]
    # and no duplicate reason when the model also rejects on its own
    approved, reasons = combine_verdict(
        ok, _verdict(False, violations_sponsored_ad="reads a Shopify promo code"))
    assert not approved
    assert reasons == ["moderation.sponsored_ad: reads a Shopify promo code"]
