import pytest

from vpipe.composition.container import build_container
from vpipe.core.config import load_settings
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.tenancy import TenantContext
from vpipe.plugins.stt_fake import FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoProcessor

pytestmark = pytest.mark.asyncio


async def test_local_container_resolves_fake_media_providers() -> None:
    container, stack = await build_container(load_settings("local"))
    try:
        resolver = container.resolver_factory(TenantContext(tenant_id=new_tenant_id()))
        assert isinstance(resolver.resolve(ProviderKind.VIDEO), FakeVideoProcessor)
        assert isinstance(resolver.resolve(ProviderKind.STT), FakeSttProvider)
    finally:
        await stack.aclose()


async def test_local_container_resolves_fake_llm() -> None:
    container, stack = await build_container(load_settings("local"))
    try:
        resolver = container.resolver_factory(TenantContext(tenant_id=new_tenant_id()))
        from vpipe.plugins.llm_fake import FakeLlmProvider

        assert isinstance(resolver.resolve(ProviderKind.LLM), FakeLlmProvider)
    finally:
        await stack.aclose()


def test_clip_pipeline_has_transcription_stage() -> None:
    from vpipe.core.pipeline import load_pipeline
    cfg = load_pipeline("config/pipelines/clip_pipeline.yaml")
    stages = [s.worker for s in cfg.stages]
    assert stages == [
        "library_scanner",
        "transcription",
        "movie_analysis",
        "clip_discovery",
        "video_cutter",
        "subtitle",
        "branding",
    ]
    # transcription advances on transcript.generated
    tr = next(s for s in cfg.stages if s.worker == "transcription")
    assert tr.on_event == "transcript.generated"


def test_clip_pipeline_has_render_stage() -> None:
    from vpipe.core.pipeline import load_pipeline
    cfg = load_pipeline("config/pipelines/clip_pipeline.yaml")
    render = next(s for s in cfg.stages if s.worker == "video_cutter")
    assert render.on_event == "clip.rendered"
    assert render.fan_out_from_join is True
    assert render.entity_type == "clip"


def test_clip_pipeline_has_subtitle_stage() -> None:
    from vpipe.core.pipeline import load_pipeline
    cfg = load_pipeline("config/pipelines/clip_pipeline.yaml")
    subtitle = next(s for s in cfg.stages if s.worker == "subtitle")
    assert subtitle.on_event == "clip.subtitled"
    assert subtitle.fan_out_from_join is True
    assert subtitle.entity_type == "clip"


def test_clip_pipeline_has_branding_stage() -> None:
    from vpipe.core.pipeline import load_pipeline
    cfg = load_pipeline("config/pipelines/clip_pipeline.yaml")
    branding = next(s for s in cfg.stages if s.worker == "branding")
    assert branding.on_event == "clip.branded"
    assert branding.fan_out_from_join is True
    assert branding.entity_type == "clip"
