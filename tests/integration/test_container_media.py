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
        "metadata",
        "qa",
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


def test_llm_default_threads_base_url_from_settings() -> None:
    """VPIPE_LLM__OPENAI_BASE_URL must reach OpenAiLlmConfig (NVIDIA NIM/vLLM seam)."""
    from vpipe.composition.container import _llm_default
    from vpipe.core.config import load_settings

    settings = load_settings("local")
    settings.llm.provider = "openai"
    settings.llm.openai_api_key = "test-key"
    settings.llm.openai_model = "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning"
    settings.llm.openai_base_url = "https://integrate.api.nvidia.com/v1"

    name, cfg = _llm_default(settings)

    assert name == "openai"
    assert cfg.base_url == "https://integrate.api.nvidia.com/v1"
    assert cfg.model == "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning"


def test_stt_default_builds_whisper_local_config() -> None:
    """provider=whisper_local must build WhisperLocalSttConfig from settings knobs."""
    from vpipe.composition.container import _stt_default
    from vpipe.core.config import load_settings
    from vpipe.plugins.stt_whisper_local import WhisperLocalSttConfig

    settings = load_settings("local")
    settings.stt.provider = "whisper_local"
    settings.stt.whisper_model = "small"
    settings.stt.whisper_device = "cpu"
    settings.stt.whisper_compute_type = "int8"

    name, cfg = _stt_default(settings)

    assert name == "whisper_local"
    assert isinstance(cfg, WhisperLocalSttConfig)
    assert (cfg.model_size, cfg.device, cfg.compute_type) == ("small", "cpu", "int8")


def test_llm_default_threads_extra_body_from_settings() -> None:
    """openai_extra_body (e.g. NVIDIA thinking=false) must reach OpenAiLlmConfig."""
    from vpipe.composition.container import _llm_default
    from vpipe.core.config import load_settings

    settings = load_settings("local")
    settings.llm.provider = "openai"
    settings.llm.openai_api_key = "test-key"
    settings.llm.openai_extra_body = {"chat_template_kwargs": {"thinking": False}}

    _name, cfg = _llm_default(settings)

    assert cfg.extra_body == {"chat_template_kwargs": {"thinking": False}}
