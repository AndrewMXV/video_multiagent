"""Unit tests for the notifier adapters + pure message formatters."""
from __future__ import annotations

import pytest

from vpipe.plugins.notifier_fake import FakeNotifier
from vpipe.workers.monitor_bot import (
    fmt_dlq,
    fmt_published,
    fmt_quota,
    fmt_rejected,
    fmt_summary,
)


async def test_fake_notifier_collects() -> None:
    n = FakeNotifier()
    await n.send("hi")
    await n.send("bye")
    assert n.sent == ["hi", "bye"]


def test_formatters_are_plain_text_readable() -> None:
    pub = fmt_published("youtube", "abc123")
    assert "PUBLISHED" in pub and "https://youtu.be/abc123" in pub
    assert "preview: xyz" in fmt_published("preview", "xyz")   # non-youtube fallback
    assert "quota" in fmt_quota().lower()
    dlq = fmt_dlq("publishing", "clip-123456789012", "boom")
    assert "publishing" in dlq and "boom" in dlq
    rej = fmt_rejected("copyright", "vid123")
    assert "copyright" in rej and "vid123" in rej
    summ = fmt_summary(3, 3, 5, 1)
    assert "published: 3" in summ and "quota left: 3" in summ
    # no Markdown emphasis characters that Telegram would try to parse
    assert "*" not in pub and "`" not in dlq


async def test_telegram_notifier_builds_sendmessage(monkeypatch) -> None:
    """No network: capture the httpx POST payload the notifier would send."""
    from vpipe.plugins import notifier_telegram

    captured: dict = {}

    class _Resp:
        status_code = 200
        text = "ok"

    class _Client:
        def __init__(self, *a, **k): ...
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def post(self, url, json):
            captured["url"] = url
            captured["json"] = json
            return _Resp()

    monkeypatch.setattr(notifier_telegram.httpx, "AsyncClient", _Client)
    notifier = notifier_telegram.TelegramNotifier(
        notifier_telegram.TelegramConfig(token="T0KEN", chat_id="999")
    )
    await notifier.send("*hello*")

    assert captured["url"].endswith("/botT0KEN/sendMessage")
    assert captured["json"]["chat_id"] == "999"
    assert captured["json"]["text"] == "*hello*"
    # plain text: NO parse_mode (arbitrary content must never break delivery)
    assert "parse_mode" not in captured["json"]


async def test_telegram_notifier_raises_on_non_200(monkeypatch) -> None:
    from vpipe.plugins import notifier_telegram

    class _Resp:
        status_code = 400
        text = "bad request"

    class _Client:
        def __init__(self, *a, **k): ...
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def post(self, url, json): return _Resp()

    monkeypatch.setattr(notifier_telegram.httpx, "AsyncClient", _Client)
    notifier = notifier_telegram.TelegramNotifier(
        notifier_telegram.TelegramConfig(token="T", chat_id="1")
    )
    with pytest.raises(RuntimeError, match="400"):
        await notifier.send("x")
