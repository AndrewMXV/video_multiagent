"""Telegram Notifier + minimal Bot API client (httpx; honors the env proxy).

Raw Bot API over httpx — no heavyweight bot framework. httpx reads the standard
``HTTPS_PROXY`` env var, so this works on the proxied network without pysocks
(unlike httplib2/youtube). ``[telegram]`` extra; imported lazily by the builder.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx

from vpipe.core.observability import get_logger
from vpipe.core.ports.notifier import Notifier

_logger = get_logger("vpipe.plugins.notifier_telegram")
_API = "https://api.telegram.org"


@dataclass(frozen=True)
class TelegramConfig:
    token: str
    chat_id: str
    timeout_s: float = 30.0


class TelegramNotifier(Notifier):
    """Push side: send a Markdown message to the configured chat."""

    def __init__(self, config: TelegramConfig) -> None:
        self._config = config

    async def send(self, text: str) -> None:
        url = f"{_API}/bot{self._config.token}/sendMessage"
        # Plain text (NO parse_mode): messages carry arbitrary content — error
        # strings, ids, URLs — that breaks Markdown entity parsing (HTTP 400
        # "can't parse entities", found on the first real run). Emoji + labels
        # carry the emphasis instead.
        payload = {
            "chat_id": self._config.chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        async with httpx.AsyncClient(timeout=self._config.timeout_s) as client:
            resp = await client.post(url, json=payload)
        if resp.status_code != 200:
            raise RuntimeError(
                f"telegram sendMessage failed: HTTP {resp.status_code}: {resp.text[:200]}"
            )


class TelegramClient:
    """Pull side: long-poll getUpdates + reply, for the bot's command handling.

    Kept separate from the Notifier port (which is push-only) — the bot loop
    owns this directly; workers never touch it.
    """

    def __init__(self, config: TelegramConfig) -> None:
        self._config = config

    async def get_updates(self, offset: int | None, *, timeout_s: int = 25) -> list[dict[str, Any]]:
        url = f"{_API}/bot{self._config.token}/getUpdates"
        params: dict[str, Any] = {"timeout": timeout_s}
        if offset is not None:
            params["offset"] = offset
        # long-poll: allow the server's long-poll timeout plus slack
        async with httpx.AsyncClient(timeout=timeout_s + 10) as client:
            resp = await client.get(url, params=params)
        if resp.status_code != 200:
            raise RuntimeError(
                f"telegram getUpdates failed: HTTP {resp.status_code}: {resp.text[:200]}"
            )
        return resp.json().get("result", [])

    async def send(self, text: str, *, reply_markup: dict | None = None) -> None:
        url = f"{_API}/bot{self._config.token}/sendMessage"
        payload: dict[str, Any] = {
            "chat_id": self._config.chat_id, "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        async with httpx.AsyncClient(timeout=self._config.timeout_s) as client:
            await client.post(url, json=payload)
