"""Notifier port: push a short operator message to an out-of-band channel.

A mechanical sender — WHAT to say and WHEN is decided by the MonitorBot, never
here. Adapters: FakeNotifier (tests/CI, collects), TelegramNotifier (real,
``[telegram]`` extra). Text is Telegram-flavoured Markdown; a plain-text
adapter may ignore the markup.
"""
from __future__ import annotations

from abc import ABC, abstractmethod


class Notifier(ABC):
    @abstractmethod
    async def send(self, text: str) -> None:
        """Deliver ``text`` to the configured channel. Best-effort; a transient
        delivery error should raise so the caller can decide to retry."""
        raise NotImplementedError
