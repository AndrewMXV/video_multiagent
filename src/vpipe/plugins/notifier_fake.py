"""Deterministic offline Notifier for local/CI: collects messages, no network."""
from __future__ import annotations

from vpipe.core.ports.notifier import Notifier


class FakeNotifier(Notifier):
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send(self, text: str) -> None:
        self.sent.append(text)
