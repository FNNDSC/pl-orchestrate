"""Notifications: pipeline code reports events, channels decide where they go.

Pipeline code only calls ``NotificationManager.notify``. Which channel receives which
event is a routing table, so behaviour changes without touching the pipeline code. A
channel failing never breaks a run.

Two channels exist: ``ConsoleChannel`` (always on) and the ``pl-notification`` email
channel in ``channels.py``. Every message sent is built by the caller and must not contain
row contents or log text (see ``app.summary_message``); a channel must not add any, such
as a traceback or the text of an exception.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Optional

from loguru import logger


class NotificationEvent(enum.Enum):
    START = "start"
    END = "end"
    SUCCESS = "success"
    ERROR = "error"


@dataclass
class NotificationContext:
    event: NotificationEvent
    pipeline_name: str
    step_name: Optional[str] = None
    message: str = ""
    error: Optional[BaseException] = None
    duration: Optional[float] = None
    extra: dict = field(default_factory=dict)


class NotificationChannel:
    """Base class for a notification backend."""
    name = "base"

    def send(self, ctx: NotificationContext) -> None:
        raise NotImplementedError


class ConsoleChannel(NotificationChannel):
    name = "console"

    def send(self, ctx: NotificationContext) -> None:
        line = f"[{ctx.event.value.upper()}] {ctx.pipeline_name}"
        if ctx.step_name:
            line += f" / {ctx.step_name}"
        line += f" - {ctx.message}"
        print(line)


class NotificationManager:
    """Maps events to channels and sends them."""

    def __init__(self) -> None:
        self.channels: dict[str, NotificationChannel] = {}
        self.routing: dict[NotificationEvent, list[str]] = {}

    def register_channel(self, channel: NotificationChannel) -> "NotificationManager":
        self.channels[channel.name] = channel
        return self

    def configure_routing(self, event: NotificationEvent,
                          channel_names: list[str]) -> "NotificationManager":
        self.routing[event] = list(channel_names)
        return self

    def notify(self, ctx: NotificationContext) -> None:
        for name in self.routing.get(ctx.event, []):
            channel = self.channels.get(name)
            if channel is None:
                logger.warning(f"notification channel {name!r} is not registered")
                continue
            try:
                channel.send(ctx)
            except Exception as ex:   # a failed notification must never fail the run
                # Only the class and message of the failure: the context's own text may
                # name rows, and nothing here may add more.
                logger.error(f"could not send {ctx.event.value!r} via channel {name!r}: "
                             f"{type(ex).__name__}: {ex}")
