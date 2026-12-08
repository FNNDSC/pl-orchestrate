"""Email notification through the ``pl-notification`` ChRIS plugin.

Same mechanism pl-dyanon uses (creates a pl-notification instance under the given
parent), packaged as a ``NotificationChannel`` so routing stays in ``notifications.py``.
Per-run values (parent instance id, recipients) arrive through ``ctx.extra``.
"""

from __future__ import annotations

from loguru import logger

from .notifications import NotificationChannel, NotificationContext


class PlNotificationChannel(NotificationChannel):
    name = "chris"

    def __init__(self, client, smtp_server: str, sender: str = "noreply@fnndsc.org",
                 plugin_version: str = "0.1.0"):
        self._client = client
        self._smtp_server = smtp_server
        self._sender = sender
        self._plugin_version = plugin_version

    def send(self, ctx: NotificationContext) -> None:
        parent = ctx.extra.get("plugin_instance_id")
        recipients = ctx.extra.get("recipients")
        if not parent or not recipients:
            logger.warning(f"notification '{ctx.event.value}' skipped: no parent instance or recipients")
            return
        self._client.create_plugin_instance(
            "pl-notification",
            {
                "previous_id": int(parent),
                "title": f"[{ctx.event.value.upper()}] {ctx.pipeline_name}",
                "content": ctx.message,
                "rcpt": recipients,
                "sender": self._sender,
                "mail_server": self._smtp_server,
            },
            version=self._plugin_version,
        )
