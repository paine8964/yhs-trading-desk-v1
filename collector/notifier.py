"""Asynchronous Discord Webhook notifier for collector upstream health & EOD alerts."""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from datetime import datetime, timezone
from typing import Any

import httpx

from collector.config import ET_TZ

logger = logging.getLogger(__name__)

_LEVEL_COLORS: dict[str, int] = {
    "error": 0xE74C3C,    # Red
    "warning": 0xF39C12,  # Amber
    "ok": 0x2ECC71,       # Green
    "info": 0x3498DB,     # Blue
}

_LEVEL_BADGE: dict[str, str] = {
    "error": "🔴 严重告警",
    "warning": "🟡 异常预警",
    "ok": "🟢 恢复/正常",
    "info": "🔵 状态通知",
}


class DiscordNotifier:
    """Rate-limited, non-blocking Discord Webhook alert sender.

    Disabled silently when `webhook_url` is empty. All HTTP/network errors are
    caught and logged so alert delivery failures never disrupt data collection.
    """

    def __init__(
        self,
        webhook_url: str,
        *,
        default_cooldown_sec: float = 900.0,
        timeout_sec: float = 5.0,
        host_label: str | None = None,
        error_mention: str = "@everyone",
    ) -> None:
        self._webhook_url = webhook_url.strip()
        self._default_cooldown_sec = max(0.0, float(default_cooldown_sec))
        self._timeout_sec = max(1.0, float(timeout_sec))
        self._host_label = host_label or socket.gethostname()
        self._error_mention = error_mention.strip()
        self._client: httpx.AsyncClient | None = None
        self._last_sent_mono: dict[str, float] = {}
        self._suppressed_counts: dict[str, int] = {}
        self._active_alerts: set[str] = set()
        self._pending_tasks: set[asyncio.Task[Any]] = set()

    @property
    def enabled(self) -> bool:
        return bool(self._webhook_url)

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout_sec, connect=5.0)
            )
        return self._client

    async def close(self) -> None:
        if self._pending_tasks:
            await asyncio.gather(*list(self._pending_tasks), return_exceptions=True)
            self._pending_tasks.clear()
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _build_payload(
        self,
        *,
        title: str,
        reason: str,
        level: str,
        fields: dict[str, Any] | None = None,
        suppressed: int = 0,
    ) -> dict[str, Any]:
        now_utc = datetime.now(timezone.utc)
        now_et_str = now_utc.astimezone(ET_TZ).strftime("%Y-%m-%d %H:%M:%S ET")
        badge = _LEVEL_BADGE.get(level, _LEVEL_BADGE["info"])
        color = _LEVEL_COLORS.get(level, _LEVEL_COLORS["info"])

        desc = reason.strip()
        if suppressed > 0:
            desc = f"{desc}\n\n*(冷却期内已折叠 {suppressed} 次同类告警)*"
        if len(desc) > 1800:
            desc = desc[:1797] + "..."

        embed_fields: list[dict[str, Any]] = [
            {"name": "主机", "value": f"`{self._host_label}`", "inline": True},
            {"name": "美东时间", "value": f"`{now_et_str}`", "inline": True},
        ]
        if fields:
            for k, v in fields.items():
                val = str(v).strip() if v is not None else "—"
                if not val:
                    val = "—"
                if len(val) > 900:
                    val = val[:897] + "..."
                embed_fields.append(
                    {"name": str(k), "value": val, "inline": len(val) <= 36}
                )

        payload: dict[str, Any] = {
            "username": "YHS Collector Monitor",
            "embeds": [
                {
                    "title": f"{badge} | {title}"[:250],
                    "description": desc,
                    "color": color,
                    "fields": embed_fields[:25],
                    "timestamp": now_utc.isoformat(timespec="seconds"),
                }
            ],
        }
        if level == "error" and self._error_mention:
            payload["content"] = f"{self._error_mention} 🚨 **{title}**"[:200]
            payload["allowed_mentions"] = {"parse": ["everyone", "users", "roles"]}
        return payload

    async def _post_payload(self, payload: dict[str, Any]) -> bool:
        if not self.enabled:
            return False
        try:
            client = self._get_client()
            resp = await client.post(self._webhook_url, json=payload)
            if resp.status_code in (200, 204):
                return True
            logger.warning(
                "Discord webhook returned HTTP %d: %s",
                resp.status_code,
                resp.text[:200],
            )
            return False
        except Exception as exc:
            logger.warning("Discord webhook send failed: %s", exc)
            return False

    def _spawn(self, coro: Any) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # No running event loop (e.g., synchronous unit test); drop safely
            coro.close()
            return
        task = loop.create_task(coro)
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    def alert(
        self,
        key: str,
        title: str,
        reason: str,
        *,
        level: str = "warning",
        fields: dict[str, Any] | None = None,
        cooldown_sec: float | None = None,
        force: bool = False,
    ) -> bool:
        """Schedule an alert if not suppressed by per-key cooldown.

        Returns True if the alert was scheduled, False if disabled or throttled.
        """
        if not self.enabled:
            return False
        if cooldown_sec is None:
            cd = min(self._default_cooldown_sec, 300.0) if level == "error" else self._default_cooldown_sec
        else:
            cd = max(0.0, cooldown_sec)
        now_mono = time.monotonic()
        last = self._last_sent_mono.get(key)
        if not force and last is not None and (now_mono - last) < cd:
            self._suppressed_counts[key] = self._suppressed_counts.get(key, 0) + 1
            self._active_alerts.add(key)
            return False

        suppressed = self._suppressed_counts.pop(key, 0)
        self._last_sent_mono[key] = now_mono
        self._active_alerts.add(key)
        payload = self._build_payload(
            title=title,
            reason=reason,
            level=level,
            fields=fields,
            suppressed=suppressed,
        )
        self._spawn(self._post_payload(payload))
        return True

    def resolve(
        self,
        key: str,
        title: str,
        detail: str,
        *,
        fields: dict[str, Any] | None = None,
    ) -> bool:
        """Send a green recovery notification ONLY if `key` is currently active."""
        if not self.enabled or key not in self._active_alerts:
            return False
        self._active_alerts.discard(key)
        suppressed = self._suppressed_counts.pop(key, 0)
        self._last_sent_mono.pop(key, None)
        payload = self._build_payload(
            title=title,
            reason=detail,
            level="ok",
            fields=fields,
            suppressed=suppressed,
        )
        self._spawn(self._post_payload(payload))
        return True

    async def send_now(
        self,
        title: str,
        reason: str,
        *,
        level: str = "info",
        fields: dict[str, Any] | None = None,
    ) -> bool:
        """Await immediate Discord delivery (for EOD summary and --test-discord)."""
        if not self.enabled:
            return False
        payload = self._build_payload(
            title=title,
            reason=reason,
            level=level,
            fields=fields,
        )
        return await self._post_payload(payload)
