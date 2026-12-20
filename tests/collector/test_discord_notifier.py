"""Unit tests for Discord Webhook notifier and collector alert triggers."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from collector.config import CollectorConfig
from collector.eod_archiver import EodArchiver
from collector.notifier import DiscordNotifier
from collector.ws_recorder import DualWsRecorder


class _DummyRest:
    last_quota_remaining = 85000

    def is_capability_available(self, _cmd: str) -> bool:
        return True

    def has_quota_headroom(self, _min: int) -> bool:
        return True


def _make_config(tmp_path: Path, **overrides: Any) -> CollectorConfig:
    defaults: dict[str, Any] = {
        "ws_api_key": "sk_test_ws",
        "rest_api_key": "sk_test_rest",
        "index_tickers": ("SPX", "VIX"),
        "stock_tickers": ("SPY",),
        "poll_equity_tickers": ("SPY",),
        "flow_filter_tickers": frozenset(),
        "spx_poll_interval_sec": 300,
        "equity_poll_interval_sec": 1800,
        "data_dir": tmp_path,
        "archive_dir": None,
        "log_level": "INFO",
        "option_quotes_enabled": False,
        "flow_silence_timeout_sec": 60.0,
        "discord_webhook_url": "https://discord.com/api/webhooks/test/token",
    }
    defaults.update(overrides)
    return CollectorConfig(**defaults)


@pytest.mark.asyncio
async def test_discord_notifier_cooldown_and_resolve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[dict[str, Any]] = []
    fake_now = [1000.0]
    monkeypatch.setattr("collector.notifier.time.monotonic", lambda: fake_now[0])

    notifier = DiscordNotifier(
        "https://discord.com/api/webhooks/123/abc",
        default_cooldown_sec=300.0,
        host_label="dell-test",
    )

    async def _fake_post(payload: dict[str, Any]) -> bool:
        sent.append(payload)
        return True

    monkeypatch.setattr(notifier, "_post_payload", _fake_post)

    # First alert fires
    assert notifier.alert("ws_silence:flow", "Flow Silent", "60s silent", level="warning")
    # Second within cooldown is suppressed
    fake_now[0] += 60.0
    assert not notifier.alert("ws_silence:flow", "Flow Silent", "120s silent", level="warning")
    # Force escalation bypasses cooldown and reports suppressed count
    fake_now[0] += 60.0
    assert notifier.alert(
        "ws_silence:flow", "Flow Silent", "still silent", level="error", force=True
    )
    # Resolve fires green card for active alert, then becomes a no-op
    assert notifier.resolve("ws_silence:flow", "Flow Recovered", "back online")
    assert not notifier.resolve("ws_silence:flow", "Flow Recovered", "duplicate")

    await notifier.close()
    assert len(sent) == 3
    assert "异常预警" in sent[0]["embeds"][0]["title"]
    assert "content" not in sent[0]
    assert "严重告警" in sent[1]["embeds"][0]["title"]
    assert "@everyone" in sent[1]["content"]
    assert sent[1]["allowed_mentions"] == {"parse": ["everyone", "users", "roles"]}
    assert "折叠 1 次" in sent[1]["embeds"][0]["description"]
    assert "恢复/正常" in sent[2]["embeds"][0]["title"]
    assert "content" not in sent[2]


@pytest.mark.asyncio
async def test_ws_flow_silence_alerts_and_resolves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[dict[str, Any]] = []
    fake_now = [5000.0]
    monkeypatch.setattr("collector.ws_recorder.time.monotonic", lambda: fake_now[0])
    monkeypatch.setattr("collector.ws_recorder.is_rth_et", lambda: True)

    notifier = DiscordNotifier(
        "https://discord.com/api/webhooks/123/abc", default_cooldown_sec=900.0
    )

    async def _fake_post(payload: dict[str, Any]) -> bool:
        sent.append(payload)
        return True

    monkeypatch.setattr(notifier, "_post_payload", _fake_post)

    class _SilentFlowWs:
        def __init__(self) -> None:
            self.subprotocol = "dataplus-v1"
            self.step = 0

        async def __aenter__(self) -> _SilentFlowWs:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def send(self, _raw: str) -> None:
            return None

        async def recv(self) -> str:
            self.step += 1
            if self.step == 1:
                return json.dumps({"type": "hello"})
            fake_now[0] += 70.0
            return json.dumps({"type": "ping"})

    monkeypatch.setattr(
        "collector.ws_recorder.websockets.connect", lambda *a, **kw: _SilentFlowWs()
    )

    cfg = _make_config(tmp_path)
    rec = DualWsRecorder(cfg, _DummyRest(), notifier=notifier)  # type: ignore[arg-type]
    stop = asyncio.Event()
    try:
        # 1st silence -> warning
        await rec._connect_and_consume("flow", "ws://mock/flow", "tok", stop)
        # 2nd consecutive silence -> escalated error
        await rec._connect_and_consume("flow", "ws://mock/flow", "tok", stop)
        # Valid flow arrives -> resolved
        rec._handle_data_frame(
            "flow",
            {"channel": "flow", "data": {"kind": "order", "ticker": "SPX", "premium_usd": 50000}},
        )
        await notifier.close()
    finally:
        rec._close_writers()

    assert len(sent) == 3
    assert "异常预警" in sent[0]["embeds"][0]["title"]
    assert "严重告警" in sent[1]["embeds"][0]["title"]
    assert "恢复/正常" in sent[2]["embeds"][0]["title"]


@pytest.mark.asyncio
async def test_eod_quality_summary_flags_missing_spx_flow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[dict[str, Any]] = []
    notifier = DiscordNotifier("https://discord.com/api/webhooks/123/abc")

    async def _fake_post(payload: dict[str, Any]) -> bool:
        sent.append(payload)
        return True

    monkeypatch.setattr(notifier, "_post_payload", _fake_post)

    # Create a tiny ws_flow parquet with 0 SPX rows (mirrors 2026-12-18 incident)
    flow_pq = tmp_path / "ws_flow.parquet"
    con = duckdb.connect()
    try:
        con.execute(
            f"COPY (SELECT 'SPY' AS ticker) TO '{flow_pq.as_posix()}' (FORMAT PARQUET)"
        )
    finally:
        con.close()

    cfg = _make_config(tmp_path)
    archiver = EodArchiver(cfg, _DummyRest(), notifier=notifier)  # type: ignore[arg-type]
    await archiver._send_eod_quality_summary("2026-12-18", [("ws_flow", flow_pq)])
    await notifier.close()

    assert len(sent) == 1
    embed = sent[0]["embeds"][0]
    assert "数据缺失" in embed["title"]
    assert "ws_flow" in embed["description"]
    assert embed["color"] == 0xE74C3C
