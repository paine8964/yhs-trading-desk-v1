"""Unit tests for 0DTE SPXW option-quotes WebSocket recording and dynamic recentering."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from collector.config import CollectorConfig
from collector.relay import ALLOWED_TODAY_STREAMS, ThinRelayHub
from collector.ws_recorder import DualWsRecorder, build_atm_spxw_symbols


class _DummyWs:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))


class _DummyRest:
    pass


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
        "option_quotes_enabled": True,
        "option_quotes_atm_count": 6,
        "option_quotes_recenter_pts": 25.0,
        "option_quotes_strike_step": 5.0,
    }
    defaults.update(overrides)
    return CollectorConfig(**defaults)


def test_build_atm_spxw_symbols_centers_on_atm() -> None:
    syms = build_atm_spxw_symbols(6957.4, "2026-12-17", count=6, step=5.0)
    assert syms == [
        "SPXW261217C06955000",
        "SPXW261217P06955000",
        "SPXW261217C06960000",
        "SPXW261217P06960000",
        "SPXW261217C06950000",
        "SPXW261217P06950000",
    ]


@pytest.mark.asyncio
async def test_option_quotes_dynamic_subscribe_and_recenter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("collector.ws_recorder.today_et_str", lambda: "2026-12-17")
    cfg = _make_config(tmp_path, option_quotes_atm_count=6, option_quotes_recenter_pts=25.0)
    rec = DualWsRecorder(cfg, _DummyRest())  # type: ignore[arg-type]
    ws = _DummyWs()
    try:
        # 1. Initial SPX tick subscribes 6 ATM contracts
        await rec._maybe_sync_option_quotes(ws, 7000.0)
        assert len(ws.sent) == 1
        assert ws.sent[0]["type"] == "subscribe"
        assert ws.sent[0]["channel"] == "option-quotes"
        assert len(ws.sent[0]["contracts"]) == 6

        # 2. Small move (< 25 pts) does not re-subscribe
        await rec._maybe_sync_option_quotes(ws, 7015.0)
        assert len(ws.sent) == 1

        # 3. Large move (>= 25 pts) sends diff unsubscribe + subscribe
        await rec._maybe_sync_option_quotes(ws, 7030.0)
        assert len(ws.sent) == 3
        assert ws.sent[1]["type"] == "unsubscribe"
        assert ws.sent[1]["channel"] == "option-quotes"
        assert len(ws.sent[1]["contracts"]) == 6
        assert ws.sent[2]["type"] == "subscribe"
        assert ws.sent[2]["channel"] == "option-quotes"
        assert "SPXW261217C07030000" in ws.sent[2]["contracts"]
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_option_quotes_disabled_sends_nothing(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, option_quotes_enabled=False)
    rec = DualWsRecorder(cfg, _DummyRest())  # type: ignore[arg-type]
    ws = _DummyWs()
    try:
        await rec._maybe_sync_option_quotes(ws, 7000.0)
        assert ws.sent == []
    finally:
        rec._close_writers()


def test_option_quotes_frame_recorded_and_relayed(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    relay = ThinRelayHub(cfg)
    rec = DualWsRecorder(cfg, _DummyRest(), relay=relay)  # type: ignore[arg-type]
    try:
        spx_px = rec._handle_data_frame(
            "market",
            {
                "channel": "index-price",
                "data": {"ticker": "SPX", "index_points": 6958.5},
            },
        )
        assert spx_px == pytest.approx(6958.5)

        res = rec._handle_data_frame(
            "market",
            {
                "channel": "option-quotes",
                "rows": [
                    {
                        "contract_symbol": "SPXW261217C06960000",
                        "bid_price": 12.1,
                        "ask_price": 12.4,
                    }
                ],
            },
        )
        assert res is None
        counts = rec.summary_counts()
        assert counts["ws_option_quotes"] == 1
        assert counts["ws_stock_trades"] == 0
        assert counts["ws_index_price"] == 1
        assert relay._published_counts.get("option_quotes") == 1
        assert "ws_option_quotes" in ALLOWED_TODAY_STREAMS
    finally:
        rec._close_writers()
