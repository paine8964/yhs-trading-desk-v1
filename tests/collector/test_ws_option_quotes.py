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


def test_option_quotes_per_contract_throttle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leading-edge per-contract throttle drops rapid burst quotes within min_interval_sec."""
    fake_now = [100.0]
    monkeypatch.setattr("collector.ws_recorder.time.monotonic", lambda: fake_now[0])

    cfg = _make_config(tmp_path, option_quotes_min_interval_sec=1.0)
    relay = ThinRelayHub(cfg)
    rec = DualWsRecorder(cfg, _DummyRest(), relay=relay)  # type: ignore[arg-type]
    try:
        frame_c1 = {
            "channel": "option-quotes",
            "rows": [
                {"contract_symbol": "SPXW261217C07000000", "bid_price": 10.0, "ask_price": 10.2}
            ],
        }
        frame_c2 = {
            "channel": "option-quotes",
            "rows": [
                {"contract_symbol": "SPXW261217P07000000", "bid_price": 9.8, "ask_price": 10.0}
            ],
        }

        # t=100.0: first quote for C and P both accepted
        rec._handle_data_frame("market", frame_c1)
        rec._handle_data_frame("market", frame_c2)
        assert rec.summary_counts()["ws_option_quotes"] == 2
        assert relay._published_counts.get("option_quotes") == 2

        # t=100.4 (< 1.0s): burst for C is throttled
        fake_now[0] = 100.4
        rec._handle_data_frame("market", frame_c1)
        assert rec.summary_counts()["ws_option_quotes"] == 2
        assert rec._option_quotes_throttled_count == 1
        assert relay._published_counts.get("option_quotes") == 2

        # t=101.0 (>= 1.0s): next quote for C is accepted
        fake_now[0] = 101.0
        rec._handle_data_frame("market", frame_c1)
        assert rec.summary_counts()["ws_option_quotes"] == 3
        assert relay._published_counts.get("option_quotes") == 3
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_market_ws_index_price_silence_watchdog_forces_reconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """WS[market] must return (triggering reconnect) when index-price goes silent during RTH."""
    import asyncio

    fake_now = [1000.0]
    monkeypatch.setattr("collector.ws_recorder.time.monotonic", lambda: fake_now[0])
    monkeypatch.setattr("collector.ws_recorder.is_rth_et", lambda: True)

    class _SilentIndexWs:
        subprotocol = "dataplus-v1"

        def __init__(self) -> None:
            self.step = 0
            self.sent: list[str] = []

        async def __aenter__(self) -> "_SilentIndexWs":
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def send(self, raw: str) -> None:
            self.sent.append(raw)

        async def recv(self) -> str:
            self.step += 1
            if self.step == 1:
                return json.dumps({"type": "hello"})
            # Stock trades keep arriving, advancing clock past 60s with NO index-price
            fake_now[0] += 35.0
            return json.dumps(
                {
                    "channel": "stock-trades",
                    "data": {"ticker": "SPY", "price_usd": 715.0, "size": 100},
                }
            )

    ws_mock = _SilentIndexWs()
    monkeypatch.setattr("collector.ws_recorder.websockets.connect", lambda *a, **kw: ws_mock)

    cfg = _make_config(
        tmp_path,
        option_quotes_enabled=False,
        index_price_silence_timeout_sec=60.0,
    )
    rec = DualWsRecorder(cfg, _DummyRest())  # type: ignore[arg-type]
    stop = asyncio.Event()
    try:
        # Should exit _connect_and_consume cleanly once silent_sec >= 60s (after 2 stock-trade frames)
        await asyncio.wait_for(
            rec._connect_and_consume("market", "ws://mock/v1/stream", "tok", stop),
            timeout=2.0,
        )
        assert ws_mock.step == 3
        assert rec.summary_counts()["ws_stock_trades"] == 2
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_flow_rth_silence_watchdog_triggers_reconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """WS[flow] must exit _connect_and_consume when silent during RTH (even if pings arrive)."""
    import asyncio

    fake_now = [1000.0]
    monkeypatch.setattr("collector.ws_recorder.time.monotonic", lambda: fake_now[0])
    monkeypatch.setattr("collector.ws_recorder.is_rth_et", lambda: True)

    class _SilentFlowWs:
        def __init__(self) -> None:
            self.subprotocol = "dataplus-v1"
            self.sent: list[str] = []
            self.step = 0

        async def __aenter__(self) -> _SilentFlowWs:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def send(self, raw: str) -> None:
            self.sent.append(raw)

        async def recv(self) -> str:
            self.step += 1
            if self.step == 1:
                return json.dumps({"type": "hello"})
            # Server only sends pings while flow data is silently stalled past 60s
            fake_now[0] += 35.0
            return json.dumps({"type": "ping"})

    ws_mock = _SilentFlowWs()
    monkeypatch.setattr("collector.ws_recorder.websockets.connect", lambda *a, **kw: ws_mock)

    cfg = _make_config(
        tmp_path,
        option_quotes_enabled=False,
        flow_silence_timeout_sec=60.0,
    )
    rec = DualWsRecorder(cfg, _DummyRest())  # type: ignore[arg-type]
    stop = asyncio.Event()
    try:
        await asyncio.wait_for(
            rec._connect_and_consume("flow", "ws://mock/v1/flow/stream", "tok", stop),
            timeout=2.0,
        )
        assert ws_mock.step == 3
        assert rec.summary_counts()["ws_flow"] == 0
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_flow_rth_silence_watchdog_resets_on_valid_flow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Valid flow records reset _last_flow_mono so active WS[flow] does not reconnect."""
    import asyncio

    fake_now = [2000.0]
    monkeypatch.setattr("collector.ws_recorder.time.monotonic", lambda: fake_now[0])
    monkeypatch.setattr("collector.ws_recorder.is_rth_et", lambda: True)

    stop = asyncio.Event()

    class _ActiveFlowWs:
        def __init__(self) -> None:
            self.subprotocol = "dataplus-v1"
            self.sent: list[str] = []
            self.step = 0

        async def __aenter__(self) -> _ActiveFlowWs:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def send(self, raw: str) -> None:
            self.sent.append(raw)

        async def recv(self) -> str:
            self.step += 1
            if self.step == 1:
                return json.dumps({"type": "hello"})
            if self.step <= 4:
                # 40s between valid flow frames (< 60s timeout) -> total 120s elapsed, no reconnect
                fake_now[0] += 40.0
                return json.dumps(
                    {
                        "channel": "flow",
                        "data": {
                            "kind": "order",
                            "ticker": "SPX",
                            "premium_usd": 50000,
                        },
                    }
                )
            stop.set()
            return json.dumps({"type": "ping"})

    ws_mock = _ActiveFlowWs()
    monkeypatch.setattr("collector.ws_recorder.websockets.connect", lambda *a, **kw: ws_mock)

    cfg = _make_config(
        tmp_path,
        option_quotes_enabled=False,
        flow_silence_timeout_sec=60.0,
    )
    rec = DualWsRecorder(cfg, _DummyRest())  # type: ignore[arg-type]
    try:
        await asyncio.wait_for(
            rec._connect_and_consume("flow", "ws://mock/v1/flow/stream", "tok", stop),
            timeout=2.0,
        )
        assert ws_mock.step == 5
        assert rec.summary_counts()["ws_flow"] == 3
    finally:
        rec._close_writers()
