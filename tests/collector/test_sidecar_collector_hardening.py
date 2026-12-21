"""Tests for Task 2: 3-plane SPXW 5Hz coalescer, nearest-ATM 200 slicer, descending flow gap-fill, pre-market guards, subchannel watchdogs, and task supervisor."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from collector.config import CollectorConfig, load_config
from collector.intraday_poller import (
    IntradayPoller,
    filter_preferred_spx_root,
    select_bracket_expirations,
    slice_nearest_atm_contracts,
)
from collector.main import _supervise_task
from collector.relay import ThinRelayHub
from collector.storage import AsyncDiskFlusher
from collector.ws_recorder import DualWsRecorder, allocate_3plane_ws_contracts
from collector.yhs_rest import RestResult, YhsRestClient


class _DummyWs:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))


def _make_cfg(tmp_path: Path, **overrides: Any) -> CollectorConfig:
    base: dict[str, Any] = {
        "ws_api_key": "sk_test_ws",
        "rest_api_key": "sk_test_rest",
        "index_tickers": ("SPX", "VIX"),
        "stock_tickers": ("SPY", "TSLA"),
        "poll_equity_tickers": ("TSLA",),
        "flow_filter_tickers": frozenset(),
        "spx_poll_interval_sec": 300,
        "equity_poll_interval_sec": 1800,
        "data_dir": tmp_path,
        "archive_dir": None,
        "log_level": "INFO",
    }
    base.update(overrides)
    return CollectorConfig(**base)


@pytest.mark.asyncio
async def test_slice_nearest_atm_contracts_and_spxw_filter_preserve_atm_on_3rd_friday_600_response(
    tmp_path: Path,
) -> None:
    spot = 7195.0
    contracts: list[dict[str, Any]] = []
    # Build 160 strikes (6800..7595 step 5): each strike has BOTH AM SPX and PM SPXW C+P = 640 rows sorted ASC by strike
    for strike in range(6800, 7600, 5):
        s_code = f"{strike * 1000:08d}"
        for root in ("SPX", "SPXW"):
            for right in ("C", "P"):
                contracts.append(
                    {
                        "contract_symbol": f"{root}261218{right}{s_code}",
                        "strike_usd": float(strike),
                        "right": right,
                        "bid_usd": 10.0,
                        "ask_usd": 10.5,
                    }
                )

    raw_payload = {
        "ticker": "SPX",
        "expiration": "2026-12-18",
        "underlying_price_usd": spot,
        "roots": ["SPX", "SPXW"],
        "contracts": contracts,
        "returned_contracts": len(contracts),
    }

    spxw_only, settlement = filter_preferred_spx_root(contracts)
    assert settlement == "PM_CLOSE"
    assert all(c["contract_symbol"].startswith("SPXW") for c in spxw_only)

    sliced = slice_nearest_atm_contracts(raw_payload, limit=200)
    assert sliced["returned_contracts"] == 200
    assert len(sliced["contracts"]) == 200
    assert all(c["contract_symbol"].startswith("SPXW") for c in sliced["contracts"])
    strikes = [c["strike_usd"] for c in sliced["contracts"]]
    assert strikes == sorted(strikes)
    # ATM strike 7195 MUST be preserved in the center of the 200-contract slice!
    assert 7195.0 in strikes
    assert min(strikes) >= 6945.0
    assert max(strikes) <= 7445.0

    # Build 7D and 30D SPXW planes and verify 200-contract allocation + unsub-before-sub ordering
    planes = {
        "0dte": raw_payload,
        "7d": {
            "underlying_price_usd": spot,
            "contracts": [
                {
                    "contract_symbol": f"SPXW261224{r}{k * 1000:08d}",
                    "strike_usd": float(k),
                    "right": r,
                }
                for k in range(6900, 7450, 5)
                for r in ("C", "P")
            ],
        },
        "30d": {
            "underlying_price_usd": spot,
            "contracts": [
                {
                    "contract_symbol": f"SPXW270115{r}{k * 1000:08d}",
                    "strike_usd": float(k),
                    "right": r,
                }
                for k in range(6800, 7550, 10)
                for r in ("C", "P")
            ],
        },
    }
    allocated = allocate_3plane_ws_contracts(
        planes, spot=spot, session_date="2026-12-18", counts=(110, 50, 40)
    )
    assert len(allocated) == 200
    assert len(set(allocated)) == 200
    assert all(sym.startswith("SPXW") for sym in allocated)

    cfg = _make_cfg(tmp_path)
    rec = DualWsRecorder(cfg, MagicMock())
    ws = _DummyWs()
    try:
        # Seed 60 old contracts first, then push multiplane snapshots and sync
        rec._active_option_contracts = [f"SPXW261218C{k * 1000:08d}" for k in range(6500, 6800, 5)]
        rec._option_quotes_session_date = "2026-12-18"
        rec._option_quotes_anchor_spot = spot
        for slot, pl in planes.items():
            rec.on_multiplane_chain_snapshot(slot, "2026-12-18", pl)
        await rec._maybe_sync_option_quotes(ws, spot)
        assert ws.sent[0]["type"] == "unsubscribe"
        assert ws.sent[1]["type"] == "subscribe"
        assert len(rec._active_option_contracts) == 200
    finally:
        rec._close_writers()


def test_option_quotes_coalescer_rejects_null_symbol_suppresses_1lot_disk_flicker_and_streams_lossless_5hz_relay(
    tmp_path: Path,
) -> None:
    cfg = _make_cfg(tmp_path, option_quotes_coalesce_ms=200, option_quotes_min_interval_sec=1.0)
    relay = ThinRelayHub(cfg)
    published_batches: list[dict[str, Any]] = []
    orig_pub = relay.publish

    def _spy_pub(channel: str, data: dict[str, Any], *, ticker: str = "") -> None:
        if channel == "option_quotes_batch":
            published_batches.append(data)
        orig_pub(channel, data, ticker=ticker)

    relay.publish = _spy_pub  # type: ignore[method-assign]
    rec = DualWsRecorder(cfg, MagicMock(), relay=relay)
    rec.enable_coalescer_mode(True)
    try:
        # 1. Invalid control frame without contract_symbol -> rejected completely
        rec._handle_data_frame(
            "market",
            {"channel": "option-quotes", "mode": "snapshot"},
        )
        rec.flush_option_quotes_coalescer(100.0, force=True)
        assert published_batches == []
        assert rec.summary_counts()["ws_option_quotes"] == 0

        # 2. Initial valid quote at t=100.2 -> written to both Relay and Disk (without 'ticker' key!)
        rec._handle_data_frame(
            "market",
            {
                "channel": "option-quotes",
                "rows": [
                    {
                        "contract_symbol": "SPXW261218P07195000",
                        "ticker": "SPX",
                        "quoted_at": "2026-12-18T15:00:00.200Z",
                        "bid_usd": 12.0,
                        "ask_usd": 12.2,
                        "bid_size": 1,
                        "ask_size": 2,
                    }
                ],
            },
        )
        rec.flush_option_quotes_coalescer(100.2)
        assert len(published_batches) == 1
        assert rec.summary_counts()["ws_option_quotes"] == 1

        # 3. Four 200ms ticks (t=100.4, 100.6, 100.8, 101.0) of 1 <-> 2 lot flicker with UNCHANGED bid/ask
        for step, ts_m in enumerate((100.4, 100.6, 100.8, 101.0), start=1):
            rec._handle_data_frame(
                "market",
                {
                    "channel": "option-quotes",
                    "rows": [
                        {
                            "contract_symbol": "SPXW261218P07195000",
                            "quoted_at": f"2026-12-18T15:00:00.{200 + step * 200:03d}Z"
                            if step < 4
                            else "2026-12-18T15:00:01.000Z",
                            "bid_usd": 12.0,
                            "ask_usd": 12.2,
                            "bid_size": 2 if step % 2 == 1 else 1,
                            "ask_size": 1 if step % 2 == 1 else 2,
                        }
                    ],
                },
            )
            rec.flush_option_quotes_coalescer(ts_m)

        # Relay received all 5 lossless 5Hz batches; Disk throttled 1-lot flicker until t=101.2 (>= 1.0s from 100.2)
        assert len(published_batches) == 5
        assert rec.summary_counts()["ws_option_quotes"] == 1

        # At t=101.2 (>= 1.0s since 100.2), trailing-edge minor-size dirty quote flushes to disk
        rec.flush_option_quotes_coalescer(101.2)
        assert rec.summary_counts()["ws_option_quotes"] == 2

        # 4. Large >= 10 lot & >= 25% size jump at t=101.4 flushes immediately at 200ms!
        rec._handle_data_frame(
            "market",
            {
                "channel": "option-quotes",
                "rows": [
                    {
                        "contract_symbol": "SPXW261218P07195000",
                        "quoted_at": "2026-12-18T15:00:01.400Z",
                        "bid_usd": 12.0,
                        "ask_usd": 12.2,
                        "bid_size": 45,
                        "ask_size": 2,
                    }
                ],
            },
        )
        rec.flush_option_quotes_coalescer(101.4)
        assert rec.summary_counts()["ws_option_quotes"] == 3

        AsyncDiskFlusher.flush_all()
        jsonl_files = list((tmp_path / "raw").rglob("ws_option_quotes.jsonl"))
        assert len(jsonl_files) == 1
        disk_rows = [json.loads(line) for line in jsonl_files[0].read_text(encoding="utf-8").splitlines()]
        assert len(disk_rows) == 3
        assert all("ticker" not in row for row in disk_rows)
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_flow_gapfill_paginates_descending_without_illegal_time_params_and_reverses_chronologically(
    tmp_path: Path,
) -> None:
    cfg = _make_cfg(tmp_path)
    client = YhsRestClient(cfg)
    seen_params: list[dict[str, Any]] = []

    async def _fake_req(method: str, path: str, *, params: dict[str, Any] | None = None, **kw: Any) -> RestResult:
        assert method == "GET"
        assert path == "/v1/flow/trades"
        p = dict(params or {})
        seen_params.append(p)
        # Must NEVER send unsupported time-range query params!
        for forbidden in ("from", "to", "start_time", "end_time"):
            assert forbidden not in p
        if "cursor" not in p:
            return RestResult(
                data={
                    "data": {
                        "trades": [
                            {"aggregate_id": "a3", "ticker": "SPX", "occurred_at": "2026-12-18T15:02:10Z"},
                            {"aggregate_id": "a2", "ticker": "SPX", "occurred_at": "2026-12-18T15:01:30Z"},
                        ],
                        "next_cursor": "cur-2",
                    }
                }
            )
        return RestResult(
            data={
                "data": {
                    "trades": [
                        {"aggregate_id": "a1", "ticker": "TSLA", "occurred_at": "2026-12-18T15:01:05Z"},
                        {"aggregate_id": "a0_old", "ticker": "SPX", "occurred_at": "2026-12-18T14:59:50Z"},
                    ],
                    "next_cursor": "cur-3-should-not-be-fetched",
                }
            }
        )

    client.request_json = _fake_req  # type: ignore[method-assign]
    start_u = datetime(2026, 12, 18, 15, 1, 0, tzinfo=timezone.utc)
    end_u = datetime(2026, 12, 18, 15, 2, 0, tzinfo=timezone.utc)
    rows = await client.get_flow_trades_window(
        "2026-12-18", ("SPX", "TSLA", "MU", "BE"), start_u, end_u, max_pages=8
    )
    assert len(seen_params) == 2  # Stopped immediately upon seeing 14:59:50Z < start_u!
    assert seen_params[0]["direction"] == "desc"
    assert seen_params[0]["sort_by"] == "occurredAt"
    assert int(seen_params[0]["limit"]) == 25
    assert [r["aggregate_id"] for r in rows] == ["a1", "a2"]  # Ascending chronological!

    # Verify DualWsRecorder gap-fill writes to rest_flow_gapfill.jsonl & publishes "flow_gapfill"
    published: list[tuple[str, str]] = []
    relay = MagicMock()
    relay.publish = lambda ch, d, *, ticker="": published.append((ch, d["aggregate_id"]))
    rec = DualWsRecorder(cfg, client, relay=relay)
    try:
        await rec._run_flow_gapfill("2026-12-18", start_u, end_u)
        gf_file = tmp_path / "raw" / "2026-12-18" / "rest_flow_gapfill.jsonl"
        assert gf_file.is_file()
        saved = [json.loads(x) for x in gf_file.read_text(encoding="utf-8").splitlines()]
        assert [r["aggregate_id"] for r in saved] == ["a1", "a2"]
        assert published == [("flow_gapfill", "a1"), ("flow_gapfill", "a2")]
    finally:
        rec._close_writers()


@pytest.mark.asyncio
async def test_premarket_0920_macro_ref_and_0925_null_spot_unsubscribe_and_subchannel_inband_resubscribe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_cfg(tmp_path, multiplane_equity_tickers=("TSLA",))
    rest = AsyncMock()
    rest.last_quota_remaining = 60000
    rest.is_unlimited_quota = MagicMock(return_value=False)
    rest.get_risk_free_rates.return_value = {
        "symbol": "SOFR",
        "rates": [
            {"date": "2026-12-17", "rate_pct": 4.28},
            {"date": "2026-12-18", "rate_pct": 4.31},
            {"date": "2026-12-21", "rate_pct": 4.99},  # Future row must be ignored!
        ],
    }
    rest.get_economic_calendar.return_value = {"events": [{"title": "CPI"}]}
    rest.get_dividends.return_value = {"ticker": "TSLA", "dividends": []}
    rest.get_stock_earnings.return_value = {"ticker": "TSLA", "events": []}

    pub_macro: list[tuple[str, str, dict[str, Any]]] = []
    relay = MagicMock()
    relay.publish = lambda ch, d, *, ticker="": pub_macro.append((ch, ticker, d))
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_macro_reference_once("2026-12-18")
    finally:
        poller.close()

    # Dividends & earnings called ONLY for TSLA, never SPX/VIX!
    rest.get_dividends.assert_awaited_once_with("TSLA")
    rest.get_stock_earnings.assert_awaited_once_with("TSLA")
    sofr_rec = next(d for ch, _, d in pub_macro if ch == "macro_ref" and d["kind"] == "sofr")
    assert json.loads(sofr_rec["payload_json"])["rate_pct"] == pytest.approx(4.31)

    # 09:25 ET unconditional stale unsubscribe even when _latest_spx_spot is None
    rec = DualWsRecorder(cfg, MagicMock())
    ws = _DummyWs()
    try:
        rec._active_option_contracts = ["SPXW261217C07100000"]
        rec._option_quotes_session_date = "2026-12-17"
        rec._latest_spx_spot = None
        await rec._maybe_preopen_rollover(ws, session_date="2026-12-18")
        assert len(ws.sent) == 1
        assert ws.sent[0]["type"] == "unsubscribe"
        assert ws.sent[0]["contracts"] == ["SPXW261217C07100000"]
        assert rec._active_option_contracts == []

        # Subchannel watchdog Step-1: option-quotes silent >= 60s sends in-band subscribe without dropping connection
        rec._active_option_contracts = ["SPXW261218C07200000"]
        rec._last_option_quotes_mono = 100.0
        ws.sent.clear()
        should_reconnect = await rec._check_market_subchannel_watchdogs(ws, now_mono=165.0)
        assert should_reconnect is False
        assert len(ws.sent) == 1
        assert ws.sent[0]["type"] == "subscribe"
        assert ws.sent[0]["channel"] == "option-quotes"

        # Step-2: still silent 35s after in-band resubscribe -> forces reconnect
        should_reconnect_2 = await rec._check_market_subchannel_watchdogs(ws, now_mono=201.0)
        assert should_reconnect_2 is True
    finally:
        rec._close_writers()

    # _supervise_task restarts crashing coroutine and alerts notifier
    stop_ev = asyncio.Event()
    notifier = MagicMock()
    runs = 0

    async def _flaky() -> None:
        nonlocal runs
        runs += 1
        if runs == 1:
            raise RuntimeError("boom")
        stop_ev.set()

    await _supervise_task("flaky-worker", _flaky, stop_ev, notifier=notifier, initial_backoff_sec=0.01)
    assert runs == 2
    assert notifier.alert.called


def test_multiplane_quota_tiers_throttle_and_pause_below_15k_reserve(
    tmp_path: Path,
) -> None:
    assert select_bracket_expirations(
        "2026-12-18",
        ["2026-12-18", "2026-12-21", "2026-12-24", "2027-01-15", "2027-03-19"],
    ) == {"7d": ("2026-12-24", 6), "30d": ("2027-01-15", 28)}

    cfg = _make_cfg(tmp_path)
    rest = MagicMock()
    rest.is_unlimited_quota.return_value = False
    notifier = MagicMock()
    poller = IntradayPoller(cfg, rest, notifier=notifier)
    try:
        rest.last_quota_remaining = 60000
        assert poller.resolve_multiplane_intervals() == (300, 720)

        rest.last_quota_remaining = 40000
        assert poller.resolve_multiplane_intervals() == (600, 780)

        rest.last_quota_remaining = 18000
        assert poller.resolve_multiplane_intervals() == (900, 900)
        assert notifier.alert.called

        rest.last_quota_remaining = 12000
        assert poller.resolve_multiplane_intervals() is None
        assert poller.multiplane_status == "paused_quota"
    finally:
        poller.close()
