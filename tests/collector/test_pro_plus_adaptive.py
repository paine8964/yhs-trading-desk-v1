"""Tests for adaptive SPX GEX heatmap cadence, VEX off-by-default toggle, and non-0DTE heatmap gating."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from collector.config import load_config
from collector.pro_plus_poller import ProPlusPoller
from collector.ws_recorder import DualWsRecorder
from collector.yhs_rest import RestResult, YhsRestClient


def _make_cfg(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra_env: str = ""):
    for k in (
        "DATA_DIR",
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_HEATMAP_VEX_ENABLED",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_TAIL_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_BURST_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_SPOT_TRIGGER_PTS",
        "PRO_PLUS_HEATMAP_GEX_DAILY_BURST_CAP",
    ):
        monkeypatch.delenv(k, raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\nYHS_WS_API_KEY=sk_live_w\nDATA_DIR={tmp_path / 'data_lake'}\n{extra_env}",
        encoding="utf-8",
    )
    return load_config(env_file)


def _seed_discover(rest: YhsRestClient) -> None:
    rest.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": 90000},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": True},
            ],
        }
    )


def test_vex_disabled_by_default_sets_channel_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_cfg(tmp_path, monkeypatch)
    assert cfg.pro_plus_heatmap_vex_enabled is False
    assert cfg.pro_plus_heatmap_gex_interval_sec == 300
    assert cfg.pro_plus_heatmap_gex_tail_interval_sec == 180
    assert cfg.pro_plus_heatmap_gex_burst_interval_sec == 120
    assert cfg.pro_plus_heatmap_gex_spot_trigger_pts == pytest.approx(8.0)
    assert cfg.pro_plus_heatmap_gex_daily_burst_cap == 15

    rest = YhsRestClient(cfg)
    _seed_discover(rest)
    poller = ProPlusPoller(cfg, rest)
    try:
        status = poller.get_status()
        assert status["channels"]["dealer_heatmap_live_gex"] == "active"
        assert status["channels"]["dealer_gex_live"] == "active"
        assert status["channels"]["dealer_heatmap_live_vex"] == "disabled"
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_non_0dte_ticker_skipped_in_heatmap_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod

    cfg = _make_cfg(tmp_path, monkeypatch)
    rest = YhsRestClient(cfg)
    _seed_discover(rest)

    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-15")  # Tuesday

    hm_calls: list[tuple[str, str]] = []
    eb_calls: list[str] = []

    async def _mock_eb(ticker: str) -> dict:
        eb_calls.append(ticker)
        return {"expirations": ["2026-12-18", "2026-12-24"]}

    async def _mock_hm(ticker: str, *, metric: str = "gex") -> RestResult:
        hm_calls.append((ticker, metric))
        return RestResult(
            data={
                "data": {
                    "ticker": ticker,
                    "spot_usd": 7000.0,
                    "expirations": ["2026-12-15", "2026-12-16"],
                }
            }
        )

    rest.get_expiry_breakdown = AsyncMock(side_effect=_mock_eb)  # type: ignore[method-assign]
    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_hm)  # type: ignore[method-assign]

    poller = ProPlusPoller(cfg, rest)
    try:
        for _ in range(3):
            await poller.poll_heatmap_live_once("gex")
        assert eb_calls == ["TSLA"]
        assert hm_calls == [("SPX", "gex"), ("SPX", "gex"), ("SPX", "gex")]
        assert poller.get_status()["today_0dte_eligible"] == {
            "SPX": True,
            "TSLA": False,
        }
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_adaptive_spot_burst_cooldown_and_daily_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod

    cfg = _make_cfg(
        tmp_path,
        monkeypatch,
        extra_env=(
            "PRO_PLUS_TICKERS=SPX\n"
            "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=300\n"
            "PRO_PLUS_HEATMAP_GEX_TAIL_INTERVAL_SEC=180\n"
            "PRO_PLUS_HEATMAP_GEX_BURST_INTERVAL_SEC=120\n"
            "PRO_PLUS_HEATMAP_GEX_SPOT_TRIGGER_PTS=8.0\n"
            "PRO_PLUS_HEATMAP_GEX_DAILY_BURST_CAP=3\n"
        ),
    )
    rest = YhsRestClient(cfg)
    _seed_discover(rest)

    current_day = {"date": "2026-12-15"}
    t0 = datetime(2026, 12, 15, 15, 0, 0, tzinfo=timezone.utc)  # 10:00 ET
    clock = {"now": t0}

    monkeypatch.setattr(poller_mod, "today_et_str", lambda: current_day["date"])
    monkeypatch.setattr(poller_mod, "_utc_now", lambda: clock["now"])

    spot_box = {"px": 7000.0}

    async def _mock_hm(ticker: str, *, metric: str = "gex") -> RestResult:
        return RestResult(
            data={
                "data": {
                    "ticker": ticker,
                    "spot_usd": spot_box["px"],
                    "expirations": [current_day["date"]],
                }
            }
        )

    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_hm)  # type: ignore[method-assign]
    poller = ProPlusPoller(cfg, rest)
    recorder = DualWsRecorder(cfg, rest, spot_callback=poller.on_spot_tick)
    try:
        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["active_heatmap_gex_interval_sec"] == 300
        assert poller.get_status()["daily_bursts_used"] == 0

        # Before 120s cooldown: +9pt move must NOT wake burst
        clock["now"] = t0 + timedelta(seconds=60)
        poller.on_spot_tick("SPX", 7009.0, now_utc=clock["now"])
        assert poller._burst_wakeup_event.is_set() is False
        assert poller.get_status()["daily_bursts_used"] == 0

        # At 125s (>= 120s cooldown): WS index-price frame with real Nightwatch "index_points" field wakes burst
        clock["now"] = t0 + timedelta(seconds=125)
        recorder._handle_data_frame(
            "market", {"channel": "index-price", "ticker": "SPX", "index_points": 7010.0}
        )
        assert poller._burst_wakeup_event.is_set() is True
        assert poller.get_status()["daily_bursts_used"] == 1
        assert poller.get_status()["active_heatmap_gex_interval_sec"] == 120

        # In-flight guard: while poll_heatmap_live_once is awaiting HTTP, concurrent spot tick must NOT double-trigger burst
        saved_cycles = poller._burst_cycles_remaining
        poller._burst_wakeup_event.clear()
        poller._burst_cycles_remaining = 0
        poller._gex_poll_in_flight = True
        poller.on_spot_tick("SPX", 7035.0, now_utc=t0 + timedelta(seconds=300))
        assert poller._burst_wakeup_event.is_set() is False
        assert poller.get_status()["daily_bursts_used"] == 1
        poller._gex_poll_in_flight = False
        poller._burst_cycles_remaining = saved_cycles

        # Execute burst poll 1 & 2, verifying return to cruise (or 180s in tail hour 15:00-16:00 ET)
        spot_box["px"] = 7010.0
        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["active_heatmap_gex_interval_sec"] == 120
        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["active_heatmap_gex_interval_sec"] == 300

        # Tail hour 15:30 ET (20:30 UTC): cruise interval automatically tightens to 180s
        clock["now"] = datetime(2026, 12, 15, 20, 30, 0, tzinfo=timezone.utc)
        assert poller.get_status()["active_heatmap_gex_interval_sec"] == 180

        # Exhaust daily cap (cap=3 -> 2 more bursts allowed)
        for step_idx in range(2):
            clock["now"] = clock["now"] + timedelta(seconds=130)
            spot_box["px"] += 12.0
            poller.on_spot_tick("SPX", spot_box["px"], now_utc=clock["now"])
            assert poller._burst_wakeup_event.is_set() is True
            await poller.poll_heatmap_live_once("gex")
            await poller.poll_heatmap_live_once("gex")

        assert poller.get_status()["daily_bursts_used"] == 3

        # 4th move on same day is blocked by daily cap
        clock["now"] = clock["now"] + timedelta(seconds=150)
        poller.on_spot_tick("SPX", spot_box["px"] + 20.0, now_utc=clock["now"])
        assert poller._burst_wakeup_event.is_set() is False
        assert poller.get_status()["daily_bursts_used"] == 3

        # Next ET session resets daily_bursts_used to 0
        current_day["date"] = "2026-12-16"
        clock["now"] = datetime(2026, 12, 16, 15, 0, 0, tzinfo=timezone.utc)
        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["daily_bursts_used"] == 0
    finally:
        poller.close()
        recorder._close_writers()
