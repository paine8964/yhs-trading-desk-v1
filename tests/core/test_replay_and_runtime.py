from __future__ import annotations

import ast
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from websockets.datastructures import Headers
from websockets.http11 import Request

from collector.config import load_config
from collector.relay import ThinRelayHub
from core.darkpool.levels import DarkPoolLevelsEngine
from core.engine.feeds import ParquetReplayFeed, RelayLiveFeed
from core.engine.registry import IndicatorPlugin, PluginRegistry
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope, parse_utc_ts


class _InMemoryWs:
    """Async WebSocket double delivering queued JSON frames without TCP sockets."""

    def __init__(self, frames: asyncio.Queue[str]) -> None:
        self._frames = frames

    async def __aenter__(self) -> _InMemoryWs:
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None

    async def recv(self) -> str:
        return await self._frames.get()


def _hub_mock_transport(
    hub: ThinRelayHub, on_bootstrap: asyncio.Event | None = None, hold_bootstrap: asyncio.Event | None = None
) -> httpx.MockTransport:
    async def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.raw_path.decode("ascii")
        if path.startswith("/bootstrap") and on_bootstrap is not None:
            on_bootstrap.set()
            if hold_bootstrap is not None:
                await hold_bootstrap.wait()
        ws_req = Request(path=path, headers=Headers(list(request.headers.items())))
        resp = await hub._process_request(None, ws_req)  # type: ignore[arg-type]
        assert resp is not None
        return httpx.Response(
            status_code=resp.status_code,
            headers=dict(resp.headers.raw_items()),
            content=resp.body,
        )

    return httpx.MockTransport(_handler)


def _is_pkg(name: str, pkg: str) -> bool:
    return name == pkg or name.startswith(f"{pkg}.")


def test_strict_one_way_modularity_no_sibling_imports() -> None:
    """Enforce zero cross-imports among Layer-1 modules and zero collector/web imports inside core/."""
    layer1 = ("market_bars", "options_math", "flow_pulse", "darkpool")
    for mod in layer1:
        others = {m for m in layer1 if m != mod}
        for py in (Path("core") / mod).rglob("*.py"):
            tree = ast.parse(py.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module:
                    for other in others:
                        assert not _is_pkg(
                            node.module, f"core.{other}"
                        ), f"{py} illegally imports {node.module}"
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        for other in others:
                            assert not _is_pkg(
                                alias.name, f"core.{other}"
                            ), f"{py} illegally imports {alias.name}"

    for py in Path("core").rglob("*.py"):
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for forbidden in ("collector", "web"):
                    assert not _is_pkg(
                        node.module, forbidden
                    ), f"{py} illegally imports {node.module}"
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in ("collector", "web"):
                        assert not _is_pkg(
                            alias.name, forbidden
                        ), f"{py} illegally imports {alias.name}"


def test_darkpool_levels_clustering_outlier_flagging_and_spy_spx_mapping() -> None:
    dp = DarkPoolLevelsEngine(top_n=4, cluster_width_usd=0.05, outlier_pct=0.02)
    dp.hydrate(
        {
            "SPY": {
                "_polled_at": "2026-12-07T15:00:00Z",
                "ticker": "SPY",
                "data": {
                    "ticker": "SPY",
                    "levels": [
                        # Adjacent prints at 600.00 and 600.04 -> cluster at weighted avg ~600.03
                        {"price_usd": 600.00, "off_volume": 100_000, "lit_volume": 10_000},
                        {"price_usd": 600.04, "off_volume": 300_000, "lit_volume": 20_000},
                        # Separate cluster at 602.00
                        {"price_usd": 602.00, "off_volume": 250_000, "lit_volume": 5_000},
                        # Off-market outlier print at 739.297 (>2% from 600) with massive volume
                        {"price_usd": 739.297, "off_volume": 900_000, "lit_volume": 0},
                    ],
                },
            }
        }
    )

    # Without ratio, SPX returns []
    assert dp.get_levels("SPX", spot=6000.0, spx_spy_ratio=None) == []
    assert dp.get_levels("SPX", spot=6000.0, spx_spy_ratio=0.0) == []

    # Native SPY levels: in-band clusters come before extended outlier, sorted desc by off_volume
    spy_lvls = dp.get_levels("SPY", spot=600.5)
    assert len(spy_lvls) == 3
    assert spy_lvls[0]["price_usd"] == pytest.approx(600.03)
    assert spy_lvls[0]["off_volume"] == 400_000
    assert spy_lvls[0]["lit_volume"] == 30_000
    assert spy_lvls[0]["notional_usd"] == pytest.approx(600.03 * 400_000)
    assert spy_lvls[0]["is_extended"] is False
    assert spy_lvls[1]["price_usd"] == pytest.approx(602.0)
    assert spy_lvls[1]["is_extended"] is False
    assert spy_lvls[2]["price_usd"] == pytest.approx(739.297)
    assert spy_lvls[2]["is_extended"] is True

    # SPX maps SPY levels via spx_spy_ratio
    spx_lvls = dp.get_levels("SPX", spot=6005.0, spx_spy_ratio=10.0)
    assert len(spx_lvls) == 3
    assert spx_lvls[0]["source_ticker"] == "SPY"
    assert spx_lvls[0]["mapped_price_usd"] == pytest.approx(6000.3)
    assert spx_lvls[0]["is_extended"] is False
    assert spx_lvls[2]["mapped_price_usd"] == pytest.approx(7392.97)
    assert spx_lvls[2]["is_extended"] is True

    # When >= top_n in-band levels exist, extended outlier does not displace Top-N in-band levels
    dp_many = DarkPoolLevelsEngine(top_n=2, cluster_width_usd=0.05, outlier_pct=0.02)
    dp_many.on_darkpool_levels(
        "SPY",
        {
            "levels": [
                {"price_usd": 600.0, "off_volume": 100_000},
                {"price_usd": 601.0, "off_volume": 200_000},
                {"price_usd": 739.297, "off_volume": 9_999_999},
            ]
        },
    )
    top2 = dp_many.get_levels("SPY", spot=600.5)
    assert len(top2) == 2
    assert all(not lvl["is_extended"] for lvl in top2)
    assert [lvl["price_usd"] for lvl in top2] == [601.0, 600.0]

    dp.reset()
    assert dp.get_levels("SPY", spot=600.5) == []


def test_indicator_plugin_registry_and_engine_namespaces() -> None:
    class _DummyPlugin:
        plugin_id = "dummy"

        def __init__(self) -> None:
            self.calls = 0

        def reset(self) -> None:
            self.calls = 0

        def snapshot(self, ticker: str, params: dict) -> dict:
            self.calls += 1
            return {"ticker": ticker, "calls": self.calls}

    reg = PluginRegistry()
    dummy = _DummyPlugin()
    assert isinstance(dummy, IndicatorPlugin)
    reg.register(dummy)
    assert reg.plugin_ids() == ["dummy"]
    assert reg.snapshot_all("SPX")["dummy"] == {"ticker": "SPX", "calls": 1}
    reg.reset_all()
    assert dummy.calls == 0

    with pytest.raises(ValueError):
        reg.register(dummy)

    engine = CoreEngine()
    st = engine.get_state("SPX")
    assert set(st["overlays"].keys()) == {
        "gex_walls",
        "em_bands",
        "vwap",
        "cp_net_flow",
        "right_profile",
        "darkpool_levels",
    }


def test_live_bootstrap_seq_cutover_drops_old_frames_and_prevents_double_count() -> None:
    engine = CoreEngine()
    engine.hydrate_from_bootstrap(
        {
            "session_date": "2026-12-07",
            "ticker": "SPX",
            "last_seq": 50,
            "ts_utc": "2026-12-07T14:31:01Z",
            "bars_1m": {
                "SPX": [
                    {
                        "bar_start_utc": "2026-12-07T14:30:00Z",
                        "bar_end_utc": "2026-12-07T14:31:00Z",
                        "open": 7300,
                        "high": 7305,
                        "low": 7298,
                        "close": 7304,
                        "volume": 0,
                    }
                ]
            },
            "vwap_state": {
                "spy_sum_pv": 730.0 * 1000.0,
                "spy_sum_v": 1000.0,
                "spx_spy_ratio_ema": 10.0,
            },
            "latest_darkpool_levels": {
                "SPY": {
                    "ticker": "SPY",
                    "data": {"levels": [{"price_usd": 730.2, "off_volume": 250_000}]},
                }
            },
            "flow_ladder_0dte": {
                "7300.0": {
                    "call_prem_usd": 10000.0,
                    "call_contracts": 10,
                    "call_buy_prem": 10000.0,
                    "call_sell_prem": 0.0,
                    "put_prem_usd": 0.0,
                    "put_contracts": 0,
                    "put_buy_prem": 0.0,
                    "put_sell_prem": 0.0,
                }
            },
            "active_aggregate_ids": {"agg-open": [10, 10000.0, 1796654000.0]},
        }
    )
    # Frame with seq <= 50 MUST be dropped
    engine.on_event(
        EventEnvelope(
            seq=50,
            channel="flow",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:31:00Z"),
            data={
                "aggregate_id": "agg-dup",
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": 99,
                "premium_usd": 99000,
                "occurred_at": "2026-12-07T14:31:00Z",
            },
        )
    )
    # Frame with seq=51 updating active agg-open from 10->12 contracts adds ONLY +2 / +$2,000
    engine.on_event(
        EventEnvelope(
            seq=51,
            channel="flow",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:31:02Z"),
            data={
                "aggregate_id": "agg-open",
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": 12,
                "premium_usd": 12000,
                "occurred_at": "2026-12-07T14:31:02Z",
            },
        )
    )
    st = engine.get_state("SPX", tf_min=1, flow_win_min=10)
    assert st["open_0930"] == pytest.approx(7300.0)
    assert isinstance(st["clock_epoch_ms"], int)
    assert isinstance(st["bar_end_epoch_ms"], int)
    assert st["overlays"]["darkpool_levels"]["levels"][0]["mapped_price_usd"] == pytest.approx(7302.0)
    row = next(r for r in st["strike_ladder"]["rows"] if r["strike"] == 7300.0)
    assert row["call_contracts"] == 12 and row["call_prem_usd"] == pytest.approx(12000.0)


@pytest.mark.asyncio
async def test_relay_live_feed_bootstrap_cutover_and_snapshot_fallback(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n",
        encoding="utf-8",
    )
    hub = ThinRelayHub(load_config(env_file))
    hub.publish(
        "index_price",
        {"ticker": "SPX", "index_points": 7300.0, "as_of": "2026-12-07T14:30:05Z"},
        ticker="SPX",
    )
    hub.publish(
        "flow",
        {
            "aggregate_id": "agg-live",
            "kind": "order",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7300.0,
            "max_strike_usd": 7300.0,
            "contracts": 10,
            "premium_usd": 10_000,
            "underlying_price_usd": 7300.0,
            "occurred_at": "2026-12-07T14:30:10Z",
        },
        ticker="SPX",
    )

    ws_frames: asyncio.Queue[str] = asyncio.Queue()
    # Push duplicate old seq=2 (must be dropped) + seq=3 while /bootstrap/SPX is in flight!
    await ws_frames.put(
        json.dumps(
            {
                "seq": 2,
                "channel": "flow",
                "ticker": "SPX",
                "ts_utc": "2026-12-07T14:30:10Z",
                "data": {
                    "aggregate_id": "agg-live",
                    "kind": "order",
                    "min_dte": 0,
                    "right": "C",
                    "side": "at_ask",
                    "min_strike_usd": 7300.0,
                    "max_strike_usd": 7300.0,
                    "contracts": 10,
                    "premium_usd": 10_000,
                    "underlying_price_usd": 7300.0,
                    "occurred_at": "2026-12-07T14:30:10Z",
                },
            }
        )
    )
    await ws_frames.put(
        json.dumps(
            {
                "seq": 3,
                "channel": "flow",
                "ticker": "SPX",
                "ts_utc": "2026-12-07T14:30:15Z",
                "data": {
                    "aggregate_id": "agg-live",
                    "kind": "order",
                    "min_dte": 0,
                    "right": "C",
                    "side": "at_ask",
                    "min_strike_usd": 7300.0,
                    "max_strike_usd": 7300.0,
                    "contracts": 15,
                    "premium_usd": 15_000,
                    "underlying_price_usd": 7300.0,
                    "occurred_at": "2026-12-07T14:30:15Z",
                },
            }
        )
    )

    on_boot = asyncio.Event()
    hold_boot = asyncio.Event()
    transport = _hub_mock_transport(hub, on_bootstrap=on_boot, hold_bootstrap=hold_boot)
    real_async_client = httpx.AsyncClient

    def _client_factory(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    engine = CoreEngine()
    feed = RelayLiveFeed(
        hub_url="ws://127.0.0.1:8765/relay",
        engine=engine,
        tickers=("SPX", "SPY"),
    )
    got_live = asyncio.Event()

    async def _on_update(_signals: list) -> None:
        if engine.last_applied_seq >= 3:
            got_live.set()

    stop_feed = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_factory),
    ):
        feed_task = asyncio.create_task(feed.run(stop_feed, on_update=_on_update))
        try:
            await asyncio.wait_for(on_boot.wait(), timeout=2.0)
            await asyncio.sleep(0.05)  # allow buffered frames to queue while /bootstrap is held
            hold_boot.set()
            await asyncio.wait_for(got_live.wait(), timeout=2.0)
            assert engine.last_applied_seq == 3
            st = engine.get_state("SPX")
            row = next(r for r in st["strike_ladder"]["rows"] if r["strike"] == 7300.0)
            assert row["call_contracts"] == 15
            assert row["call_prem_usd"] == pytest.approx(15_000.0)
        finally:
            stop_feed.set()
            await asyncio.wait_for(feed_task, timeout=2.0)

    # Also test graceful fallback to /snapshots when RELAY_BOOTSTRAP_ENABLED=false
    # AND multi-snapshot out-of-order seq (earlier key updated to higher seq than later keys!)
    env_file2 = tmp_path / ".env2"
    env_file2.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\nRELAY_BOOTSTRAP_ENABLED=false\n",
        encoding="utf-8",
    )
    hub2 = ThinRelayHub(load_config(env_file2))
    # 1) Insert ("dealer_gex", "SPX") first at seq=1
    hub2.publish(
        "dealer_gex",
        {
            "ticker": "SPX",
            "data": {
                "snapshot_at": "2026-12-07T14:30:00Z",
                "spot_usd": 7320.0,
                "summary": {
                    "total_gex_usd": 10_000_000.0,
                    "call_wall_strike_usd": 7350.0,
                    "put_wall_strike_usd": 7350.0,
                },
            },
        },
        ticker="SPX",
    )
    # 2) Insert ("dealer_heatmap", "SPX") at seq=2
    hub2.publish(
        "dealer_heatmap",
        {
            "ticker": "SPX",
            "data": {
                "generated_at": "2026-12-07T14:30:00Z",
                "spot_usd": 7320.0,
                "expirations": ["2026-12-07"],
                "cells": [
                    {"strike_usd": 7350.0, "expiration": "2026-12-07", "net_dealer_gex_usd": 200_000_000.0},
                    {"strike_usd": 7310.0, "expiration": "2026-12-07", "net_dealer_gex_usd": -150_000_000.0},
                ],
            },
        },
        ticker="SPX",
    )
    # 3) Insert ("darkpool_levels", "SPY") at seq=3
    hub2.publish(
        "darkpool_levels",
        {
            "_polled_at": "2026-12-07T14:35:00Z",
            "ticker": "SPY",
            "data": {"levels": [{"price_usd": 605.0, "off_volume": 100_000}]},
        },
        ticker="SPY",
    )
    # 4) Update ("dealer_gex", "SPX") to seq=4 -> _latest_snapshots.values() now yields [seq=4, seq=2, seq=3]!
    hub2.publish(
        "dealer_gex",
        {
            "ticker": "SPX",
            "data": {
                "snapshot_at": "2026-12-07T14:35:00Z",
                "spot_usd": 7320.0,
                "summary": {
                    "total_gex_usd": 12_000_000.0,
                    "king_strike_usd": 7330.0,
                    "call_wall_strike_usd": 7350.0,
                    "put_wall_strike_usd": 7350.0,
                },
            },
        },
        ticker="SPX",
    )
    ws_frames2: asyncio.Queue[str] = asyncio.Queue()
    transport2 = _hub_mock_transport(hub2)

    def _client_factory2(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport2
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    eng2 = CoreEngine()
    feed2 = RelayLiveFeed(hub_url="ws://127.0.0.1:8765/relay", engine=eng2, tickers=("SPX", "SPY"))
    stop_feed2 = asyncio.Event()
    got_snap = asyncio.Event()

    async def _on_upd2(_signals: list) -> None:
        if eng2.last_applied_seq >= 4:
            got_snap.set()

    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames2)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_factory2),
    ):
        feed2_task = asyncio.create_task(feed2.run(stop_feed2, on_update=_on_upd2))
        try:
            await asyncio.wait_for(got_snap.wait(), timeout=2.0)
            lvls = eng2.get_state("SPY")["overlays"]["darkpool_levels"]["levels"]
            assert lvls, "darkpool_levels snapshot with seq=3 was dropped!"
            assert lvls[0]["price_usd"] == pytest.approx(605.0)
            gex_st = eng2.get_state("SPX")["overlays"]["gex_walls"]
            assert gex_st["walls_repaired"] is True, "dealer_heatmap snapshot with seq=2 was dropped!"
            assert gex_st["put_wall"] == pytest.approx(7310.0)
            assert eng2.last_applied_seq == 4
        finally:
            stop_feed2.set()
            await asyncio.wait_for(feed2_task, timeout=2.0)


def test_parquet_replay_end_to_end_on_real_2026_12_04_archive() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")

    engine = CoreEngine()
    t0 = time.perf_counter()
    with ParquetReplayFeed(archive, engine, session_date="2026-12-04") as feed:
        feed.load()
        # 10:26 ET (15:26 UTC): real 2026-12-04 collapsed walls (7350 == 7350) MUST be repaired
        feed.step_until(parse_utc_ts("2026-12-04T15:26:00Z"))
        st_early = engine.get_state("SPX", tf_min=1, flow_win_min=10)
        gex_early = st_early["overlays"]["gex_walls"]
        assert gex_early["walls_repaired"] is True
        assert gex_early["put_wall"] < gex_early["spot_usd"] <= gex_early["call_wall"]

        # Replay through 10:45 ET (15:45 UTC)
        feed.step_until(parse_utc_ts("2026-12-04T15:45:00Z"))
        elapsed = time.perf_counter() - t0
        assert elapsed < 10.0

        st_1m = engine.get_state("SPX", tf_min=1, flow_win_min=10)
        st_3m = engine.get_state("SPX", tf_min=3, flow_win_min=5)
        assert len(st_1m["candles"]) >= 70  # 09:30-10:19 warmup + 10:20-10:45 ticks!
        assert len(st_3m["candles"]) >= 23
        assert st_1m["open_0930"] is not None and 7250.0 <= st_1m["open_0930"] <= 7400.0
        assert isinstance(st_1m["clock_epoch_ms"], int)
        assert isinstance(st_1m["bar_end_epoch_ms"], int)
        assert st_1m["bar_end_epoch_ms"] > st_1m["clock_epoch_ms"] - 60_000

        # Verify strictly ascending unique timestamps for lightweight-charts v5
        for st in (st_1m, st_3m):
            ts_list = [c["time"] for c in st["candles"]]
            assert ts_list == sorted(set(ts_list))

        # Verify GEX structure & clean VWAP (not 7390!)
        gex = st_1m["overlays"]["gex_walls"]
        assert gex["put_wall"] < gex["call_wall"]
        vwap = st_1m["overlays"]["vwap"]["spx_vwap"][-1]["value"]
        assert 7250.0 <= vwap <= 7360.0
        assert (
            st_1m["overlays"]["em_bands"]["latest"]["cone_down"]
            < st_1m["spot"]
            < st_1m["overlays"]["em_bands"]["latest"]["cone_up"]
        )
        assert len(st_1m["overlays"]["cp_net_flow"]["series"]) > 0
        assert len(st_1m["strike_ladder"]["rows"]) > 0
        assert len(st_1m["whales"]) > 0
        # Legacy rest_chain_greeks lacks delta -> BSM delta fallback populates net delta thrust!
        assert len(st_1m["overlays"]["right_profile"]["delta_thrust"]) > 0
        assert len(st_1m["overlays"]["right_profile"]["dealer"]) > 0
        assert len(st_1m["events"]) > 0  # STRUCTURAL_SHIFT occurred between 10:20 and 10:45

        # Non-SPX ticker (SPY) gets clean 5m candles & native VWAP
        st_spy = engine.get_state("SPY", tf_min=5)
        assert len(st_spy["candles"]) >= 14
        assert len(st_spy["overlays"]["vwap"]["native_vwap"]) > 0

        # seek_et resets cleanly and reproduces 10:26 ET collapsed wall repair
        feed.seek_et("10:26")
        st_seek = engine.get_state("SPX", tf_min=1)
        assert st_seek["overlays"]["gex_walls"]["walls_repaired"] is True
        clock_seek = parse_utc_ts(st_seek["clock_utc"])
        assert parse_utc_ts("2026-12-04T15:25:50Z") <= clock_seek <= parse_utc_ts("2026-12-04T15:26:00Z")


def test_core_engine_chain_snapshot_delta_bsm_fallback_and_structural_shift_order() -> None:
    engine = CoreEngine()
    engine.on_event(
        EventEnvelope(
            seq=1,
            channel="index_price",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:30:05Z"),
            data={"index_points": 7300.0, "as_of": "2026-12-07T14:30:05Z"},
        )
    )
    # 1) Legacy chain_greeks without delta or open_interest -> BSM delta fallback + EM bands
    engine.on_event(
        EventEnvelope(
            seq=2,
            channel="chain_greeks",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:31:00Z"),
            data={
                "expiration": "2026-12-07",
                "data": {
                    "as_of": "2026-12-07T14:31:00Z",
                    "contracts": [
                        {
                            "contract_symbol": "SPXW261207C07300000",
                            "strike_usd": 7300.0,
                            "right": "C",
                            "bid_usd": 20.0,
                            "ask_usd": 20.4,
                            "underlying_price_usd": 7300.0,
                            "implied_vol": 0.25,
                            "gamma": 0.008,
                        }
                    ],
                },
            },
        )
    )
    engine.on_event(
        EventEnvelope(
            seq=3,
            channel="flow",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:31:05Z"),
            data={
                "aggregate_id": "agg-bsm",
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": 10,
                "premium_usd": 20_000.0,
                "underlying_price_usd": None,  # missing -> filled from _last_spot!
                "occurred_at": "2026-12-07T14:31:05Z",
            },
        )
    )
    st1 = engine.get_state("SPX")
    assert st1["overlays"]["right_profile"]["delta_thrust"][7300.0] > 0.0
    assert st1["overlays"]["vwap"]["latest_flow_vwap"] == pytest.approx(7300.0)

    # 2) Modern chain_snapshot populates standard_oi_profile and caches exact delta
    engine.on_event(
        EventEnvelope(
            seq=4,
            channel="chain_snapshot",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-07T14:32:00Z"),
            data={
                "expiration": "2026-12-07",
                "data": {
                    "underlying_price_usd": 7300.0,
                    "quote_as_of": "2026-12-07T14:32:00Z",
                    "contracts": [
                        {
                            "contract_symbol": "SPXW261207C07350000",
                            "strike_usd": 7350.0,
                            "right": "C",
                            "bid_usd": 5.0,
                            "ask_usd": 5.2,
                            "open_interest": 2500,
                            "implied_vol_pct": 0.24,
                            "delta": 0.20,
                            "gamma": 0.005,
                        }
                    ],
                },
            },
        )
    )
    st2 = engine.get_state("SPX")
    assert 7350.0 in st2["overlays"]["right_profile"]["standard_oi"]

    # 3) Two GEX updates triggering STRUCTURAL_SHIFT -> newest-first in state["events"]
    for idx, cw in enumerate((7350.0, 7380.0, 7400.0)):
        engine.on_event(
            EventEnvelope(
                seq=5 + idx,
                channel="dealer_gex",
                ticker="SPX",
                ts_utc=parse_utc_ts(f"2026-12-07T14:3{3 + idx}:00Z"),
                data={
                    "snapshot_at": f"2026-12-07T14:3{3 + idx}:00Z",
                    "spot_usd": 7300.0,
                    "summary": {
                        "total_gex_usd": 10_000_000.0,
                        "king_strike_usd": 7330.0,
                        "gamma_flip_usd": 7290.0,
                        "call_wall_strike_usd": cw,
                        "put_wall_strike_usd": 7250.0,
                    },
                },
            )
        )
    evs = engine.get_state("SPX")["events"]
    assert len(evs) == 2
    assert evs[0]["metadata"]["curr_call_wall"] == 7400.0
    assert evs[1]["metadata"]["curr_call_wall"] == 7380.0


@pytest.mark.asyncio
async def test_parquet_replay_feed_async_run_pause_resume(tmp_path: Path) -> None:
    import duckdb

    idx_dir = tmp_path / "ws_index_price" / "session_date=2026-12-08"
    idx_dir.mkdir(parents=True)
    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT 'SPX' AS ticker, ts AS as_of, 7310.0 AS index_points
            FROM range(TIMESTAMP '2026-12-08 14:30:00', TIMESTAMP '2026-12-08 14:31:00', INTERVAL 5 SECONDS) t(ts)
        ) TO '{(idx_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.close()

    engine = CoreEngine()
    stop_ev = asyncio.Event()
    paused_ev = asyncio.Event()
    speed_ref = {"speed": 60.0}
    updates: list[int] = []
    finished = asyncio.Event()

    with ParquetReplayFeed(tmp_path, engine, session_date="2026-12-08", tickers=("SPX",)) as feed:
        feed.load()

        def _on_upd(_sigs: list) -> None:
            updates.append(feed.events_processed)
            if feed.events_processed >= 12:
                finished.set()

        paused_ev.set()
        task = asyncio.create_task(feed.run(stop_ev, speed_ref, paused_ev, _on_upd))
        try:
            await asyncio.sleep(0.15)
            # While paused, zero WS ticks are processed
            assert feed.events_processed == 0
            paused_ev.clear()
            await asyncio.wait_for(finished.wait(), timeout=2.0)
            assert len(engine.get_state("SPX")["candles"]) >= 1
        finally:
            stop_ev.set()
            await asyncio.wait_for(task, timeout=2.0)


@pytest.mark.asyncio
async def test_parquet_replay_run_seek_concurrency_race_does_not_overwrite_seek(tmp_path: Path) -> None:
    import threading
    import duckdb

    idx_dir = tmp_path / "ws_index_price" / "session_date=2026-12-08"
    idx_dir.mkdir(parents=True)
    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT 'SPX' AS ticker, ts AS as_of, 7310.0 AS index_points
            FROM range(TIMESTAMP '2026-12-08 14:30:00', TIMESTAMP '2026-12-08 14:35:00', INTERVAL 1 SECONDS) t(ts)
        ) TO '{(idx_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.close()

    engine = CoreEngine()
    stop_ev = asyncio.Event()
    paused_ev = asyncio.Event()
    speed_ref = {"speed": 60.0}  # 0.25s tick = +15s per step

    with ParquetReplayFeed(tmp_path, engine, session_date="2026-12-08", tickers=("SPX",)) as feed:
        feed.load()
        # Start near 09:33 ET (14:33:00Z), then seek backward to 09:31 ET (14:31:00Z)
        # right after run() schedules a step into asyncio.to_thread.
        feed.seek_et("09:33")

        real_to_thread = asyncio.to_thread
        loop = asyncio.get_running_loop()
        step_entered = asyncio.Event()
        allow_step = threading.Event()
        intercepted = False

        async def _racing_to_thread(fn: object, *args: object, **kwargs: object) -> object:
            nonlocal intercepted
            if not intercepted and getattr(fn, "__name__", "") in (
                "_step_until_collect_signals",
                "_step_delta_collect_signals",
            ):
                intercepted = True

                def _gated() -> object:
                    loop.call_soon_threadsafe(step_entered.set)
                    allow_step.wait(timeout=2.0)
                    return fn(*args, **kwargs)  # type: ignore[misc]

                return await real_to_thread(_gated)
            return await real_to_thread(fn, *args, **kwargs)  # type: ignore[arg-type]

        with patch("core.engine.feeds.asyncio.to_thread", side_effect=_racing_to_thread):
            task = asyncio.create_task(feed.run(stop_ev, speed_ref, paused_ev))
            try:
                await asyncio.wait_for(step_entered.wait(), timeout=2.0)
                # Perform concurrent seek_et("09:31") while run()'s step is already queued
                feed.seek_et("09:31")
                assert feed.cursor_ts == parse_utc_ts("2026-12-08T14:31:00Z")
                # Release queued worker step, pause immediately, and stop
                paused_ev.set()
                allow_step.set()
                await asyncio.sleep(0.1)
                assert feed.cursor_ts is not None
                assert feed.cursor_ts <= parse_utc_ts("2026-12-08T14:31:00Z"), (
                    f"Stale run() step overwrote seek_et rewind: cursor_ts={feed.cursor_ts}"
                )
            finally:
                allow_step.set()
                stop_ev.set()
                await asyncio.wait_for(task, timeout=2.0)


@pytest.mark.asyncio
async def test_relay_live_feed_ws_failure_cancels_pending_boot_task() -> None:
    import gc
    from websockets.exceptions import ConnectionClosed

    boot_started = asyncio.Event()
    hold_boot = asyncio.Event()
    boot_cancelled = False

    class _FailOnRecvWs:
        async def __aenter__(self) -> _FailOnRecvWs:
            return self

        async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
            return None

        async def recv(self) -> str:
            await boot_started.wait()
            raise ConnectionClosed(None, None)

    async def _slow_bootstrap(request: httpx.Request) -> httpx.Response:
        nonlocal boot_cancelled
        if request.url.path.startswith("/bootstrap"):
            boot_started.set()
            try:
                await hold_boot.wait()
            except asyncio.CancelledError:
                boot_cancelled = True
                raise
        return httpx.Response(status_code=200, json={"snapshots": []})

    transport = httpx.MockTransport(_slow_bootstrap)
    real_async_client = httpx.AsyncClient

    def _client_factory(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    engine = CoreEngine()
    feed = RelayLiveFeed(hub_url="ws://127.0.0.1:8765/relay", engine=engine, tickers=("SPX",))
    stop_ev = asyncio.Event()

    captured_boot_tasks: list[asyncio.Task[object]] = []
    real_create_task = asyncio.create_task

    def _spy_create_task(coro: object, *args: object, **kwargs: object) -> asyncio.Task[object]:
        task = real_create_task(coro, *args, **kwargs)  # type: ignore[arg-type]
        if getattr(getattr(coro, "cr_code", None), "co_name", "") == "_fetch_bootstrap_and_snapshots":
            captured_boot_tasks.append(task)
        return task

    with (
        patch("core.engine.feeds.websockets.connect", return_value=_FailOnRecvWs()),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_factory),
        patch("core.engine.feeds.asyncio.create_task", side_effect=_spy_create_task),
    ):
        with pytest.raises(ConnectionClosed):
            await feed._consume_once(stop_ev, None)

    gc.collect()
    assert len(captured_boot_tasks) == 1
    assert captured_boot_tasks[0].done()
    assert captured_boot_tasks[0].cancelled()
    assert boot_cancelled is True


@pytest.mark.asyncio
async def test_relay_live_feed_survives_malformed_json_200_from_bootstrap_and_snapshots() -> None:
    # 1) Non-JSON 200 from /bootstrap falls back cleanly to /snapshots
    async def _bad_boot_good_snap(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/bootstrap"):
            return httpx.Response(
                status_code=200,
                headers={"content-type": "application/json"},
                content=b"{truncated-not-json",
            )
        return httpx.Response(
            status_code=200,
            json={
                "snapshots": [
                    {
                        "seq": 1,
                        "channel": "index_price",
                        "ticker": "SPX",
                        "ts_utc": "2026-12-07T14:30:00Z",
                        "data": {"ticker": "SPX", "index_points": 7305.0, "as_of": "2026-12-07T14:30:00Z"},
                    }
                ]
            },
        )

    ws_frames1: asyncio.Queue[str] = asyncio.Queue()
    await ws_frames1.put(
        json.dumps(
            {
                "seq": 2,
                "channel": "index_price",
                "ticker": "SPX",
                "ts_utc": "2026-12-07T14:31:00Z",
                "data": {"ticker": "SPX", "index_points": 7310.0, "as_of": "2026-12-07T14:31:00Z"},
            }
        )
    )

    real_async_client = httpx.AsyncClient
    t1 = httpx.MockTransport(_bad_boot_good_snap)

    def _cf1(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = t1
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    eng1 = CoreEngine()
    feed1 = RelayLiveFeed(hub_url="ws://127.0.0.1:8765/relay", engine=eng1, tickers=("SPX",))
    got1 = asyncio.Event()

    def _on_upd1(_sigs: list) -> None:
        if eng1.last_applied_seq >= 2:
            got1.set()

    stop1 = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames1)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_cf1),
    ):
        task1 = asyncio.create_task(feed1.run(stop1, on_update=_on_upd1))
        try:
            await asyncio.wait_for(got1.wait(), timeout=2.0)
            assert eng1.get_state("SPX")["spot"] == pytest.approx(7310.0)
        finally:
            stop1.set()
            await asyncio.wait_for(task1, timeout=2.0)

    # 2) Non-dict / non-JSON 200 from both /bootstrap and /snapshots degrades to ('none', None)
    async def _both_bad(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/bootstrap"):
            return httpx.Response(status_code=200, content=b"[1, 2, 3]")
        return httpx.Response(status_code=200, content=b"<html>bad gateway</html>")

    ws_frames2: asyncio.Queue[str] = asyncio.Queue()
    await ws_frames2.put(
        json.dumps(
            {
                "seq": 5,
                "channel": "index_price",
                "ticker": "SPX",
                "ts_utc": "2026-12-07T14:32:00Z",
                "data": {"ticker": "SPX", "index_points": 7325.0, "as_of": "2026-12-07T14:32:00Z"},
            }
        )
    )
    t2 = httpx.MockTransport(_both_bad)

    def _cf2(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = t2
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    eng2 = CoreEngine()
    feed2 = RelayLiveFeed(hub_url="ws://127.0.0.1:8765/relay", engine=eng2, tickers=("SPX",))
    got2 = asyncio.Event()

    def _on_upd2(_sigs: list) -> None:
        if eng2.last_applied_seq >= 5:
            got2.set()

    stop2 = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames2)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_cf2),
    ):
        task2 = asyncio.create_task(feed2.run(stop2, on_update=_on_upd2))
        try:
            await asyncio.wait_for(got2.wait(), timeout=2.0)
            assert eng2.get_state("SPX")["spot"] == pytest.approx(7325.0)
        finally:
            stop2.set()
            await asyncio.wait_for(task2, timeout=2.0)


def test_relay_live_feed_default_channels_exclude_option_quotes() -> None:
    """RelayLiveFeed must subscribe with an explicit channel whitelist excluding option_quotes."""
    from urllib.parse import parse_qs, urlsplit

    from core.engine.feeds import DEFAULT_LIVE_CHANNELS

    eng = CoreEngine()
    feed = RelayLiveFeed("ws://127.0.0.1:8765/relay", eng, tickers=("SPX", "SPY"))
    q = parse_qs(urlsplit(feed.ws_url).query)
    assert q["tickers"] == ["SPX,SPY"]
    subscribed_channels = set(q["channels"][0].split(","))
    assert subscribed_channels == set(DEFAULT_LIVE_CHANNELS)
    assert "index_price" in subscribed_channels
    assert "stock_trades" in subscribed_channels
    assert "option_quotes" not in subscribed_channels

    # Explicit channels query param on hub_url must be preserved verbatim
    custom = RelayLiveFeed(
        "ws://127.0.0.1:8765/relay?channels=index_price,flow",
        eng,
        tickers=("SPX",),
    )
    q_custom = parse_qs(urlsplit(custom.ws_url).query)
    assert q_custom["channels"] == ["index_price,flow"]


@pytest.mark.asyncio
async def test_relay_live_feed_refreshes_capabilities_updates_freshness_threshold() -> None:
    """Periodic /capabilities refresh must update GreekSurfaceEngine threshold when burst ends."""
    caps_calls = 0

    async def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal caps_calls
        if request.url.path == "/capabilities":
            caps_calls += 1
            interval = 120 if caps_calls == 1 else 900
            return httpx.Response(
                status_code=200,
                json={
                    "session_date": "2026-12-17",
                    "pro_plus": {
                        "active_heatmap_gex_interval_sec": interval,
                        "channels": {"dealer_heatmap_live_gex": "active"},
                    },
                    "ts_utc": f"2026-12-17T15:55:0{min(caps_calls, 9)}Z",
                },
            )
        if request.url.path.startswith("/bootstrap"):
            return httpx.Response(status_code=200, json={"enabled": False})
        if request.url.path == "/snapshots":
            return httpx.Response(status_code=200, json={"snapshots": []})
        return httpx.Response(status_code=404, json={"error": "not_found"})

    ws_frames: asyncio.Queue[str] = asyncio.Queue()
    await ws_frames.put(
        json.dumps(
            {
                "seq": 1,
                "channel": "dealer_heatmap_live_gex",
                "ticker": "SPX",
                "ts_utc": "2026-12-17T15:46:30Z",
                "data": {
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "ticker": "SPX",
                        "generated_at": "2026-12-17T15:46:30Z",
                        "source_at": "2026-12-17T15:46:30Z",
                        "spot_usd": 7075.0,
                        "expirations": ["2026-12-17"],
                        "strikes_usd": [[7065.0, 7075.0, 7085.0]],
                        "net_usd": [[-50_000_000.0, 30_000_000.0, 80_000_000.0]],
                    },
                },
            }
        )
    )
    await ws_frames.put(
        json.dumps(
            {
                "seq": 2,
                "channel": "index_price",
                "ticker": "SPX",
                "ts_utc": "2026-12-17T15:55:00Z",
                "data": {
                    "ticker": "SPX",
                    "index_points": 7076.0,
                    "as_of": "2026-12-17T15:55:00Z",
                },
            }
        )
    )

    real_async_client = httpx.AsyncClient
    transport = httpx.MockTransport(_handler)

    def _client_factory(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    eng = CoreEngine()
    feed = RelayLiveFeed(
        "ws://127.0.0.1:8765/relay",
        eng,
        tickers=("SPX",),
        capabilities_refresh_sec=0.05,
    )
    updated_after_refresh = asyncio.Event()

    def _on_upd(_sigs: list) -> None:
        if eng.last_applied_seq >= 2:
            ov = eng.greek_surface.get_realtime_overlay("SPX", slot="0dte")
            if ov["freshness"]["threshold_sec"] == pytest.approx(1800.0):
                updated_after_refresh.set()

    stop = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_factory),
    ):
        task = asyncio.create_task(feed.run(stop, on_update=_on_upd))
        try:
            await asyncio.wait_for(updated_after_refresh.wait(), timeout=2.0)
            ov = eng.greek_surface.get_realtime_overlay("SPX", slot="0dte")
            assert ov["freshness"]["threshold_sec"] == pytest.approx(1800.0)
            assert ov["freshness"]["is_stale"] is False
            assert caps_calls >= 2
        finally:
            stop.set()
            await asyncio.wait_for(task, timeout=2.0)

