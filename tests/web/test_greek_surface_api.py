"""Integration tests for CoreEngine GreekSurface wiring, /today intraday catchup, and FastAPI HTTP/WS routes."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
import httpx
import pytest

from core.engine.feeds import RelayLiveFeed
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope
from web.server import WarRoomController, create_app


def _seed_spx_surface_events(engine: CoreEngine) -> None:
    t0 = datetime(2026, 12, 14, 14, 30, 0, tzinfo=timezone.utc)  # 09:30 ET
    chain_payload = {
        "ticker": "SPX",
        "expiration": "2026-12-14",
        "snapshot_at": "2026-12-14T14:30:05Z",
        "underlying_price_usd": 7000.0,
        "contracts": [
            {"contract_symbol": "SPXW261214C07000000", "strike_usd": 7000.0, "right": "C", "bid_usd": 18.0, "ask_usd": 18.6, "implied_vol_pct": 0.16, "open_interest": 5000, "delta": 0.51, "gamma": 0.015},
            {"contract_symbol": "SPXW261214P07000000", "strike_usd": 7000.0, "right": "P", "bid_usd": 17.6, "ask_usd": 18.2, "implied_vol_pct": 0.16, "open_interest": 5000, "delta": -0.49, "gamma": 0.015},
            {"contract_symbol": "SPXW261214C07020000", "strike_usd": 7020.0, "right": "C", "bid_usd": 9.0, "ask_usd": 9.4, "implied_vol_pct": 0.15, "open_interest": 4000, "delta": 0.30, "gamma": 0.011},
            {"contract_symbol": "SPXW261214P06980000", "strike_usd": 6980.0, "right": "P", "bid_usd": 9.5, "ask_usd": 10.0, "implied_vol_pct": 0.17, "open_interest": 4200, "delta": -0.32, "gamma": 0.011},
        ],
    }
    engine.on_event(EventEnvelope(seq=1, channel="chain_snapshot", ticker="SPX", ts_utc=t0 + timedelta(seconds=5), data=chain_payload))

    hm_payload = {
        "_polled_at": "2026-12-14T14:30:10Z",
        "ticker": "SPX",
        "metric": "gex",
        "data": {
            "ticker": "SPX",
            "spot_usd": 7000.0,
            "generated_at": "2026-12-14T14:30:08Z",
            "source_at": "2026-12-14T14:30:06Z",
            "expirations": ["2026-12-14", "2026-12-15"],
            "strikes_usd": [[6980.0, 7000.0, 7020.0], [6990.0, 7010.0, 7040.0]],
            "net_usd": [[-120_000_000.0, 60_000_000.0, 180_000_000.0], [-90_000_000.0, 50_000_000.0, 140_000_000.0]],
        },
    }
    engine.on_event(EventEnvelope(seq=2, channel="dealer_heatmap_live_gex", ticker="SPX", ts_utc=t0 + timedelta(seconds=10), data=hm_payload))

    for m in range(1, 5):
        engine.on_event(
            EventEnvelope(
                seq=2 + m,
                channel="index_price",
                ticker="SPX",
                ts_utc=t0 + timedelta(minutes=m, seconds=5),
                data={"ticker": "SPX", "price": 7000.0 + m * 1.5},
            )
        )


def _make_app(tmp_path: Path):
    app = create_app(
        archive_root=tmp_path / "archive",
        hub_url="",
        auto_start=False,
        static_dir=Path("web/static"),
        dev_map_path=tmp_path / "dev_map.html",
    )
    _seed_spx_surface_events(app.state.controller.engine)
    return app


def test_default_state_excludes_greek_surface_zero_regression(tmp_path: Path) -> None:
    app = _make_app(tmp_path)

    with TestClient(app) as client:
        r_default = client.get("/api/state?ticker=SPX")
        assert r_default.status_code == 200
        body_default = r_default.json()
        assert "greek_surface" not in body_default["overlays"]
        assert set(body_default["overlays"].keys()) == {
            "gex_walls",
            "em_bands",
            "vwap",
            "cp_net_flow",
            "right_profile",
            "darkpool_levels",
        }

        r_gs = client.get("/api/state?ticker=SPX&include_greek_surface=true")
        assert r_gs.status_code == 200
        gs = r_gs.json()["overlays"]["greek_surface"]
        assert gs["active"] is True
        assert gs["slot"] == "0dte"
        assert gs["available_slots"] == {"0dte": "2026-12-14", "next": "2026-12-15"}
        assert "hedging_hud" in gs and "freshness" in gs
        assert gs["vanna_flip_px"] is not None

        # Non-SPX ticker cleanly returns inactive greek_surface overlay
        r_tsla = client.get("/api/state?ticker=TSLA&include_greek_surface=true")
        assert r_tsla.status_code == 200
        assert r_tsla.json()["overlays"]["greek_surface"]["active"] is False


def test_matrix_endpoint_and_ws_subscribe_slot_switch(tmp_path: Path) -> None:
    app = _make_app(tmp_path)

    with TestClient(app) as client:
        r_m0 = client.get("/api/greek-surface/matrix?ticker=SPX&slot=0dte")
        assert r_m0.status_code == 200
        m0 = r_m0.json()
        assert m0["slot"] == "0dte"
        assert m0["expiration"] == "2026-12-14"
        assert len(m0["col_times_sec"]) == 4
        assert len(m0["gex_cols_musd"]) == 4

        r_mn = client.get("/api/greek-surface/matrix?ticker=SPX&slot=next")
        assert r_mn.status_code == 200
        mn = r_mn.json()
        assert mn["slot"] == "next"
        assert mn["expiration"] == "2026-12-15"
        assert m0["gex_cols_musd"][0] != mn["gex_cols_musd"][0]

        with client.websocket_connect("/ws/stream?ticker=SPX") as ws:
            init_msg = ws.receive_json()
            assert "greek_surface" not in init_msg["payload"]["overlays"]

            ws.send_json({"type": "subscribe", "include_greek_surface": True, "greek_slot": "next"})
            sub_msg = ws.receive_json()
            gs_next = sub_msg["payload"]["overlays"]["greek_surface"]
            assert gs_next["active"] is True
            assert gs_next["slot"] == "next"
            assert gs_next["iv_source"] == "0dte_skew_proxy"


@pytest.mark.asyncio
async def test_same_day_bootstrap_reconnect_preserves_frozen_columns_and_today_catchup() -> None:
    engine = CoreEngine()
    feed = RelayLiveFeed("ws://127.0.0.1:8765/relay", engine=engine)

    # Simulate /today JSONL lines recorded on Dell from 09:30 to 09:40 ET
    hm_lines = []
    for idx, minute in enumerate((30, 35, 40)):
        hm_lines.append(
            json.dumps(
                {
                    "_polled_at": f"2026-12-14T14:{minute:02d}:05Z",
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "ticker": "SPX",
                        "spot_usd": 7000.0 + idx * 2.0,
                        "generated_at": f"2026-12-14T14:{minute:02d}:03Z",
                        "source_at": f"2026-12-14T14:{minute:02d}:02Z",
                        "expirations": ["2026-12-14", "2026-12-15"],
                        "strikes_usd": [[6990.0, 7000.0, 7015.0], [7000.0, 7020.0]],
                        "net_usd": [[-90e6, 50e6, 130e6], [-60e6, 110e6]],
                    },
                }
            )
        )
    chain_line = json.dumps(
        {
            "_polled_at": "2026-12-14T14:30:04Z",
            "ticker": "SPX",
            "data": {
                "ticker": "SPX",
                "expiration": "2026-12-14",
                "snapshot_at": "2026-12-14T14:30:03Z",
                "underlying_price_usd": 7000.0,
                "contracts": [
                    {"contract_symbol": "SPXW261214C07000000", "strike_usd": 7000.0, "right": "C", "bid_usd": 16.0, "ask_usd": 16.4, "implied_vol_pct": 0.15},
                    {"contract_symbol": "SPXW261214P07000000", "strike_usd": 7000.0, "right": "P", "bid_usd": 15.8, "ask_usd": 16.2, "implied_vol_pct": 0.15},
                ],
            },
        }
    )

    async def _mock_get(url: str, **kwargs):
        req = httpx.Request("GET", f"http://127.0.0.1:8765{url}")
        if "rest_chain_snapshot" in url:
            return httpx.Response(200, text=chain_line + "\n", request=req)
        if "rest_dealer_heatmap_live_gex" in url:
            return httpx.Response(200, text="\n".join(hm_lines) + "\n", request=req)
        return httpx.Response(404, text="", request=req)

    dummy_client = AsyncMock()
    dummy_client.get = AsyncMock(side_effect=_mock_get)

    boot_payload = {
        "ticker": "SPX",
        "session_date": "2026-12-14",
        "last_seq": 100,
        "ts_utc": "2026-12-14T14:42:10Z",
        "latest_chain_snapshot": json.loads(chain_line)["data"],
        "latest_heatmap": {
            "ticker": "SPX",
            "spot_usd": 7004.0,
            "generated_at": "2026-12-14T14:40:00Z",
            "expirations": ["2026-12-14"],
            "cells": [{"strike_usd": 7000.0, "expiration": "2026-12-14", "net_dealer_gex_usd": 50e6}],
        },
        "bars_1m": [
            {
                "bar_start_utc": f"2026-12-14T14:{30 + m:02d}:00Z",
                "bar_end_utc": f"2026-12-14T14:{31 + m:02d}:00Z",
                "open": 7000.0 + m,
                "high": 7001.0 + m,
                "low": 6999.0 + m,
                "close": 7000.5 + m,
                "volume": 0,
            }
            for m in range(13)
        ],
    }
    engine.hydrate_from_bootstrap(boot_payload)
    await feed._catchup_today_greek_surface(dummy_client, "2026-12-14")

    mat_before = engine.greek_surface.get_matrix_payload("SPX", slot="0dte")
    # Even when bootstrap contains latest_heatmap at 14:40, cold-start /today catchup MUST reconstruct 14:30..14:41 columns!
    assert len(mat_before["col_times_sec"]) >= 10
    assert mat_before["col_times_sec"][0] == int(datetime(2026, 12, 14, 14, 30, 0, tzinfo=timezone.utc).timestamp())
    assert len(mat_before["col_times_sec"]) == len(set(mat_before["col_times_sec"]))

    # Inject live 0DTE flow print using real Nightwatch "at_ask" side -> must adjust 0DTE live GEX!
    gex_before_flow = engine.greek_surface._tickers["SPX"].positions.effective_strikes(
        "0dte",
        engine.greek_surface._tickers["SPX"].latest_vol,
        datetime(2026, 12, 14, 14, 42, 30, tzinfo=timezone.utc),
    )[1][7000.0].gex_1pct_usd
    engine.on_event(
        EventEnvelope(
            seq=105,
            channel="flow",
            ticker="SPX",
            ts_utc=datetime(2026, 12, 14, 14, 42, 30, tzinfo=timezone.utc),
            data={
                "ticker": "SPX",
                "kind": "order",
                "side": "at_ask",
                "min_dte": 0,
                "min_strike_usd": 7000.0,
                "max_strike_usd": 7000.0,
                "contracts": 300,
                "premium_usd": 180_000.0,
                "aggregate_id": "agg_live_105",
                "underlying_price_usd": 7012.0,
            },
        )
    )
    gex_after_flow = engine.greek_surface._tickers["SPX"].positions.effective_strikes(
        "0dte",
        engine.greek_surface._tickers["SPX"].latest_vol,
        datetime(2026, 12, 14, 14, 42, 30, tzinfo=timezone.utc),
    )[1][7000.0].gex_1pct_usd
    assert gex_after_flow < gex_before_flow  # Customer bought at_ask -> dealer shorter gamma!

    # Simulate transient WS reconnect on the SAME session_date 2 minutes later:
    # Reconnect must preserve monotonic vol_history AND must NOT wipe live flow deltas when re-reading old 14:40 /today anchors!
    boot_reconnect = dict(boot_payload, last_seq=120, ts_utc="2026-12-14T14:44:10Z")
    engine.hydrate_from_bootstrap(boot_reconnect)
    await feed._catchup_today_greek_surface(dummy_client, "2026-12-14")

    vol_ts_list = [v.as_of_utc for v in engine.greek_surface._tickers["SPX"].vol_history]
    assert vol_ts_list == sorted(vol_ts_list)
    gex_post_reconnect = engine.greek_surface._tickers["SPX"].positions.effective_strikes(
        "0dte",
        engine.greek_surface._tickers["SPX"].latest_vol,
        datetime(2026, 12, 14, 14, 42, 30, tzinfo=timezone.utc),
    )[1][7000.0].gex_1pct_usd
    assert gex_post_reconnect == pytest.approx(gex_after_flow)

    mat_after = engine.greek_surface.get_matrix_payload("SPX", slot="0dte")
    assert mat_after["col_times_sec"][: len(mat_before["col_times_sec"])] == mat_before["col_times_sec"]
    assert len(mat_after["col_times_sec"]) == len(set(mat_after["col_times_sec"]))


def test_static_greek_surface_modules_served_and_html_hooks_present(tmp_path: Path) -> None:
    app = _make_app(tmp_path)
    with TestClient(app) as client:
        r_idx = client.get("/")
        assert r_idx.status_code == 200
        assert 'id="greek-slot-switch"' in r_idx.text
        assert 'id="hedging-hud-panel"' in r_idx.text

        r_gs = client.get("/static/js/primitives/gamma_surface.js")
        assert r_gs.status_code == 200
        assert "export class GammaSurfacePrimitive" in r_gs.text
        assert "logicalToCoordinate" in r_gs.text

        r_vf = client.get("/static/js/primitives/vanna_flip_line.js")
        assert r_vf.status_code == 200
        assert "export class VannaFlipLinePrimitive" in r_vf.text
        assert "净VEX变号参考线" in r_vf.text
        assert "resolveTimeCoordinate" in r_vf.text

        r_cex = client.get("/static/js/primitives/cex_overlay.js")
        assert r_cex.status_code == 200
        assert "export class CexOverlayPrimitive" in r_cex.text
        assert "估算值" in r_cex.text

        r_hud = client.get("/static/js/components/hedging_hud.js")
        assert r_hud.status_code == 200
        assert "export class HedgingHudComponent" in r_hud.text
        assert "底仓数据延迟" in r_hud.text


def test_ws_delta_omits_unchanged_latest_frozen_col(tmp_path: Path) -> None:
    from web.server import WarRoomController, _WsClient

    ctrl = WarRoomController(
        archive_root=tmp_path / "archive",
        dev_map_path=tmp_path / "dev_map.html",
        static_dir=Path("web/static"),
        hub_url="http://127.0.0.1:8765",
    )
    client = _WsClient(
        websocket=None,  # type: ignore[arg-type]
        ticker="SPX",
        tf_min=1,
        flow_win_min=10,
        delta_win_min=None,
        include_greek_surface=True,
        greek_slot="0dte",
    )
    base_state = {
        "overlays": {
            "greek_surface": {
                "active": True,
                "slot": "0dte",
                "latest_frozen_col": {"col_seq": 7, "col_time_sec": 1765724400, "values_musd": [1.0]},
                "live_col": {"col_seq": 7, "col_time_sec": 1765724460, "values_musd": [1.2]},
            }
        }
    }

    s1 = ctrl._prepare_client_state(client, base_state)
    assert s1["overlays"]["greek_surface"]["latest_frozen_col"]["col_seq"] == 7

    # Same col_seq -> omitted on second push, without mutating base_state
    s2 = ctrl._prepare_client_state(client, base_state)
    assert s2["overlays"]["greek_surface"]["latest_frozen_col"] is None
    assert base_state["overlays"]["greek_surface"]["latest_frozen_col"] is not None

    # Advancing col_seq -> included again
    base_state2 = {
        "overlays": {
            "greek_surface": {
                "active": True,
                "slot": "0dte",
                "latest_frozen_col": {"col_seq": 8, "col_time_sec": 1765724460, "values_musd": [1.3]},
                "live_col": {"col_seq": 8, "col_time_sec": 1765724520, "values_musd": [1.4]},
            }
        }
    }
    s3 = ctrl._prepare_client_state(client, base_state2)
    assert s3["overlays"]["greek_surface"]["latest_frozen_col"]["col_seq"] == 8
