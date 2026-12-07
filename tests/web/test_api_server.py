from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from core.engine.feeds import ParquetReplayFeed
from core.engine.schemas import SignalEvent
from web.server import create_app


def _write_synthetic_session(archive_root: Path, session_date: str = "2026-12-08") -> None:
    idx_dir = archive_root / "ws_index_price" / f"session_date={session_date}"
    idx_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT
                'SPX' AS ticker,
                ts AS as_of,
                7300.0 + (EPOCH(ts) - EPOCH(TIMESTAMP '{session_date} 14:30:00')) * 0.05 AS index_points
            FROM range(
                TIMESTAMP '{session_date} 14:30:00',
                TIMESTAMP '{session_date} 14:36:00',
                INTERVAL 5 SECONDS
            ) t(ts)
        ) TO '{(idx_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.close()


def test_api_sessions_state_playback_and_ws_stream() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-04",
        initial_speed=10.0,
        auto_start=False,
    )
    with TestClient(app) as client:
        r_sess = client.get("/api/sessions")
        assert r_sess.status_code == 200
        assert any(s["session_date"] == "2026-12-04" for s in r_sess.json()["sessions"])

        r_seek = client.post(
            "/api/playback",
            json={
                "mode": "replay",
                "session_date": "2026-12-04",
                "seek_et": "10:40",
                "paused": True,
            },
        )
        assert r_seek.status_code == 200

        for tf in (1, 2, 3, 5, 10, 15):
            r_st = client.get(
                f"/api/state?ticker=SPX&tf_min={tf}&flow_win=10&delta_win=session"
            )
            assert r_st.status_code == 200
            body = r_st.json()
            assert body["ticker"] == "SPX" and body["tf_min"] == tf
            assert len(body["candles"]) > 0
            assert "overlays" in body and "cp_net_flow" in body["overlays"]
            assert isinstance(body["clock_epoch_ms"], int)
            assert isinstance(body["bar_end_epoch_ms"], int)
            assert isinstance(body["clock_utc"], str)
            assert isinstance(body["bar_end_utc"], str)

        with client.websocket_connect("/ws/stream?ticker=SPX&tf_min=3&flow_win=10") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "state"
            assert hello["payload"]["tf_min"] == 3
            assert isinstance(hello["payload"]["clock_epoch_ms"], int)
            ws.send_json(
                {
                    "type": "subscribe",
                    "ticker": "SPX",
                    "tf_min": 5,
                    "flow_win": "all",
                    "delta_win": 15,
                }
            )
            updated = ws.receive_json()
            assert updated["type"] == "state"
            assert updated["payload"]["tf_min"] == 5
            assert updated["payload"]["flow_win_min"] is None
            assert updated["payload"]["delta_win_min"] == 15


def test_dev_map_and_root_endpoints(tmp_path: Path) -> None:
    archive = tmp_path / "data_lake" / "archive"
    archive.mkdir(parents=True)
    missing_static = tmp_path / "missing_static"
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        auto_start=False,
        static_dir=missing_static,
    )
    with TestClient(app) as client:
        # Missing dev_map.html -> 404 JSON
        r_missing_map = client.get("/dev-map")
        assert r_missing_map.status_code == 404

        # Missing static index.html -> clean 404 JSON
        r_root = client.get("/")
        assert r_root.status_code == 404

        # Write dev_map.html next to archive_root -> 200 HTML
        dev_map = tmp_path / "data_lake" / "dev_map.html"
        dev_map.write_text("<html><body>Dev Map</body></html>", encoding="utf-8")
        r_map = client.get("/dev-map")
        assert r_map.status_code == 200
        assert "Dev Map" in r_map.text


def test_state_and_playback_validation(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        assert client.get("/api/state?tf_min=1&flow_win=all&delta_win=session").status_code == 200
        assert client.get("/api/state?tf_min=60&flow_win=390&delta_win=390").status_code == 200

        # Invalid tf_min / flow_win / delta_win
        assert client.get("/api/state?tf_min=0").status_code == 422
        assert client.get("/api/state?tf_min=61").status_code == 422
        assert client.get("/api/state?flow_win=0").status_code == 422
        assert client.get("/api/state?flow_win=391").status_code == 422
        assert client.get("/api/state?flow_win=bad").status_code == 422
        assert client.get("/api/state?delta_win=0").status_code == 422
        assert client.get("/api/state?delta_win=391").status_code == 422
        assert client.get("/api/state?delta_win=bad").status_code == 422

        # Unknown session_date -> 404
        r_404 = client.post(
            "/api/playback",
            json={"mode": "replay", "session_date": "2099-01-01"},
        )
        assert r_404.status_code == 404

        # Seek in live mode -> 422
        async def _noop_run(self: object, stop_event: asyncio.Event, on_update: object = None) -> None:
            await stop_event.wait()

        with patch("web.server.RelayLiveFeed.run", new=_noop_run):
            r_live = client.post("/api/playback", json={"mode": "live"})
            assert r_live.status_code == 200
            assert r_live.json()["mode"] == "live"
            r_bad_seek = client.post("/api/playback", json={"seek_et": "10:00"})
            assert r_bad_seek.status_code == 422

            # Switch back to replay and seek
            r_back = client.post(
                "/api/playback",
                json={
                    "mode": "replay",
                    "session_date": "2026-12-08",
                    "seek_et": "09:33",
                    "paused": True,
                    "speed": 60.0,
                },
            )
            assert r_back.status_code == 200
            st = client.get("/api/state?ticker=SPX&tf_min=1").json()
            assert len(st["candles"]) >= 3


def test_ws_coalescing_4hz_and_immediate_structural_shift(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        controller = app.state.controller
        client.post(
            "/api/playback",
            json={
                "mode": "replay",
                "session_date": "2026-12-08",
                "seek_et": "09:32",
                "paused": True,
            },
        )
        with client.websocket_connect("/ws/stream?ticker=SPX&tf_min=1") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "state"

            shift = SignalEvent(
                event_id="shift-1",
                event_type="STRUCTURAL_SHIFT",
                ticker="SPX",
                ts_utc=datetime(2026, 12, 8, 14, 32, 0, tzinfo=timezone.utc),
                severity="warning",
                title="SPX Call Wall +25pt",
                detail="7300 -> 7325",
                metadata={"curr_call_wall": 7325.0},
            )

            # Burst 25 rapid updates inside ~30ms + 1 STRUCTURAL_SHIFT
            async def _burst() -> None:
                await controller._on_feed_update([shift])
                for _ in range(25):
                    await controller._on_feed_update([])
                    await asyncio.sleep(0.001)

            client.portal.call(_burst)  # type: ignore[attr-defined]

            # Must receive immediate STRUCTURAL_SHIFT signal + coalesced state (far fewer than 25 frames)
            received: list[dict] = []
            deadline = time.monotonic() + 0.6
            # Receive initial signal + coalesced state
            first = ws.receive_json()
            received.append(first)
            second = ws.receive_json()
            received.append(second)

            # Wait past one 250ms window and verify no flood of 25 frames occurred
            time.sleep(0.35)
            # Trigger one ping to flush any queued frames up to this moment
            ws.send_json({"type": "ping"})
            while time.monotonic() < deadline:
                msg = ws.receive_json()
                received.append(msg)
                if msg.get("type") == "pong":
                    break

            signals = [m for m in received if m.get("type") == "signal"]
            states = [m for m in received if m.get("type") == "state"]
            assert len(signals) == 1
            assert signals[0]["payload"]["event_type"] == "STRUCTURAL_SHIFT"
            assert signals[0]["payload"]["event_id"] == "shift-1"
            assert 1 <= len(states) <= 3


def test_auto_start_replay_pause_resume_static_and_ws_errors(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    static_dir = tmp_path / "static"
    (static_dir / "css").mkdir(parents=True)
    (static_dir / "index.html").write_text("<html><body>War Room</body></html>", encoding="utf-8")
    (static_dir / "css" / "app.css").write_text("body { color: #fff; }", encoding="utf-8")

    # auto_start=True with initial_date=None discovers latest session automatically
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date=None,
        initial_speed=60.0,
        auto_start=True,
        static_dir=static_dir,
    )
    with TestClient(app) as client:
        r_idx = client.get("/")
        assert r_idx.status_code == 200
        assert "War Room" in r_idx.text

        r_css = client.get("/static/css/app.css")
        assert r_css.status_code == 200
        assert "color" in r_css.text

        # Wait briefly for auto-started replay to process events
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            st = client.get("/api/state?ticker=SPX&tf_min=1").json()
            if st["playback"]["events_processed"] > 0:
                break
            time.sleep(0.05)
        assert st["playback"]["mode"] == "replay"
        assert st["playback"]["session_date"] == "2026-12-08"
        assert st["playback"]["events_processed"] > 0
        assert st["quality"] is not None

        # Pause, verify status, resume
        r_pause = client.post("/api/playback", json={"paused": True, "speed": 30.0})
        assert r_pause.status_code == 200
        assert r_pause.json()["paused"] is True
        assert r_pause.json()["speed"] == pytest.approx(30.0)

        r_resume = client.post("/api/playback", json={"paused": False})
        assert r_resume.status_code == 200
        assert r_resume.json()["paused"] is False

        # WS invalid subscribe returns error without closing socket, then valid subscribe works
        with client.websocket_connect("/ws/stream?ticker=SPX&tf_min=1") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "state"
            ws.send_json({"type": "subscribe", "tf_min": 99})
            err = ws.receive_json()
            assert err["type"] == "error"
            ws.send_json({"type": "subscribe", "tf_min": 10, "delta_win": "session"})
            ok = ws.receive_json()
            assert ok["type"] == "state"
            assert ok["payload"]["tf_min"] == 10
            assert ok["payload"]["delta_win_min"] is None


def test_web_main_cli_invokes_uvicorn(tmp_path: Path) -> None:
    from web.main import main

    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, host: str, port: int, log_level: str) -> None:
        captured["app"] = app
        captured["host"] = host
        captured["port"] = port
        captured["log_level"] = log_level

    with patch("web.main.uvicorn.run", side_effect=_fake_uvicorn_run):
        rc = main(
            [
                "--mode",
                "replay",
                "--date",
                "2026-12-08",
                "--speed",
                "10",
                "--port",
                "8123",
                "--archive-root",
                str(archive),
            ]
        )
    assert rc == 0
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == 8123
    assert captured["log_level"] == "info"
    ctrl = captured["app"].state.controller  # type: ignore[attr-defined]
    assert ctrl.session_date == "2026-12-08"
    assert ctrl.speed_ref["speed"] == pytest.approx(10.0)


def test_synthetic_sessions_single_duckdb_connection_and_live_seek_switch(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    _write_synthetic_session(archive, "2026-12-09")

    real_connect = duckdb.connect
    connect_calls = 0

    def _counting_connect(*args: object, **kwargs: object) -> duckdb.DuckDBPyConnection:
        nonlocal connect_calls
        connect_calls += 1
        return real_connect(*args, **kwargs)  # type: ignore[arg-type]

    with patch("web.server.duckdb.connect", side_effect=_counting_connect):
        app = create_app(
            archive_root=archive,
            initial_mode="replay",
            initial_date="2026-12-08",
            initial_speed=60.0,
            auto_start=False,
        )
        with TestClient(app) as client:
            controller = app.state.controller
            r_sess = client.get("/api/sessions")
            assert r_sess.status_code == 200
            dates = [s["session_date"] for s in r_sess.json()["sessions"]]
            assert dates == ["2026-12-08", "2026-12-09"]

            # Start active (unpaused) replay on 2026-12-08
            r_play = client.post(
                "/api/playback",
                json={"mode": "replay", "session_date": "2026-12-08", "paused": False, "speed": 60.0},
            )
            assert r_play.status_code == 200

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                st = client.get("/api/state?ticker=SPX&tf_min=1").json()
                if st["playback"]["events_processed"] > 0:
                    break
                time.sleep(0.05)
            assert st["playback"]["events_processed"] > 0

            # Query /api/sessions while replay feed is actively running
            r_sess2 = client.get("/api/sessions")
            assert r_sess2.status_code == 200
            assert len(r_sess2.json()["sessions"]) == 2

            # Seek while replay is actively running (paused=False)
            r_seek = client.post(
                "/api/playback",
                json={"seek_et": "09:32", "paused": False},
            )
            assert r_seek.status_code == 200
            assert r_seek.json()["paused"] is False
            assert r_seek.json()["events_processed"] > 0

            # Switch session while replay is actively running (paused=False)
            r_switch = client.post(
                "/api/playback",
                json={"mode": "replay", "session_date": "2026-12-09", "seek_et": "09:33", "paused": False},
            )
            assert r_switch.status_code == 200
            assert r_switch.json()["session_date"] == "2026-12-09"
            assert r_switch.json()["paused"] is False

            before_bad = client.get("/api/state?ticker=SPX&tf_min=1").json()
            assert len(before_bad["candles"]) >= 3

            # Invalid seek_et fails 422 without wiping active engine/session state
            r_bad_seek = client.post(
                "/api/playback",
                json={"mode": "replay", "session_date": "2026-12-08", "seek_et": "25:99"},
            )
            assert r_bad_seek.status_code == 422
            after_bad = client.get("/api/state?ticker=SPX&tf_min=1").json()
            assert after_bad["playback"]["session_date"] == "2026-12-09"
            assert len(after_bad["candles"]) >= len(before_bad["candles"])
            assert after_bad["playback"]["events_processed"] >= before_bad["playback"]["events_processed"]

            assert connect_calls == 1
        assert controller._duck_con is None


def test_ws_invalid_handshake_params_and_clean_disconnect(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        controller = app.state.controller
        for bad_query in ("tf_min=99", "flow_win=bad", "delta_win=999"):
            with pytest.raises(WebSocketDisconnect) as exc_info:
                with client.websocket_connect(f"/ws/stream?{bad_query}"):
                    pass
            assert exc_info.value.code == 1008

        with client.websocket_connect("/ws/stream?ticker=SPX&tf_min=1") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "state"
            assert len(controller._clients) == 1

        deadline = time.monotonic() + 1.0
        while controller._clients and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(controller._clients) == 0


def test_startup_and_reload_error_cleanup(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")

    # 1) Startup failure cleans up broadcaster task and DuckDB connection
    app_start_fail = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=True,
    )
    with patch.object(ParquetReplayFeed, "load", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError, match="boom"):
            with TestClient(app_start_fail):
                pass
    ctrl1 = app_start_fail.state.controller
    assert ctrl1._broadcaster_task is None
    assert ctrl1._replay_feed is None
    assert ctrl1._duck_con is None

    # 2) Reload failure closes transient ParquetReplayFeed and leaves _replay_feed as None
    app_reload_fail = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    close_calls = 0
    real_close = ParquetReplayFeed.close

    def _tracked_close(self: ParquetReplayFeed) -> None:
        nonlocal close_calls
        close_calls += 1
        real_close(self)

    with TestClient(app_reload_fail, raise_server_exceptions=False) as client:
        ctrl2 = app_reload_fail.state.controller
        with (
            patch.object(ParquetReplayFeed, "load", side_effect=RuntimeError("reload boom")),
            patch.object(ParquetReplayFeed, "close", new=_tracked_close),
        ):
            r = client.post(
                "/api/playback",
                json={"mode": "replay", "session_date": "2026-12-08", "paused": True},
            )
            assert r.status_code == 500
        assert close_calls == 1
        assert ctrl2._replay_feed is None
    assert ctrl2._duck_con is None


def test_war_room_static_assets_and_index_smoke(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        r_root = client.get("/")
        assert r_root.status_code == 200
        assert "text/html" in r_root.headers.get("content-type", "")
        html = r_root.text
        for ref in (
            "war_room.css",
            "lightweight-charts.standalone.production.js",
            "layer_registry.js",
            "app.js",
        ):
            assert ref in html

        # Vendor bundle must load before module app.js
        assert html.index("lightweight-charts.standalone.production.js") < html.index("app.js")

        assets = [
            ("/static/css/war_room.css", "text/css"),
            ("/static/vendor/lightweight-charts.standalone.production.js", "javascript"),
            ("/static/js/layer_registry.js", "javascript"),
            ("/static/js/primitives/gex_profile.js", "javascript"),
            ("/static/js/primitives/darkpool_levels.js", "javascript"),
            ("/static/js/primitives/bands_vwap.js", "javascript"),
            ("/static/js/components/strike_ladder.js", "javascript"),
            ("/static/js/components/event_log.js", "javascript"),
            ("/static/js/components/flow_tape.js", "javascript"),
            ("/static/js/app.js", "javascript"),
        ]
        for url, expected_ct in assets:
            resp = client.get(url)
            assert resp.status_code == 200, f"Asset {url} returned {resp.status_code}"
            assert len(resp.content) > 0, f"Asset {url} is empty"
            ct = resp.headers.get("content-type", "").lower()
            assert expected_ct in ct, f"Asset {url} unexpected content-type {ct!r}"

        # Verify vendor v5 markers & absence of deprecated v4 series constructors
        vendor_text = client.get("/static/vendor/lightweight-charts.standalone.production.js").text
        assert "5.3.0" in vendor_text
        app_text = client.get("/static/js/app.js").text
        assert "CandlestickSeries" in app_text
        assert "addCandlestickSeries" not in app_text
        assert "addLineSeries" not in app_text


def test_war_room_null_guards_and_layout_regression(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        flow_tape_js = client.get("/static/js/components/flow_tape.js").text
        app_js = client.get("/static/js/app.js").text
        bands_js = client.get("/static/js/primitives/bands_vwap.js").text
        gex_js = client.get("/static/js/primitives/gex_profile.js").text
        css_text = client.get("/static/css/war_room.css").text

        # Item 1: flow_tape.js guards strike_usd against null/<=0 before numeric rendering
        assert "w.strike_usd !== null &&" in flow_tape_js
        assert "Number.isFinite(strikeNum) && strikeNum > 0" in flow_tape_js

        # Item 2: app.js and bands_vwap.js use strict null/boolean-safe numeric coercions
        assert "function toFinitePos(val)" in app_js
        assert "serverClockEpochMs: toFinitePos(state.clock_epoch_ms)" in app_js
        assert "barEndEpochMs: toFinitePos(state.bar_end_epoch_ms)" in app_js
        assert "const spot = toFinitePos(state.spot);" in app_js
        assert "rawV === null" in bands_js

        # Items 3, 4, 5, 6: layout spacing, label collision avoidance, bottom margins, and header wrapping
        assert "calc(100% - 285px)" in css_text
        assert "white-space: nowrap;" in css_text
        assert ".tape-header" in css_text
        assert "resolvePillY(" in gex_js
        assert "scaleMargins: { top: 0.18, bottom: 0.2 }" in app_js


def test_war_room_seek_resets_event_log_and_non_spx_ui_guards(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    _write_synthetic_session(archive, "2026-12-08")
    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date="2026-12-08",
        auto_start=False,
    )
    with TestClient(app) as client:
        app_js = client.get("/static/js/app.js").text
        flow_tape_js = client.get("/static/js/components/flow_tape.js").text
        strike_ladder_js = client.get("/static/js/components/strike_ladder.js").text

        # Rewinding replay via triggerSeek must reset eventLog tracking before _postPlayback
        seek_start = app_js.index("const triggerSeek =")
        seek_end = app_js.index("this.el.btnSeekEt.addEventListener", seek_start)
        seek_block = app_js[seek_start:seek_end]
        assert "this.eventLog.resetTracking()" in seek_block
        assert seek_block.index("this.eventLog.resetTracking()") < seek_block.index(
            "this._postPlayback("
        )

        # Countdown loop caches last rendered state to skip redundant Canvas2D repaints
        cd_start = app_js.index("_updateCountdownDisplay() {")
        cd_block = app_js[cd_start:]
        assert "this._lastCountdownState" in cd_block
        assert "last.countdownText === nextText" in cd_block

        # Non-SPX tickers show '--' for SPX-only bias metrics and flow-tape badge
        bias_start = app_js.index("_updateBiasChart(state, cleanCandles) {")
        bias_end = app_js.index("_updateHud(state, cleanCandles) {", bias_start)
        bias_block = app_js[bias_start:bias_end]
        assert 'const isSpx = (state.ticker || "SPX") === "SPX";' in bias_block
        assert "isSpx ? toFiniteNum(latestCp.net_bias) : null" in bias_block
        assert "isSpx ? toFiniteNum(latestCp.bar_net) : null" in bias_block
        assert 'this._countBadge.textContent = "--";' in flow_tape_js

        # Strike ladder omits redundant +/- in dSub alongside signed fmtCompactUsd
        assert 'dSub.textContent = "";' in strike_ladder_js

        # Left Y-axis C/P net scaling is locked to combined range and ±1σ cone renders as subtle background
        bands_js = client.get("/static/js/primitives/bands_vwap.js").text
        assert "_combinedCpAutoscaleInfo" in bands_js
        assert "autoscaleInfoProvider: cpAutoscale" in bands_js
        assert "class EmConeFillPrimitive" in bands_js
        assert "this.coneFillPrimitive = new EmConeFillPrimitive()" in bands_js
        assert "rgba(88, 130, 195, 0.055)" in bands_js

        # Replay scrubber & speed-scaled step-forward controls exist in HTML & JS
        html = client.get("/").text
        assert 'id="replay-scrubber"' in html
        assert 'id="btn-step-forward"' in html
        assert "step_sec" in app_js


def test_replay_premarket_auto_skip_and_step_forward_api(tmp_path: Path) -> None:
    """Archives starting pre-market skip to 09:30 ET; step_sec pauses & advances deterministically."""
    archive = tmp_path / "archive"
    session_date = "2026-12-09"
    # Pre-market SPY trade at 09:05 ET (14:05Z) + RTH SPX ticks from 09:30:05 ET (14:30:05Z)
    idx_dir = archive / "ws_index_price" / f"session_date={session_date}"
    idx_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('SPX', TIMESTAMP '2026-12-09 14:30:05', 7250.0, TIMESTAMP '2026-12-09 14:30:05', DATE '{session_date}'),
                    ('SPX', TIMESTAMP '2026-12-09 14:30:15', 7251.5, TIMESTAMP '2026-12-09 14:30:15', DATE '{session_date}'),
                    ('SPX', TIMESTAMP '2026-12-09 14:30:45', 7253.0, TIMESTAMP '2026-12-09 14:30:45', DATE '{session_date}')
                ) AS t(ticker, as_of, index_points, _received_at, session_date)
            ) TO '{(idx_dir / 'part-0.parquet').as_posix()}' (FORMAT PARQUET)
            """
        )
        tr_dir = archive / "ws_stock_trades" / f"session_date={session_date}"
        tr_dir.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('SPY', TIMESTAMP '2026-12-09 14:05:00', 724.0, 100, 0, TIMESTAMP '2026-12-09 14:05:00', DATE '{session_date}'),
                    ('SPY', TIMESTAMP '2026-12-09 14:30:06', 725.0, 200, 0, TIMESTAMP '2026-12-09 14:30:06', DATE '{session_date}')
                ) AS t(ticker, reported_at, price_usd, size, condition, _received_at, session_date)
            ) TO '{(tr_dir / 'part-0.parquet').as_posix()}' (FORMAT PARQUET)
            """
        )
    finally:
        con.close()

    app = create_app(
        archive_root=archive,
        initial_mode="replay",
        initial_date=session_date,
        initial_speed=10.0,
        auto_start=False,
    )
    with TestClient(app) as client:
        # Step forward 10s from fresh pre-market archive -> auto-skips to 09:30:00 ET, then advances +10s to 09:30:10 ET
        r1 = client.post(
            "/api/playback",
            json={"mode": "replay", "session_date": session_date, "step_sec": 10.0},
        )
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["paused"] is True
        assert d1["first_event_utc"] == "2026-12-09T14:30:00Z"
        assert d1["cursor_utc"] == "2026-12-09T14:30:10Z"
        assert d1["first_event_epoch_ms"] is not None
        assert d1["cursor_epoch_ms"] > d1["first_event_epoch_ms"]
        assert d1["last_event_epoch_ms"] >= d1["cursor_epoch_ms"]

        st1 = client.get("/api/state?ticker=SPX&tf_min=1").json()
        assert st1["spot"] == pytest.approx(7250.0)
        assert len(st1["candles"]) == 1

        # Step another +10s -> 09:30:20 ET picks up 7251.5
        r2 = client.post("/api/playback", json={"step_sec": 10.0})
        assert r2.status_code == 200
        assert r2.json()["cursor_utc"] == "2026-12-09T14:30:20Z"
        st2 = client.get("/api/state?ticker=SPX&tf_min=1").json()
        assert st2["spot"] == pytest.approx(7251.5)

        # Reject step_sec in live mode
        r_bad = client.post("/api/playback", json={"mode": "live", "step_sec": 5.0})
        assert r_bad.status_code == 422





