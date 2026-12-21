"""Tests for Task 3: dual-lane ThinRelayHub, ?batch=1 micro-batching, client_seq drop tracking, and shadow-enriched live/replay feeds."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import duckdb
import httpx
import pytest
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedOK
from websockets.http11 import Request

from collector.config import CollectorConfig, today_et_str
from collector.relay import ThinRelayHub
from core.engine.feeds import (
    DEFAULT_LIVE_CHANNELS,
    SHADOW_LIVE_CHANNELS,
    ParquetReplayFeed,
    RelayLiveFeed,
)
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope, parse_utc_ts


def _make_relay_cfg(tmp_path: Path, **overrides: Any) -> CollectorConfig:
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
        "relay_queue_size": 5,
    }
    base.update(overrides)
    return CollectorConfig(**base)


class _ControlledServerWs:
    """In-memory ServerConnection double supporting controlled backpressure after hello."""

    def __init__(self, path: str) -> None:
        self.request = SimpleNamespace(path=path)
        self.remote_address = ("127.0.0.1", 59001)
        self.sent: list[str] = []
        self.hello_sent = asyncio.Event()
        self.release_after_hello = asyncio.Event()
        self._closed = False
        self._close_event = asyncio.Event()

    def close_client(self) -> None:
        self._closed = True
        self.release_after_hello.set()
        self._close_event.set()

    async def send(self, raw: str) -> None:
        if self._closed:
            raise ConnectionClosedOK(None, None)
        parsed = json.loads(raw)
        self.sent.append(raw)
        if parsed.get("channel") == "hello":
            self.hello_sent.set()
            await self.release_after_hello.wait()
            if self._closed:
                raise ConnectionClosedOK(None, None)


class _InMemoryClientWs:
    """Client WS double matching test_replay_and_runtime._InMemoryWs (no __aiter__ / close)."""

    def __init__(self, frames: asyncio.Queue[str]) -> None:
        self._frames = frames

    async def __aenter__(self) -> _InMemoryClientWs:
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None

    async def recv(self) -> str:
        return await self._frames.get()


@pytest.mark.asyncio
async def test_relay_snapshot_lane_survives_stream_queue_overflow_and_preserves_empty_ticker_macro_ref(
    tmp_path: Path,
) -> None:
    cfg = _make_relay_cfg(tmp_path, relay_queue_size=5)
    hub = ThinRelayHub(cfg)

    ws = _ControlledServerWs("/relay")
    client_task = asyncio.create_task(hub._handle_ws_client(ws))  # type: ignore[arg-type]
    try:
        await asyncio.wait_for(ws.hello_sent.wait(), timeout=2.0)

        # Publish market-wide macro_ref with empty ticker="" + three SPX multiplane snapshots
        hub.publish(
            "macro_ref",
            {
                "session_date": "2026-12-18",
                "kind": "sofr",
                "ticker": "",
                "payload_json": '{"rate_pct":4.31}',
            },
            ticker="",
        )
        for slot, exp in (
            ("0dte", "2026-12-18"),
            ("7d", "2026-12-24"),
            ("30d", "2027-01-15"),
        ):
            hub.publish(
                "chain_snapshot_multiplane",
                {
                    "ticker": "SPX",
                    "plane_slot": slot,
                    "expiration": exp,
                    "data": {"contracts": []},
                },
                ticker="SPX",
            )

        # Flood 50 stock_trades frames into maxsize=5 stream queue while client send is paused
        for i in range(50):
            hub.publish(
                "stock_trades",
                {"ticker": "SPX", "price_usd": 7100.0 + i, "size": 10},
                ticker="SPX",
            )

        ws.release_after_hello.set()
        for _ in range(40):
            if len(ws.sent) >= 1 + 4 + 5:
                break
            await asyncio.sleep(0.01)

        delivered = [json.loads(m) for m in ws.sent[1:]]
        assert len(delivered) == 9  # 4 lossless snapshots + 5 surviving stream frames

        # All 4 snapshots must drain FIRST ahead of stream ticks!
        first_four = delivered[:4]
        assert first_four[0]["channel"] == "macro_ref"
        assert first_four[0]["ticker"] == ""
        assert first_four[0]["data"]["kind"] == "sofr"
        assert [f["data"]["plane_slot"] for f in first_four[1:]] == ["0dte", "7d", "30d"]

        # Remaining 5 frames are the newest 5 stock_trades ticks with accurate drop count (45)
        stream_five = delivered[4:]
        assert [f["data"]["price_usd"] for f in stream_five] == [
            7145.0,
            7146.0,
            7147.0,
            7148.0,
            7149.0,
        ]
        assert stream_five[-1]["client_dropped_frames"] == 45
        assert [f["client_seq"] for f in delivered] == list(range(1, 10))

        # GET /snapshots must return all 4 cached snapshots (including empty-ticker macro_ref)
        snap_resp = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/snapshots", headers=Headers()),
        )
        assert snap_resp is not None
        assert snap_resp.status_code == 200
        snap_body = json.loads(snap_resp.body.decode("utf-8"))
        assert snap_body["count"] == 4
        snap_channels = [(s["channel"], s["ticker"]) for s in snap_body["snapshots"]]
        assert ("macro_ref", "") in snap_channels
        assert snap_channels.count(("chain_snapshot_multiplane", "SPX")) == 3

        # Also verify new sidecar /today/* streams are whitelisted
        session_date = today_et_str()
        raw_dir = tmp_path / "raw" / session_date
        raw_dir.mkdir(parents=True, exist_ok=True)
        for s_name in (
            "rest_chain_snapshot_multiplane",
            "rest_flow_gapfill",
            "rest_macro_reference",
        ):
            (raw_dir / f"{s_name}.jsonl").write_text('{"ok":true}\n', encoding="utf-8")
            r_today = await hub._process_request(
                None,  # type: ignore[arg-type]
                Request(path=f"/today/{s_name}?tail=5", headers=Headers()),
            )
            assert r_today is not None and r_today.status_code == 200
    finally:
        ws.close_client()
        client_task.cancel()
        await asyncio.gather(client_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_relay_batch_opt_in_vs_legacy_single_frame_and_no_false_seq_gap_storm(
    tmp_path: Path,
) -> None:
    assert "option_quotes_batch" in SHADOW_LIVE_CHANNELS
    assert "option_quotes_batch" not in DEFAULT_LIVE_CHANNELS

    cfg = _make_relay_cfg(tmp_path, relay_queue_size=100, relay_bootstrap_enabled=False)
    hub = ThinRelayHub(cfg)

    ws_legacy = _ControlledServerWs("/relay?tickers=SPX")
    ws_batch = _ControlledServerWs("/relay?batch=1&tickers=SPX")
    t_legacy = asyncio.create_task(hub._handle_ws_client(ws_legacy))  # type: ignore[arg-type]
    t_batch = asyncio.create_task(hub._handle_ws_client(ws_batch))  # type: ignore[arg-type]
    try:
        await asyncio.wait_for(ws_legacy.hello_sent.wait(), timeout=2.0)
        await asyncio.wait_for(ws_batch.hello_sent.wait(), timeout=2.0)

        # Publish 500 filtered-out AAPL frames (advancing global seq 1..500) + 10 SPX frames (501..510)
        for i in range(500):
            hub.publish("flow", {"ticker": "AAPL", "premium_usd": 1000 + i}, ticker="AAPL")
        for j in range(10):
            hub.publish(
                "index_price",
                {
                    "ticker": "SPX",
                    "index_points": 7200.0 + j,
                    "as_of": f"2026-12-18T15:00:{j:02d}Z",
                },
                ticker="SPX",
            )

        ws_legacy.release_after_hello.set()
        ws_batch.release_after_hello.set()
        for _ in range(40):
            if len(ws_legacy.sent) >= 11 and len(ws_batch.sent) >= 2:
                break
            await asyncio.sleep(0.01)

        legacy_frames = [json.loads(m) for m in ws_legacy.sent[1:]]
        assert len(legacy_frames) == 10
        assert all(f["channel"] == "index_price" for f in legacy_frames)
        assert [f["seq"] for f in legacy_frames] == list(range(501, 511))
        assert [f["client_seq"] for f in legacy_frames] == list(range(1, 11))
        assert all(f["client_dropped_frames"] == 0 for f in legacy_frames)

        batch_wire = [json.loads(m) for m in ws_batch.sent[1:]]
        assert len(batch_wire) == 1
        assert batch_wire[0]["channel"] == "relay_batch"
        assert batch_wire[0]["client_seq"] == 10
        assert batch_wire[0]["client_dropped_frames"] == 0
        assert len(batch_wire[0]["frames"]) == 10

        # Feed that exact relay_batch wire frame into RelayLiveFeed(batch_mode=True, shadow_warmup=True)
        session_date = today_et_str()
        raw_dir = tmp_path / "raw" / session_date
        raw_dir.mkdir(parents=True, exist_ok=True)
        dup_flow = json.dumps(
            {
                "aggregate_id": "agg-dup-1",
                "ticker": "SPX",
                "kind": "order",
                "contracts": 10,
                "premium_usd": 15000.0,
                "occurred_at": "2026-12-18T14:59:00Z",
            }
        )
        (raw_dir / "ws_flow.jsonl").write_text(dup_flow + "\n", encoding="utf-8")
        (raw_dir / "rest_flow_gapfill.jsonl").write_text(dup_flow + "\n", encoding="utf-8")

        snapshots_calls = 0

        async def _mock_http(request: httpx.Request) -> httpx.Response:
            nonlocal snapshots_calls
            path = request.url.raw_path.decode("ascii")
            if path.startswith("/snapshots"):
                snapshots_calls += 1
            ws_req = Request(path=path, headers=Headers(list(request.headers.items())))
            resp = await hub._process_request(None, ws_req)  # type: ignore[arg-type]
            assert resp is not None
            return httpx.Response(
                status_code=resp.status_code,
                headers=dict(resp.headers.raw_items()),
                content=resp.body,
            )

        transport = httpx.MockTransport(_mock_http)
        real_async_client = httpx.AsyncClient

        def _client_factory(*args: object, **kwargs: object) -> httpx.AsyncClient:
            kwargs["transport"] = transport
            return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

        seen_flow_shadow: list[EventEnvelope] = []

        class _SpyEngine(CoreEngine):
            def on_event(self, env: EventEnvelope) -> list:
                if env.channel == "flow_shadow":
                    seen_flow_shadow.append(env)
                return super().on_event(env)

        engine = _SpyEngine(include_skew_micro=False)
        feed = RelayLiveFeed(
            hub_url="ws://127.0.0.1:8765/relay",
            engine=engine,
            tickers=("SPX",),
            channels=SHADOW_LIVE_CHANNELS,
            batch_mode=True,
            shadow_warmup=True,
            capabilities_refresh_sec=0.0,
        )
        assert "batch=1" in feed.ws_url

        ws_q: asyncio.Queue[str] = asyncio.Queue()

        update_calls = 0
        cutover_done = asyncio.Event()
        batch_applied = asyncio.Event()

        async def _on_update(_sigs: list) -> None:
            nonlocal update_calls
            update_calls += 1
            cutover_done.set()
            if engine.last_applied_seq >= 510:
                batch_applied.set()

        stop_ev = asyncio.Event()
        with (
            patch("core.engine.feeds.websockets.connect", return_value=_InMemoryClientWs(ws_q)),
            patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_factory),
        ):
            run_task = asyncio.create_task(feed.run(stop_ev, on_update=_on_update))
            try:
                await asyncio.wait_for(cutover_done.wait(), timeout=2.0)
                assert update_calls == 1
                assert snapshots_calls == 1
                # Push the 10-frame relay_batch into live post-cutover streaming loop
                await ws_q.put(ws_batch.sent[1])
                await asyncio.wait_for(batch_applied.wait(), timeout=2.0)
                # 1 initial cutover callback + 1 single callback for the entire 10-frame relay_batch!
                assert update_calls == 2
                # Only 1 initial /snapshots fetch during cutover; 0 extra /snapshots storm on 500-seq jump!
                assert snapshots_calls == 1
                # Duplicate agg-dup-1 across ws_flow and rest_flow_gapfill deduplicated to 1!
                assert len(seen_flow_shadow) == 1
                assert engine.get_state("SPX")["spot"] == pytest.approx(7209.0)
            finally:
                stop_ev.set()
                await asyncio.wait_for(run_task, timeout=2.0)
    finally:
        ws_legacy.close_client()
        ws_batch.close_client()
        t_legacy.cancel()
        t_batch.cancel()
        await asyncio.gather(t_legacy, t_batch, return_exceptions=True)


def _write_parquet_rows(
    con: duckdb.DuckDBPyConnection,
    archive_root: Path,
    stream: str,
    session_date: str,
    rows: list[dict[str, Any]],
) -> None:
    out_dir = archive_root / stream / f"session_date={session_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    jsonl_tmp = out_dir / "_seed.jsonl"
    jsonl_tmp.write_text(
        "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8"
    )
    out_pq = (out_dir / "part-0.parquet").as_posix()
    con.execute(
        f"COPY (SELECT * FROM read_json_auto('{jsonl_tmp.as_posix()}')) TO '{out_pq}' (FORMAT PARQUET)"
    )
    jsonl_tmp.unlink()


def test_parquet_replay_shadow_sidecars_preserve_chunk_anchors_and_project_5_micro_flow_columns(
    tmp_path: Path,
) -> None:
    session_date = "2026-12-18"
    con = duckdb.connect(":memory:")
    try:
        # 1. Pre-open 09:20 ET (14:20Z) macro reference (must NOT shift 09:30 RTH 15m chunk anchors!)
        _write_parquet_rows(
            con,
            tmp_path,
            "rest_macro_reference",
            session_date,
            [
                {
                    "_polled_at": "2026-12-18T14:20:00Z",
                    "session_date": session_date,
                    "kind": "sofr",
                    "ticker": "",
                    "as_of_utc": "2026-12-18T14:20:00Z",
                    "payload_json": '{"rate_pct":4.31}',
                }
            ],
        )
        # 2. RTH ws_index_price spanning >15m (14:30:05Z .. 14:48:00Z)
        _write_parquet_rows(
            con,
            tmp_path,
            "ws_index_price",
            session_date,
            [
                {"ticker": "SPX", "as_of": "2026-12-18T14:30:05Z", "index_points": 7190.0},
                {"ticker": "SPX", "as_of": "2026-12-18T14:42:00Z", "index_points": 7195.0},
                {"ticker": "SPX", "as_of": "2026-12-18T14:48:00Z", "index_points": 7202.0},
            ],
        )
        _write_parquet_rows(
            con,
            tmp_path,
            "ws_stock_trades",
            session_date,
            [
                {"ticker": "SPY", "reported_at": "2026-12-18T14:30:06Z", "price_usd": 719.0, "size": 200},
                {"ticker": "TSLA", "reported_at": "2026-12-18T14:31:00Z", "price_usd": 440.0, "size": 150},
            ],
        )
        _write_parquet_rows(
            con,
            tmp_path,
            "rest_chain_snapshot_multiplane",
            session_date,
            [
                {
                    "_polled_at": "2026-12-18T14:30:10Z",
                    "ticker": "SPX",
                    "plane_slot": "0dte",
                    "expiration": "2026-12-18",
                    "dte_calendar": 0,
                    "source": "intraday_multiplane",
                    "data": {"underlying_price_usd": 7190.0, "contracts": []},
                },
                {
                    "_polled_at": "2026-12-18T14:30:12Z",
                    "ticker": "SPX",
                    "plane_slot": "7d",
                    "expiration": "2026-12-24",
                    "dte_calendar": 6,
                    "source": "intraday_multiplane",
                    "data": {"underlying_price_usd": 7190.0, "contracts": []},
                },
            ],
        )
        # 3. ws_option_quotes sorted by contract_symbol ASC (including 2 quotes in same 200ms window + 1 dirty empty row)
        _write_parquet_rows(
            con,
            tmp_path,
            "ws_option_quotes",
            session_date,
            [
                {
                    "contract_symbol": "",
                    "quoted_at": "2026-12-18T14:30:15.010Z",
                    "bid_usd": 0.0,
                    "ask_usd": 0.0,
                    "bid_size": 0,
                    "ask_size": 0,
                },
                {
                    "contract_symbol": "SPXW261218C07200000",
                    "quoted_at": "2026-12-18T14:30:15.050Z",
                    "bid_usd": 10.0,
                    "ask_usd": 10.4,
                    "bid_size": 18,
                    "ask_size": 25,
                },
                {
                    "contract_symbol": "SPXW261218P07190000",
                    "quoted_at": "2026-12-18T14:30:15.120Z",
                    "bid_usd": 11.2,
                    "ask_usd": 11.6,
                    "bid_size": 40,
                    "ask_size": 8,
                },
                # Later timestamp after last index_price (14:49:30Z): must NOT advance CoreEngine.clock!
                {
                    "contract_symbol": "SPXW261218P07190000",
                    "quoted_at": "2026-12-18T14:49:30.100Z",
                    "bid_usd": 9.5,
                    "ask_usd": 9.9,
                    "bid_size": 22,
                    "ask_size": 30,
                },
            ],
        )
        # 4. ws_flow with all 5 microstructure columns (1 SPX 0DTE + 1 TSLA 7D sweep)
        _write_parquet_rows(
            con,
            tmp_path,
            "ws_flow",
            session_date,
            [
                {
                    "aggregate_id": "fl-spx-0dte",
                    "kind": "order",
                    "occurred_at": "2026-12-18T14:35:00Z",
                    "bucket_end_at": None,
                    "bucket_start_at": None,
                    "_received_at": "2026-12-18T14:35:00.050Z",
                    "ticker": "SPX",
                    "contract_symbol": "SPXW261218P07190000",
                    "expiration": "2026-12-18",
                    "right": "P",
                    "side": "above_ask",
                    "premium_usd": 55000.0,
                    "contracts": 48,
                    "avg_fill_usd": 11.46,
                    "underlying_price_usd": 7192.0,
                    "min_strike_usd": 7190.0,
                    "max_strike_usd": 7190.0,
                    "min_dte": 0,
                    "has_sweep": True,
                    "volume_greater_than_oi": False,
                    "leg_count": 1,
                    "size_greater_than_oi": True,
                    "open_interest": 35,
                    "contains_stock_leg": False,
                    "nbbo_bid_usd": 11.20,
                    "nbbo_ask_usd": 11.40,
                },
                {
                    "aggregate_id": "fl-tsla-7d",
                    "kind": "order",
                    "occurred_at": "2026-12-18T14:36:00Z",
                    "bucket_end_at": None,
                    "bucket_start_at": None,
                    "_received_at": "2026-12-18T14:36:00.050Z",
                    "ticker": "TSLA",
                    "contract_symbol": "TSLA261224C00450000",
                    "expiration": "2026-12-24",
                    "right": "C",
                    "side": "at_ask",
                    "premium_usd": 38000.0,
                    "contracts": 60,
                    "avg_fill_usd": 6.33,
                    "underlying_price_usd": 441.0,
                    "min_strike_usd": 450.0,
                    "max_strike_usd": 450.0,
                    "min_dte": 6,
                    "has_sweep": True,
                    "volume_greater_than_oi": True,
                    "leg_count": 1,
                    "size_greater_than_oi": False,
                    "open_interest": 500,
                    "contains_stock_leg": False,
                    "nbbo_bid_usd": 6.20,
                    "nbbo_ask_usd": 6.35,
                },
            ],
        )
    finally:
        con.close()

    captured_sidecars: list[EventEnvelope] = []

    class _RecordingEngine(CoreEngine):
        def _on_event_unlocked(
            self, env: EventEnvelope, *, allow_flow_spot_fill: bool = False
        ) -> list:
            if env.channel in (
                "macro_ref",
                "chain_snapshot_multiplane",
                "option_quotes_batch",
                "flow_shadow",
                "flow_gapfill",
            ):
                captured_sidecars.append(env)
            return super()._on_event_unlocked(
                env, allow_flow_spot_fill=allow_flow_spot_fill
            )

    end_utc = parse_utc_ts("2026-12-18T14:55:00Z")
    e_ctrl = CoreEngine(include_skew_micro=False)
    e_shdw = _RecordingEngine(include_skew_micro=False)

    with (
        ParquetReplayFeed(
            tmp_path,
            e_ctrl,
            session_date,
            tickers=("SPX", "SPY", "TSLA"),
            chunk_minutes=15,
            include_shadow_sidecars=False,
        ) as f_ctrl,
        ParquetReplayFeed(
            tmp_path,
            e_shdw,
            session_date,
            tickers=("SPX", "SPY", "TSLA"),
            chunk_minutes=15,
            include_shadow_sidecars=True,
        ) as f_shdw,
    ):
        f_ctrl.load()
        f_shdw.load()
        assert f_ctrl.first_ws_ts == f_shdw.first_ws_ts
        assert f_ctrl.last_event_ts == f_shdw.last_event_ts

        f_ctrl.step_until(end_utc)
        f_shdw.step_until(end_utc)

    # Byte-identical M1 state (including clock_utc & clock_epoch_ms!)
    assert json.dumps(e_ctrl.get_state("SPX"), sort_keys=True) == json.dumps(
        e_shdw.get_state("SPX"), sort_keys=True
    )

    by_ch: dict[str, list[EventEnvelope]] = {}
    for env in captured_sidecars:
        by_ch.setdefault(env.channel, []).append(env)

    assert len(by_ch["macro_ref"]) == 1
    assert by_ch["macro_ref"][0].data["kind"] == "sofr"
    assert len(by_ch["chain_snapshot_multiplane"]) == 2
    # 2 valid quotes at 14:30:15.050Z & .120Z coalesced into 1 200ms batch + 1 batch at 14:49:30.100Z; empty symbol dropped!
    assert len(by_ch["option_quotes_batch"]) == 2
    assert by_ch["option_quotes_batch"][0].data["count"] == 2

    # Both SPX 0DTE and TSLA 7D rows delivered on flow_shadow with all 5 microstructure columns!
    flow_sh = by_ch["flow_shadow"]
    assert {e.data["aggregate_id"] for e in flow_sh} == {"fl-spx-0dte", "fl-tsla-7d"}
    spx_fl = next(e.data for e in flow_sh if e.data["aggregate_id"] == "fl-spx-0dte")
    assert spx_fl["size_greater_than_oi"] is True
    assert spx_fl["open_interest"] == 35
    assert spx_fl["contains_stock_leg"] is False
    assert spx_fl["nbbo_bid_usd"] == pytest.approx(11.20)
    assert spx_fl["nbbo_ask_usd"] == pytest.approx(11.40)
