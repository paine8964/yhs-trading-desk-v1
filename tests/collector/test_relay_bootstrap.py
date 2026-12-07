"""Tests for ThinRelayHub v0.5 pre-filtering, monotonic seq, async /today, RelayBootstrapCache, and option-quotes symbol builder."""

from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path
from unittest.mock import patch

import pytest
from websockets.datastructures import Headers
from websockets.http11 import Request

from collector.bootstrap_cache import RelayBootstrapCache, _parse_ts_utc, _to_float
from collector.config import load_config, today_et_str
from collector.relay import ThinRelayHub, _ClientSub


def test_bootstrap_cache_lru_incremental_dedup_and_30s_active_export() -> None:
    cache = RelayBootstrapCache(max_lru=100, active_export_sec=30.0)
    # Seed chain delta lookup for 7300C
    cache.ingest(
        "chain_snapshot",
        "SPX",
        {
            "ticker": "SPX",
            "expiration": "2026-12-07",
            "data": {
                "underlying_price_usd": 7300.0,
                "contracts": [
                    {
                        "strike_usd": 7300.0,
                        "right": "C",
                        "delta": 0.50,
                        "implied_vol_pct": 0.25,
                    }
                ],
            },
        },
        "2026-12-07T15:00:00.000Z",
        seq=1,
    )
    # Initial flow aggregate_id: 10 contracts, $10,000
    cache.ingest(
        "flow",
        "SPX",
        {
            "aggregate_id": "agg-1",
            "kind": "order",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7300.0,
            "max_strike_usd": 7300.0,
            "contracts": 10,
            "premium_usd": 10000,
            "underlying_price_usd": 7300.0,
            "occurred_at": "2026-12-07T15:00:10.000Z",
        },
        "2026-12-07T15:00:10.200Z",
        seq=2,
    )
    # Follow-up update on SAME aggregate_id: cumulative 15 contracts, $16,000 (delta = +5, +$6,000)
    cache.ingest(
        "flow",
        "SPX",
        {
            "aggregate_id": "agg-1",
            "kind": "order",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7300.0,
            "max_strike_usd": 7300.0,
            "contracts": 15,
            "premium_usd": 16000,
            "underlying_price_usd": 7300.0,
            "occurred_at": "2026-12-07T15:00:12.000Z",
        },
        "2026-12-07T15:00:12.200Z",
        seq=3,
    )
    # Stale old aggregate_id >30s earlier should NOT be exported in active_aggregate_ids
    cache.ingest(
        "flow",
        "SPX",
        {
            "aggregate_id": "agg-2",
            "kind": "order",
            "min_dte": 0,
            "right": "P",
            "side": "at_bid",
            "min_strike_usd": 7295.0,
            "max_strike_usd": 7295.0,
            "contracts": 5,
            "premium_usd": 5000,
            "underlying_price_usd": 7300.0,
            "occurred_at": "2026-12-07T15:01:00.000Z",
        },
        "2026-12-07T15:01:00.200Z",
        seq=4,
    )

    boot = cache.export_bootstrap("SPX")
    assert boot["last_seq"] == 4
    row_7300 = boot["flow_ladder_0dte"]["7300.0"]
    assert row_7300["call_contracts"] == 15
    assert row_7300["call_prem_usd"] == 16000.0
    assert "agg-2" in boot["active_aggregate_ids"]
    assert "agg-1" not in boot["active_aggregate_ids"]
    assert len(boot["flow_minute_buckets"]) >= 2
    assert boot["delta_thrust_session"]["7300.0"] > 0
    assert boot["delta_thrust_15m"]["7300.0"] > 0


def test_relay_skips_json_dumps_when_no_client_matches_ticker(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n", encoding="utf-8"
    )
    hub = ThinRelayHub(load_config(env_file))
    # Add a subscriber listening ONLY to SPX
    hub._clients[1] = _ClientSub(
        queue=asyncio.Queue(maxsize=10),
        channels=frozenset(),
        tickers=frozenset({"SPX"}),
    )
    with patch("collector.relay.json.dumps", wraps=json.dumps) as spy_dumps:
        hub.publish("flow", {"ticker": "AAPL", "premium_usd": 500}, ticker="AAPL")
        assert spy_dumps.call_count == 0
        hub.publish("flow", {"ticker": "SPX", "premium_usd": 500}, ticker="SPX")
        assert spy_dumps.call_count == 1
    msg = json.loads(hub._clients[1].queue.get_nowait())
    assert msg["seq"] == 2


def test_bootstrap_cache_darkpool_levels_cached_and_exported() -> None:
    cache = RelayBootstrapCache()
    cache.ingest(
        "darkpool_levels",
        "SPY",
        {
            "_polled_at": "2026-12-07T15:05:00.000Z",
            "ticker": "SPY",
            "data": {"ticker": "SPY", "levels": [{"price_usd": 605.0, "volume": 250000}]},
        },
        "2026-12-07T15:05:00.100Z",
        seq=10,
    )
    cache.ingest(
        "darkpool_levels",
        "TSLA",
        {
            "_polled_at": "2026-12-07T15:05:01.000Z",
            "ticker": "TSLA",
            "data": {"ticker": "TSLA", "levels": [{"price_usd": 390.0, "volume": 90000}]},
        },
        "2026-12-07T15:05:01.100Z",
        seq=11,
    )
    boot = cache.export_bootstrap("SPX")
    assert "latest_darkpool_levels" in boot
    assert "SPY" in boot["latest_darkpool_levels"]
    assert "TSLA" in boot["latest_darkpool_levels"]
    assert boot["latest_darkpool_levels"]["SPY"]["data"]["levels"][0]["price_usd"] == 605.0


def test_bootstrap_cache_et_date_rollover_resets_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current_day = {"d": "2026-12-07"}
    monkeypatch.setattr("collector.bootstrap_cache.today_et_str", lambda: current_day["d"])

    cache = RelayBootstrapCache()
    cache.ingest(
        "index_price",
        "SPX",
        {"ticker": "SPX", "index_points": 7300.0, "as_of": "2026-12-07T15:00:00Z"},
        "2026-12-07T15:00:00.100Z",
        seq=1,
    )
    cache.ingest(
        "darkpool_levels",
        "SPY",
        {"ticker": "SPY", "data": {"levels": [{"price_usd": 605.0}]}},
        "2026-12-07T15:00:05.000Z",
        seq=2,
    )
    assert len(cache.export_bootstrap("SPX")["bars_1m"]) == 1

    # Roll over to next ET trading day
    current_day["d"] = "2026-12-08"
    boot_next = cache.export_bootstrap("SPX")
    assert boot_next["session_date"] == "2026-12-08"
    assert boot_next["bars_1m"] == []
    assert boot_next["flow_ladder_0dte"] == {}
    assert boot_next["latest_darkpool_levels"] == {}


def test_bootstrap_cache_caps_vwap_outlier_filter_and_whales() -> None:
    cache = RelayBootstrapCache(max_lru=5, active_export_sec=30.0)

    # Test LRU cap at max_lru=5
    for i in range(8):
        cache.ingest(
            "flow",
            "SPX",
            {
                "aggregate_id": f"agg-{i}",
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": 1,
                "premium_usd": 1000,
                "underlying_price_usd": 7300.0,
                "occurred_at": f"2026-12-07T15:00:{10 + i:02d}.000Z",
            },
            f"2026-12-07T15:00:{10 + i:02d}.100Z",
            seq=i + 1,
        )

    # Test bars_1m cap at 480 & GEX history cap at 120 & recent_whales cap at 200
    for m in range(500):
        hh = 9 + (30 + m) // 60
        mm = (30 + m) % 60
        # 2026-12-07 is EST (UTC-5), so 09:30 ET = 14:30 UTC
        utc_hh = hh + 5
        ts_str = f"2026-12-07T{utc_hh:02d}:{mm:02d}:00Z"
        cache.ingest(
            "index_price",
            "SPX",
            {"ticker": "SPX", "index_points": 7300.0 + m * 0.1, "as_of": ts_str},
            ts_str,
            seq=100 + m,
        )

    for g in range(130):
        cache.ingest(
            "dealer_gex",
            "SPX",
            {
                "_polled_at": f"2026-12-07T15:{g % 60:02d}:00Z",
                "ticker": "SPX",
                "data": {"spot_usd": 7300.0, "summary": {"total_gex_usd": 1000.0 + g}},
            },
            f"2026-12-07T15:{g % 60:02d}:00Z",
            seq=1000 + g,
        )

    for w in range(210):
        cache.ingest(
            "flow",
            "SPX",
            {
                "aggregate_id": f"whale-{w}",
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": 20,
                "premium_usd": 30000,
                "has_sweep": False,
                "underlying_price_usd": 7300.0,
                "occurred_at": "2026-12-07T15:10:00.000Z",
            },
            "2026-12-07T15:10:00.100Z",
            seq=2000 + w,
        )

    # SPY RTH VWAP + outlier rejection (±0.5%)
    for k in range(6):
        cache.ingest(
            "stock_trades",
            "SPY",
            {"ticker": "SPY", "price_usd": 600.0, "size": 100, "reported_at": f"2026-12-07T15:00:{k:02d}Z"},
            f"2026-12-07T15:00:{k:02d}Z",
            seq=3000 + k,
        )
    # Outlier spike (+20% = 720.0) should be ignored in SPY VWAP
    cache.ingest(
        "stock_trades",
        "SPY",
        {"ticker": "SPY", "price_usd": 720.0, "size": 10000, "reported_at": "2026-12-07T15:00:10Z"},
        "2026-12-07T15:00:10Z",
        seq=3010,
    )

    boot = cache.export_bootstrap("SPX")
    assert len(boot["bars_1m"]) == 480
    assert len(boot["dealer_gex_history"]) == 120
    assert len(boot["recent_whales"]) == 200
    assert len(boot["active_aggregate_ids"]) <= 5
    assert boot["vwap_state"]["spy_vwap"] == pytest.approx(600.0)


@pytest.mark.asyncio
async def test_relay_async_today_stream_and_bootstrap_endpoints(tmp_path: Path) -> None:
    session_date = today_et_str()
    raw_dir = tmp_path / "raw" / session_date
    raw_dir.mkdir(parents=True, exist_ok=True)
    flow_file = raw_dir / "ws_flow.jsonl"
    flow_lines = [
        json.dumps({"ticker": "AAPL", "premium_usd": 1200, "aggregate_id": "a1"}),
        json.dumps({"ticker": "SPX", "premium_usd": 50000, "aggregate_id": "s1"}),
        json.dumps({"ticker": "SPX", "premium_usd": 75000, "aggregate_id": "s2"}),
    ]
    flow_file.write_text("\n".join(flow_lines) + "\n", encoding="utf-8")

    snap_file = raw_dir / "rest_chain_snapshot.jsonl"
    snap_file.write_text(json.dumps({"ticker": "SPX", "contracts": []}) + "\n", encoding="utf-8")

    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n",
        encoding="utf-8",
    )
    hub = ThinRelayHub(load_config(env_file))
    hub.publish(
        "darkpool_levels",
        {"ticker": "SPY", "data": {"levels": [{"price_usd": 601.5, "volume": 1000}]}},
        ticker="SPY",
    )

    with patch("collector.relay.asyncio.to_thread", wraps=asyncio.to_thread) as spy_thread:
        r_today = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/today/ws_flow?ticker=SPX&tail=10", headers=Headers()),
        )
        assert r_today is not None
        assert r_today.status_code == 200
        assert spy_thread.call_count == 1
        lines = [ln for ln in r_today.body.decode("utf-8").splitlines() if ln.strip()]
        assert len(lines) == 2
        assert all(json.loads(ln)["ticker"] == "SPX" for ln in lines)

    r_snap = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/today/rest_chain_snapshot?tail=5", headers=Headers()),
    )
    assert r_snap is not None
    assert r_snap.status_code == 200
    assert "SPX" in r_snap.body.decode("utf-8")

    r_dp = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/today/rest_darkpool_levels?tail=5", headers=Headers()),
    )
    assert r_dp is not None
    assert r_dp.status_code == 200

    r_boot = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/bootstrap/SPX", headers=Headers()),
    )
    assert r_boot is not None
    assert r_boot.status_code == 200
    boot = json.loads(r_boot.body.decode("utf-8"))
    assert boot["enabled"] is True
    assert boot["ticker"] == "SPX"
    assert boot["last_seq"] == 1
    assert "SPY" in boot["latest_darkpool_levels"]

    r_boot_default = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/bootstrap", headers=Headers()),
    )
    assert r_boot_default is not None
    assert r_boot_default.status_code == 200
    assert json.loads(r_boot_default.body.decode("utf-8"))["ticker"] == "SPX"


@pytest.mark.asyncio
async def test_relay_bootstrap_disabled_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RELAY_BOOTSTRAP_ENABLED", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n"
        f"RELAY_BOOTSTRAP_ENABLED=false\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    assert cfg.relay_bootstrap_enabled is False
    hub = ThinRelayHub(cfg)
    assert hub._bootstrap is None

    hub.publish("index_price", {"ticker": "SPX", "index_points": 7300.0}, ticker="SPX")
    r_boot = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/bootstrap/SPX", headers=Headers()),
    )
    assert r_boot is not None
    assert r_boot.status_code == 200
    assert json.loads(r_boot.body.decode("utf-8")) == {"enabled": False, "ticker": "SPX"}


def test_spike_option_quotes_symbol_builder() -> None:
    from tools.spike_option_quotes import build_atm_spxw_symbols

    syms = build_atm_spxw_symbols(7302.3, "2026-12-07", count=6)
    assert len(syms) == 6
    assert all(not s.startswith("O:") for s in syms)
    assert syms[0] == "SPXW261207C07300000"
    assert syms[1] == "SPXW261207P07300000"
    assert syms[2] == "SPXW261207C07305000"
    assert syms[3] == "SPXW261207P07305000"
    assert syms[4] == "SPXW261207C07295000"
    assert syms[5] == "SPXW261207P07295000"


def test_relay_publish_isolates_bootstrap_ingest_exception(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n", encoding="utf-8"
    )
    hub = ThinRelayHub(load_config(env_file))
    hub._clients[1] = _ClientSub(
        queue=asyncio.Queue(maxsize=10),
        channels=frozenset(),
        tickers=frozenset({"SPX"}),
    )
    assert hub._bootstrap is not None
    with patch.object(hub._bootstrap, "ingest", side_effect=RuntimeError("boom")):
        hub.publish("index_price", {"index_points": 7300.0}, ticker="SPX")

    msg = json.loads(hub._clients[1].queue.get_nowait())
    assert msg["seq"] == 1
    assert msg["data"]["index_points"] == 7300.0


def test_bootstrap_cache_rejects_nan_and_inf_values() -> None:
    assert _to_float(float("nan"), 0.0) == 0.0
    assert _to_float(float("inf"), -1.0) == -1.0
    assert _to_float(float("-inf"), -1.0) == -1.0

    cache = RelayBootstrapCache()
    cache.ingest(
        "stock_trades",
        "SPY",
        {"ticker": "SPY", "price_usd": 600.0, "size": 100, "reported_at": "2026-12-07T15:00:00Z"},
        "2026-12-07T15:00:00Z",
        seq=1,
    )
    # Inject NaN / Inf payloads; accumulators must remain finite and unpoisoned
    cache.ingest(
        "stock_trades",
        "SPY",
        {"ticker": "SPY", "price_usd": float("nan"), "size": float("inf"), "reported_at": "2026-12-07T15:00:01Z"},
        "2026-12-07T15:00:01Z",
        seq=2,
    )
    cache.ingest(
        "index_price",
        "SPX",
        {"ticker": "SPX", "index_points": float("nan"), "as_of": "2026-12-07T15:00:02Z"},
        "2026-12-07T15:00:02Z",
        seq=3,
    )
    cache.ingest(
        "flow",
        "SPX",
        {
            "aggregate_id": "agg-nan",
            "kind": "order",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7300.0,
            "max_strike_usd": 7300.0,
            "contracts": 10,
            "premium_usd": float("nan"),
            "underlying_price_usd": float("inf"),
            "occurred_at": "2026-12-07T15:00:03Z",
        },
        "2026-12-07T15:00:03Z",
        seq=4,
    )
    boot = cache.export_bootstrap("SPX")
    assert boot["vwap_state"]["spy_vwap"] == pytest.approx(600.0)
    assert math.isfinite(boot["flow_ladder_0dte"]["7300.0"]["call_prem_usd"])
    assert boot["flow_ladder_0dte"]["7300.0"]["call_prem_usd"] == 0.0
    assert boot["bars_1m"] == []


def test_bootstrap_cache_handles_overflow_and_microsecond_timestamps() -> None:
    assert _parse_ts_utc(1e30) is None
    assert _parse_ts_utc(-1e20) is None
    assert _parse_ts_utc(float("nan")) is None
    assert _parse_ts_utc(float("inf")) is None

    # Microsecond epoch (2025-12-07T15:00:00Z = 1765119600s)
    dt_us = _parse_ts_utc(1_765_119_600_000_000)
    assert dt_us is not None
    assert int(dt_us.timestamp()) == 1_765_119_600

    cache = RelayBootstrapCache()
    cache.ingest(
        "index_price",
        "SPX",
        {"ticker": "SPX", "index_points": 7300.0, "as_of": 1e30},
        "bad-ts",
        seq=1,
    )
    assert cache.export_bootstrap("SPX")["last_seq"] == 1


def test_bootstrap_cache_out_of_order_flow_minute_bucket_and_thrust_15m() -> None:
    cache = RelayBootstrapCache()
    cache.ingest(
        "chain_snapshot",
        "SPX",
        {
            "ticker": "SPX",
            "expiration": "2026-12-07",
            "data": {
                "underlying_price_usd": 7300.0,
                "contracts": [{"strike_usd": 7300.0, "right": "C", "delta": 0.50}],
            },
        },
        "2026-12-07T15:00:00Z",
        seq=1,
    )

    def _flow(agg_id: str, ts: str, prem: float, contracts: int, seq: int) -> None:
        cache.ingest(
            "flow",
            "SPX",
            {
                "aggregate_id": agg_id,
                "kind": "order",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7300.0,
                "max_strike_usd": 7300.0,
                "contracts": contracts,
                "premium_usd": prem,
                "underlying_price_usd": 7300.0,
                "occurred_at": ts,
            },
            ts,
            seq=seq,
        )

    # T = 15:02 arrives first, then out-of-order T-1m (15:01) and T-2m (15:00)
    _flow("f-t", "2026-12-07T15:02:10Z", 10_000.0, 10, seq=2)
    _flow("f-t1a", "2026-12-07T15:01:05Z", 5_000.0, 5, seq=3)
    _flow("f-t1b", "2026-12-07T15:01:45Z", 3_000.0, 3, seq=4)
    _flow("f-t0", "2026-12-07T15:00:20Z", 2_000.0, 2, seq=5)

    boot = cache.export_bootstrap("SPX")
    buckets = boot["flow_minute_buckets"]
    assert [b["ts_utc"] for b in buckets] == [
        "2026-12-07T15:00:00Z",
        "2026-12-07T15:01:00Z",
        "2026-12-07T15:02:00Z",
    ]
    assert [b["call_buy"] for b in buckets] == [2_000.0, 8_000.0, 10_000.0]

    # Verify _thrust_15m_buckets stayed strictly ascending and expires T-1m at 15:16 (cutoff=15:01)
    assert [ts for ts, _ in cache._thrust_15m_buckets] == sorted(
        ts for ts, _ in cache._thrust_15m_buckets
    )
    assert len(cache._thrust_15m_buckets) == 3
    _flow("f-t16", "2026-12-07T15:16:05Z", 4_000.0, 4, seq=6)
    # 15:00 and 15:01 are <= 15:01 cutoff -> expired; 15:02 (10) + 15:16 (4) = 14 contracts remain
    expected_remaining = 14 * 100.0 * 0.50 * 7300.0
    assert cache.export_bootstrap("SPX")["delta_thrust_15m"]["7300.0"] == pytest.approx(
        expected_remaining
    )
    # Out-of-order flow already older than 15m cutoff (14:59 <= 15:01) does not pollute 15m thrust
    _flow("f-stale", "2026-12-07T14:59:00Z", 1_000.0, 1, seq=7)
    assert cache.export_bootstrap("SPX")["delta_thrust_15m"]["7300.0"] == pytest.approx(
        expected_remaining
    )

    # Full 480-bucket deque: drop older-than-horizon, update in-place, and insert inside window
    cache_full = RelayBootstrapCache()
    base_ts = 1_765_100_040  # aligned minute
    for i in range(480):
        m_ts = base_ts + i * 120  # 2-minute steps leave odd minutes open for sorted insertion
        cache_full._update_flow_minute_bucket(m_ts, f"m-{i}", "C", True, 100.0)
    assert len(cache_full._flow_minute_buckets) == 480

    # Older than oldest while at capacity 480 -> dropped
    cache_full._update_flow_minute_bucket(base_ts - 60, "too-old", "C", True, 999.0)
    assert len(cache_full._flow_minute_buckets) == 480
    assert cache_full._flow_minute_buckets[0]["minute_ts"] == base_ts

    # Update existing oldest bucket in place
    cache_full._update_flow_minute_bucket(base_ts, "m-0", "C", True, 50.0)
    assert cache_full._flow_minute_buckets[0]["call_buy"] == pytest.approx(150.0)

    # Insert missing odd minute inside window -> evicts oldest (base_ts) and preserves ascending order
    cache_full._update_flow_minute_bucket(base_ts + 180, "m-mid", "P", False, 75.0)
    assert len(cache_full._flow_minute_buckets) == 480
    mts_list = [b["minute_ts"] for b in cache_full._flow_minute_buckets]
    assert mts_list == sorted(mts_list)
    assert base_ts not in mts_list
    assert (base_ts + 180) in mts_list


@pytest.mark.asyncio
async def test_relay_today_endpoint_rejects_invalid_date_format(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw" / "2026-12-07"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "ws_flow.jsonl").write_text(
        json.dumps({"ticker": "SPX", "premium_usd": 1000}) + "\n", encoding="utf-8"
    )
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n",
        encoding="utf-8",
    )
    hub = ThinRelayHub(load_config(env_file))

    for bad_date in ("../../etc", "2026-12-7", "2026/12/07", "2026-12-07%0A"):
        resp = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path=f"/today/ws_flow?date={bad_date}", headers=Headers()),
        )
        assert resp is not None
        assert resp.status_code == 400
        assert "invalid date" in json.loads(resp.body.decode("utf-8"))["error"]

    ok_resp = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/today/ws_flow?date=2026-12-07", headers=Headers()),
    )
    assert ok_resp is not None
    assert ok_resp.status_code == 200
    assert "SPX" in ok_resp.body.decode("utf-8")
