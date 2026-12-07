from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pytest

from core.engine.clock import CausalClock
from core.engine.dedup import FlowAggregateDiffer
from core.engine.quality import SessionQualityChecker
from core.engine.schemas import (
    ChainGeneration,
    DealerGexNode,
    DealerGexSnapshot,
    EventEnvelope,
    OhlcBar,
    OptionContract,
    StrikeLadderRow,
    parse_utc_ts,
    to_dict,
)


def test_causal_clock_et_conversion_and_rth_remaining() -> None:
    clock = CausalClock()
    assert clock.now_utc() is None
    assert clock.now_et() is None
    assert clock.is_rth() is False
    assert clock.seconds_to_rth_close() == 0.0

    # 2026-12-04 15:20:00 UTC == 10:20:00 EST (5h 40m = 20400s to 16:00 ET)
    clock.advance(parse_utc_ts("2026-12-04T15:20:00Z"))
    assert clock.is_rth() is True
    assert clock.now_et() is not None
    assert clock.now_et().hour == 10
    assert clock.now_et().minute == 20
    assert clock.seconds_to_rth_close() == pytest.approx(20400.0, abs=1.0)

    # Post-close 21:05:00 UTC == 16:05:00 EST
    clock.advance(parse_utc_ts("2026-12-04T21:05:00Z"))
    assert clock.is_rth() is False
    assert clock.seconds_to_rth_close() == 0.0


def test_causal_clock_is_strictly_monotonic_and_resets() -> None:
    clock = CausalClock()
    t_ws = parse_utc_ts("2026-12-04T15:25:00Z")
    t_stale_gex = parse_utc_ts("2026-12-04T15:20:00Z")
    clock.advance(t_ws)
    clock.advance(t_stale_gex)
    assert clock.now_utc() == t_ws

    # Weekend (Saturday 2026-12-05 15:00:00 UTC == 10:00:00 EST) is never RTH
    clock.advance(parse_utc_ts("2026-12-05T15:00:00Z"))
    assert clock.is_rth() is False
    assert clock.seconds_to_rth_close() == 0.0

    clock.reset()
    assert clock.now_utc() is None
    assert clock.now_et() is None


def test_flow_aggregate_differ_hydration_and_idempotency() -> None:
    differ = FlowAggregateDiffer(max_size=100)
    differ.hydrate({"agg-live": [10, 10000.0, 1700000000.0]})
    # Follow-up fill after cutover only yields delta
    dc, dp = differ.diff("agg-live", 14, 15000.0, 1700000002.0)
    assert (dc, dp) == (4, 5000.0)
    # Identical duplicate frame yields (0, 0.0)
    assert differ.diff("agg-live", 14, 15000.0, 1700000003.0) == (0, 0.0)
    # Stale lower-count frame is clamped to (0, 0.0) and does not rewind state
    assert differ.diff("agg-live", 12, 12000.0, 1700000004.0) == (0, 0.0)
    assert differ.diff("agg-live", 15, 16000.0, 1700000005.0) == (1, 1000.0)


def test_flow_aggregate_differ_lru_eviction() -> None:
    differ = FlowAggregateDiffer(max_size=2)
    assert differ.diff("a", 1, 100.0, 1.0) == (1, 100.0)
    assert differ.diff("b", 2, 200.0, 2.0) == (2, 200.0)
    # Touch "a" so "b" becomes least recently used
    assert differ.diff("a", 1, 100.0, 3.0) == (0, 0.0)
    # Insert "c", evicting "b" while retaining "a"
    assert differ.diff("c", 3, 300.0, 4.0) == (3, 300.0)
    assert differ.diff("a", 2, 250.0, 5.0) == (1, 150.0)
    # "b" was evicted so re-seeing it yields full value again
    assert differ.diff("b", 2, 200.0, 6.0) == (2, 200.0)


def test_parse_utc_ts_and_schemas_to_dict() -> None:
    expected = datetime(2026, 12, 4, 15, 20, 0, tzinfo=timezone.utc)
    assert parse_utc_ts("2026-12-04T15:20:00Z") == expected
    assert parse_utc_ts("2026-12-04T10:20:00-05:00") == expected
    assert parse_utc_ts("2026-12-04T15:20:00") == expected
    assert parse_utc_ts(datetime(2026, 12, 4, 15, 20, 0)) == expected
    assert parse_utc_ts(datetime(2026, 12, 4, 10, 20, 0, tzinfo=timezone(timedelta(hours=-5)))) == expected

    epoch_s = expected.timestamp()
    assert parse_utc_ts(epoch_s) == expected
    assert parse_utc_ts(int(epoch_s * 1_000)) == expected
    assert parse_utc_ts(int(epoch_s * 1_000_000)) == expected
    assert parse_utc_ts(int(epoch_s * 1_000_000_000)) == expected

    for bad in [None, True, False, "", "   ", "not-a-date", float("nan"), float("inf"), float("-inf"), 1e30]:
        with pytest.raises(ValueError):
            parse_utc_ts(bad)

    row = StrikeLadderRow(
        strike=7400.0,
        call_prem_usd=100.0,
        call_contracts=10,
        call_buy_prem=75.0,
        call_sell_prem=25.0,
        put_prem_usd=50.0,
        put_contracts=5,
        put_buy_prem=10.0,
        put_sell_prem=40.0,
    )
    assert row.call_buy_pct == pytest.approx(75.0)
    assert row.put_buy_pct == pytest.approx(20.0)
    assert StrikeLadderRow(strike=7405.0).call_buy_pct == 0.0

    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 4),
        as_of_utc=expected,
        spot_usd=7326.09,
        contracts=[OptionContract(contract_symbol="SPX261204C07325000", strike_usd=7325.0, right="C")],
    )
    d = to_dict(chain)
    assert d["expiration"] == "2026-12-04"
    assert d["as_of_utc"] == "2026-12-04T15:20:00Z"
    assert d["contracts"][0]["strike_usd"] == 7325.0

    env = EventEnvelope(seq=1, channel="index-price", ticker="SPX", ts_utc=expected, data={"index_points": 7326.09})
    bar = OhlcBar(bar_start_utc=expected, bar_end_utc=expected + timedelta(minutes=1), open=1.0, high=2.0, low=0.5, close=1.5)
    gex = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=expected,
        spot_usd=7326.09,
        total_gex_usd=1000.0,
        strikes=[DealerGexNode(strike_usd=7325.0, net_gex_usd=500.0, node_type="king", rank=1, relative_strength=1.0)],
    )
    assert to_dict(env)["ts_utc"] == "2026-12-04T15:20:00Z"
    assert to_dict(bar)["bar_end_utc"] == "2026-12-04T15:21:00Z"
    assert to_dict(gex)["strikes"][0]["node_type"] == "king"


def test_session_quality_checker_on_real_archive() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")
    with SessionQualityChecker(archive) as checker:
        reports = checker.list_sessions()
        assert any(r.session_date == "2026-12-04" for r in reports)
        rep = checker.inspect_session("2026-12-04", ticker="SPX")
        assert rep.gex_snapshot_count >= 60
        assert rep.bars_1m_count == 391
        assert rep.index_tick_count > 10_000
        assert rep.coverage_start_et == "10:19:56"
        assert rep.is_complete_rth is False  # WS started at 10:19:56 ET on 2026-12-04


def test_session_quality_checker_complete_rth_synthetic(tmp_path: Path) -> None:
    # Build a synthetic full RTH session on 2026-12-03 (09:30:00..15:59:00 EST == 14:30..20:59 UTC)
    idx_dir = tmp_path / "ws_index_price" / "session_date=2026-12-03"
    bars_dir = tmp_path / "rest_bars_1m" / "session_date=2026-12-03"
    gex_dir = tmp_path / "rest_dealer_gex" / "session_date=2026-12-03"
    idx_dir.mkdir(parents=True)
    bars_dir.mkdir(parents=True)
    gex_dir.mkdir(parents=True)

    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT
                'SPX' AS ticker,
                ts AS as_of,
                7300.0 AS index_points
            FROM range(TIMESTAMP '2026-12-03 14:30:00', TIMESTAMP '2026-12-03 21:00:00', INTERVAL 60 SECONDS) t(ts)
        ) TO '{(idx_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.execute(
        f"""
        COPY (
            SELECT 'SPX' AS ticker, ts AS bar_at
            FROM range(TIMESTAMP '2026-12-03 14:30:00', TIMESTAMP '2026-12-03 21:00:00', INTERVAL 60 SECONDS) t(ts)
        ) TO '{(bars_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.execute(
        f"""
        COPY (
            SELECT 'SPX' AS ticker, ts AS _polled_at
            FROM range(TIMESTAMP '2026-12-03 14:30:00', TIMESTAMP '2026-12-03 21:00:00', INTERVAL 300 SECONDS) t(ts)
        ) TO '{(gex_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.close()

    with SessionQualityChecker(tmp_path) as checker:
        rep = checker.inspect_session("2026-12-03", ticker="SPX")
        assert rep.coverage_start_et == "09:30:00"
        assert rep.coverage_end_et == "15:59:00"
        assert rep.max_gap_sec == pytest.approx(60.0)
        assert rep.bars_1m_count == 390
        assert rep.gex_snapshot_count == 78
        assert rep.is_complete_rth is True
