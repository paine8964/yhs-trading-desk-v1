from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math

import pytest

from core.engine.schemas import OhlcBar, parse_utc_ts
from core.market_bars.aggregator import MultiTfBarAggregator, resample_bars
from core.market_bars.vwap import SpxVwapCalculator


def test_resample_bars_rth_aligned_for_arbitrary_intervals() -> None:
    # 10 consecutive 1m bars starting 09:30 ET (14:30 UTC in Dec EST)
    start = parse_utc_ts("2026-12-04T14:30:00Z")
    bars_1m = [
        OhlcBar(
            bar_start_utc=start + timedelta(minutes=i),
            bar_end_utc=start + timedelta(minutes=i + 1),
            open=7300.0 + i,
            high=7302.0 + i,
            low=7299.0 + i,
            close=7301.0 + i,
            volume=100,
        )
        for i in range(10)
    ]
    b3 = resample_bars(bars_1m, 3)
    assert len(b3) == 4  # 09:30, 09:33, 09:36, 09:39
    assert b3[0].open == 7300.0 and b3[0].close == 7303.0 and b3[0].high == 7304.0 and b3[0].volume == 300
    assert [int(b.bar_start_utc.timestamp()) for b in b3] == sorted(
        {int(b.bar_start_utc.timestamp()) for b in b3}
    )

    b10 = resample_bars(bars_1m, 10)
    assert len(b10) == 1
    assert b10[0].open == 7300.0 and b10[0].close == 7310.0 and b10[0].volume == 1000


def test_resample_bars_all_standard_and_arbitrary_intervals_strictly_ascending() -> None:
    start = parse_utc_ts("2026-12-04T14:30:00Z")
    bars_1m = [
        OhlcBar(
            bar_start_utc=start + timedelta(minutes=i),
            bar_end_utc=start + timedelta(minutes=i + 1),
            open=6000.0 + i,
            high=6001.5 + i,
            low=5999.0 + i,
            close=6000.5 + i,
            volume=50,
        )
        for i in range(90)
    ]
    for interval_min in (1, 2, 3, 5, 10, 15, 30, 60):
        out = resample_bars(bars_1m, interval_min)
        starts = [int(b.bar_start_utc.timestamp()) for b in out]
        assert len(starts) == len(set(starts))
        assert starts == sorted(starts)
        assert out[0].bar_start_utc == start
        for bar in out:
            assert bar.bar_end_utc == bar.bar_start_utc + timedelta(minutes=interval_min)

    with pytest.raises(ValueError):
        resample_bars(bars_1m, 0)
    with pytest.raises(ValueError):
        resample_bars(bars_1m, -5)


def test_aggregator_out_of_order_200ms_tick_updates_prior_bucket_and_resets() -> None:
    agg = MultiTfBarAggregator()
    t_1430 = parse_utc_ts("2026-12-04T14:30:10Z")
    t_1431 = parse_utc_ts("2026-12-04T14:31:00.100Z")
    t_1430_late = parse_utc_ts("2026-12-04T14:30:59.900Z")  # 200ms jitter behind 14:31

    agg.on_tick("SPX", t_1430, 7300.0, 10)
    agg.on_tick("SPX", t_1431, 7305.0, 20)
    agg.on_tick("SPX", t_1430_late, 7302.5, 5)

    # Non-finite / non-positive ticks must be rejected cleanly
    assert agg.on_tick("SPX", t_1431, float("nan"), 10) is None
    assert agg.on_tick("SPX", t_1431, -1.0, 10) is None

    bars_1m = agg.get_bars("SPX", 1)
    assert len(bars_1m) == 2
    assert [int(b.bar_start_utc.timestamp()) for b in bars_1m] == sorted(
        int(b.bar_start_utc.timestamp()) for b in bars_1m
    )
    assert bars_1m[0].open == 7300.0
    assert bars_1m[0].high == 7302.5
    assert bars_1m[0].close == 7302.5
    assert bars_1m[0].volume == 15
    assert bars_1m[1].open == 7305.0
    assert bars_1m[1].volume == 20
    assert agg.current_bar_end_utc("SPX", 5) == parse_utc_ts("2026-12-04T14:35:00Z")

    agg.reset()
    assert agg.get_bars("SPX", 1) == []
    assert agg.current_bar_end_utc("SPX", 5) is None


def test_aggregator_seed_bars_and_tick_stitching() -> None:
    agg = MultiTfBarAggregator()
    t0 = parse_utc_ts("2026-12-04T14:30:00Z")
    agg.seed_bars_1m(
        "SPY",
        [
            OhlcBar(t0, t0 + timedelta(minutes=1), 600.0, 601.0, 599.5, 600.5, 1000),
            OhlcBar(
                t0 + timedelta(minutes=1),
                t0 + timedelta(minutes=2),
                600.5,
                601.5,
                600.0,
                601.0,
                1200,
            ),
        ],
    )
    agg.on_tick("SPY", t0 + timedelta(minutes=1, seconds=30), 602.0, 300)
    bars = agg.get_bars("SPY", 1)
    assert len(bars) == 2
    assert bars[1].high == 602.0
    assert bars[1].close == 602.0
    assert bars[1].volume == 1500


def test_spx_synthetic_vwap_rejects_off_market_and_post_close_spikes() -> None:
    calc = SpxVwapCalculator()
    t0 = parse_utc_ts("2026-12-04T15:20:00Z")  # 10:20 ET (RTH)
    calc.on_index_tick("SPX", t0, 7300.0)
    for i in range(10):
        assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=i), 730.0, 100) is True
    # Inject 2026-12-04 real spike outlier (739.297 = +1.27% off median!)
    assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=11), 739.297, 50000) is False
    # Inject post-close print at 16:05 ET (21:05 UTC)
    assert calc.on_stock_trade("SPY", parse_utc_ts("2026-12-04T21:05:00Z"), 731.0, 50000) is False
    # Reject non-finite / <= 0 inputs cleanly
    assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=12), float("nan"), 100) is False
    assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=12), 0.0, 100) is False
    calc.on_index_tick("SPX", t0 + timedelta(seconds=12), float("inf"))
    calc.on_index_tick("SPX", t0 + timedelta(seconds=12), -5.0)

    assert calc.latest_spx_vwap() == pytest.approx(7300.0, abs=0.5)
    assert calc.latest_spx_spy_ratio() == pytest.approx(10.0, abs=1e-4)

    series = calc.get_vwap_series("SPX")
    assert len(series) == 1
    assert series[0]["time"] == int(t0.timestamp()) // 60 * 60
    assert series[0]["value"] == pytest.approx(7300.0, abs=0.5)


def test_flow_vwap_ignores_small_prints_and_weights_by_delta_premium() -> None:
    calc = SpxVwapCalculator()
    t0 = parse_utc_ts("2026-12-04T15:20:00Z")
    # Below $1,000 threshold -> ignored
    calc.on_spx_0dte_flow(t0, 7350.0, 999.99)
    assert calc.get_flow_vwap_series() == []
    # Invalid prices / premiums -> ignored
    calc.on_spx_0dte_flow(t0, float("nan"), 5000.0)
    calc.on_spx_0dte_flow(t0, -100.0, 5000.0)
    assert calc.get_flow_vwap_series() == []

    # Weighted average: (7300 * 1000 + 7330 * 2000) / 3000 = 7320.0
    calc.on_spx_0dte_flow(t0 + timedelta(seconds=10), 7300.0, 1000.0)
    calc.on_spx_0dte_flow(t0 + timedelta(minutes=1, seconds=5), 7330.0, 2000.0)
    series = calc.get_flow_vwap_series()
    assert len(series) == 2
    assert series[0]["value"] == pytest.approx(7300.0)
    assert series[1]["value"] == pytest.approx(7320.0)
    assert [p["time"] for p in series] == sorted({p["time"] for p in series})


def test_vwap_hydrate_native_equity_vwap_and_reset() -> None:
    calc = SpxVwapCalculator()
    t0 = parse_utc_ts("2026-12-04T15:20:00Z")
    t1 = t0 + timedelta(minutes=1)

    calc.hydrate(
        vwap_state={
            "spy_sum_pv": 600.0 * 1000.0,
            "spy_sum_v": 1000.0,
            "spx_spy_ratio_ema": 10.0,
            "flow_sum_up": 6000.0 * 5000.0,
            "flow_sum_p": 5000.0,
        },
        spx_vwap_1m=[{"time": int(t0.timestamp()), "ts_utc": "2026-12-04T15:20:00Z", "value": 6000.0}],
        flow_vwap_1m=[{"time": int(t0.timestamp()), "ts_utc": "2026-12-04T15:20:00Z", "value": 6000.0}],
    )
    assert calc.latest_spx_vwap() == pytest.approx(6000.0)
    assert calc.latest_spx_spy_ratio() == pytest.approx(10.0)
    assert calc.get_vwap_series("SPX") == [{"time": int(t0.timestamp()), "value": 6000.0}]
    assert calc.get_flow_vwap_series() == [{"time": int(t0.timestamp()), "value": 6000.0}]

    # Native equity VWAP for TSLA: (250*100 + 252*300)/400 = 251.5
    assert calc.on_stock_trade("TSLA", t0, 250.0, 100) is True
    assert calc.on_stock_trade("TSLA", t1, 252.0, 300) is True
    tsla_series = calc.get_vwap_series("TSLA")
    assert len(tsla_series) == 2
    assert tsla_series[0]["value"] == pytest.approx(250.0)
    assert tsla_series[1]["value"] == pytest.approx(251.5)

    calc.reset()
    assert calc.latest_spx_vwap() is None
    assert calc.latest_spx_spy_ratio() is None
    assert calc.get_vwap_series("SPX") == []
    assert calc.get_vwap_series("TSLA") == []
    assert calc.get_flow_vwap_series() == []
    assert calc._trade_med_sorted == {}


def test_vwap_rolling_60_median_bisect_matches_statistics_median() -> None:
    import statistics

    calc = SpxVwapCalculator(outlier_band_pct=0.05)
    t0 = parse_utc_ts("2026-12-04T15:20:00Z")
    prices = [100.0 + ((i * 7) % 9) * 0.1 for i in range(95)]
    for i, px in enumerate(prices):
        assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=i), px, 10) is True
        win = calc._trade_med_win["SPY"]
        sbuf = calc._trade_med_sorted["SPY"]
        assert sbuf == sorted(win)
        if len(sbuf) >= 5:
            mid = len(sbuf) >> 1
            med = sbuf[mid] if (len(sbuf) & 1) else 0.5 * (sbuf[mid - 1] + sbuf[mid])
            assert med == pytest.approx(statistics.median(win))
    assert len(calc._trade_med_sorted["SPY"]) == 60
    # Outlier >5% above evicted rolling median still rejected
    assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=100), 112.0, 10) is False
    calc.reset()
    assert calc._trade_med_sorted == {}
