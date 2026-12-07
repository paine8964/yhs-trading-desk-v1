from __future__ import annotations

import math

import pytest

from core.flow_pulse.ladder import ACTIVE_BUY_SIDES, ACTIVE_SELL_SIDES, SpxFlowLadderEngine


def test_cp_net_rolling_windows_net_ask_buy_bias_and_mid_package_exclusion() -> None:
    eng = SpxFlowLadderEngine()
    # Minute 15:00: Call Ask Buy +$500k, Put Ask Buy +$200k -> c_net=+500k, p_net=+200k, net_bias=+300k
    eng.on_flow(
        {
            "aggregate_id": "a1",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 500,
            "premium_usd": 500_000,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:00:10Z",
        },
        delta_lookup=lambda k, r, s: 0.50,
    )
    eng.on_flow(
        {
            "aggregate_id": "a2",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "P",
            "side": "at_ask",
            "min_strike_usd": 7395.0,
            "max_strike_usd": 7395.0,
            "contracts": 200,
            "premium_usd": 200_000,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:00:20Z",
        },
        delta_lookup=lambda k, r, s: -0.45,
    )
    # Mid & Package MUST NOT pollute C净, P净, or NET ASK-BUY BIAS
    eng.on_flow(
        {
            "aggregate_id": "a3",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "mid",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 999,
            "premium_usd": 999_000,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:00:30Z",
        }
    )
    eng.on_flow(
        {
            "aggregate_id": "a4",
            "kind": "package",
            "ticker": "SPX",
            "min_dte": 0,
            "right": None,
            "side": None,
            "min_strike_usd": 7390.0,
            "max_strike_usd": 7410.0,
            "contracts": 1000,
            "premium_usd": 2_000_000,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:00:40Z",
        }
    )
    # Minute 15:12 (outside 10m rolling window from 15:00!): Put Ask Buy +$1,000k
    eng.on_flow(
        {
            "aggregate_id": "a5",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "P",
            "side": "above_ask",
            "min_strike_usd": 7395.0,
            "max_strike_usd": 7395.0,
            "contracts": 1000,
            "premium_usd": 1_000_000,
            "underlying_price_usd": 7395.0,
            "occurred_at": "2026-12-04T15:12:05Z",
        },
        delta_lookup=lambda k, r, s: -0.50,
    )

    res10 = eng.get_cp_net_series(window_min=10)
    assert res10["window_min"] == 10
    assert res10["latest"]["c_net"] == pytest.approx(0.0)
    assert res10["latest"]["p_net"] == pytest.approx(1_000_000.0)
    assert res10["latest"]["diff"] == pytest.approx(-1_000_000.0)
    # Cumulative NET ASK-BUY BIAS since 09:30 = +300k - 1,000k = -700k
    assert res10["latest"]["net_bias"] == pytest.approx(-700_000.0)
    assert len(res10["series"]) == 2
    assert res10["series"][0]["time"] < res10["series"][1]["time"]

    res_all = eng.get_cp_net_series(window_min=None)
    assert res_all["latest"]["c_net"] == pytest.approx(500_000.0)
    assert res_all["latest"]["p_net"] == pytest.approx(1_200_000.0)

    # Arbitrary window_min (e.g. 1, 2, 3, 5, 15, 30) works and invalid raises ValueError
    res15 = eng.get_cp_net_series(window_min=15)
    assert res15["latest"]["c_net"] == pytest.approx(500_000.0)
    assert res15["latest"]["p_net"] == pytest.approx(1_200_000.0)
    res1 = eng.get_cp_net_series(window_min=1)
    assert res1["latest"]["c_net"] == pytest.approx(0.0)
    assert res1["latest"]["p_net"] == pytest.approx(1_000_000.0)
    with pytest.raises(ValueError):
        eng.get_cp_net_series(window_min=0)
    with pytest.raises(ValueError):
        eng.get_cp_net_series(window_min=-5)

    # Delta thrust: 7400C buy (+500*100*0.5*7400 = +$185M), 7395P buy (-200*100*0.45*7400 - 1000*100*0.5*7395)
    dt_sess = eng.get_delta_thrust_profile(window_min=None)
    assert dt_sess[7400.0] == pytest.approx(185_000_000.0)
    assert dt_sess[7395.0] < -400_000_000.0
    dt_5m = eng.get_delta_thrust_profile(window_min=5)
    assert 7400.0 not in dt_5m  # 15:00 aged out of 5m window at 15:12
    assert dt_5m[7395.0] == pytest.approx(-1000 * 100 * 0.50 * 7395.0)
    assert any(w.kind == "package" for w in eng.get_whales("package"))


def test_incremental_differ_and_idempotent_replay_and_sell_sides() -> None:
    eng = SpxFlowLadderEngine()
    assert ACTIVE_BUY_SIDES == frozenset({"at_ask", "above_ask", "above_mid"})
    assert ACTIVE_SELL_SIDES == frozenset({"at_bid", "below_bid", "below_mid"})

    # Frame 1 of agg_1: 100 contracts, $100k Call Buy
    w1 = eng.on_flow(
        {
            "aggregate_id": "agg_1",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "above_mid",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 100,
            "premium_usd": 100_000.0,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:01:05Z",
        },
        delta_lookup=lambda k, r, s: 0.5,
    )
    assert w1 is not None and w1.contracts == 100 and w1.premium_usd == pytest.approx(100_000.0)

    # Exact duplicate replay -> no-op, returns None, no double-count
    dup = eng.on_flow(
        {
            "aggregate_id": "agg_1",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "above_mid",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 100,
            "premium_usd": 100_000.0,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:01:05Z",
        },
        delta_lookup=lambda k, r, s: 0.5,
    )
    assert dup is None

    # Frame 2 of agg_1: cumulative grows to 160 contracts, $160k -> delta +60 / +$60k
    w2 = eng.on_flow(
        {
            "aggregate_id": "agg_1",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "above_mid",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 160,
            "premium_usd": 160_000.0,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:01:15Z",
        },
        delta_lookup=lambda k, r, s: 0.5,
    )
    assert w2 is not None and w2.contracts == 160 and w2.premium_usd == pytest.approx(160_000.0)
    assert len(eng.get_whales("all")) == 1

    # Put Sell (below_mid): bullish (+1 dir_sign) and subtracts from p_net!
    eng.on_flow(
        {
            "aggregate_id": "agg_ps",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "P",
            "side": "below_mid",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 40,
            "premium_usd": 40_000.0,
            "underlying_price_usd": 7400.0,
            "occurred_at": "2026-12-04T15:01:30Z",
        },
        delta_lookup=lambda k, r, s: -0.5,
    )

    ladder = eng.get_strike_ladder()
    assert ladder["totals"]["call_contracts"] == 160
    assert ladder["totals"]["call_prem_usd"] == pytest.approx(160_000.0)
    assert ladder["totals"]["put_contracts"] == 40
    assert ladder["totals"]["put_prem_usd"] == pytest.approx(40_000.0)
    row = ladder["rows"][0]
    assert row["call_buy_pct"] == pytest.approx(100.0)
    assert row["put_buy_pct"] == pytest.approx(0.0)

    cp = eng.get_cp_net_series(window_min=5)
    assert cp["latest"]["c_net"] == pytest.approx(160_000.0)
    assert cp["latest"]["p_net"] == pytest.approx(-40_000.0)
    # bar_net = (160k - 0) - (0 - 40k) = +200k
    assert cp["latest"]["bar_net"] == pytest.approx(200_000.0)
    assert cp["latest"]["net_bias"] == pytest.approx(200_000.0)

    # Delta thrust: Call Buy (+160*100*0.5*7400) + Put Sell (+40*100*0.5*7400) = +200*100*0.5*7400
    dt = eng.get_delta_thrust_profile()
    assert dt[7400.0] == pytest.approx(200 * 100 * 0.5 * 7400.0)


def test_strike_ladder_descending_sort_spot_slicing_and_package_totals() -> None:
    eng = SpxFlowLadderEngine()
    for idx, strike in enumerate(range(7300, 7450, 5)):  # 30 strikes
        eng.on_flow(
            {
                "aggregate_id": f"k_{idx}",
                "kind": "order",
                "ticker": "SPX",
                "min_dte": 0,
                "right": "C" if strike >= 7375 else "P",
                "side": "at_ask" if idx % 2 == 0 else "at_bid",
                "min_strike_usd": float(strike),
                "max_strike_usd": float(strike),
                "contracts": 10,
                "premium_usd": 5_000.0,
                "occurred_at": "2026-12-04T15:05:00Z",
            }
        )
    # Package incremental update must count once in package_count
    eng.on_flow(
        {
            "aggregate_id": "pkg_1",
            "kind": "package",
            "ticker": "SPX",
            "min_dte": 0,
            "min_strike_usd": 7370.0,
            "max_strike_usd": 7380.0,
            "contracts": 50,
            "premium_usd": 30_000.0,
            "occurred_at": "2026-12-04T15:05:10Z",
        }
    )
    eng.on_flow(
        {
            "aggregate_id": "pkg_1",
            "kind": "package",
            "ticker": "SPX",
            "min_dte": 0,
            "min_strike_usd": 7370.0,
            "max_strike_usd": 7380.0,
            "contracts": 80,
            "premium_usd": 45_000.0,
            "occurred_at": "2026-12-04T15:05:20Z",
        }
    )

    ladder = eng.get_strike_ladder(spot=7375.0, window_strikes=10)
    rows = ladder["rows"]
    assert len(rows) == 10
    strikes = [r["strike"] for r in rows]
    assert strikes == sorted(strikes, reverse=True)
    assert 7375.0 in strikes
    # Totals cover ALL 30 strikes, not just the 10 sliced rows
    assert ladder["totals"]["call_contracts"] + ladder["totals"]["put_contracts"] == 300
    assert ladder["totals"]["package_count"] == 1
    assert ladder["totals"]["package_prem_usd"] == pytest.approx(45_000.0)


def test_whale_filters_timestamps_and_invalid_inputs() -> None:
    eng = SpxFlowLadderEngine()
    # Non-finite or negative inputs rejected cleanly
    assert eng.on_flow({"aggregate_id": "bad1", "contracts": -1, "premium_usd": 50_000, "occurred_at": "2026-12-04T15:00:00Z"}) is None
    assert eng.on_flow({"aggregate_id": "bad2", "contracts": 10, "premium_usd": float("nan"), "occurred_at": "2026-12-04T15:00:00Z"}) is None
    assert eng.on_flow({"aggregate_id": "bad3", "contracts": 10, "premium_usd": float("inf"), "occurred_at": "2026-12-04T15:00:00Z"}) is None
    assert eng.on_flow({"aggregate_id": "spy1", "ticker": "SPY", "contracts": 100, "premium_usd": 100_000, "occurred_at": "2026-12-04T15:00:00Z"}) is None

    # Timestamp fallback chain: bucket_end_at -> bucket_start_at -> _received_at
    w_sweep = eng.on_flow(
        {
            "aggregate_id": "w_sweep",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 20,
            "premium_usd": 12_000.0,
            "has_sweep": True,
            "bucket_end_at": "2026-12-04T15:01:00Z",
        }
    )
    w_large = eng.on_flow(
        {
            "aggregate_id": "w_large",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 5,
            "right": "P",
            "side": "at_ask",
            "min_strike_usd": 7300.0,
            "max_strike_usd": 7300.0,
            "contracts": 50,
            "premium_usd": 80_000.0,
            "has_sweep": False,
            "bucket_start_at": "2026-12-04T15:02:00Z",
        }
    )
    w_pkg = eng.on_flow(
        {
            "aggregate_id": "w_pkg",
            "kind": "package",
            "ticker": "SPX",
            "min_dte": 0,
            "min_strike_usd": 7390.0,
            "max_strike_usd": 7410.0,
            "contracts": 30,
            "premium_usd": 30_000.0,
            "_received_at": "2026-12-04T15:03:00Z",
        }
    )
    assert w_sweep is not None and w_large is not None and w_pkg is not None
    # Non-0DTE w_large must NOT enter 0DTE ladder or C净/P净
    assert 7300.0 not in {r["strike"] for r in eng.get_strike_ladder()["rows"]}

    assert [w.aggregate_id for w in eng.get_whales("all")] == ["w_pkg", "w_large", "w_sweep"]
    assert [w.aggregate_id for w in eng.get_whales("sweep")] == ["w_sweep"]
    assert [w.aggregate_id for w in eng.get_whales("large50k")] == ["w_large"]
    assert [w.aggregate_id for w in eng.get_whales("0dte")] == ["w_pkg", "w_sweep"]
    assert [w.aggregate_id for w in eng.get_whales("package")] == ["w_pkg"]
    with pytest.raises(ValueError):
        eng.get_whales("invalid_mode")


def test_hydrate_from_bootstrap_cache_payload_and_reset() -> None:
    eng = SpxFlowLadderEngine()
    boot_payload = {
        "session_date": "2026-12-04",
        "ticker": "SPX",
        "ts_utc": "2026-12-04T15:05:30Z",
        "flow_ladder_0dte": {
            "7400.0": {
                "strike_usd": 7400.0,
                "call_contracts": 100,
                "call_prem_usd": 100_000.0,
                "call_buy_prem_usd": 80_000.0,
                "call_sell_prem_usd": 20_000.0,
                "put_contracts": 50,
                "put_prem_usd": 50_000.0,
                "put_buy_prem_usd": 10_000.0,
                "put_sell_prem_usd": 40_000.0,
                "net_delta_thrust_usd": 20_000_000.0,
            }
        },
        "flow_minute_buckets": [
            {
                "minute_ts": 1796396400,
                "ts_utc": "2026-12-04T15:00:00Z",
                "call_buy": 80_000.0,
                "call_sell": 20_000.0,
                "put_buy": 10_000.0,
                "put_sell": 40_000.0,
            }
        ],
        "delta_thrust_session": {"7400.0": 20_000_000.0},
        "delta_thrust_15m": {"7400.0": 15_000_000.0},
        "recent_whales": [
            {
                "aggregate_id": "wh_boot",
                "kind": "order",
                "occurred_at": "2026-12-04T15:00:10Z",
                "contract_symbol": "SPX261204C07400000",
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7400.0,
                "max_strike_usd": 7400.0,
                "min_dte": 0,
                "contracts": 100,
                "premium_usd": 100_000.0,
                "has_sweep": True,
            }
        ],
        "active_aggregate_ids": {
            "wh_boot": [100, 100_000.0, 1796396410.0],
        },
    }

    eng.hydrate(boot_payload)
    ladder = eng.get_strike_ladder()
    assert ladder["rows"][0]["strike"] == 7400.0
    assert ladder["rows"][0]["call_buy_pct"] == pytest.approx(80.0)
    assert ladder["rows"][0]["put_buy_pct"] == pytest.approx(20.0)

    cp = eng.get_cp_net_series(window_min=10)
    assert cp["latest"]["c_net"] == pytest.approx(60_000.0)
    assert cp["latest"]["p_net"] == pytest.approx(-30_000.0)
    assert cp["latest"]["net_bias"] == pytest.approx(90_000.0)

    assert eng.get_delta_thrust_profile(window_min=None)[7400.0] == pytest.approx(20_000_000.0)
    assert eng.get_delta_thrust_profile(window_min=15)[7400.0] == pytest.approx(15_000_000.0)
    assert len(eng.get_whales("all")) == 1

    # Replaying wh_boot after hydrate MUST be deduplicated cleanly
    assert (
        eng.on_flow(
            {
                "aggregate_id": "wh_boot",
                "kind": "order",
                "ticker": "SPX",
                "min_dte": 0,
                "right": "C",
                "side": "at_ask",
                "min_strike_usd": 7400.0,
                "max_strike_usd": 7400.0,
                "contracts": 100,
                "premium_usd": 100_000.0,
                "occurred_at": "2026-12-04T15:00:10Z",
            }
        )
        is None
    )
    assert eng.get_strike_ladder()["totals"]["call_contracts"] == 100

    # Out-of-order older bucket cannot break ascending time invariant
    eng.on_flow(
        {
            "aggregate_id": "earlier_1459",
            "kind": "order",
            "ticker": "SPX",
            "min_dte": 0,
            "right": "C",
            "side": "at_ask",
            "min_strike_usd": 7400.0,
            "max_strike_usd": 7400.0,
            "contracts": 10,
            "premium_usd": 10_000.0,
            "occurred_at": "2026-12-04T14:59:10Z",
        }
    )
    times = [pt["time"] for pt in eng.get_cp_net_series(window_min=10)["series"]]
    assert times == sorted(times)
    assert len(times) == len(set(times))

    eng.reset()
    assert eng.get_strike_ladder()["rows"] == []
    assert eng.get_cp_net_series()["series"] == []
    assert eng.get_whales() == []
    assert eng.get_delta_thrust_profile() == {}
