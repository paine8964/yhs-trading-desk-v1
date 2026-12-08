from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone

import pytest

from core.engine.schemas import (
    ChainGeneration,
    HybridGexSnapshot,
    OptionContract,
    RndConeSnapshot,
    RndDensityPoint,
    SpatialFieldSnapshot,
    SpatialSynthesis,
    to_dict,
)
from core.options_math.bsm import bsm_greeks, tau_years_act365
from core.options_math.rnd_cone import (
    RndConeTracker,
    compute_rnd_snapshot,
    weighted_pava_nondecreasing,
)


def _make_synthetic_chain(
    *,
    spot: float = 7275.0,
    forward: float | None = None,
    strikes: list[float] | None = None,
    seconds_to_close: float = 10800.0,
    iv_fn=None,
    price_fn=None,
    spread_fn=None,
    as_of_utc: datetime | None = None,
    extra_contracts: list[OptionContract] | None = None,
) -> ChainGeneration:
    fwd = spot if forward is None else forward
    tau = tau_years_act365(seconds_to_close)
    grid = strikes if strikes is not None else [float(k) for k in range(7125, 7430, 5)]
    ts = as_of_utc or datetime(2026, 12, 7, 18, 0, 0, tzinfo=timezone.utc)

    contracts: list[OptionContract] = []
    for k in grid:
        for right in ("C", "P"):
            if price_fn is not None:
                mid = float(price_fn(k, right, fwd, tau))
                iv = 0.18
            else:
                iv = float(iv_fn(k)) if iv_fn is not None else 0.18
                mid = bsm_greeks(fwd, k, tau, iv, right, r=0.0)["price"]

            spread = float(spread_fn(k, right, mid)) if spread_fn is not None else max(0.10, min(1.0, 0.02 * mid + 0.10))
            bid = max(0.0, mid - 0.5 * spread)
            ask = mid + 0.5 * spread
            if ask <= 0.0:
                ask = 0.05
            contracts.append(
                OptionContract(
                    contract_symbol=f"SPX261207{right}{int(k)}",
                    strike_usd=k,
                    right=right,
                    bid_usd=bid,
                    ask_usd=ask,
                    open_interest=500,
                    implied_vol=iv,
                )
            )

    if extra_contracts:
        contracts.extend(extra_contracts)

    return ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=ts,
        spot_usd=spot,
        contracts=contracts,
    )


def test_weighted_pava_enforces_nondecreasing_and_weighted_mean() -> None:
    values = [0.0, -0.4, -0.6, -0.2]
    weights = [1.0, 2.5, 1.5, 3.0]

    result = weighted_pava_nondecreasing(values, weights)

    assert len(result) == len(values)
    for idx in range(len(result) - 1):
        assert result[idx] <= result[idx + 1] + 1e-12

    in_mean = sum(v * w for v, w in zip(values, weights)) / sum(weights)
    out_mean = sum(v * w for v, w in zip(result, weights)) / sum(weights)
    assert out_mean == pytest.approx(in_mean, abs=1e-12)
    # First 3 entries must pool together; 4th stays -0.2 since pooled mean is (-1.9)/5.0 = -0.38 < -0.2.
    assert result[0] == pytest.approx(-0.38, abs=1e-12)
    assert result[1] == pytest.approx(-0.38, abs=1e-12)
    assert result[2] == pytest.approx(-0.38, abs=1e-12)
    assert result[3] == pytest.approx(-0.2, abs=1e-12)


def test_rnd_pava_bl_eliminates_butterfly_arbitrage_and_is_strictly_nonnegative() -> None:
    spot = 7275.0
    seconds_to_close = 10800.0
    tau = tau_years_act365(seconds_to_close)

    def jagged_price(k: float, right: str, fwd: float, t: float) -> float:
        base = bsm_greeks(fwd, k, t, 0.18, right, r=0.0)["price"]
        # Inject alternating bid-ask noise + explicit butterfly arbitrage violation at 7280
        noise = 0.20 if (int(k) // 5) % 2 == 0 else -0.20
        bump = 2.50 if k == 7280.0 and right == "C" else 0.0
        return max(0.05, base + noise + bump)

    chain = _make_synthetic_chain(
        spot=spot,
        seconds_to_close=seconds_to_close,
        price_fn=jagged_price,
    )

    snap = compute_rnd_snapshot(chain, tau_years=tau, seconds_to_close=seconds_to_close)
    assert snap is not None
    assert snap.method == "pava_bl"
    assert snap.interior_mass >= 0.50
    assert len(snap.density_curve) >= 10

    for pt in snap.density_curve:
        assert math.isfinite(pt.pdf) and pt.pdf >= 0.0
        assert math.isfinite(pt.cdf) and 0.0 <= pt.cdf <= 1.0

    for i in range(len(snap.density_curve) - 1):
        assert snap.density_curve[i].strike < snap.density_curve[i + 1].strike
        assert snap.density_curve[i].cdf <= snap.density_curve[i + 1].cdf + 1e-12

    quantiles = [snap.p05, snap.p16, snap.p25, snap.p50, snap.p75, snap.p84, snap.p95]
    for q in quantiles:
        assert math.isfinite(q)
    for i in range(len(quantiles) - 1):
        assert quantiles[i] <= quantiles[i + 1]

    for val in (snap.rnd_mean, snap.rnd_std, snap.rnd_skew, snap.rnd_excess_kurtosis):
        assert math.isfinite(val)
    assert snap.rnd_std > 0.0

    assert snap.left_wing_1s == pytest.approx(snap.p50 - snap.p16, abs=1e-9)
    assert snap.right_wing_1s == pytest.approx(snap.p84 - snap.p50, abs=1e-9)
    assert snap.tail_asymmetry_pts == pytest.approx(
        snap.left_wing_1s - snap.right_wing_1s, abs=1e-9
    )


def test_rnd_captures_left_skew_crash_tail() -> None:
    spot = 7275.0
    seconds_to_close = 21600.0  # 6h remaining (morning 0DTE session)
    tau = tau_years_act365(seconds_to_close)

    def skew_iv(k: float) -> float:
        return 0.16 + max(0.0, (spot - k) / spot) * 2.5

    chain = _make_synthetic_chain(
        spot=spot,
        seconds_to_close=seconds_to_close,
        iv_fn=skew_iv,
    )

    snap = compute_rnd_snapshot(chain, tau_years=tau, seconds_to_close=seconds_to_close)
    assert snap is not None
    assert snap.method == "pava_bl"
    assert snap.rnd_skew < -0.15
    assert snap.tail_asymmetry_pts > 0.0


def test_rnd_detects_bimodal_distribution() -> None:
    spot = 7280.0
    seconds_to_close = 10800.0
    tau = tau_years_act365(seconds_to_close)
    f1, f2 = 7250.0, 7310.0
    sigma_mode = 0.06

    def mixture_price(k: float, right: str, _fwd: float, t: float) -> float:
        p1 = bsm_greeks(f1, k, t, sigma_mode, right, r=0.0)["price"]
        p2 = bsm_greeks(f2, k, t, sigma_mode, right, r=0.0)["price"]
        return 0.5 * p1 + 0.5 * p2

    chain = _make_synthetic_chain(
        spot=spot,
        forward=spot,
        strikes=[float(k) for k in range(7150, 7415, 5)],
        seconds_to_close=seconds_to_close,
        price_fn=mixture_price,
        spread_fn=lambda k, r, m: 0.05 if m >= 0.05 else 0.02,
    )

    snap = compute_rnd_snapshot(
        chain,
        tau_years=tau,
        seconds_to_close=seconds_to_close,
        forward=spot,
        atm_iv=0.18,
        synced=True,
    )
    assert snap is not None
    assert snap.method == "pava_bl"
    assert snap.is_bimodal is True
    assert snap.secondary_mode_strike is not None

    modes_sorted = sorted([snap.mode_strike, snap.secondary_mode_strike])
    assert abs(modes_sorted[0] - 7250.0) <= 5.0
    assert abs(modes_sorted[1] - 7310.0) <= 5.0
    assert {round(snap.mode_strike, -1), round(snap.secondary_mode_strike, -1)} == {
        7250.0,
        7310.0,
    }


def test_rnd_bsm_fallback_under_5min_or_sparse_or_unsynced() -> None:
    fwd = 7275.0
    iv = 0.20

    def _assert_bsm_fallback(snap, tau: float) -> None:
        assert snap is not None
        assert snap.method == "bsm_fallback"
        expected_p50 = fwd * math.exp(-0.5 * iv * iv * tau)
        expected_mode = fwd * math.exp(-1.5 * iv * iv * tau)
        assert snap.p50 == pytest.approx(expected_p50, rel=1e-9)
        assert snap.mode_strike == pytest.approx(expected_mode, rel=1e-9)
        assert snap.is_bimodal is False
        assert snap.secondary_mode_strike is None
        assert len(snap.density_curve) >= 10
        for pt in snap.density_curve:
            assert math.isfinite(pt.pdf) and pt.pdf >= 0.0
            assert math.isfinite(pt.cdf) and 0.0 <= pt.cdf <= 1.0
        assert snap.p05 <= snap.p16 <= snap.p25 <= snap.p50 <= snap.p75 <= snap.p84 <= snap.p95

    # Case 1: seconds_to_close < 300s
    tau_short = tau_years_act365(180.0)
    chain_full = _make_synthetic_chain(spot=fwd, seconds_to_close=180.0, iv_fn=lambda _: iv)
    snap_short = compute_rnd_snapshot(
        chain_full, tau_years=tau_short, seconds_to_close=180.0, forward=fwd, atm_iv=iv, synced=True
    )
    _assert_bsm_fallback(snap_short, tau_short)

    # Case 2: < 10 valid strikes
    tau_3h = tau_years_act365(10800.0)
    chain_sparse = _make_synthetic_chain(
        spot=fwd,
        strikes=[7255.0, 7260.0, 7265.0, 7270.0, 7275.0, 7280.0, 7285.0, 7290.0],
        seconds_to_close=10800.0,
        iv_fn=lambda _: iv,
    )
    snap_sparse = compute_rnd_snapshot(
        chain_sparse, tau_years=tau_3h, seconds_to_close=10800.0, forward=fwd, atm_iv=iv, synced=True
    )
    _assert_bsm_fallback(snap_sparse, tau_3h)

    # Case 3: < 3 strikes on one side of F
    chain_one_sided = _make_synthetic_chain(
        spot=fwd,
        strikes=[7265.0, 7270.0] + [float(k) for k in range(7275, 7345, 5)],
        seconds_to_close=10800.0,
        iv_fn=lambda _: iv,
    )
    snap_one_sided = compute_rnd_snapshot(
        chain_one_sided,
        tau_years=tau_3h,
        seconds_to_close=10800.0,
        forward=fwd,
        atm_iv=iv,
        synced=True,
    )
    _assert_bsm_fallback(snap_one_sided, tau_3h)

    # Case 4: synced=False with valid (forward, atm_iv)
    snap_unsynced = compute_rnd_snapshot(
        chain_full,
        tau_years=tau_3h,
        seconds_to_close=10800.0,
        forward=fwd,
        atm_iv=iv,
        synced=False,
    )
    _assert_bsm_fallback(snap_unsynced, tau_3h)

    # Case 5: degenerate, duplicate, inverted-spread, NaN/Inf quotes must never raise
    bad_contracts = [
        OptionContract("BAD1", 7275.0, "C", bid_usd=10.0, ask_usd=8.0),  # inverted
        OptionContract("BAD2", 7275.0, "C", bid_usd=float("nan"), ask_usd=10.0),
        OptionContract("BAD3", 7275.0, "P", bid_usd=-1.0, ask_usd=2.0),
        OptionContract("BAD4", 7275.0, "C", bid_usd=0.0, ask_usd=0.0),
        OptionContract("BAD5", 7280.0, "C", bid_usd=1.0, ask_usd=50.0),  # wide spread
        OptionContract("BAD6", float("inf"), "C", bid_usd=1.0, ask_usd=2.0),
        OptionContract("DUP1", 7275.0, "C", bid_usd=5.0, ask_usd=15.0),
        OptionContract("DUP2", 7275.0, "C", bid_usd=9.8, ask_usd=10.2),
    ]
    chain_bad = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=datetime(2026, 12, 7, 18, 0, 0, tzinfo=timezone.utc),
        spot_usd=fwd,
        contracts=bad_contracts,
    )
    snap_bad = compute_rnd_snapshot(
        chain_bad, tau_years=tau_3h, seconds_to_close=10800.0, forward=fwd, atm_iv=iv, synced=True
    )
    _assert_bsm_fallback(snap_bad, tau_3h)


def test_rnd_tracker_minute_dedup_and_serialization() -> None:
    tracker = RndConeTracker()
    base_ts = datetime(2026, 12, 7, 18, 0, 10, tzinfo=timezone.utc)
    tau = tau_years_act365(10800.0)

    c1 = _make_synthetic_chain(spot=7275.0, seconds_to_close=10800.0, as_of_utc=base_ts)
    c2 = _make_synthetic_chain(
        spot=7277.0,
        seconds_to_close=10770.0,
        as_of_utc=base_ts + timedelta(seconds=30),
    )
    c3 = _make_synthetic_chain(
        spot=7280.0,
        seconds_to_close=10710.0,
        as_of_utc=base_ts + timedelta(seconds=90),
    )

    s1 = tracker.on_chain(c1, tau_years=tau, seconds_to_close=10800.0)
    s2 = tracker.on_chain(c2, tau_years=tau_years_act365(10770.0), seconds_to_close=10770.0)
    s3 = tracker.on_chain(c3, tau_years=tau_years_act365(10710.0), seconds_to_close=10710.0)

    assert s1 is not None and s2 is not None and s3 is not None
    assert tracker.latest("SPX") == s3

    series = tracker.get_series("SPX")
    assert len(series) == 2
    assert series[0]["time"] < series[1]["time"]
    assert series[0]["spot"] == pytest.approx(7277.0)  # second frame overwrote same minute
    assert series[1]["spot"] == pytest.approx(7280.0)

    expected_keys = {
        "time",
        "spot",
        "p05",
        "p16",
        "p50",
        "p84",
        "p95",
        "mode_strike",
        "method",
    }
    for row in series:
        assert set(row.keys()) == expected_keys

    snap_dict = tracker.snapshot_dict("SPX")
    assert set(snap_dict.keys()) == {"latest", "series"}
    assert isinstance(snap_dict["latest"], dict)
    assert snap_dict["latest"]["ticker"] == "SPX"
    assert snap_dict["latest"]["method"] == "pava_bl"
    assert isinstance(snap_dict["latest"]["density_curve"], list)
    assert snap_dict["series"] == series

    tracker.reset()
    assert tracker.latest("SPX") is None
    assert tracker.get_series("SPX") == []
    assert tracker.snapshot_dict("SPX") == {"latest": None, "series": []}


def test_rnd_low_interior_mass_triggers_bsm_fallback() -> None:
    # Very narrow strike span around spot with huge IV -> interior_mass < 0.50 -> bsm_fallback
    fwd = 7275.0
    iv = 0.80
    seconds_to_close = 21600.0
    tau = tau_years_act365(seconds_to_close)
    narrow_strikes = [float(k) for k in range(7250, 7305, 5)]  # 11 strikes, +/-25 pts vs ~150 pt 1-sigma

    chain = _make_synthetic_chain(
        spot=fwd,
        forward=fwd,
        strikes=narrow_strikes,
        seconds_to_close=seconds_to_close,
        iv_fn=lambda _: iv,
    )

    snap = compute_rnd_snapshot(
        chain, tau_years=tau, seconds_to_close=seconds_to_close, forward=fwd, atm_iv=iv, synced=True
    )
    assert snap is not None
    assert snap.method == "bsm_fallback"
    assert snap.p50 == pytest.approx(fwd * math.exp(-0.5 * iv * iv * tau), rel=1e-9)


def test_rnd_dedup_smallest_spread_and_tail_quote_gating() -> None:
    fwd = 7275.0
    seconds_to_close = 10800.0
    tau = tau_years_act365(seconds_to_close)

    # Corrupt duplicate at 7290 Call with wide spread (should lose to tight quote)
    # Plus zero-bid tail quotes outside primary span (allowed) vs inside primary span (ignored)
    extra = [
        OptionContract("DUP_WIDE", 7290.0, "C", bid_usd=1.0, ask_usd=20.0, implied_vol=0.50),
        OptionContract("TAIL_OUT_L", 7115.0, "P", bid_usd=0.0, ask_usd=0.15, implied_vol=0.25),
        OptionContract("TAIL_OUT_R", 7435.0, "C", bid_usd=0.0, ask_usd=0.15, implied_vol=0.25),
        OptionContract("TAIL_TOO_HIGH", 7440.0, "C", bid_usd=0.0, ask_usd=0.50, implied_vol=0.25),
    ]
    chain = _make_synthetic_chain(
        spot=fwd,
        seconds_to_close=seconds_to_close,
        iv_fn=lambda _: 0.18,
        extra_contracts=extra,
    )

    snap = compute_rnd_snapshot(chain, tau_years=tau, seconds_to_close=seconds_to_close)
    assert snap is not None
    assert snap.method == "pava_bl"
    assert snap.p50 == pytest.approx(fwd, abs=3.0)
    assert all(pt.pdf >= 0.0 and math.isfinite(pt.pdf) for pt in snap.density_curve)


def test_spatial_schemas_frozen_and_serializable() -> None:
    ts = datetime(2026, 12, 7, 18, 0, 0, tzinfo=timezone.utc)
    pt = RndDensityPoint(strike=7275.0, pdf=0.02, cdf=0.5)
    gex = HybridGexSnapshot(
        ticker="SPX",
        as_of_utc=ts,
        spot_usd=7275.0,
        track_mode="auto",
        active_track="pro",
    )
    syn = SpatialSynthesis(potential_regime="pinned_positive")
    field_snap = SpatialFieldSnapshot(
        schema_version="spatial_field.v1",
        ticker="SPX",
        as_of_utc=ts,
        spot_usd=7275.0,
        track_mode="auto",
        active_track="pro",
        hybrid_gex=gex,
        rnd_cone={"latest": None, "series": []},
        synthesis=syn,
    )

    with pytest.raises(AttributeError):
        pt.pdf = 0.5  # type: ignore[misc]
    with pytest.raises(AttributeError):
        gex.spot_usd = 7000.0  # type: ignore[misc]
    with pytest.raises(AttributeError):
        syn.potential_regime = "neutral"  # type: ignore[misc]
    with pytest.raises(AttributeError):
        field_snap.ticker = "NDX"  # type: ignore[misc]

    payload = to_dict(field_snap)
    assert payload["schema_version"] == "spatial_field.v1"
    assert payload["as_of_utc"] == "2026-12-07T18:00:00Z"
    assert payload["hybrid_gex"]["active_track"] == "pro"
    assert payload["synthesis"]["potential_regime"] == "pinned_positive"

