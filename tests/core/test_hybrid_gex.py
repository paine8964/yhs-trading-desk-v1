"""Unit tests for HybridGexEngine (dual-track Pro/Pro+, unit isolation, BSM reval, O(1) flow, dg/dt)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from core.engine.schemas import (
    ChainGeneration,
    DealerGexNode,
    DealerGexSnapshot,
    DealerHeatmapCell,
    DealerHeatmapSnapshot,
    OptionContract,
)
from core.options_math.bsm import bsm_greeks, tau_years_act365
from core.options_math.hybrid_gex import HybridGexEngine


def _utc(hour: int, minute: int = 0, second: int = 0, day: int = 7) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=timezone.utc)


def _make_heatmap(
    *,
    ts: datetime,
    spot: float,
    today_cells: dict[float, float],
    expired_cells: dict[float, float] | None = None,
    ticker: str = "SPX",
) -> DealerHeatmapSnapshot:
    today_exp = date(2026, 12, 7)
    expired_exp = date(2026, 12, 4)
    cells: list[DealerHeatmapCell] = []
    exps: list[date] = []
    if expired_cells:
        exps.append(expired_exp)
        for strike, gex in expired_cells.items():
            cells.append(
                DealerHeatmapCell(
                    strike_usd=strike,
                    expiration=expired_exp,
                    net_dealer_gex_usd=gex,
                )
            )
    exps.append(today_exp)
    for strike, gex in today_cells.items():
        cells.append(
            DealerHeatmapCell(
                strike_usd=strike,
                expiration=today_exp,
                net_dealer_gex_usd=gex,
            )
        )
    return DealerHeatmapSnapshot(
        ticker=ticker,
        generated_at_utc=ts,
        spot_usd=spot,
        expirations=exps,
        cells=cells,
    )


def _make_orb(
    *,
    ts: datetime,
    spot: float,
    total_gex_usd: float,
    call_wall: float | None,
    put_wall: float | None,
    king_strike: float | None = None,
    gamma_flip: float | None = None,
    strikes: list[DealerGexNode] | None = None,
    ticker: str = "SPX",
) -> DealerGexSnapshot:
    return DealerGexSnapshot(
        ticker=ticker,
        snapshot_at_utc=ts,
        spot_usd=spot,
        total_gex_usd=total_gex_usd,
        king_strike_usd=king_strike,
        gamma_flip_usd=gamma_flip,
        call_wall_strike_usd=call_wall,
        put_wall_strike_usd=put_wall,
        strikes=strikes or [],
    )


def _make_flow(
    *,
    agg_id: str,
    ts: datetime,
    strike: float,
    right: str,
    side: str,
    contracts: int,
    premium_usd: float = 100_000.0,
    min_dte: int = 0,
    kind: str = "order",
    max_strike: float | None = None,
    volume_greater_than_oi: bool = False,
    has_sweep: bool = False,
    ticker: str = "SPX",
) -> dict[str, object]:
    return {
        "aggregate_id": agg_id,
        "ticker": ticker,
        "kind": kind,
        "occurred_at": ts.isoformat().replace("+00:00", "Z"),
        "min_dte": min_dte,
        "min_strike_usd": strike,
        "max_strike_usd": strike if max_strike is None else max_strike,
        "right": right,
        "side": side,
        "contracts": contracts,
        "premium_usd": premium_usd,
        "volume_greater_than_oi": volume_greater_than_oi,
        "has_sweep": has_sweep,
    }


def test_unit_isolation_surface_vs_orb_and_model_divergence() -> None:
    """Heatmap ($10^9) and Orb ($10^7) must remain unit-isolated; expired heatmap dates filtered."""
    engine = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    spot = 7275.0

    # Heatmap includes an expired yesterday date (2026-12-04) with huge decoy values,
    # and today's 0DTE date (2026-12-07) summing to +$435,000,000.
    hm = _make_heatmap(
        ts=t0,
        spot=spot,
        expired_cells={7250.0: -9_999_000_000.0, 7310.0: 9_999_000_000.0},
        today_cells={
            7250.0: -120_000_000.0,
            7275.0: 155_000_000.0,
            7310.0: 400_000_000.0,
        },
    )
    orb = _make_orb(
        ts=t0,
        spot=spot,
        total_gex_usd=-73_700_000.0,
        call_wall=7310.0,
        put_wall=7250.0,
        king_strike=7275.0,
        gamma_flip=7285.0,
        strikes=[
            DealerGexNode(strike_usd=7275.0, net_gex_usd=-45_000_000.0, node_type="king", rank=1),
            DealerGexNode(strike_usd=7310.0, net_gex_usd=12_000_000.0, rank=2),
        ],
    )

    engine.on_dealer_heatmap(hm)
    engine.on_dealer_gex(orb)
    snap = engine.materialize("SPX", as_of_utc=t0, spot=spot)

    assert snap is not None
    # Surface track strictly preserves $10^9 Heatmap scale untouched by Orb ($10^7) values
    assert snap.hybrid_profile[7250.0] == pytest.approx(-120_000_000.0)
    assert snap.hybrid_profile[7275.0] == pytest.approx(155_000_000.0)
    assert snap.hybrid_profile[7310.0] == pytest.approx(400_000_000.0)
    assert snap.total_gex_usd == pytest.approx(435_000_000.0)
    assert snap.orb_total_gex_usd == pytest.approx(-73_700_000.0)
    assert snap.regime == "positive_gamma"
    assert snap.orb_regime == "negative_gamma"
    assert snap.model_divergence is True
    assert snap.anchor_source == "pro_heatmap"
    assert snap.orb_source == "pro_gex"

    # Verify JSON-ready snapshot_dict stringifies strike keys per Spec §5.4
    d = engine.snapshot_dict("SPX", as_of_utc=t0, spot=spot)
    assert d is not None
    assert "7250.0" in d["hybrid_profile"]
    assert "7310.0" in d["anchor_profile"]
    assert d["model_divergence"] is True
    assert d["as_of_utc"] == "2026-12-07T15:00:00Z"


def test_wall_anti_collapse_guard_repairs_from_hybrid_surface() -> None:
    """Collapsed Orb walls repair from hybrid surface; valid Orb walls take authority."""
    engine = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    spot = 7280.0

    hm = _make_heatmap(
        ts=t0,
        spot=spot,
        today_cells={
            7250.0: -180_000_000.0,
            7270.0: -40_000_000.0,
            7290.0: 90_000_000.0,
            7310.0: 320_000_000.0,
        },
    )
    engine.on_dealer_heatmap(hm)

    # Case 1: Orb walls collapsed to 7280 == 7280
    collapsed_orb = _make_orb(
        ts=t0,
        spot=spot,
        total_gex_usd=25_000_000.0,
        call_wall=7280.0,
        put_wall=7280.0,
        king_strike=7280.0,
        gamma_flip=7280.0,
    )
    engine.on_dealer_gex(collapsed_orb)
    snap_repaired = engine.materialize("SPX", as_of_utc=t0, spot=spot)
    assert snap_repaired is not None
    assert snap_repaired.walls_repaired is True
    assert snap_repaired.call_wall == 7310.0
    assert snap_repaired.put_wall == 7250.0
    assert snap_repaired.surface_call_wall == 7310.0
    assert snap_repaired.surface_put_wall == 7250.0

    # Case 2: Valid non-collapsed Orb walls (7315 / 7245) take authority while surface walls stay recorded
    t1 = _utc(15, 1, 0)
    valid_orb = _make_orb(
        ts=t1,
        spot=spot,
        total_gex_usd=30_000_000.0,
        call_wall=7315.0,
        put_wall=7245.0,
        king_strike=7310.0,
        gamma_flip=7276.0,
    )
    engine.on_dealer_gex(valid_orb)
    snap_valid = engine.materialize("SPX", as_of_utc=t1, spot=spot)
    assert snap_valid is not None
    assert snap_valid.walls_repaired is False
    assert snap_valid.call_wall == 7315.0
    assert snap_valid.put_wall == 7245.0
    assert snap_valid.surface_call_wall == 7310.0
    assert snap_valid.surface_put_wall == 7250.0


def test_flow_sign_convention_weights_decay_and_anchor_pruning() -> None:
    """Verify dealer Gamma flow signs, OI/sweep weights, dedup, half-life decay, saturation cap, and anchor pruning."""
    t0 = _utc(15, 0, 0)
    spot = 7280.0
    tau = tau_years_act365(21_600.0)
    atm_iv = 0.20

    # 1. Sign conventions: at_ask Call buy & at_ask Put buy both reduce dealer Gamma (< 0);
    #    at_bid Call sell increases dealer Gamma (> 0).
    engine = HybridGexEngine(dealer_absorption_lambda=0.35, flow_half_life_sec=300.0)
    hm = _make_heatmap(
        ts=t0,
        spot=spot,
        today_cells={7250.0: -200_000_000.0, 7280.0: 300_000_000.0, 7300.0: 500_000_000.0},
    )
    engine.on_dealer_heatmap(hm)

    t_flow = _utc(15, 0, 30)
    engine.on_flow(_make_flow(agg_id="c_buy", ts=t_flow, strike=7300.0, right="C", side="at_ask", contracts=100))
    engine.on_flow(_make_flow(agg_id="p_buy", ts=t_flow, strike=7250.0, right="P", side="at_ask", contracts=100))
    engine.on_flow(_make_flow(agg_id="c_sell", ts=t_flow, strike=7280.0, right="C", side="at_bid", contracts=100))

    # Non-0DTE, multi-strike, neutral side, package must be ignored
    engine.on_flow(_make_flow(agg_id="dte1", ts=t_flow, strike=7280.0, right="C", side="at_ask", contracts=500, min_dte=1))
    engine.on_flow(_make_flow(agg_id="spread", ts=t_flow, strike=7280.0, max_strike=7290.0, right="C", side="at_ask", contracts=500))
    engine.on_flow(_make_flow(agg_id="mid", ts=t_flow, strike=7280.0, right="C", side="at_mid", contracts=500))
    engine.on_flow(_make_flow(agg_id="pkg", ts=t_flow, strike=7280.0, right="C", side="at_ask", contracts=500, kind="package"))

    snap1 = engine.materialize("SPX", as_of_utc=t_flow, spot=spot, tau_years=tau, atm_iv=atm_iv)
    assert snap1 is not None
    assert snap1.flow_delta_profile[7300.0] < 0.0
    assert snap1.flow_delta_profile[7250.0] < 0.0
    assert snap1.flow_delta_profile[7280.0] > 0.0

    # Exact formula check for c_sell (100 contracts, vol<=oi -> 0.75, no sweep -> 1.0, dealer +1)
    gamma_7280 = bsm_greeks(spot, 7280.0, tau, atm_iv, "C")["gamma"]
    expected_7280 = 0.35 * (0.75 * 1.0 * 100.0) * 100.0 * gamma_7280 * (spot ** 2) * 0.01
    assert snap1.flow_delta_profile[7280.0] == pytest.approx(expected_7280, rel=1e-6)

    # 2. Cumulative aggregate_id dedup: updating c_sell from 100 -> 150 adds only +50 contracts
    engine.on_flow(_make_flow(agg_id="c_sell", ts=t_flow, strike=7280.0, right="C", side="at_bid", contracts=150))
    # Duplicate 150 adds 0
    engine.on_flow(_make_flow(agg_id="c_sell", ts=t_flow, strike=7280.0, right="C", side="at_bid", contracts=150))
    snap_dedup = engine.materialize("SPX", as_of_utc=t_flow, spot=spot, tau_years=tau, atm_iv=atm_iv)
    assert snap_dedup is not None
    assert snap_dedup.flow_delta_profile[7280.0] == pytest.approx(expected_7280 * 1.5, rel=1e-6)

    # 3. volume_greater_than_oi (1.25 vs 0.75) and has_sweep (1.20) weighting
    eng_w = HybridGexEngine(dealer_absorption_lambda=0.35, flow_half_life_sec=300.0)
    eng_w.on_dealer_heatmap(hm)
    eng_w.on_flow(
        _make_flow(
            agg_id="w_base",
            ts=t_flow,
            strike=7275.0,
            right="C",
            side="at_ask",
            contracts=100,
            volume_greater_than_oi=False,
            has_sweep=False,
        )
    )
    eng_w.on_flow(
        _make_flow(
            agg_id="w_oi_sweep",
            ts=t_flow,
            strike=7285.0,
            right="C",
            side="at_ask",
            contracts=100,
            volume_greater_than_oi=True,
            has_sweep=True,
        )
    )
    snap_w = eng_w.materialize("SPX", as_of_utc=t_flow, spot=spot, tau_years=tau, atm_iv=atm_iv)
    assert snap_w is not None
    g_7275 = bsm_greeks(spot, 7275.0, tau, atm_iv, "C")["gamma"]
    g_7285 = bsm_greeks(spot, 7285.0, tau, atm_iv, "C")["gamma"]
    ratio_actual = (snap_w.flow_delta_profile[7285.0] / g_7285) / (snap_w.flow_delta_profile[7275.0] / g_7275)
    assert ratio_actual == pytest.approx((1.25 * 1.20) / 0.75, rel=1e-6)

    # 4. Half-life decay at t + 300s halves the flow weight (holding tau/spot/iv fixed)
    t_half = t_flow + timedelta(seconds=300)
    snap_half = engine.materialize("SPX", as_of_utc=t_half, spot=spot, tau_years=tau, atm_iv=atm_iv)
    assert snap_half is not None
    assert snap_half.flow_delta_profile[7280.0] == pytest.approx(snap_dedup.flow_delta_profile[7280.0] * 0.5, rel=1e-6)

    # 5. Saturation cap at 1.5x peak anchor (peak anchor = 500M -> cap = 750M)
    engine.on_flow(
        _make_flow(
            agg_id="huge_sweep",
            ts=t_flow + timedelta(seconds=15),
            strike=7280.0,
            right="C",
            side="at_ask",
            contracts=5_000_000,
            volume_greater_than_oi=True,
            has_sweep=True,
        )
    )
    snap_capped = engine.materialize("SPX", as_of_utc=t_flow + timedelta(seconds=15), spot=spot, tau_years=tau, atm_iv=atm_iv)
    assert snap_capped is not None
    assert snap_capped.flow_delta_profile[7280.0] == pytest.approx(-750_000_000.0, rel=1e-6)

    # 6. Refreshing Heatmap anchor at 15:05:00Z prunes buckets <= 15:05:00Z so flow_delta_profile resets cleanly
    t_refresh = _utc(15, 5, 0)
    hm_refresh = _make_heatmap(
        ts=t_refresh,
        spot=spot,
        today_cells={7250.0: -210_000_000.0, 7280.0: 290_000_000.0, 7300.0: 510_000_000.0},
    )
    engine.on_dealer_heatmap(hm_refresh)
    snap_pruned = engine.materialize("SPX", as_of_utc=t_refresh, spot=spot, atm_iv=atm_iv)
    assert snap_pruned is not None
    assert snap_pruned.flow_delta_profile == {}
    assert snap_pruned.hybrid_profile[7280.0] == pytest.approx(290_000_000.0)


def test_bsm_gamma_ratio_revaluation_clamped_and_deep_otm_guarded() -> None:
    """Re-valued anchor stays within [0.25, 3.0]x anchor; deep OTM (anchor gamma < 1e-6) preserves rho == 1.0."""
    engine = HybridGexEngine(rho_min=0.25, rho_max=3.0)
    t0 = _utc(15, 0, 0)  # 10:00 ET -> 6h to close
    spot_0 = 7280.0
    atm_iv = 0.18

    # Prime ATM IV via chain so anchor_iv is known deterministically
    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=t0,
        spot_usd=spot_0,
        contracts=[],
    )
    engine.on_chain(chain, tau_years=tau_years_act365(21_600.0), atm_iv=atm_iv)

    # Include:
    # - ATM strike (7280) that will explode in Gamma as tau -> 15s (clamped to 3.0x)
    # - Near strike (7260) that will drop sharply as spot rallies & tau -> 15s (clamped to 0.25x)
    # - Deep OTM strike (6500) where anchor Gamma < 1e-6 (guarded: rho == 1.0)
    anchor_vals = {
        6500.0: -50_000_000.0,
        7260.0: -100_000_000.0,
        7280.0: 200_000_000.0,
    }
    anchor_tau = tau_years_act365(21_600.0)
    assert bsm_greeks(spot_0, 6500.0, anchor_tau, atm_iv, "C")["gamma"] < 1e-6

    hm = _make_heatmap(ts=t0, spot=spot_0, today_cells=anchor_vals)
    engine.on_dealer_heatmap(hm)

    # Advance near close (tau -> 15s) and keep spot at 7280 -> 7280 gamma blows up (>3x), 7260 gamma collapses (<0.25x)
    t_close = _utc(20, 59, 45)
    tau_close = tau_years_act365(15.0)
    snap = engine.materialize("SPX", as_of_utc=t_close, spot=7280.0, tau_years=tau_close, atm_iv=atm_iv)
    assert snap is not None

    # Clamped upper bound: 3.0x
    assert snap.hybrid_profile[7280.0] == pytest.approx(anchor_vals[7280.0] * 3.0, rel=1e-6)
    # Clamped lower bound: 0.25x
    assert snap.hybrid_profile[7260.0] == pytest.approx(anchor_vals[7260.0] * 0.25, rel=1e-6)
    # Deep OTM guard: rho == 1.0 exactly
    assert snap.hybrid_profile[6500.0] == pytest.approx(anchor_vals[6500.0], rel=1e-12)


def test_dual_track_modes_auto_pro_only_pro_plus_only() -> None:
    """Verify pro_only, pro_plus_only, and auto (fresh Pro+ preference & stale fallback)."""
    t0 = _utc(15, 0, 0)
    spot = 7280.0

    pro_hm = _make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 200_000_000.0})
    pro_plus_hm = _make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -150_000_000.0, 7310.0: 450_000_000.0})
    pro_orb = _make_orb(ts=t0, spot=spot, total_gex_usd=10_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7270.0)
    pro_plus_orb = _make_orb(ts=t0, spot=spot, total_gex_usd=25_000_000.0, call_wall=7315.0, put_wall=7245.0, gamma_flip=7272.0)

    # 1. pro_only ignores Pro+ frames completely
    eng_pro = HybridGexEngine(track_mode="pro_only")
    eng_pro.on_dealer_heatmap(pro_hm)
    eng_pro.on_dealer_gex(pro_orb)
    eng_pro.on_dealer_heatmap_live_gex(pro_plus_hm)
    eng_pro.on_dealer_gex_live(pro_plus_orb)
    s_pro = eng_pro.materialize("SPX", as_of_utc=t0, spot=spot)
    assert s_pro is not None
    assert s_pro.active_track == "pro"
    assert s_pro.anchor_source == "pro_heatmap"
    assert s_pro.orb_source == "pro_gex"
    assert s_pro.total_gex_usd == pytest.approx(100_000_000.0)
    assert s_pro.orb_total_gex_usd == pytest.approx(10_000_000.0)

    # 2. pro_plus_only ignores Pro snapshots and stays warmup until Pro+ arrives
    eng_pp = HybridGexEngine(track_mode="pro_plus_only")
    eng_pp.on_index_tick("SPX", t0, spot)
    eng_pp.on_dealer_heatmap(pro_hm)
    eng_pp.on_dealer_gex(pro_orb)
    s_warmup = eng_pp.materialize("SPX", as_of_utc=t0, spot=spot)
    assert s_warmup is not None
    assert s_warmup.active_track == "warmup"
    assert s_warmup.anchor_source == "none"
    assert s_warmup.orb_source == "none"

    eng_pp.on_dealer_heatmap_live_gex(pro_plus_hm)
    eng_pp.on_dealer_gex_live(pro_plus_orb)
    s_pp = eng_pp.materialize("SPX", as_of_utc=t0, spot=spot)
    assert s_pp is not None
    assert s_pp.active_track == "pro_plus"
    assert s_pp.anchor_source == "pro_plus_heatmap"
    assert s_pp.orb_source == "pro_plus_gex"
    assert s_pp.total_gex_usd == pytest.approx(300_000_000.0)
    assert s_pp.orb_total_gex_usd == pytest.approx(25_000_000.0)

    # 3. auto prefers Pro+ when fresh (<= 600s), falls back to Pro when Pro+ is stale (> 600s) or absent
    eng_auto = HybridGexEngine(track_mode="auto", pro_plus_stale_sec=600.0)
    eng_auto.on_dealer_heatmap(pro_hm)
    eng_auto.on_dealer_gex(pro_orb)
    s_auto_pro = eng_auto.materialize("SPX", as_of_utc=t0, spot=spot)
    assert s_auto_pro is not None
    assert s_auto_pro.active_track == "pro"
    assert s_auto_pro.anchor_source == "pro_heatmap"

    eng_auto.on_dealer_heatmap_live_gex(pro_plus_hm)
    eng_auto.on_dealer_gex_live(pro_plus_orb)
    t_fresh = t0 + timedelta(seconds=300)
    s_auto_fresh = eng_auto.materialize("SPX", as_of_utc=t_fresh, spot=spot)
    assert s_auto_fresh is not None
    assert s_auto_fresh.active_track == "pro_plus"
    assert s_auto_fresh.anchor_source == "pro_plus_heatmap"
    assert s_auto_fresh.orb_source == "pro_plus_gex"

    t_stale = t0 + timedelta(seconds=601)
    s_auto_stale = eng_auto.materialize("SPX", as_of_utc=t_stale, spot=spot)
    assert s_auto_stale is not None
    assert s_auto_stale.active_track == "pro"
    assert s_auto_stale.anchor_source == "pro_heatmap"
    assert s_auto_stale.orb_source == "pro_gex"


def test_dg_dt_ring_buffer_and_wall_erosion_flags() -> None:
    """Ring buffer computes 60s/300s dg/dt (USD/min) and emits wall_erosion_flags when Call Wall drops >15%/min."""
    engine = HybridGexEngine()
    spot = 7280.0
    t0 = _utc(15, 0, 0)
    t60 = _utc(15, 1, 0)
    t300 = _utc(15, 5, 0)

    # t=0: Call Wall 7310 at +400M, Put Wall 7250 at -100M -> total +300M
    engine.on_dealer_heatmap(_make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 400_000_000.0}))
    engine.on_dealer_gex(_make_orb(ts=t0, spot=spot, total_gex_usd=40_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7262.0))
    s0 = engine.materialize("SPX", as_of_utc=t0, spot=spot)
    assert s0 is not None
    assert s0.dg_dt_60s == {}
    assert s0.total_gex_dg_dt_60s is None

    # t=60s: Call Wall 7310 drops from +400M to +300M (-25%/min > 15%/min), Orb drops from +40M to +28M
    engine.on_dealer_heatmap(_make_heatmap(ts=t60, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 300_000_000.0}))
    engine.on_dealer_gex(_make_orb(ts=t60, spot=spot, total_gex_usd=28_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7265.0))
    s60 = engine.materialize("SPX", as_of_utc=t60, spot=spot)
    assert s60 is not None
    assert s60.dg_dt_60s[7310.0] == pytest.approx(-100_000_000.0, rel=1e-4)
    assert s60.total_gex_dg_dt_60s is not None and s60.total_gex_dg_dt_60s < 0.0
    assert s60.orb_total_gex_dg_dt_60s == pytest.approx(-12_000_000.0, rel=1e-4)
    assert "call_wall_eroding" in s60.wall_erosion_flags
    # 300s window not yet met (60s < 150s)
    assert s60.dg_dt_300s == {}
    assert s60.total_gex_dg_dt_300s is None

    # t=300s: Call Wall 7310 at +200M -> 300s rate = (200M - 400M) / 5 min = -40M/min
    engine.on_dealer_heatmap(_make_heatmap(ts=t300, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 200_000_000.0}))
    engine.on_dealer_gex(_make_orb(ts=t300, spot=spot, total_gex_usd=10_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7270.0))
    s300 = engine.materialize("SPX", as_of_utc=t300, spot=spot)
    assert s300 is not None
    assert s300.dg_dt_300s[7310.0] == pytest.approx(-40_000_000.0, rel=1e-4)
    assert s300.total_gex_dg_dt_300s == pytest.approx(-40_000_000.0, rel=1e-4)
    assert s300.orb_total_gex_dg_dt_300s == pytest.approx(-6_000_000.0, rel=1e-4)


def test_warmup_std_oi_capabilities_and_validation() -> None:
    """Validate constructor guards, warmup StdOI fallback, capabilities ingestion, and reset()."""
    with pytest.raises(ValueError):
        HybridGexEngine(track_mode="invalid")

    engine = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    spot = 7280.0
    tau = tau_years_act365(21_600.0)

    # Capabilities ingestion accepts both nested Relay format and flat dict
    engine.on_capabilities(
        {
            "pro_plus": {
                "channels": {
                    "dealer_gex_live": "disabled",
                    "dealer_heatmap_live_gex": "disabled",
                }
            }
        }
    )

    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=t0,
        spot_usd=spot,
        contracts=[
            OptionContract(
                contract_symbol="SPXW261207C07310000",
                strike_usd=7310.0,
                right="C",
                open_interest=5000,
                gamma=0.004,
            ),
            OptionContract(
                contract_symbol="SPXW261207P07250000",
                strike_usd=7250.0,
                right="P",
                open_interest=3000,
                gamma=0.003,
            ),
        ],
    )
    engine.on_chain(chain, tau_years=tau, atm_iv=0.19)
    snap = engine.materialize("SPX", as_of_utc=t0, spot=spot, tau_years=tau)
    assert snap is not None
    assert snap.anchor_source == "warmup_std_oi"
    assert snap.active_track == "warmup"
    assert snap.call_wall == 7310.0
    assert snap.put_wall == 7250.0
    assert snap.hybrid_profile[7310.0] > 0.0
    assert snap.hybrid_profile[7250.0] < 0.0

    engine.reset()
    assert engine.materialize("SPX") is None


def test_on_flow_strictly_o1_never_calls_bsm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Invariant #3: on_flow() must never invoke bsm_greeks; BSM runs only in materialize()."""
    import core.options_math.hybrid_gex as hybrid_mod

    engine = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    engine.on_dealer_heatmap(
        _make_heatmap(ts=t0, spot=7280.0, today_cells={7250.0: -100_000_000.0, 7310.0: 300_000_000.0})
    )

    def _forbid_bsm(*args: object, **kwargs: object) -> dict[str, float]:
        raise AssertionError("bsm_greeks must not be called inside on_flow()")

    orig_bsm = hybrid_mod.bsm_greeks
    monkeypatch.setattr(hybrid_mod, "bsm_greeks", _forbid_bsm)

    for idx in range(50):
        ts = t0 + timedelta(seconds=idx + 1)
        engine.on_flow(
            _make_flow(
                agg_id=f"flow_{idx}",
                ts=ts,
                strike=7280.0 + (idx % 5) * 5.0,
                right="C" if idx % 2 == 0 else "P",
                side="at_ask",
                contracts=10,
            ),
            event_ts=ts,
        )

    monkeypatch.setattr(hybrid_mod, "bsm_greeks", orig_bsm)
    snap = engine.materialize("SPX", as_of_utc=t0 + timedelta(seconds=60), spot=7280.0)
    assert snap is not None
    assert len(snap.flow_delta_profile) == 5
    assert all(v < 0.0 for v in snap.flow_delta_profile.values())


def test_put_wall_erosion_and_reinforcing_flags() -> None:
    """Verify put_wall_eroding, call_wall_reinforcing, and put_wall_reinforcing flags."""
    engine = HybridGexEngine()
    spot = 7280.0
    t0 = _utc(15, 0, 0)
    t1 = _utc(15, 1, 0)
    t2 = _utc(15, 2, 0)

    engine.on_dealer_heatmap(_make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 200_000_000.0}))
    engine.materialize("SPX", as_of_utc=t0, spot=spot)

    # Put Wall deepens from -100M to -130M (-30%/min -> eroding); Call Wall grows from 200M to 260M (+30%/min -> reinforcing)
    engine.on_dealer_heatmap(_make_heatmap(ts=t1, spot=spot, today_cells={7250.0: -130_000_000.0, 7310.0: 260_000_000.0}))
    s1 = engine.materialize("SPX", as_of_utc=t1, spot=spot)
    assert s1 is not None
    assert "put_wall_eroding" in s1.wall_erosion_flags
    assert "call_wall_reinforcing" in s1.wall_erosion_flags

    # Put Wall improves from -130M to -90M (+30.7%/min -> reinforcing)
    engine.on_dealer_heatmap(_make_heatmap(ts=t2, spot=spot, today_cells={7250.0: -90_000_000.0, 7310.0: 265_000_000.0}))
    s2 = engine.materialize("SPX", as_of_utc=t2, spot=spot)
    assert s2 is not None
    assert "put_wall_reinforcing" in s2.wall_erosion_flags


def test_cold_start_empty_frames_and_staggered_heatmap_orb_dg_dt() -> None:
    """Cold-start empty/Orb-only frames must not create bogus dg/dt spikes; staggered Heatmap/Orb timestamps preserve orb dg/dt."""
    engine = HybridGexEngine()
    spot = 7280.0

    # 1. Cold start: opening index tick + materialize (empty surface & no Orb) followed by Orb-only frame
    t_open = _utc(14, 30, 0)
    engine.on_index_tick("SPX", t_open, spot)
    s_empty = engine.materialize("SPX", as_of_utc=t_open, spot=spot)
    assert s_empty is not None
    assert s_empty.hybrid_profile == {}
    assert s_empty.dg_dt_60s == {}
    assert s_empty.wall_erosion_flags == []

    t_orb_only = _utc(14, 30, 10)
    engine.on_dealer_gex(
        _make_orb(ts=t_orb_only, spot=spot, total_gex_usd=40_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7265.0)
    )
    engine.materialize("SPX", as_of_utc=t_orb_only, spot=spot)

    # First real Heatmap arrives 60s later: must NOT diff $10^9 surface against {} warmup/Orb-only frames
    t_first_hm = _utc(14, 31, 10)
    engine.on_dealer_heatmap(
        _make_heatmap(ts=t_first_hm, spot=spot, today_cells={7250.0: -150_000_000.0, 7310.0: 400_000_000.0})
    )
    engine.on_dealer_gex(
        _make_orb(ts=t_first_hm, spot=spot, total_gex_usd=28_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7268.0)
    )
    s_first_hm = engine.materialize("SPX", as_of_utc=t_first_hm, spot=spot)
    assert s_first_hm is not None
    assert s_first_hm.dg_dt_60s == {}
    assert s_first_hm.total_gex_dg_dt_60s is None
    assert s_first_hm.wall_erosion_flags == []
    # Orb dg/dt IS independently computed from t_orb_only -> t_first_hm (-12M / 1.0 min)
    assert s_first_hm.orb_total_gex_dg_dt_60s == pytest.approx(-12_000_000.0, rel=1e-4)

    # 2. Staggered Heatmap (t0) and Orb (t0 + 2s) timestamps: at t0 + 60s both surface and orb dg/dt stay populated
    eng_stag = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    t0_orb = _utc(15, 0, 2)
    t60 = _utc(15, 1, 0)

    eng_stag.on_dealer_heatmap(_make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 400_000_000.0}))
    eng_stag.on_dealer_gex(_make_orb(ts=t0_orb, spot=spot, total_gex_usd=50_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7260.0))

    eng_stag.on_dealer_heatmap(_make_heatmap(ts=t60, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 360_000_000.0}))
    eng_stag.on_dealer_gex(_make_orb(ts=t60, spot=spot, total_gex_usd=38_400_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7262.0))
    s_stag = eng_stag.materialize("SPX", as_of_utc=t60, spot=spot)
    assert s_stag is not None
    assert s_stag.total_gex_dg_dt_60s == pytest.approx(-40_000_000.0, rel=1e-4)
    # (38.4M - 50.0M) / (58 / 60) = -12.0M / min
    assert s_stag.orb_total_gex_dg_dt_60s == pytest.approx(-12_000_000.0, rel=1e-4)


def test_capabilities_control_auto_track_fallback_and_property() -> None:
    """In auto mode, unavailable Pro+ channels in /capabilities force fallback to Pro and expose capabilities property."""
    engine = HybridGexEngine(track_mode="auto", pro_plus_stale_sec=600.0)
    t0 = _utc(15, 0, 0)
    spot = 7280.0

    assert engine.capabilities == {
        "dealer_gex_live": "unknown",
        "dealer_heatmap_live_gex": "unknown",
        "dealer_heatmap_live_vex": "unknown",
    }

    engine.on_dealer_heatmap(_make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -100_000_000.0, 7310.0: 200_000_000.0}))
    engine.on_dealer_gex(_make_orb(ts=t0, spot=spot, total_gex_usd=10_000_000.0, call_wall=7310.0, put_wall=7250.0, gamma_flip=7270.0))
    engine.on_dealer_heatmap_live_gex(_make_heatmap(ts=t0, spot=spot, today_cells={7250.0: -150_000_000.0, 7310.0: 450_000_000.0}))
    engine.on_dealer_gex_live(_make_orb(ts=t0, spot=spot, total_gex_usd=25_000_000.0, call_wall=7315.0, put_wall=7245.0, gamma_flip=7272.0))

    # Active / unknown -> fresh Pro+ preferred
    s_pp = engine.materialize("SPX", as_of_utc=t0 + timedelta(seconds=30), spot=spot)
    assert s_pp is not None
    assert s_pp.active_track == "pro_plus"
    assert s_pp.anchor_source == "pro_plus_heatmap"
    assert s_pp.orb_source == "pro_plus_gex"

    # Marking Pro+ channels paused_quota / disabled forces fallback to Pro even while Pro+ anchors are fresh
    engine.on_capabilities(
        {
            "pro_plus": {
                "channels": {
                    "dealer_gex_live": "paused_quota",
                    "dealer_heatmap_live_gex": "disabled",
                }
            }
        }
    )
    assert engine.capabilities["dealer_gex_live"] == "paused_quota"
    assert engine.capabilities["dealer_heatmap_live_gex"] == "disabled"

    s_fallback = engine.materialize("SPX", as_of_utc=t0 + timedelta(seconds=60), spot=spot)
    assert s_fallback is not None
    assert s_fallback.active_track == "pro"
    assert s_fallback.anchor_source == "pro_heatmap"
    assert s_fallback.orb_source == "pro_gex"
    assert sum(s_fallback.anchor_profile.values()) == pytest.approx(100_000_000.0)
    assert s_fallback.orb_total_gex_usd == pytest.approx(10_000_000.0)

    # Re-activating dealer_gex_live restores Pro+ Orb while keeping Surface on Pro
    engine.on_capabilities({"channels": {"dealer_gex_live": "active"}})
    s_mixed = engine.materialize("SPX", as_of_utc=t0 + timedelta(seconds=90), spot=spot)
    assert s_mixed is not None
    assert s_mixed.active_track == "pro_plus"
    assert s_mixed.anchor_source == "pro_heatmap"
    assert s_mixed.orb_source == "pro_plus_gex"

    engine.reset()
    assert engine.capabilities["dealer_gex_live"] == "unknown"


def test_minor_hardening_chain_iv_refresh_ts_fallback_and_bucket_eviction() -> None:
    """Verify chain IV refreshes when atm_iv=None, bad occurred_at falls through to bucket_end_at, and oldest bucket evicts."""
    engine = HybridGexEngine()
    t0 = _utc(15, 0, 0)
    spot = 7280.0
    tau = tau_years_act365(21_600.0)

    # 1. on_chain refreshes last_atm_iv across subsequent calls when atm_iv=None
    c1 = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=t0,
        spot_usd=spot,
        contracts=[
            OptionContract(contract_symbol="C1", strike_usd=7280.0, right="C", open_interest=1000, implied_vol=0.18),
        ],
    )
    c2 = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=t0 + timedelta(minutes=1),
        spot_usd=spot,
        contracts=[
            OptionContract(contract_symbol="C2", strike_usd=7280.0, right="C", open_interest=1000, implied_vol=0.26),
        ],
    )
    engine.on_chain(c1, tau_years=tau)
    assert engine._tickers["SPX"].last_atm_iv == pytest.approx(0.18)
    engine.on_chain(c2, tau_years=tau)
    assert engine._tickers["SPX"].last_atm_iv == pytest.approx(0.26)

    # 2. Malformed occurred_at falls through to valid bucket_end_at
    engine.on_dealer_heatmap(_make_heatmap(ts=t0, spot=spot, today_cells={7280.0: 200_000_000.0}))
    t_flow = t0 + timedelta(seconds=30)
    bad_ts_rec = _make_flow(agg_id="fallback_ts", ts=t_flow, strike=7280.0, right="C", side="at_ask", contracts=50)
    bad_ts_rec["occurred_at"] = "not-a-timestamp"
    bad_ts_rec["bucket_end_at"] = t_flow.isoformat().replace("+00:00", "Z")
    engine.on_flow(bad_ts_rec)
    s_flow = engine.materialize("SPX", as_of_utc=t_flow, spot=spot, tau_years=tau)
    assert s_flow is not None
    assert 7280.0 in s_flow.flow_delta_profile
    assert s_flow.flow_delta_profile[7280.0] < 0.0

    # 3. Out-of-order flow bucket eviction always drops chronologically oldest key (min), not insertion-oldest
    eng_ev = HybridGexEngine()
    base = _utc(15, 0, 0)
    for i in range(0, 81):
        if i == 1:
            continue  # 80 buckets: 0, 2, 3, ..., 80
        ts_i = base + timedelta(seconds=15 * i)
        eng_ev.on_flow(_make_flow(agg_id=f"d_{i}", ts=ts_i, strike=7280.0, right="C", side="at_ask", contracts=1), event_ts=ts_i)
    # Insert out-of-order bucket i=1 -> len becomes 81 -> must evict chronologically oldest (i=0), retaining i=1..80
    ts_1 = base + timedelta(seconds=15)
    eng_ev.on_flow(_make_flow(agg_id="d_1", ts=ts_1, strike=7280.0, right="C", side="at_ask", contracts=1), event_ts=ts_1)
    keys = sorted(eng_ev._tickers["SPX"].flow_buckets.keys())
    assert len(keys) == 80
    assert keys[0] == int(ts_1.timestamp())
    assert keys[-1] == int((base + timedelta(seconds=15 * 80)).timestamp())


