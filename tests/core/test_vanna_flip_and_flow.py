"""Tests for non-degenerate scenario-profile Vanna Flip, discrete CEX, and 3-factor NetHedgeFlow."""

from __future__ import annotations

from datetime import datetime, timezone
import math
from pathlib import Path

import duckdb
import pytest

from core.greek_surface.black76 import (
    ACT365_MINUTES,
    b76_gamma_vanna_charm,
    effective_tau_years,
)
from core.greek_surface.contracts import StrikePosition, VolSurfaceInput
from core.greek_surface.gamma_surface import build_price_grid


def _build_strike_pos(
    strike: float, net_contracts: float, ref_f: float, tau: float, sigma: float = 0.16
) -> StrikePosition:
    g, _, _ = b76_gamma_vanna_charm(ref_f, strike, tau, sigma)
    return StrikePosition(
        strike_usd=strike,
        gex_1pct_usd=net_contracts * g * ref_f * ref_f,
        sigma=sigma,
        net_contracts=net_contracts,
    )


def test_vanna_flip_non_degenerate_when_gex_same_sign_around_spot() -> None:
    from core.greek_surface.vanna_flip import RollingMedianTracker, compute_scenario_flips

    tau = 240.0 / ACT365_MINUTES
    ref_f = 7000.0
    # Fixed underlying option inventory N_K: positive inventory on ALL strikes around spot!
    # Notice: for an all-positive N_K book centered at 7035, per-strike VEX_K ~ GEX_K * ln(K/S)
    # changes sign AT S (spot-hugging degeneracy if smoothed over K!), whereas scenario profile
    # P_VEX(y) crosses zero near the inventory's structural center (~7035) independent of current spot S!
    strikes = {
        6995.0: _build_strike_pos(6995.0, +400.0, ref_f, tau),
        7005.0: _build_strike_pos(7005.0, +400.0, ref_f, tau),
        7035.0: _build_strike_pos(7035.0, +3500.0, ref_f, tau),
        7040.0: _build_strike_pos(7040.0, +3500.0, ref_f, tau),
    }
    y_grid = build_price_grid(7000.0, span_pct=0.04)

    vf_6990, _ = compute_scenario_flips(strikes, y_grid, spot_usd=6990.0, basis_f_minus_s=0.0, tau_years=tau)
    vf_7010, _ = compute_scenario_flips(
        strikes, y_grid, spot_usd=7010.0, basis_f_minus_s=0.0, tau_years=tau, prev_vanna_flip=vf_6990
    )

    assert vf_6990 is not None and vf_7010 is not None
    # True portfolio scenario Vanna Flip stays anchored near 7030-7040 (NOT hugging 6990 or 7010!)
    assert 7025.0 <= vf_6990 <= 7045.0
    assert abs(vf_7010 - vf_6990) < 1.0

    med = RollingMedianTracker(window=5)
    for v in (7030.0, 7032.0, 7099.0, 7031.0, 7033.0):  # single outlier spike filtered
        out = med.push(v)
    assert out == pytest.approx(7032.0)


def test_vanna_flip_ignores_deep_otm_phantom_contracts_above_d1_cutoff() -> None:
    """Deep-OTM strikes (|d1| > 3.5) with blown-up inverted net_contracts must not drown near-spot roots."""
    from core.greek_surface.vanna_flip import compute_scenario_flips

    tau = 135.0 / ACT365_MINUTES
    spot = 6960.0
    strikes = {
        6940.0: _build_strike_pos(6940.0, +1500.0, spot, tau, sigma=0.24),
        6960.0: _build_strike_pos(6960.0, +2000.0, spot, tau, sigma=0.24),
        6980.0: _build_strike_pos(6980.0, +1800.0, spot, tau, sigma=0.24),
        # Deep-OTM phantom contract (+7% OTM, |d1| > 6 at sigma=0.70, tau=135m)
        7450.0: StrikePosition(
            strike_usd=7450.0,
            gex_1pct_usd=1_000_000.0,
            sigma=0.70,
            net_contracts=1.5e8,
        ),
    }
    y_grid = build_price_grid(spot, span_pct=0.04)

    vf, _ = compute_scenario_flips(
        strikes, y_grid, spot_usd=spot, basis_f_minus_s=0.0, tau_years=tau
    )
    assert vf is not None
    assert 6945.0 <= vf <= 6985.0


def test_rolling_median_tracker_invalidates_after_consecutive_none() -> None:
    """Consecutive None pushes must expire stale buffered values instead of freezing all day."""
    from core.greek_surface.vanna_flip import RollingMedianTracker

    med = RollingMedianTracker(window=5, max_stale_none=3)
    assert med.push(7100.0) == pytest.approx(7100.0)
    # Transient 1-2 None frames keep previous median
    assert med.push(None) == pytest.approx(7100.0)
    assert med.push(None) == pytest.approx(7100.0)
    # 3rd consecutive None clears stale buffer
    assert med.push(None) is None
    # Subsequent valid value resumes cleanly without old 7100.0 residue
    assert med.push(6955.0) == pytest.approx(6955.0)


def test_vanna_flip_empirical_2026_12_14_archive_consistency() -> None:
    g_path = Path("data_lake/archive/rest_dealer_heatmap_live_gex/session_date=2026-12-14/part-0.parquet")
    v_path = Path("data_lake/archive/rest_dealer_heatmap_live_vex/session_date=2026-12-14/part-0.parquet")
    c_path = Path("data_lake/archive/rest_chain_snapshot/session_date=2026-12-14/part-0.parquet")
    if not (g_path.exists() and v_path.exists() and c_path.exists()):
        pytest.skip("Archived 2026-12-14 Parquet files not present")

    con = duckdb.connect()
    try:
        g_rows = con.execute(
            f"SELECT data.generated_at, data.spot_usd, data.expirations, data.strikes_usd, data.net_usd "
            f"FROM '{g_path.as_posix()}' WHERE ticker='SPX' ORDER BY _polled_at"
        ).fetchall()
        v_rows = con.execute(
            f"SELECT data.generated_at, data.spot_usd, data.expirations, data.strikes_usd, data.net_usd "
            f"FROM '{v_path.as_posix()}' WHERE ticker='SPX' ORDER BY _polled_at"
        ).fetchall()
        c_rows = con.execute(
            f"SELECT _polled_at, data.contracts FROM '{c_path.as_posix()}' "
            f"WHERE ticker='SPX' AND data.expiration='2026-12-14' ORDER BY _polled_at"
        ).fetchall()
    finally:
        con.close()

    assert g_rows and v_rows and c_rows
    g_map = {r[0].replace(second=0, microsecond=0): r for r in g_rows}
    r2_list: list[float] = []
    close_utc = datetime(2026, 12, 14, 21, 0, 0)

    for v_row in v_rows:
        v_ts = v_row[0].replace(second=0, microsecond=0)
        g_row = g_map.get(v_ts)
        if g_row is None or str(g_row[2][0]) != "2026-12-14" or str(v_row[2][0]) != "2026-12-14":
            continue
        sec_rem = (close_utc - g_row[0].replace(tzinfo=None)).total_seconds()
        if sec_rem < 15 * 60:
            continue
        tau = effective_tau_years(sec_rem / (365.0 * 86400.0))
        c_row = min(
            c_rows,
            key=lambda r: abs(
                (
                    (
                        r[0].replace(tzinfo=None)
                        if hasattr(r[0], "year")
                        else datetime.fromisoformat(str(r[0]).replace("Z", "+00:00")).replace(tzinfo=None)
                    )
                    - g_row[0].replace(tzinfo=None)
                ).total_seconds()
            ),
        )
        spot = float(g_row[1])
        iv_by_k: dict[float, list[float]] = {}
        for c in c_row[1]:
            if c.get("implied_vol_pct") and c.get("strike_usd"):
                iv_by_k.setdefault(float(c["strike_usd"]), []).append(float(c["implied_vol_pct"]))
        iv_map = {k: sum(vs) / len(vs) for k, vs in iv_by_k.items()}

        g_dict = dict(zip(g_row[3][0], g_row[4][0]))
        v_dict = dict(zip(v_row[3][0], v_row[4][0]))
        ks = [float(k) for k in g_dict if k in v_dict and float(k) in iv_map and abs(k / spot - 1.0) <= 0.03]
        if len(ks) < 15:
            continue

        pred_vex: list[float] = []
        true_vex: list[float] = []
        for k in ks:
            sig = iv_map[k]
            gam, van, _ = b76_gamma_vanna_charm(spot, k, tau, sig)
            n_k = g_dict[k] / (gam * spot * spot)
            pred_vex.append(n_k * spot * van)  # kappa = 1.0!
            true_vex.append(float(v_dict[k]))

        ssr = sum((p - y) ** 2 for p, y in zip(pred_vex, true_vex))
        sst = sum(y * y for y in true_vex)
        if sst > 0:
            r2_list.append(1.0 - ssr / sst)

    assert len(r2_list) >= 10
    median_r2 = sorted(r2_list)[len(r2_list) // 2]
    assert median_r2 >= 0.98


def test_discrete_first_cex_tail_clamp_and_estimate_flag() -> None:
    from core.greek_surface.charm_and_flow import compute_discrete_cex_slice

    tau_raw = 10.0 / ACT365_MINUTES  # 10m left (< 14m floor)
    tau_eff = effective_tau_years(tau_raw)
    assert tau_eff == pytest.approx(14.0 / ACT365_MINUTES)

    strikes = {
        6980.0: _build_strike_pos(6980.0, 500.0, 7000.0, tau_eff, 0.16),
        7020.0: _build_strike_pos(7020.0, 500.0, 7000.0, tau_eff, 0.16),
    }
    res = compute_discrete_cex_slice(strikes, forward_usd=7000.0, tau_years=tau_raw, horizon_min=60.0)
    assert res["is_estimate"] is True
    assert res["horizon_min"] == pytest.approx(60.0)
    assert res["effective_horizon_min"] == pytest.approx(14.0, rel=1e-3)
    assert math.isfinite(res["total_dealer_hedge_usd"])
    assert len(res["strikes"]) == 2
    # OTM Call 7020 (K > F) with +500 Long dealer calls: as time decays toward expiry,
    # dealer Call Delta shrinks toward 0 (cex < 0), so dealer passive hedge flow (-cex) is POSITIVE (buy)!
    by_k = {row["strike_usd"]: row["dealer_hedge_usd"] for row in res["strikes"]}
    assert by_k[7020.0] > 0.0
    assert by_k[6980.0] < 0.0


def test_net_hedge_flow_three_regimes_signs_and_residual() -> None:
    from core.greek_surface.charm_and_flow import compute_net_hedge_flow

    t0 = datetime(2026, 12, 14, 16, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 14, 16, 5, 0, tzinfo=timezone.utc)
    tau = 240.0 / ACT365_MINUTES

    # 1. Pure spot rally (+14 pts, d_sigma=0, dt=0) under positive GEX -> dealers SELL (- flow)
    pos_long_gamma = {
        7000.0: _build_strike_pos(7000.0, +1000.0, 7000.0, tau, 0.16),
        7010.0: _build_strike_pos(7010.0, +1000.0, 7000.0, tau, 0.16),
    }
    v_prev = VolSurfaceInput(t0, 7000.0, 7000.0, 0.16, {}, "chain_0dte")
    v_rally = VolSurfaceInput(t1, 7014.0, 7014.0, 0.16, {}, "chain_0dte")
    r1 = compute_net_hedge_flow(pos_long_gamma, v_rally, v_prev, tau_now=tau, tau_prev=tau)
    assert r1.gamma_flow_usd < 0.0
    assert r1.vanna_flow_usd == pytest.approx(0.0)
    assert r1.charm_flow_usd == pytest.approx(0.0)
    assert r1.dominant_driver == "gamma"
    assert r1.net_hedge_flow_usd == pytest.approx(
        r1.gamma_flow_usd + r1.vanna_flow_usd + r1.charm_flow_usd + r1.cross_residual_usd
    )

    # 2. Pure IV spike (dF=0, d_sigma=+0.01, dt=0) on strike K=6930 < F with positive N_K:
    # Since K < F, d2 > 0 => Vanna = -phi(d1)*d2/sigma < 0 => VEX < 0.
    # When IV spikes (+0.01), dealer delta decreases, so passive hedge (-dDelta) is POSITIVE (buy)!
    pos_neg_vex = {6930.0: _build_strike_pos(6930.0, +1500.0, 7000.0, tau, 0.16)}
    v_iv_up = VolSurfaceInput(t1, 7000.0, 7000.0, 0.17, {}, "chain_0dte")
    r2 = compute_net_hedge_flow(pos_neg_vex, v_iv_up, v_prev, tau_now=tau, tau_prev=tau)
    assert r2.vanna_flow_usd > 0.0
    assert r2.gamma_flow_usd == pytest.approx(0.0)
    assert r2.dominant_driver == "vanna"

    # 3. Spot drop (-25 pts) + IV spike (+0.015) under Short Gamma OTM Puts (N_K < 0 at K=6940 < F):
    # Short Gamma on drop -> dealer must SELL (- gamma_flow);
    # N_K < 0 at K < F -> VEX = N_K * F * Vanna > 0 -> IV spike increases dealer delta -> dealer must SELL (- vanna_flow)!
    pos_short_put = {6940.0: _build_strike_pos(6940.0, -2000.0, 7000.0, tau, 0.16)}
    v_crash = VolSurfaceInput(t1, 6975.0, 6975.0, 0.175, {}, "chain_0dte")
    tau_after = tau - (5.0 / ACT365_MINUTES)
    r3 = compute_net_hedge_flow(pos_short_put, v_crash, v_prev, tau_now=tau_after, tau_prev=tau)
    assert r3.gamma_flow_usd < 0.0
    assert r3.vanna_flow_usd < 0.0
    assert r3.net_hedge_flow_usd < 0.0
    assert r3.net_hedge_flow_usd == pytest.approx(
        r3.gamma_flow_usd + r3.vanna_flow_usd + r3.charm_flow_usd + r3.cross_residual_usd
    )


def test_hud_vanna_flow_uses_scaled_snapshot_rate_between_15m_iv_polls() -> None:
    """Between 15m chain_snapshot updates, HUD scales last real IV rate to 5m instead of dropping to 0."""
    from datetime import date, timedelta
    from core.engine.schemas import DealerHeatmapCell, DealerHeatmapSnapshot
    from core.greek_surface.engine import GreekSurfaceEngine

    eng = GreekSurfaceEngine()
    t0 = datetime(2026, 12, 16, 15, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(minutes=15)
    t_mid = t1 + timedelta(minutes=8)  # > 5m after t1 -> raw 5m window d_sigma == 0

    eng.on_vol_update("SPX", VolSurfaceInput(t0, 7000.0, 7000.0, 0.20, {6950.0: 0.20}, "chain_0dte"))
    snap = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t0,
        spot_usd=7000.0,
        expirations=(date(2026, 12, 16),),
        cells=(DealerHeatmapCell(strike_usd=6950.0, expiration=date(2026, 12, 16), net_dealer_gex_usd=50_000_000.0),),
        source_at_utc=t0,
        is_full_matrix=True,
    )
    eng.on_heatmap_snapshot(snap, is_pro_plus=True)
    eng.on_vol_update("SPX", VolSurfaceInput(t1, 7000.0, 7000.0, 0.23, {6950.0: 0.23}, "chain_0dte"))
    # Advance ticks past 5m window so vol_history has flat 0.23 entries from t1+1m..t_mid
    for m in range(1, 9):
        eng.on_spot_tick("SPX", t1 + timedelta(minutes=m), 7000.0)

    ov = eng.get_realtime_overlay("SPX", slot="0dte")
    hud = ov["hedging_hud"]
    assert hud["vanna_iv_mode"] == "scaled_snapshot"
    assert hud["vanna_flow_usd"] > 0.0  # K=6950 < F, +N_K, +d_sigma -> VEX < 0 -> passive buy > 0
    assert hud["net_hedge_flow_usd"] == pytest.approx(
        hud["gamma_flow_usd"] + hud["vanna_flow_usd"] + hud["charm_flow_usd"] + hud["cross_residual_usd"],
        abs=0.05,
    )


def test_hud_filters_final_14m_tau_mismatch_phantom_strikes() -> None:
    """Reproduces 15:56 ET (tau=3.86m) blowup: K=7090 inverted at 3.86m must not explode at 14m floor."""
    from core.greek_surface.charm_and_flow import compute_net_hedge_flow

    t0 = datetime(2026, 12, 11, 20, 51, 8, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 11, 20, 56, 8, tzinfo=timezone.utc)
    tau_prev = 8.86 / ACT365_MINUTES
    tau_now = 3.86 / ACT365_MINUTES

    # Near-ATM strike (|d1| < 3.5 at 3.86m) + phantom OTM strike (K=7090, |d1| ~ 6.16 at 3.86m)
    strikes = {
        7070.0: StrikePosition(strike_usd=7070.0, gex_1pct_usd=25_000_000.0, sigma=0.18, net_contracts=500.0),
        7090.0: StrikePosition(strike_usd=7090.0, gex_1pct_usd=-1_000.0, sigma=0.18, net_contracts=-157_000.0),
    }
    v_prev = VolSurfaceInput(t0, 7065.0, 7065.0, 0.18, {}, "chain_0dte")
    v_now = VolSurfaceInput(t1, 7068.48, 7068.48, 0.18, {}, "chain_0dte")

    reading = compute_net_hedge_flow(strikes, v_now, v_prev, tau_now=tau_now, tau_prev=tau_prev)
    clean_only = compute_net_hedge_flow(
        {7070.0: strikes[7070.0]}, v_now, v_prev, tau_now=tau_now, tau_prev=tau_prev
    )
    # K=7090 (|d1_g| ~ 6.16 > 3.5) must be excluded completely rather than exploding to -$2.5B+
    assert reading.gamma_flow_usd == pytest.approx(clean_only.gamma_flow_usd)
    assert reading.charm_flow_usd == pytest.approx(clean_only.charm_flow_usd)
    assert reading.cross_residual_usd == pytest.approx(clean_only.cross_residual_usd)
    assert reading.net_hedge_flow_usd == pytest.approx(clean_only.net_hedge_flow_usd)
    assert reading.net_hedge_flow_usd == pytest.approx(
        reading.gamma_flow_usd
        + reading.vanna_flow_usd
        + reading.charm_flow_usd
        + reading.cross_residual_usd,
        abs=0.05,
    )
