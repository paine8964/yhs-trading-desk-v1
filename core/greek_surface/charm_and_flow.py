"""Discrete-first CEX (Charm exposure) and 3-factor Dealer Net Hedging Flow engine."""

from __future__ import annotations

import math
from typing import Any

from core.greek_surface.black76 import (
    ACT365_MINUTES,
    b76_delta_diff,
    b76_gamma_vanna_charm,
    effective_tau_years,
    gamma_tau_years,
)
from core.greek_surface.contracts import (
    HedgeFlowReading,
    StrikePosition,
    VolSurfaceInput,
)

# [Change 2026-12-16 | Final-14m & deep-OTM phantom-contract |d1| cutoff]
# Reason: positions.py inverts net_contracts from GEX using gamma_tau_years(tau) (1-min floor),
# while charm_and_flow.py re-evaluates Delta/Gamma/Vanna/Charm using effective_tau_years(tau)
# (14-min floor). After 15:46 ET (tau < 14m), an OTM strike just ~20 pts away can have |d1| > 5
# at tau_g (e.g. tau=3.86m), inverting tiny GEX noise into 10^5+ phantom contracts; re-evaluating
# those phantom contracts at the 14m floor explodes Gamma/Charm/Residual to $10B-$31B.
# Math: Filter strikes where standardized Black-76 moneyness at the inversion horizon
#   |d1_g| = |ln(F/K) + 0.5 * sigma^2 * tau_g| / (sigma * sqrt(tau_g)) > 3.5
# with tau_g = gamma_tau_years(tau_anchor). Matches _MAX_ANCHOR_ABS_D1 in vanna_flip.py and keeps
# positions.py / gamma_surface.py / black76.py completely untouched.
#
# TODO / Known Limitation (Final-14m 0DTE HUD, 15:46-16:00 ET):
#   Even with this |d1_g| <= 3.5 phantom-strike guard, tail-end 0DTE HUD readings still exhibit
#   elevated estimation error and large residuals (e.g. multi-$100M to low-$B swings around 15:50 ET)
#   because valid near-ATM strikes still face steep 0DTE Gamma/pin-risk non-linearity and the
#   remaining 1m-vs-14m tau mismatch between positions.py inversion and effective_tau_years().
#   Future optimization should evaluate a dedicated final-15m regime (e.g. unified tau, confidence
#   degradation / UI warning badge, or dampening/disabling 0DTE HUD near expiry).
_MAX_ANCHOR_ABS_D1: float = 3.5


def _within_inversion_d1_cutoff(
    forward: float,
    strike: float,
    tau_years: float,
    sigma: float,
) -> bool:
    if forward <= 0.0 or strike <= 0.0:
        return False
    tau_g = gamma_tau_years(tau_years)
    sig = max(0.03, min(3.0, sigma))
    vst = sig * math.sqrt(tau_g)
    if vst <= 1e-12:
        return False
    d1_g = (math.log(forward / strike) + 0.5 * sig * sig * tau_g) / vst
    return abs(d1_g) <= _MAX_ANCHOR_ABS_D1


def compute_discrete_cex_slice(
    strikes: dict[float, StrikePosition],
    forward_usd: float,
    tau_years: float,
    horizon_min: float = 30.0,
    *,
    max_display_strikes: int = 36,
) -> dict[str, Any]:
    """Compute discrete per-strike Charm exposure before any spatial smoothing.

    Returns expected passive dealer hedging flow ``-CEX_dt`` (positive = passive buy),
    always tagged ``is_estimate=True`` under static IV surface assumption.
    """
    tau_eff = effective_tau_years(tau_years)
    req_dt = max(0.0, horizon_min) / ACT365_MINUTES
    dt_eff = min(req_dt, tau_eff)
    tau_after = max(0.0, tau_eff - dt_eff)
    eff_min = round(dt_eff * ACT365_MINUTES, 2)

    if not strikes or forward_usd <= 0.0 or dt_eff <= 0.0:
        return {
            "horizon_min": horizon_min,
            "effective_horizon_min": eff_min,
            "is_estimate": True,
            "assumption": "static_iv_no_shadow_charm",
            "total_dealer_hedge_usd": 0.0,
            "strikes": [],
        }

    rows: list[dict[str, float]] = []
    total_hedge = 0.0
    for k_val, pos in sorted(strikes.items()):
        if pos.net_contracts is None or pos.net_contracts == 0.0:
            continue
        d_delta = b76_delta_diff(
            forward_usd,
            k_val,
            tau_after,
            pos.sigma,
            forward_usd,
            tau_eff,
            pos.sigma,
        )
        cex_usd = pos.net_contracts * 100.0 * forward_usd * d_delta
        dealer_hedge_usd = -cex_usd
        total_hedge += dealer_hedge_usd
        if abs(k_val - forward_usd) / forward_usd <= 0.035:
            rows.append(
                {
                    "strike_usd": round(k_val, 2),
                    "dealer_hedge_usd": round(dealer_hedge_usd, 2),
                }
            )

    if len(rows) > max_display_strikes:
        rows.sort(key=lambda r: abs(r["dealer_hedge_usd"]), reverse=True)
        rows = sorted(rows[:max_display_strikes], key=lambda r: r["strike_usd"])

    return {
        "horizon_min": horizon_min,
        "effective_horizon_min": eff_min,
        "is_estimate": True,
        "assumption": "static_iv_no_shadow_charm",
        "total_dealer_hedge_usd": round(total_hedge, 2),
        "strikes": rows,
    }


def compute_net_hedge_flow(
    strikes: dict[float, StrikePosition],
    vol_now: VolSurfaceInput,
    vol_prev: VolSurfaceInput,
    tau_now: float,
    tau_prev: float,
    *,
    window_min: int = 5,
    moneyness_window: float = 0.03,
    is_stale: bool = False,
    d_sigma_override: float | None = None,
) -> HedgeFlowReading:
    """Decompose joint (spot, IV, time) dealer passive hedging flow into Gamma/Vanna/Charm + residual."""
    f_now = max(1e-6, vol_now.forward_usd if vol_now.forward_usd > 0 else vol_now.spot_usd)
    f_prev = max(1e-6, vol_prev.forward_usd if vol_prev.forward_usd > 0 else vol_prev.spot_usd)
    s_ref = max(1e-6, vol_now.spot_usd if vol_now.spot_usd > 0 else f_now)

    if not strikes:
        return HedgeFlowReading(
            window_min=window_min,
            net_hedge_flow_usd=0.0,
            gamma_flow_usd=0.0,
            vanna_flow_usd=0.0,
            charm_flow_usd=0.0,
            cross_residual_usd=0.0,
            dominant_driver="neutral",
            is_stale=is_stale,
        )

    t_prev_eff = effective_tau_years(tau_prev)
    dt_raw = max(0.0, tau_prev - tau_now)
    t_now_eff = max(0.0, t_prev_eff - min(dt_raw, t_prev_eff))

    pct_move_1pct_units = ((f_now - f_prev) / f_prev) / 0.01
    # [Change 2026-12-16 | Optional scaled d_sigma override for coarse-cadence IV feeds]
    # When upstream chain_snapshot updates every ~15m while HUD window is 5m, engine.py may
    # pass a proportionally scaled 5m IV delta so Vanna flow reflects the latest real IV rate
    # instead of dropping to 0.0 for ~10m of every 15m cycle. Using the same d_sigma in both
    # linear vanna_flow and joint b76_delta_diff preserves net = gamma + vanna + charm + residual.
    d_sigma = (
        float(d_sigma_override)
        if (d_sigma_override is not None and math.isfinite(d_sigma_override))
        else (vol_now.atm_iv - vol_prev.atm_iv)
    )
    vol_pt_units = d_sigma / 0.01

    gamma_flow = 0.0
    vanna_flow = 0.0
    charm_flow = 0.0
    total_flow = 0.0

    tau_inversion_anchor = min(tau_now, tau_prev)

    for k_val, pos in strikes.items():
        if moneyness_window > 0.0 and abs(k_val - s_ref) / s_ref > moneyness_window:
            continue
        if pos.net_contracts is None or pos.net_contracts == 0.0:
            continue

        sig_prev = max(0.03, min(3.0, pos.sigma))
        if not _within_inversion_d1_cutoff(f_now, k_val, tau_inversion_anchor, sig_prev):
            continue
        sig_now = max(0.03, min(3.0, sig_prev + d_sigma))

        gam_0, van_0, _ = b76_gamma_vanna_charm(f_prev, k_val, t_prev_eff, sig_prev)
        gex_1pct = pos.net_contracts * gam_0 * f_prev * f_prev
        vex_1pt = pos.net_contracts * f_prev * van_0

        # 1. Linear Gamma hedge flow (-dDelta from dF)
        gamma_flow += -gex_1pct * pct_move_1pct_units
        # 2. Linear Vanna hedge flow (-dDelta from d_sigma)
        vanna_flow += -vex_1pt * vol_pt_units
        # 3. Pure time Charm hedge flow (-dDelta from dt at fixed F_prev, sig_prev)
        if t_now_eff < t_prev_eff:
            d_delta_time = b76_delta_diff(
                f_prev, k_val, t_now_eff, sig_prev, f_prev, t_prev_eff, sig_prev
            )
            charm_flow += -(pos.net_contracts * 100.0 * f_prev * d_delta_time)

        # 4. Exact joint revaluation total hedge flow
        d_delta_joint = b76_delta_diff(
            f_now, k_val, t_now_eff, sig_now, f_prev, t_prev_eff, sig_prev
        )
        total_flow += -(pos.net_contracts * 100.0 * f_now * d_delta_joint)

    cross_residual = total_flow - (gamma_flow + vanna_flow + charm_flow)

    parts = {
        "gamma": abs(gamma_flow),
        "vanna": abs(vanna_flow),
        "charm": abs(charm_flow),
    }
    best_name, best_mag = max(parts.items(), key=lambda kv: kv[1])
    dominant = best_name if best_mag > 1.0 else "neutral"

    return HedgeFlowReading(
        window_min=window_min,
        net_hedge_flow_usd=round(total_flow, 2),
        gamma_flow_usd=round(gamma_flow, 2),
        vanna_flow_usd=round(vanna_flow, 2),
        charm_flow_usd=round(charm_flow, 2),
        cross_residual_usd=round(cross_residual, 2),
        dominant_driver=dominant,
        is_stale=is_stale,
    )
