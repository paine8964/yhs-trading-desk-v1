"""Pure stdlib ACT/365 Black-76 analytical kernel (r=0) for Greek Surface v2.1."""

from __future__ import annotations

import math

ACT365_SECONDS: float = 365.0 * 86_400.0
ACT365_MINUTES: float = 365.0 * 1_440.0
MIN_TAU_YEARS: float = 14.0 / ACT365_MINUTES
MIN_GAMMA_TAU_YEARS: float = 1.0 / ACT365_MINUTES

_INV_SQRT_2PI: float = 1.0 / math.sqrt(2.0 * math.pi)
_INV_SQRT_2: float = 1.0 / math.sqrt(2.0)


def _norm_pdf(x: float) -> float:
    return _INV_SQRT_2PI * math.exp(-0.5 * x * x)


def _norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x * _INV_SQRT_2)


def b76_delta_diff(
    forward: float,
    strike: float,
    tau_after: float,
    sigma_after: float,
    forward_before: float,
    tau_before: float,
    sigma_before: float,
) -> float:
    """Precision-preserving Black-76 Delta difference Delta(after) - Delta(before).

    Uses ``0.5 * (erfc(d1_before/sqrt(2)) - erfc(d1_after/sqrt(2)))`` when both
    ``d1 > 0`` to eliminate IEEE-754 catastrophic cancellation near 1.0 on deep ITM calls.
    """
    if forward <= 0.0 or forward_before <= 0.0 or strike <= 0.0:
        return 0.0
    if tau_after <= 0.0 or tau_before <= 0.0:
        return b76_call_delta(forward, strike, tau_after, sigma_after) - b76_call_delta(
            forward_before, strike, tau_before, sigma_before
        )
    v_a = max(1e-4, sigma_after)
    v_b = max(1e-4, sigma_before)
    vst_a = v_a * math.sqrt(tau_after)
    vst_b = v_b * math.sqrt(tau_before)
    d1_a = (math.log(forward / strike) + 0.5 * v_a * v_a * tau_after) / vst_a
    d1_b = (math.log(forward_before / strike) + 0.5 * v_b * v_b * tau_before) / vst_b
    if d1_a > 0.0 and d1_b > 0.0:
        return 0.5 * (math.erfc(d1_b * _INV_SQRT_2) - math.erfc(d1_a * _INV_SQRT_2))
    return 0.5 * (math.erfc(-d1_a * _INV_SQRT_2) - math.erfc(-d1_b * _INV_SQRT_2))


def effective_tau_years(raw_tau_years: float) -> float:
    """Clamp remaining time to at least 14 minutes (14 / 525,600 yr) to prevent Vanna/Charm tail blowup."""
    if not math.isfinite(raw_tau_years):
        return MIN_TAU_YEARS
    return max(MIN_TAU_YEARS, raw_tau_years)


def gamma_tau_years(raw_tau_years: float) -> float:
    """Clamp remaining time to at least 1 minute for accurate final-14m 0DTE Gamma inversion/revaluation."""
    if not math.isfinite(raw_tau_years):
        return MIN_GAMMA_TAU_YEARS
    return max(MIN_GAMMA_TAU_YEARS, raw_tau_years)


def b76_call_delta(
    forward: float,
    strike: float,
    tau_years: float,
    sigma: float,
) -> float:
    """Compute Black-76 (r=0) undiscounted Call Delta N(d1).

    Note: By put-call parity (Delta_put = Delta_call - 1), finite differences
    in (F, sigma, tau) are identical for Calls and Puts at the same strike.
    """
    if forward <= 0.0 or strike <= 0.0:
        return 0.0
    if tau_years <= 0.0:
        if forward > strike:
            return 1.0
        if forward < strike:
            return 0.0
        return 0.5
    vol = max(1e-4, sigma)
    vol_sqrt_tau = vol * math.sqrt(tau_years)
    d1 = (math.log(forward / strike) + 0.5 * vol * vol * tau_years) / vol_sqrt_tau
    return _norm_cdf(d1)


def b76_gamma_vanna_charm(
    forward: float,
    strike: float,
    tau_years: float,
    sigma: float,
) -> tuple[float, float, float]:
    """Return Black-76 (gamma, vanna, charm_d_delta_dt) on ACT/365.

    - gamma = phi(d1) / (F * sigma * sqrt(tau))
    - vanna = d(Delta)/d(sigma) = -phi(d1) * d2 / sigma
    - charm_d_delta_dt = -d(Delta)/d(tau) = phi(d1) * (ln(F/K) - 0.5 * sigma^2 * tau) / (2 * tau * sigma * sqrt(tau))
      (rate of change of Delta as calendar time advances dt > 0, i.e., tau shrinks by dt).
    """
    if forward <= 0.0 or strike <= 0.0 or tau_years <= 0.0 or sigma <= 0.0:
        return (0.0, 0.0, 0.0)
    sqrt_tau = math.sqrt(tau_years)
    vol_sqrt_tau = sigma * sqrt_tau
    log_fk = math.log(forward / strike)
    half_var = 0.5 * sigma * sigma * tau_years
    d1 = (log_fk + half_var) / vol_sqrt_tau
    d2 = d1 - vol_sqrt_tau
    nd1 = _norm_pdf(d1)

    gamma = nd1 / (forward * vol_sqrt_tau)
    vanna = -nd1 * d2 / sigma
    charm_d_delta_dt = nd1 * (log_fk - half_var) / (2.0 * tau_years * vol_sqrt_tau)
    return (gamma, vanna, charm_d_delta_dt)
