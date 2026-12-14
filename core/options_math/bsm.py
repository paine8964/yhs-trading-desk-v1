"""Pure-stdlib ACT/365 analytical Black-Scholes-Merton pricing, Greeks, and forward/IV estimation."""

from __future__ import annotations

import math
from statistics import median
from typing import Any

from core.engine.schemas import ChainGeneration, OptionContract

ACT365_SECONDS_PER_YEAR = 365.0 * 86400.0
MIN_TAU_SECONDS = 15.0
MIN_IV = 0.01
MAX_IV = 5.0
NEWTON_STEPS = 8
PARITY_STRIKE_RADIUS = 25.0
ATM_IV_STRIKE_RADIUS = 15.0
MAX_QUOTE_SPREAD = 25.0
MIN_QUOTE_MID = 0.10

_INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)
_INV_SQRT_2 = 1.0 / math.sqrt(2.0)
_SQRT_2PI = math.sqrt(2.0 * math.pi)


def _as_finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _normalize_right(right: str) -> str:
    if not isinstance(right, str):
        raise ValueError(f"Invalid option right: {right!r}")
    norm = right.strip().upper()
    if norm in ("C", "CALL"):
        return "C"
    if norm in ("P", "PUT"):
        return "P"
    raise ValueError(f"Invalid option right: {right!r}")


def _norm_pdf(x: float) -> float:
    return _INV_SQRT_2PI * math.exp(-0.5 * x * x)


def _norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x * _INV_SQRT_2)


def _valid_quote_mid(contract: OptionContract) -> float | None:
    bid = _as_finite_float(contract.bid_usd)
    ask = _as_finite_float(contract.ask_usd)
    if bid is None or ask is None or bid <= 0.0 or ask < bid:
        return None
    if (ask - bid) > MAX_QUOTE_SPREAD:
        return None
    mid = 0.5 * (bid + ask)
    if mid < MIN_QUOTE_MID:
        return None
    return mid


def tau_years_act365(seconds_to_close: float) -> float:
    """Convert remaining seconds to RTH close into ACT/365 calendar years with 15s floor."""
    sec = _as_finite_float(seconds_to_close)
    if sec is None:
        raise ValueError(f"seconds_to_close must be finite, got {seconds_to_close!r}")
    return max(MIN_TAU_SECONDS, sec) / ACT365_SECONDS_PER_YEAR


def bsm_greeks(
    spot: float,
    strike: float,
    tau_years: float,
    sigma: float,
    right: str,
    r: float = 0.0,
) -> dict[str, float]:
    """Compute exact closed-form 1st, 2nd, and 3rd-order BSM price and Greeks on ACT/365."""
    s_val = _as_finite_float(spot)
    k_val = _as_finite_float(strike)
    tau = _as_finite_float(tau_years)
    vol = _as_finite_float(sigma)
    rate = _as_finite_float(r)
    if s_val is None or s_val <= 0.0:
        raise ValueError(f"spot must be finite > 0, got {spot!r}")
    if k_val is None or k_val <= 0.0:
        raise ValueError(f"strike must be finite > 0, got {strike!r}")
    if tau is None or tau <= 0.0:
        raise ValueError(f"tau_years must be finite > 0, got {tau_years!r}")
    if vol is None or vol <= 0.0:
        raise ValueError(f"sigma must be finite > 0, got {sigma!r}")
    if rate is None:
        raise ValueError(f"r must be finite, got {r!r}")

    norm_right = _normalize_right(right)
    sqrt_tau = math.sqrt(tau)
    vol_sqrt_tau = vol * sqrt_tau

    d1 = (math.log(s_val / k_val) + (rate + 0.5 * vol * vol) * tau) / vol_sqrt_tau
    d2 = d1 - vol_sqrt_tau
    nd1 = _norm_pdf(d1)
    disc = math.exp(-rate * tau) if rate != 0.0 else 1.0

    if norm_right == "C":
        cdf_d1 = _norm_cdf(d1)
        cdf_d2 = _norm_cdf(d2)
        price = s_val * cdf_d1 - k_val * disc * cdf_d2
        delta = cdf_d1
        theta = -(s_val * nd1 * vol) / (2.0 * sqrt_tau) - rate * k_val * disc * cdf_d2
    else:
        cdf_neg_d1 = _norm_cdf(-d1)
        cdf_neg_d2 = _norm_cdf(-d2)
        price = k_val * disc * cdf_neg_d2 - s_val * cdf_neg_d1
        delta = -cdf_neg_d1
        theta = -(s_val * nd1 * vol) / (2.0 * sqrt_tau) + rate * k_val * disc * cdf_neg_d2

    gamma = nd1 / (s_val * vol_sqrt_tau)
    vega = s_val * nd1 * sqrt_tau
    vanna = -nd1 * d2 / vol
    d1_dtau = (2.0 * rate * tau - d2 * vol_sqrt_tau) / (2.0 * tau * vol_sqrt_tau)
    charm_per_year = -nd1 * d1_dtau
    vomma = vega * d1 * d2 / vol
    veta_per_year = vega * (d1 * d1_dtau - 0.5 / tau)
    speed = -(gamma / s_val) * (d1 / vol_sqrt_tau + 1.0)
    zomma = gamma * (d1 * d2 - 1.0) / vol
    color_per_year = gamma * (0.5 / tau + d1 * d1_dtau)
    ultima = -(vega / (vol * vol)) * (d1 * d2 * (1.0 - d1 * d2) + d1 * d1 + d2 * d2)

    return {
        "price": price,
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "theta": theta,
        "vanna": vanna,
        "charm_per_year": charm_per_year,
        "vomma": vomma,
        "veta_per_year": veta_per_year,
        "speed": speed,
        "zomma": zomma,
        "color_per_year": color_per_year,
        "ultima": ultima,
    }


def _bsm_price_and_vega_zero_r(
    forward: float, strike: float, tau_years: float, sigma: float, norm_right: str
) -> tuple[float, float]:
    sqrt_tau = math.sqrt(tau_years)
    vol_sqrt_tau = sigma * sqrt_tau
    d1 = (math.log(forward / strike) + 0.5 * sigma * sigma * tau_years) / vol_sqrt_tau
    d2 = d1 - vol_sqrt_tau
    if norm_right == "C":
        price = forward * _norm_cdf(d1) - strike * _norm_cdf(d2)
    else:
        price = strike * _norm_cdf(-d2) - forward * _norm_cdf(-d1)
    vega = forward * _norm_pdf(d1) * sqrt_tau
    return price, vega


def solve_forward_iv(
    forward: float,
    strike: float,
    tau_years: float,
    mid_price: float,
    right: str,
) -> float | None:
    """Solve Black-76/BSM (r=0) implied volatility via 8-step guarded Newton-Raphson."""
    fwd = _as_finite_float(forward)
    k_val = _as_finite_float(strike)
    tau = _as_finite_float(tau_years)
    mid = _as_finite_float(mid_price)
    if fwd is None or fwd <= 0.0 or k_val is None or k_val <= 0.0:
        return None
    if tau is None or tau <= 0.0 or mid is None or mid <= 0.0:
        return None

    try:
        norm_right = _normalize_right(right)
    except ValueError:
        return None

    intrinsic = max(0.0, fwd - k_val) if norm_right == "C" else max(0.0, k_val - fwd)
    upper_bound = fwd if norm_right == "C" else k_val
    if mid <= intrinsic or mid >= upper_bound:
        return None

    lo = MIN_IV
    hi = MAX_IV

    p_lo, _ = _bsm_price_and_vega_zero_r(fwd, k_val, tau, lo, norm_right)
    if mid <= p_lo:
        return lo
    p_hi, _ = _bsm_price_and_vega_zero_r(fwd, k_val, tau, hi, norm_right)
    if mid >= p_hi:
        return hi

    # Corrado-Miller (1996) moneyness-aware seed (reduces to Brenner-Subrahmanyam at ATM).
    signed_diff = (fwd - k_val) if norm_right == "C" else (k_val - fwd)
    c_adj = mid - 0.5 * signed_diff
    disc_sq = max(0.0, c_adj * c_adj - ((fwd - k_val) ** 2) / math.pi)
    seed = (_SQRT_2PI / ((fwd + k_val) * math.sqrt(tau))) * (c_adj + math.sqrt(disc_sq))
    sigma = min(hi - 0.005, max(lo + 0.005, seed))

    for _ in range(NEWTON_STEPS):
        price, vega = _bsm_price_and_vega_zero_r(fwd, k_val, tau, sigma, norm_right)
        diff = price - mid
        if abs(diff) <= 1e-8:
            return sigma

        if diff < 0.0:
            if sigma > lo:
                lo = sigma
        elif sigma < hi:
            hi = sigma

        if vega > 1e-12:
            cand = sigma - diff / vega
        else:
            cand = 0.5 * (lo + hi)

        if not math.isfinite(cand) or cand <= lo or cand >= hi:
            sigma = 0.5 * (lo + hi)
        else:
            sigma = cand

    return min(MAX_IV, max(MIN_IV, sigma))


def estimate_forward_and_atm_iv(
    chain: ChainGeneration, tau_years: float
) -> tuple[float | None, float | None, bool]:
    """Estimate Parity forward and ATM IV, guarding unsynced opens and Call-only legacy chains."""
    spot = _as_finite_float(chain.spot_usd)
    tau = _as_finite_float(tau_years)
    if spot is None or spot <= 0.0 or tau is None or tau <= 0.0 or not chain.contracts:
        return (None, None, False)

    calls_by_k: dict[float, float] = {}
    puts_by_k: dict[float, float] = {}

    for contract in chain.contracts:
        k_val = _as_finite_float(contract.strike_usd)
        if k_val is None or k_val <= 0.0 or abs(k_val - spot) > PARITY_STRIKE_RADIUS:
            continue
        try:
            norm_right = _normalize_right(contract.right)
        except ValueError:
            continue
        mid = _valid_quote_mid(contract)
        if mid is None:
            continue
        k_key = round(k_val, 4)
        if norm_right == "C":
            calls_by_k[k_key] = mid
        else:
            puts_by_k[k_key] = mid

    parity_forwards = [
        k_key + calls_by_k[k_key] - puts_by_k[k_key]
        for k_key in calls_by_k
        if k_key in puts_by_k
    ]

    if len(parity_forwards) >= 2:
        forward = float(median(parity_forwards))
        if abs(forward - spot) > max(25.0, spot * 0.01):
            return (None, None, False)
    else:
        forward = spot

    atm_ivs: list[float] = []
    for contract in chain.contracts:
        k_val = _as_finite_float(contract.strike_usd)
        if k_val is None or k_val <= 0.0 or abs(k_val - spot) > ATM_IV_STRIKE_RADIUS:
            continue
        try:
            norm_right = _normalize_right(contract.right)
        except ValueError:
            continue

        iv: float | None = None
        mid = _valid_quote_mid(contract)
        if mid is not None:
            iv = solve_forward_iv(forward, k_val, tau, mid, norm_right)

        if iv is None:
            upstream_iv = _as_finite_float(contract.implied_vol)
            if upstream_iv is not None and 0.0 < upstream_iv <= MAX_IV:
                iv = upstream_iv

        if iv is not None:
            atm_ivs.append(iv)

    atm_iv = float(median(atm_ivs)) if atm_ivs else None
    return (forward, atm_iv, True)
