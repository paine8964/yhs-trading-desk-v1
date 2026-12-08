"""Model-free PAVA Breeden-Litzenberger Risk-Neutral Density (RND) probability cone."""

from __future__ import annotations

import math
from statistics import NormalDist, median
from typing import Any

from core.engine.schemas import (
    ChainGeneration,
    OptionContract,
    RndConeSnapshot,
    RndDensityPoint,
    parse_utc_ts,
    to_dict,
)
from core.options_math.bsm import estimate_forward_and_atm_iv, tau_years_act365

MIN_SECONDS_FOR_PAVA = 300.0
MIN_VALID_STRIKES = 10
MIN_STRIKES_PER_SIDE = 3
MIN_INTERIOR_MASS = 0.50
ATM_STITCH_HALF_WIDTH = 5.0
MIN_QUOTE_MID = 0.05
MAX_TAIL_ASK = 0.25
MIN_SPREAD_WEIGHT_FLOOR = 0.05
MAX_SPREAD_FLOOR = 25.0
MAX_SPREAD_REL_MULT = 0.35
MAX_SPREAD_REL_BASE = 0.50
GAUSSIAN_BANDWIDTH_FACTOR = 0.75
GAUSSIAN_RADIUS_SIGMAS = 3.0
BIMODAL_MIN_SEPARATION_PTS = 15.0
BIMODAL_VALLEY_RATIO = 0.75
BIMODAL_SECONDARY_HEIGHT_RATIO = 0.45
DEFAULT_TAIL_SIGMA = 0.25
BSM_FALLBACK_GRID_POINTS = 61

_STD_NORMAL = NormalDist(0.0, 1.0)
_INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)
_Z_P05 = _STD_NORMAL.inv_cdf(0.05)
_Z_P16 = _STD_NORMAL.inv_cdf(0.16)
_Z_P25 = _STD_NORMAL.inv_cdf(0.25)
_Z_P75 = _STD_NORMAL.inv_cdf(0.75)
_Z_P84 = _STD_NORMAL.inv_cdf(0.84)
_Z_P95 = _STD_NORMAL.inv_cdf(0.95)


def _finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _pos_finite_float(val: Any) -> float | None:
    num = _finite_float(val)
    if num is None or num <= 0.0:
        return None
    return num


def _normalize_right(right: str) -> str | None:
    if not isinstance(right, str):
        return None
    norm = right.strip().upper()
    if norm in ("C", "CALL"):
        return "C"
    if norm in ("P", "PUT"):
        return "P"
    return None


def weighted_pava_nondecreasing(values: list[float], weights: list[float]) -> list[float]:
    """Exact O(m) stack-based weighted Pool Adjacent Violators Algorithm (non-decreasing)."""
    n = len(values)
    if n != len(weights):
        raise ValueError(f"values ({n}) and weights ({len(weights)}) length mismatch")
    if n == 0:
        return []

    # Each block on the stack is [weighted_sum, weight_sum, count]
    stack: list[list[float]] = []
    for idx in range(n):
        v = _finite_float(values[idx])
        w = _pos_finite_float(weights[idx])
        if v is None:
            raise ValueError(f"Non-finite value at index {idx}: {values[idx]!r}")
        if w is None:
            raise ValueError(f"Non-positive or non-finite weight at index {idx}: {weights[idx]!r}")

        stack.append([w * v, w, 1.0])
        while len(stack) >= 2:
            prev = stack[-2]
            curr = stack[-1]
            if (prev[0] / prev[1]) > (curr[0] / curr[1]):
                prev[0] += curr[0]
                prev[1] += curr[1]
                prev[2] += curr[2]
                stack.pop()
            else:
                break

    out: list[float] = []
    for weighted_sum, weight_sum, count_f in stack:
        mean_val = weighted_sum / weight_sum
        out.extend([mean_val] * int(count_f))
    return out


def _extract_composite_call_curve(
    contracts: list[OptionContract],
    forward: float,
) -> tuple[list[float], list[float]]:
    """Filter liquid quotes, deduplicate by smallest spread, and stitch OTM Call-equivalent prices."""
    # Map (strike_key, right) -> (mid, spread, is_primary)
    best_quotes: dict[tuple[float, str], tuple[float, float, bool]] = {}

    for contract in contracts:
        strike = _pos_finite_float(contract.strike_usd)
        if strike is None:
            continue
        right = _normalize_right(contract.right)
        if right is None:
            continue
        bid = _finite_float(contract.bid_usd)
        ask = _finite_float(contract.ask_usd)
        if bid is None or ask is None or bid < 0.0 or ask < bid or ask <= 0.0:
            continue

        mid = 0.5 * (bid + ask)
        spread = ask - bid
        if mid < MIN_QUOTE_MID:
            continue
        max_spread = max(MAX_SPREAD_FLOOR, MAX_SPREAD_REL_MULT * mid + MAX_SPREAD_REL_BASE)
        if spread > max_spread:
            continue

        is_primary = bid > 0.0
        if not is_primary and ask > MAX_TAIL_ASK:
            continue

        key = (round(strike, 4), right)
        existing = best_quotes.get(key)
        if existing is None:
            best_quotes[key] = (mid, spread, is_primary)
        else:
            _, prev_spread, prev_primary = existing
            if (is_primary and not prev_primary) or (
                is_primary == prev_primary and spread < prev_spread
            ):
                best_quotes[key] = (mid, spread, is_primary)

    if not best_quotes:
        return [], []

    all_strikes = sorted({k for (k, _r) in best_quotes})
    primary_strikes: list[float] = []
    for k in all_strikes:
        c_q = best_quotes.get((k, "C"))
        p_q = best_quotes.get((k, "P"))
        if k > forward + ATM_STITCH_HALF_WIDTH:
            if c_q is not None and c_q[2]:
                primary_strikes.append(k)
        elif k < forward - ATM_STITCH_HALF_WIDTH:
            if p_q is not None and p_q[2]:
                primary_strikes.append(k)
        else:
            if (c_q is not None and c_q[2]) or (p_q is not None and p_q[2]):
                primary_strikes.append(k)

    if not primary_strikes:
        return [], []

    min_prim_k = primary_strikes[0]
    max_prim_k = primary_strikes[-1]

    strikes_out: list[float] = []
    call_prices_out: list[float] = []

    for k in all_strikes:
        c_q = best_quotes.get((k, "C"))
        p_q = best_quotes.get((k, "P"))

        if k > forward + ATM_STITCH_HALF_WIDTH:
            if c_q is None:
                continue
            c_mid, _c_spread, c_primary = c_q
            if not c_primary and k <= max_prim_k:
                continue
            price = c_mid
        elif k < forward - ATM_STITCH_HALF_WIDTH:
            if p_q is None:
                continue
            p_mid, _p_spread, p_primary = p_q
            if not p_primary and k >= min_prim_k:
                continue
            price = p_mid + (forward - k)
        else:
            c_ok = c_q is not None and (c_q[2] or k < min_prim_k or k > max_prim_k)
            p_ok = p_q is not None and (p_q[2] or k < min_prim_k or k > max_prim_k)
            if c_ok and p_ok:
                assert c_q is not None and p_q is not None
                w_c = 1.0 / max(c_q[1], MIN_SPREAD_WEIGHT_FLOOR)
                w_p = 1.0 / max(p_q[1], MIN_SPREAD_WEIGHT_FLOOR)
                price = (w_c * c_q[0] + w_p * (p_q[0] + (forward - k))) / (w_c + w_p)
            elif c_ok:
                assert c_q is not None
                price = c_q[0]
            elif p_ok:
                assert p_q is not None
                price = p_q[0] + (forward - k)
            else:
                continue

        if math.isfinite(price):
            strikes_out.append(k)
            call_prices_out.append(price)

    return strikes_out, call_prices_out


def _quantile_from_cdf(xs: list[float], cdfs: list[float], q: float) -> float:
    """Piecewise-linear inverse CDF evaluation on strictly increasing xs and non-decreasing cdfs."""
    if q <= cdfs[0]:
        return xs[0]
    if q >= cdfs[-1]:
        return xs[-1]

    for idx in range(1, len(cdfs)):
        if cdfs[idx] >= q:
            c0 = cdfs[idx - 1]
            c1 = cdfs[idx]
            if c1 <= c0:
                return xs[idx]
            frac = (q - c0) / (c1 - c0)
            return xs[idx - 1] + frac * (xs[idx] - xs[idx - 1])
    return xs[-1]


def _parabolic_vertex(strikes: list[float], densities: list[float], peak_idx: int) -> float:
    """Refine peak strike via 3-point parabolic vertex clamped to [K_{j-1}, K_{j+1}]."""
    n = len(strikes)
    if peak_idx <= 0 or peak_idx >= n - 1:
        return strikes[peak_idx]

    x0, x1, x2 = strikes[peak_idx - 1], strikes[peak_idx], strikes[peak_idx + 1]
    y0, y1, y2 = densities[peak_idx - 1], densities[peak_idx], densities[peak_idx + 1]

    u0 = x0 - x1
    u2 = x2 - x1
    d0 = y0 - y1
    d2 = y2 - y1
    denom = 2.0 * (d0 * u2 - d2 * u0)
    if not math.isfinite(denom) or abs(denom) <= 1e-18:
        return x1

    u_star = (d0 * u2 * u2 - d2 * u0 * u0) / denom
    if not math.isfinite(u_star):
        return x1
    vertex = x1 + u_star
    return min(x2, max(x0, vertex))


def _detect_secondary_mode(
    strikes: list[float],
    densities: list[float],
    primary_idx: int,
) -> tuple[bool, float | None]:
    """Detect a distinct secondary density peak separated by >=15 pts with a clear valley."""
    n = len(strikes)
    f_primary = densities[primary_idx]
    if n < 3 or f_primary <= 0.0:
        return False, None

    k_primary = strikes[primary_idx]
    best_idx: int | None = None
    best_val = -1.0

    for idx in range(n):
        if idx == primary_idx:
            continue
        if abs(strikes[idx] - k_primary) < BIMODAL_MIN_SEPARATION_PTS:
            continue

        f_cand = densities[idx]
        if f_cand < BIMODAL_SECONDARY_HEIGHT_RATIO * f_primary:
            continue

        # Local maximum check
        if idx == 0:
            is_local_max = f_cand > densities[1]
        elif idx == n - 1:
            is_local_max = f_cand > densities[n - 2]
        else:
            is_local_max = (
                f_cand >= densities[idx - 1]
                and f_cand >= densities[idx + 1]
                and (f_cand > densities[idx - 1] or f_cand > densities[idx + 1])
            )
        if not is_local_max:
            continue

        lo, hi = (primary_idx, idx) if primary_idx < idx else (idx, primary_idx)
        if hi - lo <= 1:
            continue
        valley = min(densities[lo + 1 : hi])
        if valley > BIMODAL_VALLEY_RATIO * min(f_primary, f_cand):
            continue

        if f_cand > best_val:
            best_val = f_cand
            best_idx = idx

    if best_idx is None:
        return False, None
    return True, _parabolic_vertex(strikes, densities, best_idx)


def _build_bsm_fallback(
    *,
    ticker: str,
    as_of_utc: Any,
    spot: float,
    forward: float,
    atm_iv: float,
    tau_years: float,
) -> RndConeSnapshot:
    """Analytical ACT/365 lognormal RND fallback when PAVA preconditions are not met."""
    v = atm_iv * math.sqrt(tau_years)
    v2 = v * v
    half_v2 = 0.5 * v2

    p05 = forward * math.exp(-half_v2 + v * _Z_P05)
    p16 = forward * math.exp(-half_v2 + v * _Z_P16)
    p25 = forward * math.exp(-half_v2 + v * _Z_P25)
    p50 = forward * math.exp(-half_v2)
    p75 = forward * math.exp(-half_v2 + v * _Z_P75)
    p84 = forward * math.exp(-half_v2 + v * _Z_P84)
    p95 = forward * math.exp(-half_v2 + v * _Z_P95)

    mode_strike = forward * math.exp(-1.5 * v2)

    k_lo = max(1e-6, forward * math.exp(-half_v2 - 3.5 * v))
    k_hi = forward * math.exp(-half_v2 + 3.5 * v)
    if k_hi <= k_lo:
        k_hi = k_lo + max(1.0, forward * 1e-4)

    n_pts = BSM_FALLBACK_GRID_POINTS
    step = (k_hi - k_lo) / float(n_pts - 1)
    density_curve: list[RndDensityPoint] = []
    best_grid_k = mode_strike
    best_grid_dist = float("inf")

    for i in range(n_pts):
        k = k_lo + i * step
        z = (math.log(k / forward) + half_v2) / v if v > 0.0 else 0.0
        pdf = (_INV_SQRT_2PI * math.exp(-0.5 * z * z)) / (k * v) if v > 0.0 else 0.0
        cdf = _STD_NORMAL.cdf(z)
        density_curve.append(
            RndDensityPoint(
                strike=k,
                pdf=max(0.0, pdf),
                cdf=min(1.0, max(0.0, cdf)),
            )
        )
        dist = abs(k - mode_strike)
        if dist < best_grid_dist:
            best_grid_dist = dist
            best_grid_k = k

    expm1_v2 = math.expm1(v2)
    exp_v2 = math.exp(v2)
    rnd_mean = forward
    rnd_std = forward * math.sqrt(max(0.0, expm1_v2))
    rnd_skew = (exp_v2 + 2.0) * math.sqrt(max(0.0, expm1_v2))
    rnd_excess_kurtosis = (
        math.expm1(4.0 * v2) + 2.0 * math.expm1(3.0 * v2) + 3.0 * math.expm1(2.0 * v2)
    )

    left_wing_1s = p50 - p16
    right_wing_1s = p84 - p50
    tail_asymmetry_pts = left_wing_1s - right_wing_1s

    return RndConeSnapshot(
        ticker=ticker,
        as_of_utc=parse_utc_ts(as_of_utc),
        method="bsm_fallback",
        spot_usd=spot,
        forward_usd=forward,
        atm_iv=atm_iv,
        interior_mass=1.0,
        p05=p05,
        p16=p16,
        p25=p25,
        p50=p50,
        p75=p75,
        p84=p84,
        p95=p95,
        mode_strike=mode_strike,
        mode_strike_grid=best_grid_k,
        is_bimodal=False,
        secondary_mode_strike=None,
        rnd_mean=rnd_mean,
        rnd_std=rnd_std,
        rnd_skew=rnd_skew,
        rnd_excess_kurtosis=rnd_excess_kurtosis,
        left_wing_1s=left_wing_1s,
        right_wing_1s=right_wing_1s,
        tail_asymmetry_pts=tail_asymmetry_pts,
        density_curve=density_curve,
    )


def compute_rnd_snapshot(
    chain: ChainGeneration,
    tau_years: float,
    seconds_to_close: float,
    forward: float | None = None,
    atm_iv: float | None = None,
    synced: bool | None = None,
) -> RndConeSnapshot | None:
    """Compute a model-free PAVA Breeden-Litzenberger RND cone snapshot (with BSM fallback)."""
    spot = _pos_finite_float(chain.spot_usd)
    sec_to_close = _finite_float(seconds_to_close)
    if spot is None or sec_to_close is None:
        return None

    tau = _pos_finite_float(tau_years)
    if tau is None:
        tau = tau_years_act365(sec_to_close)

    ticker = chain.ticker.strip().upper() if isinstance(chain.ticker, str) else ""
    if not ticker:
        return None

    try:
        as_of_utc = parse_utc_ts(chain.as_of_utc)
    except ValueError:
        return None

    fwd = _pos_finite_float(forward) if forward is not None else None
    iv = _pos_finite_float(atm_iv) if atm_iv is not None else None
    is_synced = synced

    if fwd is None or iv is None or is_synced is None:
        est_fwd, est_iv, est_synced = estimate_forward_and_atm_iv(chain, tau)
        if fwd is None:
            fwd = est_fwd
        if iv is None:
            iv = est_iv
        if is_synced is None:
            is_synced = est_synced

    def _fallback_or_none() -> RndConeSnapshot | None:
        fb_fwd = fwd if fwd is not None else spot
        if iv is None or fb_fwd <= 0.0:
            return None
        return _build_bsm_fallback(
            ticker=ticker,
            as_of_utc=as_of_utc,
            spot=spot,
            forward=fb_fwd,
            atm_iv=iv,
            tau_years=tau,
        )

    if not is_synced or sec_to_close < MIN_SECONDS_FOR_PAVA or fwd is None:
        return _fallback_or_none()

    strikes, call_prices = _extract_composite_call_curve(chain.contracts, fwd)
    m = len(strikes)
    left_count = sum(1 for k in strikes if k < fwd)
    right_count = sum(1 for k in strikes if k > fwd)
    if m < MIN_VALID_STRIKES or left_count < MIN_STRIKES_PER_SIDE or right_count < MIN_STRIKES_PER_SIDE:
        return _fallback_or_none()

    widths = [strikes[i + 1] - strikes[i] for i in range(m - 1)]
    if any(h <= 0.0 or not math.isfinite(h) for h in widths):
        return _fallback_or_none()

    slopes = [(call_prices[i + 1] - call_prices[i]) / widths[i] for i in range(m - 1)]
    if any(not math.isfinite(s) for s in slopes):
        return _fallback_or_none()

    s_iso = weighted_pava_nondecreasing(slopes, widths)
    s_star = [min(0.0, max(-1.0, s)) for s in s_iso]

    interior_mass = min(1.0, max(0.0, s_star[-1] - s_star[0]))
    if interior_mass < MIN_INTERIOR_MASS:
        return _fallback_or_none()

    m_left = max(0.0, 1.0 + s_star[0])
    m_right = max(0.0, -s_star[-1])

    k_int = strikes[1:-1]
    n_int = len(k_int)
    p_raw = [max(0.0, s_star[j] - s_star[j - 1]) for j in range(1, m - 1)]
    h_bar = [0.5 * (widths[j - 1] + widths[j]) for j in range(1, m - 1)]
    f_raw = [p_raw[idx] / h_bar[idx] for idx in range(n_int)]

    # Positive Gaussian kernel smoothing on strike coordinate with exact mass conservation
    median_h = float(median(widths))
    sigma_k = GAUSSIAN_BANDWIDTH_FACTOR * median_h
    radius = GAUSSIAN_RADIUS_SIGMAS * sigma_k
    inv_2sig2 = 0.5 / (sigma_k * sigma_k)

    f_smooth: list[float] = [0.0] * n_int
    for a in range(n_int):
        ka = k_int[a]
        num = 0.0
        den = 0.0
        # Scan left from a
        b = a
        while b >= 0:
            dk = ka - k_int[b]
            if dk > radius:
                break
            w = math.exp(-dk * dk * inv_2sig2) * h_bar[b]
            num += w * f_raw[b]
            den += w
            b -= 1
        # Scan right from a + 1
        b = a + 1
        while b < n_int:
            dk = k_int[b] - ka
            if dk > radius:
                break
            w = math.exp(-dk * dk * inv_2sig2) * h_bar[b]
            num += w * f_raw[b]
            den += w
            b += 1
        f_smooth[a] = max(0.0, num / den) if den > 0.0 else f_raw[a]

    raw_smooth_mass = sum(f_smooth[a] * h_bar[a] for a in range(n_int))
    if not math.isfinite(raw_smooth_mass) or raw_smooth_mass <= 0.0:
        return _fallback_or_none()

    scale = interior_mass / raw_smooth_mass
    f_smooth = [max(0.0, val * scale) for val in f_smooth]
    p_smooth = [f_smooth[a] * h_bar[a] for a in range(n_int)]

    # Tail closure and piecewise-linear CDF across cell edges
    sigma_tail = iv if iv is not None else DEFAULT_TAIL_SIGMA
    tail_width = max(median_h, 0.5 * sigma_tail * fwd * math.sqrt(tau))
    edges = [0.5 * (strikes[j] + strikes[j + 1]) for j in range(m - 1)]

    cdf_xs: list[float] = []
    cdf_ys: list[float] = []
    left_edge = max(0.0, edges[0] - tail_width)
    if m_left > 0.0 and left_edge < edges[0]:
        cdf_xs.append(left_edge)
        cdf_ys.append(0.0)
        cdf_xs.append(edges[0])
        cdf_ys.append(min(1.0, m_left))
    else:
        cdf_xs.append(edges[0])
        cdf_ys.append(0.0)

    cum = m_left
    density_curve: list[RndDensityPoint] = []
    for a in range(n_int):
        left_frac = widths[a] / (widths[a] + widths[a + 1])
        cdf_at_k = min(1.0, max(0.0, cum + p_smooth[a] * left_frac))
        if density_curve and cdf_at_k < density_curve[-1].cdf:
            cdf_at_k = density_curve[-1].cdf
        density_curve.append(RndDensityPoint(strike=k_int[a], pdf=f_smooth[a], cdf=cdf_at_k))

        cum += p_smooth[a]
        edge_cdf = min(1.0, max(cdf_ys[-1], cum))
        cdf_xs.append(edges[a + 1])
        cdf_ys.append(edge_cdf)

    right_edge = edges[-1] + tail_width
    if m_right > 0.0:
        cdf_xs.append(right_edge)
        cdf_ys.append(1.0)
    else:
        cdf_ys[-1] = 1.0

    p05 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.05)
    p16 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.16)
    p25 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.25)
    p50 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.50)
    p75 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.75)
    p84 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.84)
    p95 = _quantile_from_cdf(cdf_xs, cdf_ys, 0.95)

    primary_idx = max(range(n_int), key=lambda idx: f_smooth[idx])
    mode_strike_grid = k_int[primary_idx]
    mode_strike = _parabolic_vertex(k_int, f_smooth, primary_idx)
    is_bimodal, secondary_mode_strike = _detect_secondary_mode(k_int, f_smooth, primary_idx)

    # Normalized moments including tail bins
    mom_xs: list[float] = []
    mom_ws: list[float] = []
    if m_left > 0.0:
        mom_xs.append(0.5 * (left_edge + edges[0]))
        mom_ws.append(m_left)
    mom_xs.extend(k_int)
    mom_ws.extend(p_smooth)
    if m_right > 0.0:
        mom_xs.append(0.5 * (edges[-1] + right_edge))
        mom_ws.append(m_right)

    total_w = sum(mom_ws)
    if total_w <= 0.0 or not math.isfinite(total_w):
        return _fallback_or_none()

    rnd_mean = sum(x * w for x, w in zip(mom_xs, mom_ws)) / total_w
    var = sum(w * (x - rnd_mean) ** 2 for x, w in zip(mom_xs, mom_ws)) / total_w
    rnd_std = math.sqrt(max(0.0, var))
    if rnd_std > 1e-12:
        m3 = sum(w * (x - rnd_mean) ** 3 for x, w in zip(mom_xs, mom_ws)) / total_w
        m4 = sum(w * (x - rnd_mean) ** 4 for x, w in zip(mom_xs, mom_ws)) / total_w
        rnd_skew = m3 / (rnd_std * rnd_std * rnd_std)
        rnd_excess_kurtosis = m4 / (var * var) - 3.0
    else:
        rnd_skew = 0.0
        rnd_excess_kurtosis = 0.0

    left_wing_1s = p50 - p16
    right_wing_1s = p84 - p50
    tail_asymmetry_pts = left_wing_1s - right_wing_1s

    return RndConeSnapshot(
        ticker=ticker,
        as_of_utc=as_of_utc,
        method="pava_bl",
        spot_usd=spot,
        forward_usd=fwd,
        atm_iv=iv,
        interior_mass=interior_mass,
        p05=p05,
        p16=p16,
        p25=p25,
        p50=p50,
        p75=p75,
        p84=p84,
        p95=p95,
        mode_strike=mode_strike,
        mode_strike_grid=mode_strike_grid,
        is_bimodal=is_bimodal,
        secondary_mode_strike=secondary_mode_strike,
        rnd_mean=rnd_mean,
        rnd_std=rnd_std,
        rnd_skew=rnd_skew,
        rnd_excess_kurtosis=rnd_excess_kurtosis,
        left_wing_1s=left_wing_1s,
        right_wing_1s=right_wing_1s,
        tail_asymmetry_pts=tail_asymmetry_pts,
        density_curve=density_curve,
    )


class RndConeTracker:
    """Tracks per-ticker latest RND cone snapshots and 1-minute bucketed quantile series."""

    def __init__(self) -> None:
        self._latest: dict[str, RndConeSnapshot] = {}
        self._series: dict[str, dict[int, dict[str, Any]]] = {}

    def reset(self) -> None:
        """Clear all stored RND snapshots and minute series."""
        self._latest.clear()
        self._series.clear()

    def on_chain(
        self,
        chain: ChainGeneration,
        tau_years: float,
        seconds_to_close: float,
        forward: float | None = None,
        atm_iv: float | None = None,
        synced: bool | None = None,
    ) -> RndConeSnapshot | None:
        """Compute an RND snapshot for chain, update latest state, and upsert its 1m bucket."""
        snap = compute_rnd_snapshot(
            chain,
            tau_years=tau_years,
            seconds_to_close=seconds_to_close,
            forward=forward,
            atm_iv=atm_iv,
            synced=synced,
        )
        if snap is None:
            return None

        key = snap.ticker.strip().upper()
        self._latest[key] = snap

        minute_ep = (int(snap.as_of_utc.timestamp()) // 60) * 60
        bucket = self._series.setdefault(key, {})
        bucket[minute_ep] = {
            "time": minute_ep,
            "spot": snap.spot_usd,
            "p05": snap.p05,
            "p16": snap.p16,
            "p50": snap.p50,
            "p84": snap.p84,
            "p95": snap.p95,
            "mode_strike": snap.mode_strike,
            "method": snap.method,
        }
        return snap

    def latest(self, ticker: str) -> RndConeSnapshot | None:
        """Return the latest RND cone snapshot for ticker, or None."""
        key = ticker.strip().upper()
        return self._latest.get(key)

    def get_series(self, ticker: str) -> list[dict[str, Any]]:
        """Return strictly ascending unique-minute RND quantile points for ticker."""
        key = ticker.strip().upper()
        bucket = self._series.get(key)
        if not bucket:
            return []
        return [dict(bucket[ep]) for ep in sorted(bucket)]

    def snapshot_dict(self, ticker: str) -> dict[str, Any]:
        """Return JSON-serializable dict with latest snapshot and 1m series for ticker."""
        latest_snap = self.latest(ticker)
        return {
            "latest": to_dict(latest_snap) if latest_snap is not None else None,
            "series": self.get_series(ticker),
        }
