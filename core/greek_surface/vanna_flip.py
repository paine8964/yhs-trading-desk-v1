"""Scenario-profile Vanna Flip & Gamma Flip root solver with hysteresis and median filter."""

from __future__ import annotations

from collections import deque
import math
from statistics import median

from core.greek_surface.black76 import b76_gamma_vanna_charm, effective_tau_years
from core.greek_surface.contracts import StrikePosition


class RollingMedianTracker:
    """Small rolling median smoother (3-5 snapshots) suppressing single-frame root spikes."""

    def __init__(self, window: int = 5) -> None:
        self._window = max(1, int(window))
        self._buf: deque[float] = deque(maxlen=self._window)

    def reset(self) -> None:
        self._buf.clear()

    def push(self, val: float | None) -> float | None:
        if val is not None and math.isfinite(val) and val > 0.0:
            self._buf.append(float(val))
        if not self._buf:
            return None
        return round(float(median(self._buf)), 2)


def _extract_profile_root(
    y_grid: tuple[float, ...],
    profile: list[float],
    *,
    spot_usd: float,
    noise_ratio: float,
    min_abs_usd: float,
    prev_root: float | None,
) -> float | None:
    n = len(y_grid)
    if n < 2 or len(profile) != n:
        return None
    global_max = max(abs(v) for v in profile)
    if global_max < min_abs_usd:
        return None

    amp_floor = max(min_abs_usd, noise_ratio * global_max)
    step = max(1e-6, y_grid[1] - y_grid[0])
    local_half_idx = max(2, int(round((0.0022 * spot_usd) / step)))

    candidates: list[float] = []
    for j in range(n - 1):
        v0 = profile[j]
        v1 = profile[j + 1]
        if v0 == 0.0 and v1 == 0.0:
            continue
        if (v0 <= 0.0 <= v1) or (v1 <= 0.0 <= v0):
            denom = v1 - v0
            frac = 0.5 if abs(denom) < 1e-12 else (-v0 / denom)
            frac = min(1.0, max(0.0, frac))
            root_px = y_grid[j] + frac * (y_grid[j + 1] - y_grid[j])

            lo_i = max(0, j - local_half_idx)
            hi_i = min(n, j + 2 + local_half_idx)
            local_peak = max(abs(profile[k]) for k in range(lo_i, hi_i))
            if local_peak >= amp_floor:
                candidates.append(root_px)

    if not candidates:
        return None

    if prev_root is not None and math.isfinite(prev_root):
        hyst_band = 0.004 * spot_usd
        near_prev = [r for r in candidates if abs(r - prev_root) <= hyst_band]
        if near_prev:
            return round(min(near_prev, key=lambda r: abs(r - prev_root)), 2)

    return round(min(candidates, key=lambda r: abs(r - spot_usd)), 2)


def compute_scenario_flips(
    strikes: dict[float, StrikePosition],
    y_grid: tuple[float, ...],
    spot_usd: float,
    basis_f_minus_s: float,
    tau_years: float,
    *,
    noise_ratio: float = 0.05,
    min_abs_vex_usd: float = 1_000_000.0,
    prev_vanna_flip: float | None = None,
    prev_gamma_flip: float | None = None,
) -> tuple[float | None, float | None]:
    """Compute portfolio scenario-profile Vanna Flip and Gamma Flip roots across ``y_grid``.

    Evaluates ``P_VEX(y) = sum_K N_K * F(y) * Vanna(F(y), K, sigma_K, tau_eff)`` so the root
    reflects true dealer inventory equilibrium rather than degenerating to ``y == spot``.
    """
    if not strikes or len(y_grid) < 2 or spot_usd <= 0.0:
        return (None, None)

    tau_eff = effective_tau_years(tau_years)
    sqrt_tau = math.sqrt(tau_eff)
    inv_sqrt_2pi = 1.0 / math.sqrt(2.0 * math.pi)
    active: list[tuple[float, float, float, float, float, float]] = []
    for pos in strikes.values():
        if (
            pos.net_contracts is None
            or pos.net_contracts == 0.0
            or abs(pos.strike_usd - spot_usd) / spot_usd > 0.08
        ):
            continue
        sig = max(1e-4, pos.sigma)
        vst = sig * sqrt_tau
        active.append(
            (
                math.log(pos.strike_usd),
                pos.net_contracts,
                0.5 * sig * sig * tau_eff,
                1.0 / vst,
                vst,
                1.0 / sig,
            )
        )
    if not active:
        return (None, None)

    # Sub-sample coarse grid (~75 nodes, ~7.5pt step on SPX) for smooth integral root finding,
    # keeping exact linear zero-crossing accuracy (<0.05pt diff) while cutting inner-loop ops 6x.
    stride = max(1, len(y_grid) // 75)
    scan_grid = y_grid[::stride]
    if scan_grid[-1] != y_grid[-1]:
        scan_grid = scan_grid + (y_grid[-1],)

    _exp = math.exp
    _log = math.log
    p_vex: list[float] = []
    p_gex: list[float] = []
    for y in scan_grid:
        fy = max(1e-6, y + basis_f_minus_s)
        log_fy = _log(fy)
        acc_v = 0.0
        acc_g = 0.0
        for log_k, n_k, half_var, inv_vst, vst, inv_sig in active:
            d1 = (log_fy - log_k + half_var) * inv_vst
            if abs(d1) > 6.5:
                continue
            nd1 = inv_sqrt_2pi * _exp(-0.5 * d1 * d1)
            d2 = d1 - vst
            # vanna * fy = (-nd1 * d2 / sig) * fy ; gamma * fy^2 = (nd1 / (fy * vst)) * fy^2 = nd1 * fy * inv_vst
            acc_v += n_k * fy * (-nd1 * d2 * inv_sig)
            acc_g += n_k * fy * (nd1 * inv_vst)
        p_vex.append(acc_v)
        p_gex.append(acc_g)

    v_flip = _extract_profile_root(
        scan_grid,
        p_vex,
        spot_usd=spot_usd,
        noise_ratio=noise_ratio,
        min_abs_usd=min_abs_vex_usd,
        prev_root=prev_vanna_flip,
    )
    g_flip = _extract_profile_root(
        scan_grid,
        p_gex,
        spot_usd=spot_usd,
        noise_ratio=noise_ratio,
        min_abs_usd=min_abs_vex_usd * 5.0,
        prev_root=prev_gamma_flip,
    )
    return (v_flip, g_flip)
