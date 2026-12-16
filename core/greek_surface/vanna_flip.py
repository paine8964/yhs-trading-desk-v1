"""Scenario-profile Vanna Flip & Gamma Flip root solver with hysteresis and median filter."""

from __future__ import annotations

from collections import deque
import math
from statistics import median

from core.greek_surface.black76 import b76_gamma_vanna_charm, effective_tau_years
from core.greek_surface.contracts import StrikePosition


# Anchor-spot standardized moneyness cutoff for scenario-profile root finding.
# [Change 2026-12-16 | Module-local guard in vanna_flip.py only]
# Reason:
#   For 0DTE options, upstream heatmap strikes extend far beyond chain_snapshot IV coverage
#   (e.g. +-10% vs +-3.5%). Clamped wing IVs underestimate deep-OTM tail vol, so Black-76
#   Gamma = phi(d1) / (F * sigma * sqrt(tau)) decays exponentially as exp(-0.5 * d1^2).
#   Inverting net_contracts N_K = GEX_K / (Gamma_K * F^2) at |d1| ~ 5..6 inflates tiny
#   residual GEX ($0.1M~$1.5M) into 1e8~2e9 phantom contracts. When scenario y approaches
#   the y_grid edge toward those strikes, |d1(y)| shrinks and P_VEX(y) spikes to $10B~$240B,
#   raising amp_floor = 0.05 * global_max to $1B~$12B and wiping out true near-spot roots.
# Math:
#   d1(F_spot, K) = [ln(F_spot / K) + 0.5 * sigma_K^2 * tau_eff] / (sigma_K * sqrt(tau_eff)).
#   At |d1| = 3.5, phi(3.5) / phi(0) = exp(-3.5^2 / 2) ~= 2.19e-3 (0.22% of ATM Gamma),
#   which bounds inversion amplification <= ~450x while keeping all physically meaningful
#   near-money strikes (and preserving exact independence from positions.py / gamma_surface.py).
_MAX_ANCHOR_ABS_D1: float = 3.5


class RollingMedianTracker:
    """Small rolling median smoother (3-5 snapshots) suppressing single-frame root spikes.

    [Change 2026-12-16 | Stale-value invalidation]
    Reason:
      Previously push(None) never modified _buf and kept returning median(_buf) indefinitely,
      freezing a single early-session value as a flat horizontal line all day whenever
      compute_scenario_flips returned None on subsequent frames.
    Behavior:
      After `max_stale_none` consecutive invalid/None pushes (default 5), clears `_buf` and
      returns None so stale roots cannot silently lock the trajectory.
    """

    def __init__(self, window: int = 5, max_stale_none: int = 5) -> None:
        self._window = max(1, int(window))
        self._max_stale_none = max(1, int(max_stale_none))
        self._buf: deque[float] = deque(maxlen=self._window)
        self._consecutive_none: int = 0

    def reset(self) -> None:
        self._buf.clear()
        self._consecutive_none = 0

    def push(self, val: float | None) -> float | None:
        if val is not None and math.isfinite(val) and val > 0.0:
            self._consecutive_none = 0
            self._buf.append(float(val))
        else:
            self._consecutive_none += 1
            if self._consecutive_none >= self._max_stale_none:
                self._buf.clear()
                return None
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
    f_spot = max(1e-6, spot_usd + basis_f_minus_s)
    log_f_spot = math.log(f_spot)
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
        log_k = math.log(pos.strike_usd)
        half_var = 0.5 * sig * sig * tau_eff
        # Filter out deep-OTM strikes whose anchor |d1| > _MAX_ANCHOR_ABS_D1 (3.5 sigma)
        # to prevent exponentially inflated inverted net_contracts from blowing up P_VEX(y)
        # near y_grid edges. See _MAX_ANCHOR_ABS_D1 note above.
        if abs((log_f_spot - log_k + half_var) / vst) > _MAX_ANCHOR_ABS_D1:
            continue
        active.append(
            (
                log_k,
                pos.net_contracts,
                half_var,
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
