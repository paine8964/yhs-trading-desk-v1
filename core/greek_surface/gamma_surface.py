"""Mass-conserving adaptive Gaussian kernel Gamma surface and causal 1m column store."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import deque
from datetime import datetime
import math

from core.greek_surface.contracts import SurfaceColumn

_STEP_LADDER: tuple[float, ...] = (0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0)
_INV_SQRT_2PI: float = 1.0 / math.sqrt(2.0 * math.pi)


def choose_price_step(ref_spot: float, rel_step: float = 0.00035) -> float:
    """Choose clean human-readable price grid step scaled to reference spot (~2.5 for SPX 7000)."""
    if not math.isfinite(ref_spot) or ref_spot <= 0.0:
        return 2.5
    raw = ref_spot * max(1e-5, rel_step)
    return min(_STEP_LADDER, key=lambda s: abs(s - raw))


def build_price_grid(
    center_spot: float, span_pct: float = 0.04, rel_step: float = 0.00035
) -> tuple[float, ...]:
    """Build ascending price grid around ``center_spot`` aligned to ``choose_price_step``."""
    step = choose_price_step(center_spot, rel_step)
    half_span = max(step * 10.0, center_spot * max(0.005, span_pct))
    lo = math.floor((center_spot - half_span) / step) * step
    hi = math.ceil((center_spot + half_span) / step) * step
    count = int(round((hi - lo) / step)) + 1
    return tuple(round(lo + i * step, 4) for i in range(max(3, count)))


def smooth_strike_density_musd(
    strikes_gex_usd: dict[float, float],
    y_grid: tuple[float, ...],
    spot_usd: float,
    kernel_rel_bw: float = 0.0012,
) -> tuple[float, ...]:
    """Mass-conserving narrow-ridge Gaussian projection onto ``y_grid``.

    Uses a local narrow bandwidth ``h_i = max(0.55 * dy, 0.30 * dk)`` (~1.5pt for 5pt SPX strikes)
    with exact discrete normalization so:
      - Total dollar exposure ``sum_y col[y] == sum_i GEX_i ($M)`` is strictly conserved;
      - Each strike forms a smooth luminous ridge centered on ``K_i``;
      - Adjacent same-sign strikes naturally exhibit a ~50% softer trough at the midpoint ``K_i + dk/2``.
    """
    del spot_usd, kernel_rel_bw
    n_grid = len(y_grid)
    if n_grid == 0:
        return ()
    if not strikes_gex_usd or n_grid < 2:
        return (0.0,) * n_grid

    dy = y_grid[1] - y_grid[0]
    min_h = max(1e-6, 0.55 * dy)
    sorted_ks = sorted(strikes_gex_usd.keys())
    n_k = len(sorted_ks)

    acc = [0.0] * n_grid
    for idx, k_val in enumerate(sorted_ks):
        gex_usd = strikes_gex_usd[k_val]
        if gex_usd == 0.0 or not math.isfinite(gex_usd):
            continue
        if n_k == 1:
            dk = 2.0 * dy
        elif idx == 0:
            dk = sorted_ks[1] - sorted_ks[0]
        elif idx == n_k - 1:
            dk = sorted_ks[-1] - sorted_ks[-2]
        else:
            dk = 0.5 * (sorted_ks[idx + 1] - sorted_ks[idx - 1])

        h_i = max(min_h, 0.30 * dk)
        cutoff = 4.2 * h_i
        j_lo = bisect_left(y_grid, k_val - cutoff)
        j_hi = bisect_right(y_grid, k_val + cutoff)
        if j_lo >= j_hi:
            continue

        inv_2h2 = -0.5 / (h_i * h_i)
        weights: list[float] = []
        w_sum = 0.0
        for j in range(j_lo, j_hi):
            diff = y_grid[j] - k_val
            w = math.exp(diff * diff * inv_2h2)
            weights.append(w)
            w_sum += w
        if w_sum <= 0.0:
            continue

        scale = (gex_usd * 1e-6) / w_sum
        for offset, w in enumerate(weights):
            acc[j_lo + offset] += scale * w

    return tuple(round(v, 4) for v in acc)


class GammaColumnStore:
    """Causal 1-minute column ring buffer with live preview column."""

    def __init__(
        self,
        *,
        span_pct: float = 0.04,
        rel_step: float = 0.00035,
        kernel_rel_bw: float = 0.0012,
        max_frozen_columns: int = 420,
    ) -> None:
        self._span_pct = span_pct
        self._rel_step = rel_step
        self._kernel_rel_bw = kernel_rel_bw
        self._max_frozen = max_frozen_columns
        self.y_grid: tuple[float, ...] = ()
        self.frozen_columns: deque[SurfaceColumn] = deque()
        self._frozen_times: set[int] = set()
        self.live_column: SurfaceColumn | None = None
        self._col_seq: int = 0

    def reset(self) -> None:
        self.y_grid = ()
        self.frozen_columns.clear()
        self._frozen_times.clear()
        self.live_column = None
        self._col_seq = 0

    def ensure_grid(self, center_spot: float) -> bool:
        """Build initial y_grid or dynamically extend & zero-pad columns if spot nears/exceeds edges."""
        if not math.isfinite(center_spot) or center_spot <= 0.0:
            return False
        if not self.y_grid:
            self.y_grid = build_price_grid(
                center_spot, span_pct=self._span_pct, rel_step=self._rel_step
            )
            return False
        if len(self.y_grid) < 2:
            return False

        step = self.y_grid[1] - self.y_grid[0]
        if step <= 0.0:
            return False
        margin = max(step * 4.0, center_spot * 0.005)
        if center_spot - margin >= self.y_grid[0] and center_spot + margin <= self.y_grid[-1]:
            return False

        mid = 0.5 * (self.y_grid[0] + self.y_grid[-1])
        if mid > 0.0 and abs(center_spot - mid) / mid > 0.35:
            return False

        half_ext = self._span_pct * 0.5
        new_lo = min(self.y_grid[0], center_spot * (1.0 - half_ext))
        new_hi = max(self.y_grid[-1], center_spot * (1.0 + half_ext))
        n_low = min(400, max(0, math.ceil((self.y_grid[0] - new_lo) / step)))
        n_high = min(400, max(0, math.ceil((new_hi - self.y_grid[-1]) / step)))

        low_pts = tuple(
            round(self.y_grid[0] - step * i, 4)
            for i in range(n_low, 0, -1)
            if (self.y_grid[0] - step * i) > 0.0
        )
        high_pts = tuple(
            round(self.y_grid[-1] + step * i, 4) for i in range(1, n_high + 1)
        )
        if not low_pts and not high_pts:
            return False

        self.y_grid = low_pts + self.y_grid + high_pts
        pad_lo = (0.0,) * len(low_pts)
        pad_hi = (0.0,) * len(high_pts)

        if self.frozen_columns:
            self.frozen_columns = deque(
                (
                    SurfaceColumn(
                        col_seq=col.col_seq,
                        col_time_sec=col.col_time_sec,
                        source_kind=col.source_kind,
                        values_musd=pad_lo + col.values_musd + pad_hi,
                        vanna_flip_px=col.vanna_flip_px,
                        gamma_flip_px=col.gamma_flip_px,
                    )
                    for col in self.frozen_columns
                )
            )
        if self.live_column is not None:
            lc = self.live_column
            self.live_column = SurfaceColumn(
                col_seq=lc.col_seq,
                col_time_sec=lc.col_time_sec,
                source_kind=lc.source_kind,
                values_musd=pad_lo + lc.values_musd + pad_hi,
                vanna_flip_px=lc.vanna_flip_px,
                gamma_flip_px=lc.gamma_flip_px,
            )
        return True

    def update_at(
        self,
        ts_utc: datetime,
        strikes_gex_usd: dict[float, float],
        *,
        spot_usd: float,
        source_kind: str,
        vanna_flip_px: float | None,
        gamma_flip_px: float | None,
    ) -> SurfaceColumn | None:
        """Update live column for ``ts_utc``'s 1m bucket; freeze prior live column if minute advanced."""
        self.ensure_grid(spot_usd)
        if not self.y_grid:
            return None

        minute_sec = (int(ts_utc.timestamp()) // 60) * 60
        newly_frozen: SurfaceColumn | None = None

        if (
            self.live_column is not None
            and minute_sec > self.live_column.col_time_sec
            and self.live_column.col_time_sec not in self._frozen_times
        ):
            self._col_seq += 1
            newly_frozen = SurfaceColumn(
                col_seq=self._col_seq,
                col_time_sec=self.live_column.col_time_sec,
                source_kind=self.live_column.source_kind,
                values_musd=self.live_column.values_musd,
                vanna_flip_px=self.live_column.vanna_flip_px,
                gamma_flip_px=self.live_column.gamma_flip_px,
            )
            self.frozen_columns.append(newly_frozen)
            self._frozen_times.add(newly_frozen.col_time_sec)
            while len(self.frozen_columns) > self._max_frozen:
                evicted = self.frozen_columns.popleft()
                self._frozen_times.discard(evicted.col_time_sec)

        # Never regress backwards into an already-frozen minute
        if self.live_column is not None and minute_sec < self.live_column.col_time_sec:
            return None
        if minute_sec in self._frozen_times:
            return None

        vals = smooth_strike_density_musd(
            strikes_gex_usd, self.y_grid, spot_usd, kernel_rel_bw=self._kernel_rel_bw
        )
        eff_kind = source_kind
        if (
            self.live_column is not None
            and self.live_column.col_time_sec == minute_sec
            and self.live_column.source_kind == "anchor"
        ):
            eff_kind = "anchor"

        self.live_column = SurfaceColumn(
            col_seq=self._col_seq,
            col_time_sec=minute_sec,
            source_kind=eff_kind,
            values_musd=vals,
            vanna_flip_px=vanna_flip_px,
            gamma_flip_px=gamma_flip_px,
        )
        return newly_frozen
