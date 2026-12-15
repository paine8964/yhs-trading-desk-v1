"""Debounced IV-gated Vanna Flip crossing alerts, 0DTE tail shift monitor, and source_at freshness guard."""

from __future__ import annotations

from datetime import datetime
import math

from core.greek_surface.contracts import (
    FlipAlertEvent,
    FreshnessReading,
    TailShiftReading,
)


def evaluate_freshness(
    source_at_utc: datetime | None,
    now_utc: datetime,
    active_interval_sec: int,
    source_tier: str,
) -> FreshnessReading:
    """Evaluate snapshot freshness strictly against upstream ``source_at_utc`` (2x interval rule)."""
    eff_interval = max(30, int(active_interval_sec))
    threshold_sec = 2.0 * eff_interval
    if source_at_utc is None:
        return FreshnessReading(
            source_at_utc=None,
            age_sec=None,
            threshold_sec=threshold_sec,
            is_stale=True,
            source_tier=source_tier,
        )
    age_sec = max(0.0, (now_utc - source_at_utc).total_seconds())
    return FreshnessReading(
        source_at_utc=source_at_utc,
        age_sec=round(age_sec, 1),
        threshold_sec=threshold_sec,
        is_stale=(age_sec > threshold_sec),
        source_tier=source_tier,
    )


class FlipCrossingGuard:
    """Debounced Vanna Flip crossing detector with IV-spike brittle-break upgrade."""

    def __init__(
        self,
        *,
        buffer_pct: float = 0.001,
        buffer_pts: float = 3.0,
        buffer_mode: str = "pct",
        debounce_sec: float = 25.0,
        iv_gate_threshold: float = 0.005,
    ) -> None:
        self._buffer_pct = buffer_pct
        self._buffer_pts = buffer_pts
        self._buffer_mode = buffer_mode
        self._debounce_sec = debounce_sec
        self._iv_gate_threshold = iv_gate_threshold

        self._confirmed_side: int = 0  # -1 below flip, +1 above flip, 0 uninitialized
        self._pending_side: int = 0
        self._pending_since: datetime | None = None

    def reset(self) -> None:
        self._confirmed_side = 0
        self._pending_side = 0
        self._pending_since = None

    def _buffer_width(self, spot_usd: float) -> float:
        if self._buffer_mode == "pts":
            return max(0.25, self._buffer_pts)
        return max(0.25, spot_usd * self._buffer_pct)

    def evaluate(
        self,
        ts_utc: datetime,
        *,
        spot_usd: float,
        flip_px: float | None,
        delta_iv: float,
        iv_source: str,
    ) -> FlipAlertEvent | None:
        if (
            flip_px is None
            or not math.isfinite(flip_px)
            or flip_px <= 0.0
            or not math.isfinite(spot_usd)
            or spot_usd <= 0.0
        ):
            return None

        buf = self._buffer_width(spot_usd)
        diff = spot_usd - flip_px
        if diff > buf:
            zone_side = 1
        elif diff < -buf:
            zone_side = -1
        else:
            zone_side = 0

        # Initialize baseline side without firing a false crossing alert on first observation
        if self._confirmed_side == 0:
            if zone_side != 0:
                self._confirmed_side = zone_side
            elif diff >= 0:
                self._confirmed_side = 1
            else:
                self._confirmed_side = -1
            self._pending_side = 0
            self._pending_since = None
            return None

        # Inside buffer or returned to already-confirmed side -> cancel any pending debounce timer
        if zone_side == 0 or zone_side == self._confirmed_side:
            self._pending_side = 0
            self._pending_since = None
            return None

        # Opposite side outside buffer -> start or advance debounce timer
        if self._pending_side != zone_side or self._pending_since is None:
            self._pending_side = zone_side
            self._pending_since = ts_utc
            return None

        held_sec = (ts_utc - self._pending_since).total_seconds()
        if held_sec < self._debounce_sec:
            return None

        # Confirmed crossing!
        self._confirmed_side = zone_side
        self._pending_side = 0
        self._pending_since = None

        direction = "UP" if zone_side > 0 else "DOWN"
        iv_gate_enabled = iv_source != "fallback_const"
        is_brittle = iv_gate_enabled and (delta_iv >= self._iv_gate_threshold)
        level = "BRITTLE_BREAK" if is_brittle else "REGULAR_CROSS"

        if is_brittle:
            msg = (
                f"脆断预警: SPX {'上破' if zone_side > 0 else '下破'} Vanna Flip {flip_px:.1f} "
                f"(现价 {spot_usd:.2f}, ΔIV +{delta_iv * 100:.2f}pt 共振)"
            )
        else:
            msg = (
                f"常规穿越: SPX {'站上' if zone_side > 0 else '跌破'} Vanna Flip {flip_px:.1f} "
                f"(现价 {spot_usd:.2f}, IV 平稳)"
            )

        return FlipAlertEvent(
            ts_utc=ts_utc,
            level=level,
            direction=direction,
            spot_usd=round(spot_usd, 2),
            flip_px=round(flip_px, 2),
            delta_iv=round(delta_iv, 5),
            message=msg,
        )


class TailGammaShiftMonitor:
    """Lightweight 0DTE final-60-minute Color proxy tracking peak strike shifts and decay rates."""

    def __init__(
        self,
        *,
        tail_window_min: float = 60.0,
        local_band_pct: float = 0.015,
        shift_ratio_threshold: float = 1.15,
        fast_decay_pct_per_5m: float = 25.0,
    ) -> None:
        self._tail_window_min = tail_window_min
        self._local_band_pct = local_band_pct
        self._shift_ratio = shift_ratio_threshold
        self._fast_decay_pct = fast_decay_pct_per_5m

        self._prev_anchor_ts: datetime | None = None
        self._prev_major_strike: float | None = None
        self._prev_major_abs_gex: float | None = None
        self._latest: TailShiftReading = TailShiftReading(active=False, status="INACTIVE")

    def reset(self) -> None:
        self._prev_anchor_ts = None
        self._prev_major_strike = None
        self._prev_major_abs_gex = None
        self._latest = TailShiftReading(active=False, status="INACTIVE")

    @property
    def latest(self) -> TailShiftReading:
        return self._latest

    def on_anchor(
        self,
        ts_utc: datetime,
        *,
        spot_usd: float,
        tau_min: float,
        strikes_gex: dict[float, float],
        source_dropped: bool,
    ) -> TailShiftReading:
        if source_dropped:
            self._latest = TailShiftReading(
                active=True,
                status="SOURCE_DROPPED",
                major_pos_strike=self._latest.major_pos_strike,
                major_neg_strike=self._latest.major_neg_strike,
                prev_major_strike=self._prev_major_strike,
                decay_pct_per_5m=None,
            )
            return self._latest

        if tau_min > self._tail_window_min or not strikes_gex or spot_usd <= 0.0:
            self._latest = TailShiftReading(active=False, status="INACTIVE")
            return self._latest

        near = {
            k: v
            for k, v in strikes_gex.items()
            if abs(k - spot_usd) / spot_usd <= self._local_band_pct
        }
        pool = near if near else strikes_gex

        pos_ks = [k for k, v in pool.items() if v > 0]
        neg_ks = [k for k, v in pool.items() if v < 0]
        major_pos = max(pos_ks, key=lambda k: pool[k]) if pos_ks else None
        major_neg = min(neg_ks, key=lambda k: pool[k]) if neg_ks else None
        dom_strike = max(pool.keys(), key=lambda k: abs(pool[k]))
        dom_abs = abs(pool[dom_strike])

        status = "STABLE"
        prev_strike_out: float | None = None
        decay_5m_out: float | None = None

        if (
            self._prev_major_strike is not None
            and self._prev_major_abs_gex is not None
            and self._prev_major_abs_gex > 0.0
            and self._prev_anchor_ts is not None
        ):
            dt_min = max(0.5, (ts_utc - self._prev_anchor_ts).total_seconds() / 60.0)
            old_strike_cur_abs = abs(strikes_gex.get(self._prev_major_strike, 0.0))
            raw_pct_change = (
                (old_strike_cur_abs - self._prev_major_abs_gex) / self._prev_major_abs_gex
            ) * 100.0
            decay_5m_out = round(raw_pct_change * (5.0 / dt_min), 2)

            if (
                dom_strike != self._prev_major_strike
                and dom_abs >= self._shift_ratio * max(1.0, old_strike_cur_abs)
            ):
                status = "SHIFTED"
                prev_strike_out = self._prev_major_strike
            elif decay_5m_out <= -self._fast_decay_pct:
                status = "FAST_DECAY"

        self._prev_anchor_ts = ts_utc
        self._prev_major_strike = dom_strike
        self._prev_major_abs_gex = dom_abs

        self._latest = TailShiftReading(
            active=True,
            status=status,
            major_pos_strike=major_pos,
            major_neg_strike=major_neg,
            prev_major_strike=prev_strike_out,
            decay_pct_per_5m=decay_5m_out,
        )
        return self._latest
