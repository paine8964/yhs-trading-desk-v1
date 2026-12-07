"""Dual ACT/365 expected move tracker: Remaining Cone +-1sigma & Session Open +-1sigma."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from core.engine.schemas import parse_utc_ts
from core.options_math.bsm import tau_years_act365

ET_ZONE = ZoneInfo("America/New_York")
SESSION_YEARS_ACT365 = 6.5 / 8760.0
_SQRT_SESSION_YEARS = math.sqrt(SESSION_YEARS_ACT365)


def _pos_finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num) or num <= 0.0:
        return None
    return num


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


def _extract_minute_ep(item: dict[str, Any]) -> int | None:
    raw_time = item.get("time")
    if raw_time is not None and not isinstance(raw_time, bool):
        num = _finite_float(raw_time)
        if num is not None and num > 0.0:
            return (int(num) // 60) * 60
    raw_ts = item.get("ts_utc")
    if raw_ts is not None:
        try:
            dt = parse_utc_ts(raw_ts)
            return (int(dt.timestamp()) // 60) * 60
        except ValueError:
            return None
    return None


def _seconds_to_rth_close_from_epoch(minute_ep: int) -> float:
    dt_et = datetime.fromtimestamp(minute_ep, tz=timezone.utc).astimezone(ET_ZONE)
    if dt_et.weekday() >= 5:
        return 0.0
    close_et = dt_et.replace(hour=16, minute=0, second=0, microsecond=0)
    return max(0.0, (close_et - dt_et).total_seconds())


def _compute_band_values(
    spot: float,
    atm_iv: float,
    open_0930: float | None,
    seconds_to_close: float,
) -> dict[str, float]:
    tau_rem = tau_years_act365(seconds_to_close)
    cone_move = spot * atm_iv * math.sqrt(tau_rem)
    anchor_open = _pos_finite_float(open_0930)
    anchor = anchor_open if anchor_open is not None else spot
    session_move = anchor * atm_iv * _SQRT_SESSION_YEARS
    return {
        "cone_up": spot + cone_move,
        "cone_down": spot - cone_move,
        "session_up": anchor + session_move,
        "session_down": anchor - session_move,
        "atm_iv": atm_iv,
    }


class ExpectedMoveTracker:
    """Tracks 1-minute ACT/365 Remaining Cone and Session Open +-1sigma bands."""

    def __init__(self) -> None:
        self._points: dict[int, dict[str, Any]] = {}

    def reset(self) -> None:
        """Clear all stored expected-move points."""
        self._points.clear()

    def hydrate(
        self,
        atm_iv_1m: list[dict[str, Any]],
        open_0930: float | None,
        bars_1m: list[dict[str, Any]] | None = None,
    ) -> None:
        """Warm-start 1-minute expected-move bands from bootstrap atm_iv_1m records."""
        self.reset()
        if not atm_iv_1m:
            return

        anchor_open = _pos_finite_float(open_0930)
        bar_close_by_ep: dict[int, float] = {}
        if bars_1m:
            for bar in bars_1m:
                if not isinstance(bar, dict):
                    continue
                ep = _extract_minute_ep(bar)
                close_px = _pos_finite_float(bar.get("close"))
                if ep is not None and close_px is not None:
                    bar_close_by_ep[ep] = close_px

        for item in atm_iv_1m:
            if not isinstance(item, dict):
                continue
            minute_ep = _extract_minute_ep(item)
            iv = _pos_finite_float(
                item.get("value") if item.get("value") is not None else item.get("atm_iv")
            )
            if minute_ep is None or iv is None:
                continue

            spot_val = (
                _pos_finite_float(item.get("spot"))
                or _pos_finite_float(item.get("price"))
                or _pos_finite_float(item.get("close"))
                or bar_close_by_ep.get(minute_ep)
                or anchor_open
            )
            if spot_val is None:
                continue

            sec_to_close = _seconds_to_rth_close_from_epoch(minute_ep)
            vals = _compute_band_values(spot_val, iv, anchor_open, sec_to_close)
            self._points[minute_ep] = {"time": minute_ep, **vals}

    def on_iv(
        self,
        ts_utc: datetime,
        spot: float,
        atm_iv: float,
        open_0930: float | None,
        seconds_to_close: float,
    ) -> dict[str, float]:
        """Compute and upsert the 1-minute dual +-1sigma point for ts_utc."""
        px = _pos_finite_float(spot)
        iv = _pos_finite_float(atm_iv)
        sec = _finite_float(seconds_to_close)
        if px is None:
            raise ValueError(f"spot must be finite > 0, got {spot!r}")
        if iv is None:
            raise ValueError(f"atm_iv must be finite > 0, got {atm_iv!r}")
        if sec is None:
            raise ValueError(f"seconds_to_close must be finite, got {seconds_to_close!r}")

        dt = parse_utc_ts(ts_utc)
        minute_ep = (int(dt.timestamp()) // 60) * 60
        vals = _compute_band_values(px, iv, open_0930, sec)
        self._points[minute_ep] = {"time": minute_ep, **vals}
        return vals

    def get_series(self) -> list[dict[str, Any]]:
        """Return strictly ascending unique-minute points for lightweight-charts v5."""
        return [dict(self._points[ep]) for ep in sorted(self._points)]
