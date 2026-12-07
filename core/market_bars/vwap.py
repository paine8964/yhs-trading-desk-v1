"""Outlier-guarded SPY-basis synthetic SPX VWAP, native equity VWAP, and 0DTE Flow-VWAP."""

from __future__ import annotations

import bisect
import math
from collections import deque
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from core.engine.schemas import parse_utc_ts

ET_ZONE = ZoneInfo("America/New_York")
RTH_OPEN = time(9, 30, 0)
RTH_CLOSE = time(16, 0, 0)
MAX_MEDIAN_WINDOW = 60
MIN_FLOW_PREMIUM_USD = 1000.0


def _parse_positive_float(val: Any) -> float | None:
    t = type(val)
    if t is float:
        return val if val > 0.0 and math.isfinite(val) else None
    if t is int:
        return float(val) if val > 0 else None
    if val is None or t is bool:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num) or num <= 0.0:
        return None
    return num


def _parse_nonneg_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num) or num < 0.0:
        return None
    return num


_RTH_BOUNDS_BY_UTC_DATE: dict[tuple[int, int, int], tuple[datetime, datetime] | None] = {}
_LAST_RTH_RANGE: tuple[datetime, datetime] | None = None
_MISSING = object()


def _is_rth(dt_utc: datetime) -> bool:
    global _LAST_RTH_RANGE
    if type(dt_utc) is datetime and dt_utc.tzinfo is timezone.utc:
        r = _LAST_RTH_RANGE
        if r is not None and r[0] <= dt_utc < r[1]:
            return True
    elif dt_utc.tzinfo is None:
        dt_utc = dt_utc.replace(tzinfo=timezone.utc)
    else:
        dt_utc = dt_utc.astimezone(timezone.utc)
    key = (dt_utc.year, dt_utc.month, dt_utc.day)
    bounds: Any = _RTH_BOUNDS_BY_UTC_DATE.get(key, _MISSING)
    if bounds is _MISSING:
        d_et = date(key[0], key[1], key[2])
        if d_et.weekday() >= 5:
            bounds = None
        else:
            rth_start = datetime.combine(d_et, RTH_OPEN, tzinfo=ET_ZONE).astimezone(timezone.utc)
            rth_end = datetime.combine(d_et, RTH_CLOSE, tzinfo=ET_ZONE).astimezone(timezone.utc)
            bounds = (rth_start, rth_end)
        if len(_RTH_BOUNDS_BY_UTC_DATE) >= 1024:
            _RTH_BOUNDS_BY_UTC_DATE.clear()
        _RTH_BOUNDS_BY_UTC_DATE[key] = bounds
    if bounds is None:
        return False
    if bounds[0] <= dt_utc < bounds[1]:
        _LAST_RTH_RANGE = bounds
        return True
    return False


_MIN_EP_CACHE: tuple[datetime, datetime, int] | None = None
_NORM_TICKER_CACHE: dict[str, str] = {}


def _minute_epoch(dt_utc: datetime) -> int:
    global _MIN_EP_CACHE
    if type(dt_utc) is datetime and dt_utc.tzinfo is timezone.utc:
        c = _MIN_EP_CACHE
        if c is not None and c[0] <= dt_utc < c[1]:
            return c[2]
        ep = (int(dt_utc.timestamp()) // 60) * 60
        b_start = datetime.fromtimestamp(ep, tz=timezone.utc)
        _MIN_EP_CACHE = (b_start, b_start + timedelta(minutes=1), ep)
        return ep
    return (int(dt_utc.timestamp()) // 60) * 60


def _series_from_map(series_map: dict[int, float]) -> list[dict[str, Any]]:
    return [{"time": minute_ep, "value": series_map[minute_ep]} for minute_ep in sorted(series_map)]


def _hydrate_scalar_map(items: list[dict[str, Any]], target: dict[int, float]) -> None:
    for item in items:
        if not isinstance(item, dict):
            continue
        val = _parse_positive_float(item.get("value"))
        if val is None:
            continue
        raw_time = item.get("time")
        minute_ep: int | None = None
        if raw_time is not None and not isinstance(raw_time, bool):
            try:
                num_t = float(raw_time)
                if math.isfinite(num_t) and num_t > 0:
                    minute_ep = (int(num_t) // 60) * 60
            except (TypeError, ValueError, OverflowError):
                minute_ep = None
        if minute_ep is None and item.get("ts_utc") is not None:
            try:
                minute_ep = _minute_epoch(parse_utc_ts(item.get("ts_utc")))
            except ValueError:
                minute_ep = None
        if minute_ep is not None:
            target[minute_ep] = val


class SpxVwapCalculator:
    """Computes native equity VWAP, SPY-basis synthetic SPX VWAP, and 0DTE Flow-VWAP."""

    def __init__(self, outlier_band_pct: float = 0.005, ratio_alpha: float = 0.05) -> None:
        if isinstance(outlier_band_pct, bool) or not math.isfinite(outlier_band_pct) or outlier_band_pct < 0.0:
            raise ValueError(f"outlier_band_pct must be finite >= 0, got {outlier_band_pct!r}")
        if (
            isinstance(ratio_alpha, bool)
            or not math.isfinite(ratio_alpha)
            or not (0.0 < ratio_alpha <= 1.0)
        ):
            raise ValueError(f"ratio_alpha must be in (0, 1], got {ratio_alpha!r}")

        self._outlier_band_pct = float(outlier_band_pct)
        self._ratio_alpha = float(ratio_alpha)

        self._trade_med_win: dict[str, deque[float]] = {}
        self._trade_med_sorted: dict[str, list[float]] = {}
        self._vwap_acc: dict[str, list[float]] = {}
        self._ticker_vwap_1m: dict[str, dict[int, float]] = {}
        self._ticker_fast: dict[
            str, tuple[deque[float], list[float], list[float], dict[int, float]]
        ] = {}

        self._spx_last_price: float = 0.0
        self._spy_last_price: float = 0.0
        self._spx_spy_ratio_ema: float | None = None
        self._spx_vwap_1m: dict[int, float] = {}

        self._flow_sum_up: float = 0.0
        self._flow_sum_p: float = 0.0
        self._flow_vwap_1m: dict[int, float] = {}

    def reset(self) -> None:
        """Clear all VWAP accumulators, median filters, and series."""
        self._trade_med_win.clear()
        self._trade_med_sorted.clear()
        self._vwap_acc.clear()
        self._ticker_vwap_1m.clear()
        self._ticker_fast.clear()
        self._spx_last_price = 0.0
        self._spy_last_price = 0.0
        self._spx_spy_ratio_ema = None
        self._spx_vwap_1m.clear()
        self._flow_sum_up = 0.0
        self._flow_sum_p = 0.0
        self._flow_vwap_1m.clear()

    def hydrate(
        self,
        vwap_state: dict[str, Any],
        spx_vwap_1m: list[dict[str, Any]],
        flow_vwap_1m: list[dict[str, Any]],
        ticker: str = "SPX",
    ) -> None:
        """Warm-start internal accumulators and 1m series from bootstrap payload."""
        self.reset()
        state = vwap_state or {}

        spy_sum_pv = _parse_nonneg_float(state.get("spy_sum_pv")) or 0.0
        spy_sum_v = _parse_nonneg_float(state.get("spy_sum_v")) or 0.0
        if spy_sum_v > 0.0:
            self._vwap_acc["SPY"] = [spy_sum_pv, spy_sum_v]
            spy_px = _parse_positive_float(state.get("spy_vwap"))
            self._spy_last_price = spy_px if spy_px is not None else (spy_sum_pv / spy_sum_v)

        norm_ticker = ticker.strip().upper() if ticker else "SPX"
        if norm_ticker and norm_ticker not in ("SPX", "SPY"):
            sum_pv = _parse_nonneg_float(state.get("sum_pv")) or 0.0
            sum_v = _parse_nonneg_float(state.get("sum_v")) or 0.0
            if sum_v > 0.0:
                self._vwap_acc[norm_ticker] = [sum_pv, sum_v]

        ratio = _parse_positive_float(state.get("spx_spy_ratio_ema"))
        if ratio is not None:
            self._spx_spy_ratio_ema = ratio

        self._flow_sum_up = _parse_nonneg_float(state.get("flow_sum_up")) or 0.0
        self._flow_sum_p = _parse_nonneg_float(state.get("flow_sum_p")) or 0.0

        if spx_vwap_1m:
            _hydrate_scalar_map(spx_vwap_1m, self._spx_vwap_1m)
        if flow_vwap_1m:
            _hydrate_scalar_map(flow_vwap_1m, self._flow_vwap_1m)

    def _record_spx_vwap_point(self, minute_ep: int) -> None:
        if self._spx_spy_ratio_ema is None:
            return
        spy_acc = self._vwap_acc.get("SPY")
        if not spy_acc or spy_acc[1] <= 0.0:
            return
        spy_vwap = spy_acc[0] / spy_acc[1]
        self._spx_vwap_1m[minute_ep] = spy_vwap * self._spx_spy_ratio_ema

    def on_index_tick(self, ticker: str, ts_utc: datetime, price: float) -> None:
        """Update SPX/SPY basis EMA from RTH SPX index ticks."""
        norm_ticker = ticker.strip().upper() if ticker else ""
        px = _parse_positive_float(price)
        if not norm_ticker or px is None:
            return

        dt_utc = parse_utc_ts(ts_utc)
        if norm_ticker != "SPX" or not _is_rth(dt_utc):
            return

        self._spx_last_price = px
        if self._spy_last_price > 0.0:
            ratio = px / self._spy_last_price
            if self._spx_spy_ratio_ema is None:
                self._spx_spy_ratio_ema = ratio
            else:
                self._spx_spy_ratio_ema = (
                    self._ratio_alpha * ratio
                    + (1.0 - self._ratio_alpha) * self._spx_spy_ratio_ema
                )
            self._record_spx_vwap_point(_minute_epoch(dt_utc))

    def on_stock_trade(self, ticker: str, ts_utc: datetime, price: float, size: int) -> bool:
        """Ingest a stock/ETF trade if within RTH and rolling 60-trade median band."""
        if not ticker or type(ticker) is not str:
            norm_ticker = ticker.strip().upper() if ticker else ""
        else:
            norm_ticker = _NORM_TICKER_CACHE.get(ticker)
            if norm_ticker is None:
                norm_ticker = ticker.strip().upper()
                if len(_NORM_TICKER_CACHE) >= 1024:
                    _NORM_TICKER_CACHE.clear()
                _NORM_TICKER_CACHE[ticker] = norm_ticker
        px = _parse_positive_float(price)
        vol = _parse_positive_float(size)
        if not norm_ticker or px is None or vol is None:
            return False

        dt_utc = (
            ts_utc
            if (type(ts_utc) is datetime and ts_utc.tzinfo is timezone.utc)
            else parse_utc_ts(ts_utc)
        )
        if not _is_rth(dt_utc):
            return False

        fast = self._ticker_fast.get(norm_ticker)
        if fast is None:
            win = self._trade_med_win.get(norm_ticker)
            if win is None:
                win = deque(maxlen=MAX_MEDIAN_WINDOW)
                self._trade_med_win[norm_ticker] = win
            sbuf = self._trade_med_sorted.get(norm_ticker)
            if sbuf is None:
                sbuf = []
                self._trade_med_sorted[norm_ticker] = sbuf
            acc = self._vwap_acc.get(norm_ticker)
            if acc is None:
                acc = [0.0, 0.0]
                self._vwap_acc[norm_ticker] = acc
            t_map = self._ticker_vwap_1m.get(norm_ticker)
            if t_map is None:
                t_map = {}
                self._ticker_vwap_1m[norm_ticker] = t_map
            fast = (win, sbuf, acc, t_map)
            self._ticker_fast[norm_ticker] = fast
        else:
            win, sbuf, acc, t_map = fast

        n = len(sbuf)
        if n >= 5:
            mid = n >> 1
            med = sbuf[mid] if (n & 1) else 0.5 * (sbuf[mid - 1] + sbuf[mid])
            if med > 0.0 and abs(px - med) / med > self._outlier_band_pct:
                return False

        if n == MAX_MEDIAN_WINDOW:
            evicted = win[0]
            if evicted != px:
                sbuf.pop(bisect.bisect_left(sbuf, evicted))
                bisect.insort(sbuf, px)
            win.append(px)
        else:
            win.append(px)
            bisect.insort(sbuf, px)
        acc[0] += px * vol
        acc[1] += vol

        minute_ep = _minute_epoch(dt_utc)
        vwap_val = acc[0] / acc[1]
        t_map[minute_ep] = vwap_val

        if norm_ticker == "SPY":
            self._spy_last_price = px
            ratio_ema = self._spx_spy_ratio_ema
            if ratio_ema is None and self._spx_last_price > 0.0:
                ratio_ema = self._spx_last_price / px
                self._spx_spy_ratio_ema = ratio_ema
            if ratio_ema is not None:
                self._spx_vwap_1m[minute_ep] = vwap_val * ratio_ema

        return True

    def on_spx_0dte_flow(
        self, ts_utc: datetime, underlying_price: float, delta_premium_usd: float
    ) -> None:
        """Update 0DTE Flow-VWAP weighted by delta_premium_usd for prints >= $1,000."""
        spot = _parse_positive_float(underlying_price)
        prem = _parse_positive_float(delta_premium_usd)
        if spot is None or prem is None or prem < MIN_FLOW_PREMIUM_USD:
            return

        dt_utc = parse_utc_ts(ts_utc)
        minute_ep = _minute_epoch(dt_utc)
        self._flow_sum_up += spot * prem
        self._flow_sum_p += prem
        self._flow_vwap_1m[minute_ep] = self._flow_sum_up / self._flow_sum_p

    def get_vwap_series(self, ticker: str) -> list[dict[str, Any]]:
        """Return strictly ascending unique-timestamp LineSeries points for ticker."""
        norm_ticker = ticker.strip().upper() if ticker else ""
        if not norm_ticker:
            return []
        if norm_ticker == "SPX":
            return _series_from_map(self._spx_vwap_1m)
        return _series_from_map(self._ticker_vwap_1m.get(norm_ticker, {}))

    def get_flow_vwap_series(self) -> list[dict[str, Any]]:
        """Return strictly ascending unique-timestamp LineSeries points for 0DTE Flow-VWAP."""
        return _series_from_map(self._flow_vwap_1m)

    def latest_spx_vwap(self) -> float | None:
        """Return the latest synthetic SPX VWAP value, or None if unavailable."""
        spy_acc = self._vwap_acc.get("SPY")
        if spy_acc and spy_acc[1] > 0.0 and self._spx_spy_ratio_ema is not None:
            return (spy_acc[0] / spy_acc[1]) * self._spx_spy_ratio_ema
        if self._spx_vwap_1m:
            return self._spx_vwap_1m[max(self._spx_vwap_1m)]
        return None

    def latest_spx_spy_ratio(self) -> float | None:
        """Return the live rolling EMA(SPX / SPY) basis ratio, or None if unavailable."""
        return self._spx_spy_ratio_ema
