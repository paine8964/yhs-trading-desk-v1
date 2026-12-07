"""Parameterized RTH-aligned multi-timeframe OHLC bar aggregator."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from core.engine.schemas import OhlcBar, parse_utc_ts

ET_ZONE = ZoneInfo("America/New_York")


def _validate_interval(interval_min: int) -> int:
    if isinstance(interval_min, bool) or not isinstance(interval_min, int) or interval_min < 1:
        raise ValueError(f"interval_min must be a positive integer, got {interval_min!r}")
    return interval_min


def _is_finite_positive(val: float) -> bool:
    t = type(val)
    if t is float:
        return val > 0.0 and math.isfinite(val)
    if t is int:
        return val > 0
    if t is bool:
        return False
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return False
    return math.isfinite(num) and num > 0.0


_MIN_EP_CACHE: tuple[datetime, datetime, int] | None = None
_NORM_TICKER_CACHE: dict[str, str] = {}


def _minute_epoch(ts_utc: datetime) -> int:
    global _MIN_EP_CACHE
    if type(ts_utc) is datetime and ts_utc.tzinfo is timezone.utc:
        c = _MIN_EP_CACHE
        if c is not None and c[0] <= ts_utc < c[1]:
            return c[2]
        ep = (int(ts_utc.timestamp()) // 60) * 60
        b_start = datetime.fromtimestamp(ep, tz=timezone.utc)
        _MIN_EP_CACHE = (b_start, b_start + timedelta(minutes=1), ep)
        return ep
    dt = parse_utc_ts(ts_utc)
    return (int(dt.timestamp()) // 60) * 60


def _bucket_bounds_utc(minute_epoch: int, interval_min: int) -> tuple[datetime, datetime]:
    """Return RTH-09:30-ET-aligned [bar_start_utc, bar_end_utc) for a UTC minute epoch."""
    bar_utc = datetime.fromtimestamp(minute_epoch, tz=timezone.utc)
    dt_et = bar_utc.astimezone(ET_ZONE)
    rth_open_utc = dt_et.replace(hour=9, minute=30, second=0, microsecond=0).astimezone(timezone.utc)
    offset_min = (minute_epoch - int(rth_open_utc.timestamp())) // 60
    bucket_idx = offset_min // interval_min
    bucket_start_utc = rth_open_utc + timedelta(minutes=bucket_idx * interval_min)
    bucket_end_utc = bucket_start_utc + timedelta(minutes=interval_min)
    return bucket_start_utc, bucket_end_utc


def _copy_bar(bar: OhlcBar) -> OhlcBar:
    return OhlcBar(
        bar_start_utc=bar.bar_start_utc,
        bar_end_utc=bar.bar_end_utc,
        open=bar.open,
        high=bar.high,
        low=bar.low,
        close=bar.close,
        volume=bar.volume,
    )


def resample_bars(bars_1m: list[OhlcBar], interval_min: int) -> list[OhlcBar]:
    """Resample 1-minute bars into arbitrary N-minute bars aligned to 09:30 ET."""
    _validate_interval(interval_min)
    if not bars_1m:
        return []

    normalized: list[tuple[int, OhlcBar]] = []
    for bar in bars_1m:
        if not (
            _is_finite_positive(bar.open)
            and _is_finite_positive(bar.high)
            and _is_finite_positive(bar.low)
            and _is_finite_positive(bar.close)
        ):
            continue
        minute_ep = _minute_epoch(bar.bar_start_utc)
        normalized.append((minute_ep, bar))

    normalized.sort(key=lambda item: item[0])

    buckets: dict[int, OhlcBar] = {}
    for minute_ep, bar in normalized:
        b_start, b_end = _bucket_bounds_utc(minute_ep, interval_min)
        bucket_ep = int(b_start.timestamp())
        vol = max(0, int(bar.volume)) if not isinstance(bar.volume, bool) else 0
        existing = buckets.get(bucket_ep)
        if existing is None:
            buckets[bucket_ep] = OhlcBar(
                bar_start_utc=b_start,
                bar_end_utc=b_end,
                open=float(bar.open),
                high=float(bar.high),
                low=float(bar.low),
                close=float(bar.close),
                volume=vol,
            )
        else:
            if bar.high > existing.high:
                existing.high = float(bar.high)
            if bar.low < existing.low:
                existing.low = float(bar.low)
            existing.close = float(bar.close)
            existing.volume += vol

    return [buckets[ep] for ep in sorted(buckets)]


class MultiTfBarAggregator:
    """Per-ticker 1m OHLC aggregator with RTH-aligned arbitrary timeframe resampling."""

    def __init__(self) -> None:
        self._bars_1m: dict[str, dict[int, OhlcBar]] = {}

    def reset(self) -> None:
        """Clear all stored bars across all tickers."""
        self._bars_1m.clear()

    def seed_bars_1m(self, ticker: str, bars: list[OhlcBar]) -> None:
        """Upsert historical or bootstrap 1m bars without creating duplicate timestamps."""
        norm_ticker = ticker.strip().upper() if ticker else ""
        if not norm_ticker or not bars:
            return
        ticker_bars = self._bars_1m.setdefault(norm_ticker, {})
        for bar in bars:
            if not (
                _is_finite_positive(bar.open)
                and _is_finite_positive(bar.high)
                and _is_finite_positive(bar.low)
                and _is_finite_positive(bar.close)
            ):
                continue
            minute_ep = _minute_epoch(bar.bar_start_utc)
            b_start = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
            b_end = b_start + timedelta(minutes=1)
            vol = max(0, int(bar.volume)) if not isinstance(bar.volume, bool) else 0
            ticker_bars[minute_ep] = OhlcBar(
                bar_start_utc=b_start,
                bar_end_utc=b_end,
                open=float(bar.open),
                high=float(bar.high),
                low=float(bar.low),
                close=float(bar.close),
                volume=vol,
            )

    def on_tick(
        self,
        ticker: str,
        ts_utc: datetime,
        price: float,
        size: int = 0,
        return_copy: bool = True,
    ) -> OhlcBar | None:
        """Fold a tick into its UTC 1m bucket; reject non-finite or <= 0 prices."""
        if not ticker or type(ticker) is not str:
            norm_ticker = ticker.strip().upper() if ticker else ""
        else:
            norm_ticker = _NORM_TICKER_CACHE.get(ticker)
            if norm_ticker is None:
                norm_ticker = ticker.strip().upper()
                if len(_NORM_TICKER_CACHE) >= 1024:
                    _NORM_TICKER_CACHE.clear()
                _NORM_TICKER_CACHE[ticker] = norm_ticker
        if not norm_ticker or not _is_finite_positive(price):
            return None

        vol = 0
        if not isinstance(size, bool) and size is not None:
            try:
                fsize = float(size)
                if math.isfinite(fsize) and fsize > 0.0:
                    vol = int(fsize)
            except (TypeError, ValueError, OverflowError):
                vol = 0

        minute_ep = _minute_epoch(ts_utc)
        px = float(price)
        ticker_bars = self._bars_1m.get(norm_ticker)
        if ticker_bars is None:
            ticker_bars = {}
            self._bars_1m[norm_ticker] = ticker_bars
        existing = ticker_bars.get(minute_ep)
        if existing is None:
            b_start = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
            existing = OhlcBar(
                bar_start_utc=b_start,
                bar_end_utc=b_start + timedelta(minutes=1),
                open=px,
                high=px,
                low=px,
                close=px,
                volume=vol,
            )
            ticker_bars[minute_ep] = existing
        else:
            if px > existing.high:
                existing.high = px
            if px < existing.low:
                existing.low = px
            existing.close = px
            existing.volume += vol

        return _copy_bar(existing) if return_copy else None

    def get_bars(self, ticker: str, interval_min: int = 1) -> list[OhlcBar]:
        """Return strictly ascending unique-timestamp bars for ticker at interval_min."""
        _validate_interval(interval_min)
        norm_ticker = ticker.strip().upper() if ticker else ""
        if not norm_ticker:
            return []
        ticker_bars = self._bars_1m.get(norm_ticker)
        if not ticker_bars:
            return []
        sorted_1m = [_copy_bar(ticker_bars[ep]) for ep in sorted(ticker_bars)]
        if interval_min == 1:
            return sorted_1m
        return resample_bars(sorted_1m, interval_min)

    def current_bar_end_utc(self, ticker: str, interval_min: int) -> datetime | None:
        """Return the UTC end timestamp of the latest active bar at interval_min."""
        _validate_interval(interval_min)
        norm_ticker = ticker.strip().upper() if ticker else ""
        if not norm_ticker:
            return None
        ticker_bars = self._bars_1m.get(norm_ticker)
        if not ticker_bars:
            return None
        latest_ep = max(ticker_bars)
        return _bucket_bounds_utc(latest_ep, interval_min)[1]
