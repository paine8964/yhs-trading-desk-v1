"""Self-contained RTH-aligned OHLC resampler and pure-stdlib technical helpers."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from core.engine.schemas import OhlcBar

ET_ZONE = ZoneInfo("America/New_York")


def is_valid_bar(bar: OhlcBar) -> bool:
    """Return True iff OHLC values are finite positive numbers with valid high/low ordering."""
    vals = (bar.open, bar.high, bar.low, bar.close)
    for v in vals:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return False
        if not math.isfinite(v) or v <= 0.0:
            return False
    return bar.high >= bar.low


def _minute_epoch(dt_utc: datetime) -> int:
    if dt_utc.tzinfo is None:
        dt_utc = dt_utc.replace(tzinfo=timezone.utc)
    else:
        dt_utc = dt_utc.astimezone(timezone.utc)
    return (int(dt_utc.timestamp()) // 60) * 60


def _rth_bucket_bounds_utc(minute_ep: int, interval_min: int) -> tuple[datetime, datetime]:
    """Return RTH-09:30-ET-aligned [bar_start_utc, bar_end_utc) for a UTC minute epoch."""
    bar_utc = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
    dt_et = bar_utc.astimezone(ET_ZONE)
    rth_open_utc = dt_et.replace(hour=9, minute=30, second=0, microsecond=0).astimezone(timezone.utc)
    offset_min = (minute_ep - int(rth_open_utc.timestamp())) // 60
    bucket_idx = offset_min // interval_min
    b_start = rth_open_utc + timedelta(minutes=bucket_idx * interval_min)
    b_end = b_start + timedelta(minutes=interval_min)
    return b_start, b_end


def resample_ohlc(bars_1m: list[OhlcBar], interval_min: int) -> list[OhlcBar]:
    """Resample 1-minute OHLC bars into arbitrary N-minute bars aligned to 09:30 ET."""
    if isinstance(interval_min, bool) or not isinstance(interval_min, int) or interval_min < 1:
        raise ValueError(f"interval_min must be a positive integer, got {interval_min!r}")
    if not bars_1m:
        return []

    cleaned: list[tuple[int, OhlcBar]] = []
    for bar in bars_1m:
        if not is_valid_bar(bar):
            continue
        cleaned.append((_minute_epoch(bar.bar_start_utc), bar))

    cleaned.sort(key=lambda item: item[0])

    buckets: dict[int, OhlcBar] = {}
    for minute_ep, bar in cleaned:
        b_start, b_end = _rth_bucket_bounds_utc(minute_ep, interval_min)
        b_ep = int(b_start.timestamp())
        vol = max(0, int(bar.volume)) if not isinstance(bar.volume, bool) else 0
        existing = buckets.get(b_ep)
        if existing is None:
            buckets[b_ep] = OhlcBar(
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


def et_components(ts_utc: datetime) -> tuple[int, int, int, int, int]:
    """Return (hour, minute, hm, weekday_mon0, date_ordinal) in America/New_York."""
    dt = ts_utc.replace(tzinfo=timezone.utc) if ts_utc.tzinfo is None else ts_utc.astimezone(timezone.utc)
    et = dt.astimezone(ET_ZONE)
    return et.hour, et.minute, et.hour * 60 + et.minute, et.weekday(), et.date().toordinal()


def dow_short(weekday_mon0: int) -> str:
    """Short weekday name for Monday=0 .. Sunday=6."""
    names = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
    return names[weekday_mon0 % 7]


def infer_min_tick(bars: list[OhlcBar]) -> float:
    """Infer a sensible minimum price tick for tolerance math across indices & stocks."""
    if not bars:
        return 0.01
    px = bars[-1].close
    if px >= 1000.0:
        return 0.25
    if px >= 50.0:
        return 0.01
    return 0.01


def compute_atr_series(bars: list[OhlcBar], period: int = 14) -> list[float]:
    """Compute Wilder/RMA ATR series matching Pine ta.atr(period)."""
    n = len(bars)
    if n == 0:
        return []
    mt = infer_min_tick(bars)
    trs: list[float] = []
    for i, b in enumerate(bars):
        if i == 0:
            tr = max(b.high - b.low, mt)
        else:
            pc = bars[i - 1].close
            tr = max(b.high - b.low, abs(b.high - pc), abs(b.low - pc), mt)
        trs.append(tr)

    out: list[float] = [0.0] * n
    alpha = 1.0 / float(max(1, period))
    running = trs[0]
    out[0] = running
    for i in range(1, n):
        if i < period:
            running = (running * i + trs[i]) / float(i + 1)
        else:
            running = alpha * trs[i] + (1.0 - alpha) * running
        out[i] = max(running, mt)
    return out


def compute_ema_series(values: list[float], period: int = 20) -> list[float]:
    """Compute standard EMA series."""
    n = len(values)
    if n == 0:
        return []
    alpha = 2.0 / float(period + 1)
    out = [values[0]] * n
    cur = values[0]
    for i in range(1, n):
        cur = alpha * values[i] + (1.0 - alpha) * cur
        out[i] = cur
    return out
