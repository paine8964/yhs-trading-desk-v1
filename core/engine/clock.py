"""Monotonic causal simulation/live clock anchored in US/Eastern RTH."""

from __future__ import annotations

from datetime import datetime, time, timezone
from zoneinfo import ZoneInfo

from core.engine.schemas import parse_utc_ts

ET_ZONE = ZoneInfo("America/New_York")
RTH_OPEN = time(9, 30, 0)
RTH_CLOSE = time(16, 0, 0)


class CausalClock:
    """Strictly monotonic UTC clock with America/New_York RTH session helpers."""

    def __init__(self) -> None:
        self._now_utc: datetime | None = None

    def reset(self) -> None:
        """Reset clock back to uninitialized state."""
        self._now_utc = None

    def advance(self, ts_utc: datetime) -> datetime:
        """Advance clock monotonically; older out-of-order timestamps never rewind it."""
        ts = (
            ts_utc
            if (type(ts_utc) is datetime and ts_utc.tzinfo is timezone.utc)
            else parse_utc_ts(ts_utc)
        )
        if self._now_utc is None or ts > self._now_utc:
            self._now_utc = ts
        return self._now_utc

    def now_utc(self) -> datetime | None:
        """Return current causal UTC timestamp, or None before first advance."""
        return self._now_utc

    def now_et(self) -> datetime | None:
        """Return current causal timestamp converted to America/New_York."""
        if self._now_utc is None:
            return None
        return self._now_utc.astimezone(ET_ZONE)

    def is_rth(self) -> bool:
        """Return True iff causal time falls within Mon-Fri 09:30:00 <= t < 16:00:00 ET."""
        et = self.now_et()
        if et is None or et.weekday() >= 5:
            return False
        t = et.time()
        return RTH_OPEN <= t < RTH_CLOSE

    def seconds_to_rth_close(self) -> float:
        """Return seconds remaining until 16:00:00 ET on weekdays, clamped to >= 0.0."""
        et = self.now_et()
        if et is None or et.weekday() >= 5:
            return 0.0
        close_dt = et.replace(hour=16, minute=0, second=0, microsecond=0)
        return max(0.0, (close_dt - et).total_seconds())
