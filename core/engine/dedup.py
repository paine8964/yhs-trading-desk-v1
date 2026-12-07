"""LRU aggregate_id delta differ for deduplicating incremental option flow updates."""

from __future__ import annotations

from collections import OrderedDict
from typing import Any


class FlowAggregateDiffer:
    """Tracks cumulative contracts/premium per aggregate_id and emits monotonic deltas."""

    def __init__(self, max_size: int = 10_000) -> None:
        if max_size <= 0:
            raise ValueError(f"max_size must be positive, got {max_size}")
        self.max_size = max_size
        self._seen: OrderedDict[str, tuple[int, float, float]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._seen)

    def clear(self) -> None:
        """Clear all tracked aggregate entries."""
        self._seen.clear()

    def hydrate(self, active_entries: dict[str, list[Any] | tuple[Any, ...]]) -> None:
        """Seed LRU state from relay bootstrap snapshot `{agg_id: [contracts, premium, ts_epoch]}`."""
        for agg_id, vals in active_entries.items():
            if len(vals) < 2:
                continue
            contracts = max(0, int(vals[0]))
            premium = max(0.0, float(vals[1]))
            ts_epoch = float(vals[2]) if len(vals) >= 3 else 0.0
            key = str(agg_id)
            if key in self._seen:
                prev_c, prev_p, prev_ts = self._seen[key]
                self._seen[key] = (max(prev_c, contracts), max(prev_p, premium), max(prev_ts, ts_epoch))
                self._seen.move_to_end(key)
            else:
                self._seen[key] = (contracts, premium, ts_epoch)
                if len(self._seen) > self.max_size:
                    self._seen.popitem(last=False)

    def diff(
        self,
        aggregate_id: str,
        contracts: int,
        premium_usd: float,
        ts_epoch: float,
    ) -> tuple[int, float]:
        """Return monotonic `(delta_contracts, delta_premium_usd)` since last frame."""
        c = contracts if (type(contracts) is int and contracts >= 0) else max(0, int(contracts))
        p = (
            premium_usd
            if (type(premium_usd) is float and premium_usd >= 0.0)
            else max(0.0, float(premium_usd))
        )
        ts = ts_epoch if type(ts_epoch) is float else float(ts_epoch)
        key = aggregate_id if type(aggregate_id) is str else str(aggregate_id)

        prev = self._seen.get(key)
        if prev is not None:
            prev_c, prev_p, prev_ts = prev
            dc = c - prev_c if c > prev_c else 0
            dp = p - prev_p if p > prev_p else 0.0
            self._seen[key] = (
                c if c > prev_c else prev_c,
                p if p > prev_p else prev_p,
                ts if ts > prev_ts else prev_ts,
            )
            self._seen.move_to_end(key)
            return dc, dp

        self._seen[key] = (c, p, ts)
        if len(self._seen) > self.max_size:
            self._seen.popitem(last=False)
        return c, p
