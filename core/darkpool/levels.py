"""Dark pool volume-price cluster extractor and SPY-to-SPX basis mapper."""

from __future__ import annotations

import math
from typing import Any

from core.engine.schemas import parse_utc_ts


def _finite_pos(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) and num > 0.0 else None


def _finite_nonneg(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) and num >= 0.0 else None


class DarkPoolLevelsEngine:
    """Clusters penny-adjacent off-exchange prints, flags >outlier_pct prints, and maps SPY->SPX."""

    def __init__(
        self,
        top_n: int = 8,
        cluster_width_usd: float = 0.05,
        outlier_pct: float = 0.02,
    ) -> None:
        if isinstance(top_n, bool) or not isinstance(top_n, int) or top_n < 1:
            raise ValueError(f"top_n must be a positive integer, got {top_n!r}")
        if (
            isinstance(cluster_width_usd, bool)
            or not math.isfinite(cluster_width_usd)
            or cluster_width_usd < 0.0
        ):
            raise ValueError(
                f"cluster_width_usd must be finite >= 0, got {cluster_width_usd!r}"
            )
        if (
            isinstance(outlier_pct, bool)
            or not math.isfinite(outlier_pct)
            or outlier_pct < 0.0
        ):
            raise ValueError(f"outlier_pct must be finite >= 0, got {outlier_pct!r}")

        self.top_n = top_n
        self.cluster_width_usd = float(cluster_width_usd)
        self.outlier_pct = float(outlier_pct)
        self._raw_levels: dict[str, list[tuple[float, float, float]]] = {}
        self._as_of_by_ticker: dict[str, str | None] = {}

    def reset(self) -> None:
        """Clear all cached dark pool price levels."""
        self._raw_levels.clear()
        self._as_of_by_ticker.clear()

    def hydrate(self, latest_darkpool_levels: dict[str, Any]) -> None:
        """Seed dark pool levels from RelayBootstrapCache `latest_darkpool_levels` map."""
        self.reset()
        if not isinstance(latest_darkpool_levels, dict):
            return
        for ticker, payload in latest_darkpool_levels.items():
            if isinstance(payload, dict):
                self.on_darkpool_levels(str(ticker), payload)

    def on_darkpool_levels(self, ticker: str, payload: dict[str, Any]) -> None:
        """Ingest one `darkpool/volume-price-levels/{ticker}` payload (wrapped or unwrapped)."""
        if not isinstance(payload, dict):
            return
        inner = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        norm_ticker = (
            str(ticker or payload.get("ticker") or inner.get("ticker") or "")
            .strip()
            .upper()
        )
        if not norm_ticker:
            return

        raw_list = inner.get("levels")
        if raw_list is None:
            raw_list = payload.get("levels")
        if not isinstance(raw_list, (list, tuple)):
            return

        parsed: list[tuple[float, float, float]] = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            price = _finite_pos(
                item.get("price_usd")
                if item.get("price_usd") is not None
                else item.get("price")
            )
            if price is None:
                continue

            raw_off = item.get("off_volume")
            if raw_off is None:
                raw_off = (
                    item.get("total_volume")
                    if item.get("total_volume") is not None
                    else item.get("volume")
                )
            off_vol = _finite_nonneg(raw_off)
            if off_vol is None or off_vol <= 0.0:
                continue

            lit_vol = _finite_nonneg(item.get("lit_volume")) or 0.0
            parsed.append((price, off_vol, lit_vol))

        parsed.sort(key=lambda row: row[0])
        self._raw_levels[norm_ticker] = parsed

        raw_ts = inner.get("as_of") or payload.get("_polled_at") or payload.get("ts_utc")
        as_of_iso: str | None = None
        if raw_ts is not None and raw_ts != "":
            try:
                as_of_iso = parse_utc_ts(raw_ts).isoformat().replace("+00:00", "Z")
            except ValueError:
                as_of_iso = None
        self._as_of_by_ticker[norm_ticker] = as_of_iso

    def get_levels(
        self,
        ticker: str,
        spot: float | None = None,
        spx_spy_ratio: float | None = None,
    ) -> list[dict[str, Any]]:
        """Return Top-N clustered dark pool levels, mapping SPY -> SPX when ticker == 'SPX'."""
        norm_ticker = ticker.strip().upper() if isinstance(ticker, str) else ""
        if not norm_ticker:
            return []

        if norm_ticker == "SPX":
            ratio = _finite_pos(spx_spy_ratio)
            if ratio is None:
                return []
            source_ticker = "SPY"
            scale = ratio
        else:
            source_ticker = norm_ticker
            scale = 1.0

        raw = self._raw_levels.get(source_ticker)
        if not raw:
            return []

        clusters: list[list[float]] = []  # [sum_pv, sum_off, sum_lit]
        for price, off_vol, lit_vol in raw:
            if not clusters:
                clusters.append([price * off_vol, off_vol, lit_vol])
                continue
            cur = clusters[-1]
            center = cur[0] / cur[1]
            if abs(price - center) <= self.cluster_width_usd:
                cur[0] += price * off_vol
                cur[1] += off_vol
                cur[2] += lit_vol
            else:
                clusters.append([price * off_vol, off_vol, lit_vol])

        spot_val = _finite_pos(spot)
        as_of_utc = self._as_of_by_ticker.get(source_ticker)

        results: list[dict[str, Any]] = []
        for sum_pv, sum_off, sum_lit in clusters:
            cluster_price = sum_pv / sum_off
            display_price = cluster_price * scale
            is_extended = bool(
                spot_val is not None
                and abs(display_price - spot_val) / spot_val > self.outlier_pct
            )
            results.append(
                {
                    "ticker": norm_ticker,
                    "source_ticker": source_ticker,
                    "price_usd": cluster_price,
                    "mapped_price_usd": display_price,
                    "off_volume": int(round(sum_off))
                    if math.isclose(sum_off, round(sum_off), abs_tol=1e-6)
                    else sum_off,
                    "lit_volume": int(round(sum_lit))
                    if math.isclose(sum_lit, round(sum_lit), abs_tol=1e-6)
                    else sum_lit,
                    "notional_usd": cluster_price * sum_off,
                    "is_extended": is_extended,
                    "as_of_utc": as_of_utc,
                }
            )

        # Prefer in-band levels first (descending by off_volume) so off-market prints never
        # crowd out active levels or distort Y-axis scaling.
        results.sort(key=lambda item: (item["is_extended"], -float(item["off_volume"])))
        return results[: self.top_n]
