"""Lightweight O(1) in-memory bootstrap cache (<2 MB) for mid-day Mac reconnects.

Maintains rolling session state per Eastern Time trading day and resets
automatically on ET date rollover. Strictly avoids heavy math (no BSM, no full
array sorts) inside ingest() so ThinRelayHub.publish() stays sub-millisecond.
"""

from __future__ import annotations

import math
import statistics
from collections import OrderedDict, deque
from datetime import datetime, timezone
from typing import Any

from collector.config import ET_TZ, RTH_END, RTH_START, today_et_str

ACTIVE_BUY_SIDES = frozenset({"at_ask", "above_ask", "above_mid"})
ACTIVE_SELL_SIDES = frozenset({"at_bid", "below_bid", "below_mid"})

MAX_BARS_1M = 480
MAX_GEX_HISTORY = 120
MAX_WHALES = 200
MAX_MEDIAN_WINDOW = 60
OUTLIER_PCT_THRESHOLD = 0.005  # ±0.5% around rolling 60-trade median
SPY_SPX_EMA_ALPHA = 0.05


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _to_float(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        parsed = float(val)
    except (TypeError, ValueError, OverflowError):
        return default
    if not math.isfinite(parsed):
        return default
    return parsed


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError, OverflowError):
        return default


def _parse_ts_utc(raw: Any) -> datetime | None:
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        sec = float(raw)
        if not math.isfinite(sec):
            return None
        if abs(sec) > 1e17:
            sec /= 1_000_000_000.0
        elif abs(sec) > 1e14:
            sec /= 1_000_000.0
        elif abs(sec) > 1e11:
            sec /= 1_000.0
        try:
            return datetime.fromtimestamp(sec, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _minute_bucket(dt: datetime) -> tuple[int, str]:
    epoch = int(dt.timestamp())
    minute_ts = (epoch // 60) * 60
    minute_iso = (
        datetime.fromtimestamp(minute_ts, tz=timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )
    return minute_ts, minute_iso


def _is_rth_time(dt: datetime) -> bool:
    t_et = dt.astimezone(ET_TZ).time()
    return RTH_START <= t_et < RTH_END


def _upsert_1m_scalar(
    series: deque[dict[str, Any]], minute_ts: int, minute_iso: str, value: float
) -> None:
    if series and series[-1]["time"] == minute_ts:
        series[-1]["value"] = value
    elif not series or minute_ts > series[-1]["time"]:
        series.append({"time": minute_ts, "ts_utc": minute_iso, "value": value})


class RelayBootstrapCache:
    """Bounded O(1) session state cache powering GET /bootstrap/{ticker}."""

    def __init__(self, max_lru: int = 10_000, active_export_sec: float = 30.0) -> None:
        self._max_lru = max(1, int(max_lru))
        self._active_export_sec = max(0.0, float(active_export_sec))
        self._session_date: str = today_et_str()
        self._reset_state(self._session_date)

    def _reset_state(self, session_date: str) -> None:
        self._session_date = session_date
        self._last_seq: int = 0
        self._last_ts_utc: str = ""

        # Per-ticker bars & VWAP
        self._bars_1m: dict[str, deque[dict[str, Any]]] = {}
        self._last_price: dict[str, float] = {}
        self._vwap_acc: dict[str, list[float]] = {}  # ticker -> [sum_pv, sum_v]
        self._trade_med_win: dict[str, deque[float]] = {}

        # SPX synthetic VWAP & Flow-VWAP & ATM IV
        self._spy_last_price: float = 0.0
        self._spx_spy_ratio_ema: float | None = None
        self._spx_vwap_1m: deque[dict[str, Any]] = deque(maxlen=MAX_BARS_1M)
        self._flow_sum_up: float = 0.0
        self._flow_sum_p: float = 0.0
        self._flow_vwap_1m: deque[dict[str, Any]] = deque(maxlen=MAX_BARS_1M)
        self._atm_iv_1m: deque[dict[str, Any]] = deque(maxlen=MAX_BARS_1M)

        # Snapshots & GEX history
        self._dealer_gex_history: dict[str, deque[dict[str, Any]]] = {}
        self._latest_heatmap: dict[str, dict[str, Any]] = {}
        self._latest_chain_snapshot: dict[str, dict[str, Any]] = {}
        self._latest_darkpool_levels: dict[str, dict[str, Any]] = {}
        self._spx_delta_lookup: dict[tuple[float, str], float] = {}

        # SPX 0DTE flow ladder, minute buckets, delta thrust, whales & LRU dedup
        self._flow_lru: OrderedDict[str, tuple[int, float, float]] = OrderedDict()
        self._latest_flow_ts_epoch: float = 0.0
        self._flow_ladder_0dte: dict[str, dict[str, Any]] = {}
        self._flow_minute_buckets: deque[dict[str, Any]] = deque(maxlen=MAX_BARS_1M)
        self._delta_thrust_session: dict[str, float] = {}
        self._thrust_15m_buckets: deque[tuple[int, dict[str, float]]] = deque()
        self._delta_thrust_15m: dict[str, float] = {}
        self._recent_whales: deque[dict[str, Any]] = deque(maxlen=MAX_WHALES)
        self._whale_refs: dict[str, dict[str, Any]] = {}

    def _maybe_reset(self) -> None:
        current = today_et_str()
        if current != self._session_date:
            self._reset_state(current)

    def ingest(
        self, channel: str, ticker: str, data: dict[str, Any], ts_utc: str, seq: int
    ) -> None:
        """Ingest one published event in strictly O(1) time without blocking."""
        self._maybe_reset()
        self._last_seq = seq
        self._last_ts_utc = ts_utc
        norm_ticker = ticker.upper() if ticker else ""

        if channel == "index_price":
            self._ingest_index_price(norm_ticker, data, ts_utc)
        elif channel == "stock_trades":
            self._ingest_stock_trade(norm_ticker, data, ts_utc)
        elif channel in ("chain_snapshot", "chain_greeks"):
            self._ingest_chain(norm_ticker, data, ts_utc)
        elif channel == "dealer_gex":
            self._ingest_dealer_gex(norm_ticker, data, ts_utc)
        elif channel == "dealer_heatmap":
            if norm_ticker:
                self._latest_heatmap[norm_ticker] = data
        elif channel == "darkpool_levels":
            if norm_ticker:
                self._latest_darkpool_levels[norm_ticker] = data
        elif channel == "flow":
            self._ingest_flow(norm_ticker, data, ts_utc)

    def _update_bar_1m(
        self, ticker: str, minute_ts: int, minute_iso: str, price: float, volume: float
    ) -> None:
        if not ticker or price <= 0.0:
            return
        self._last_price[ticker] = price
        bars = self._bars_1m.get(ticker)
        if bars is None:
            bars = deque(maxlen=MAX_BARS_1M)
            self._bars_1m[ticker] = bars
        if bars and bars[-1]["time"] == minute_ts:
            bar = bars[-1]
            if price > bar["high"]:
                bar["high"] = price
            if price < bar["low"]:
                bar["low"] = price
            bar["close"] = price
            bar["volume"] += volume
        elif not bars or minute_ts > bars[-1]["time"]:
            bars.append(
                {
                    "time": minute_ts,
                    "ts_utc": minute_iso,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": volume,
                }
            )

    def _maybe_record_spx_vwap_point(self, minute_ts: int, minute_iso: str) -> None:
        if self._spx_spy_ratio_ema is None:
            return
        spy_acc = self._vwap_acc.get("SPY")
        if not spy_acc or spy_acc[1] <= 0.0:
            return
        spy_vwap = spy_acc[0] / spy_acc[1]
        _upsert_1m_scalar(
            self._spx_vwap_1m, minute_ts, minute_iso, spy_vwap * self._spx_spy_ratio_ema
        )

    def _ingest_index_price(
        self, ticker: str, data: dict[str, Any], ts_utc: str
    ) -> None:
        price = _to_float(
            data.get("index_points")
            or data.get("price_usd")
            or data.get("price")
        )
        if price <= 0.0 or not ticker:
            return
        dt = _parse_ts_utc(data.get("as_of") or ts_utc) or _parse_ts_utc(ts_utc)
        if dt is None:
            return
        minute_ts, minute_iso = _minute_bucket(dt)
        self._update_bar_1m(ticker, minute_ts, minute_iso, price, 0.0)

        if ticker == "SPX" and _is_rth_time(dt) and self._spy_last_price > 0.0:
            ratio = price / self._spy_last_price
            if self._spx_spy_ratio_ema is None:
                self._spx_spy_ratio_ema = ratio
            else:
                self._spx_spy_ratio_ema = (
                    SPY_SPX_EMA_ALPHA * ratio
                    + (1.0 - SPY_SPX_EMA_ALPHA) * self._spx_spy_ratio_ema
                )
            self._maybe_record_spx_vwap_point(minute_ts, minute_iso)

    def _ingest_stock_trade(
        self, ticker: str, data: dict[str, Any], ts_utc: str
    ) -> None:
        price = _to_float(data.get("price_usd") or data.get("price"))
        size = _to_float(data.get("size"))
        if price <= 0.0 or not ticker:
            return
        dt = _parse_ts_utc(data.get("reported_at") or ts_utc) or _parse_ts_utc(ts_utc)
        if dt is None:
            return
        minute_ts, minute_iso = _minute_bucket(dt)
        self._update_bar_1m(ticker, minute_ts, minute_iso, price, max(0.0, size))

        if size <= 0.0 or not _is_rth_time(dt):
            return

        win = self._trade_med_win.get(ticker)
        if win is None:
            win = deque(maxlen=MAX_MEDIAN_WINDOW)
            self._trade_med_win[ticker] = win

        if len(win) >= 5:
            med = statistics.median(win)
            if med > 0.0 and abs(price - med) / med > OUTLIER_PCT_THRESHOLD:
                return

        win.append(price)
        acc = self._vwap_acc.get(ticker)
        if acc is None:
            acc = [0.0, 0.0]
            self._vwap_acc[ticker] = acc
        acc[0] += price * size
        acc[1] += size

        if ticker == "SPY":
            self._spy_last_price = price
            self._maybe_record_spx_vwap_point(minute_ts, minute_iso)

    def _ingest_chain(
        self, ticker: str, data: dict[str, Any], ts_utc: str
    ) -> None:
        if not ticker:
            return
        self._latest_chain_snapshot[ticker] = data
        if ticker != "SPX":
            return

        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        contracts = inner.get("contracts") or []
        if not isinstance(contracts, list):
            return

        spot = _to_float(inner.get("underlying_price_usd")) or self._last_price.get(
            "SPX", 0.0
        )
        new_lookup: dict[tuple[float, str], float] = {}
        atm_ivs: list[float] = []

        for c in contracts:
            if not isinstance(c, dict):
                continue
            strike = _to_float(c.get("strike_usd"))
            right = str(c.get("right") or "").upper()
            if strike <= 0.0 or right not in ("C", "P"):
                continue
            delta_val = c.get("delta")
            if delta_val is not None:
                new_lookup[(round(strike, 4), right)] = _to_float(delta_val)
            iv = _to_float(c.get("implied_vol_pct") or c.get("implied_vol"))
            if iv > 0.0 and (spot <= 0.0 or abs(strike - spot) <= 15.0):
                atm_ivs.append(iv)

        if new_lookup:
            self._spx_delta_lookup = new_lookup

        if atm_ivs:
            dt = _parse_ts_utc(data.get("_polled_at") or ts_utc) or _parse_ts_utc(ts_utc)
            if dt is not None:
                minute_ts, minute_iso = _minute_bucket(dt)
                _upsert_1m_scalar(
                    self._atm_iv_1m, minute_ts, minute_iso, statistics.median(atm_ivs)
                )

    def _ingest_dealer_gex(
        self, ticker: str, data: dict[str, Any], ts_utc: str
    ) -> None:
        if not ticker:
            return
        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        summary = inner.get("summary") if isinstance(inner.get("summary"), dict) else {}
        strikes = inner.get("strikes") if isinstance(inner.get("strikes"), list) else []
        spot_usd = inner.get("spot_usd") or summary.get("spot_usd") or summary.get(
            "underlying_price_usd"
        )
        compact = {
            "snapshot_at": inner.get("snapshot_at") or data.get("_polled_at") or ts_utc,
            "spot_usd": spot_usd,
            "summary": summary,
            "strikes": strikes,
        }
        hist = self._dealer_gex_history.get(ticker)
        if hist is None:
            hist = deque(maxlen=MAX_GEX_HISTORY)
            self._dealer_gex_history[ticker] = hist
        hist.append(compact)

    def _ingest_flow(self, ticker: str, data: dict[str, Any], ts_utc: str) -> None:
        if ticker != "SPX":
            return
        min_dte = data.get("min_dte")
        expiration = str(data.get("expiration") or "")
        is_0dte = (min_dte is not None and _to_int(min_dte, -1) == 0) or (
            min_dte is None and expiration == self._session_date
        )
        if not is_0dte:
            return

        dt = _parse_ts_utc(data.get("occurred_at") or ts_utc) or _parse_ts_utc(ts_utc)
        if dt is None:
            return
        ts_epoch = dt.timestamp()
        if ts_epoch > self._latest_flow_ts_epoch:
            self._latest_flow_ts_epoch = ts_epoch
        minute_ts, minute_iso = _minute_bucket(dt)

        agg_id = str(data.get("aggregate_id") or "")
        cum_contracts = max(0, _to_int(data.get("contracts")))
        cum_premium = max(0.0, _to_float(data.get("premium_usd")))

        if agg_id:
            prev = self._flow_lru.get(agg_id)
            if prev is not None:
                delta_contracts = max(0, cum_contracts - prev[0])
                delta_premium = max(0.0, cum_premium - prev[1])
                self._flow_lru.move_to_end(agg_id)
            else:
                delta_contracts = cum_contracts
                delta_premium = cum_premium
            self._flow_lru[agg_id] = (cum_contracts, cum_premium, ts_epoch)
            if len(self._flow_lru) > self._max_lru:
                self._flow_lru.popitem(last=False)
        else:
            delta_contracts = cum_contracts
            delta_premium = cum_premium

        has_sweep = bool(data.get("has_sweep"))
        if cum_premium >= 25_000.0 or (has_sweep and cum_premium >= 10_000.0):
            self._record_whale(agg_id, data, cum_contracts, cum_premium)

        if delta_contracts == 0 and delta_premium == 0.0:
            return

        kind = str(data.get("kind") or data.get("record_type") or "order").lower()
        min_k = _to_float(data.get("min_strike_usd"))
        max_k = _to_float(data.get("max_strike_usd"))
        if kind != "order" or min_k <= 0.0 or min_k != max_k:
            return

        right = str(data.get("right") or "").upper()
        if right not in ("C", "P"):
            return
        side = str(data.get("side") or "").lower()
        is_buy = side in ACTIVE_BUY_SIDES
        is_sell = side in ACTIVE_SELL_SIDES
        strike_key = str(float(min_k))

        row = self._flow_ladder_0dte.get(strike_key)
        if row is None:
            row = {
                "strike_usd": float(min_k),
                "call_contracts": 0,
                "call_prem_usd": 0.0,
                "call_buy_prem_usd": 0.0,
                "call_sell_prem_usd": 0.0,
                "put_contracts": 0,
                "put_prem_usd": 0.0,
                "put_buy_prem_usd": 0.0,
                "put_sell_prem_usd": 0.0,
                "net_delta_thrust_usd": 0.0,
            }
            self._flow_ladder_0dte[strike_key] = row

        if right == "C":
            row["call_contracts"] += delta_contracts
            row["call_prem_usd"] += delta_premium
            if is_buy:
                row["call_buy_prem_usd"] += delta_premium
            elif is_sell:
                row["call_sell_prem_usd"] += delta_premium
        else:
            row["put_contracts"] += delta_contracts
            row["put_prem_usd"] += delta_premium
            if is_buy:
                row["put_buy_prem_usd"] += delta_premium
            elif is_sell:
                row["put_sell_prem_usd"] += delta_premium

        if is_buy or is_sell:
            self._update_flow_minute_bucket(
                minute_ts, minute_iso, right, is_buy, delta_premium
            )

        spot = _to_float(data.get("underlying_price_usd")) or self._last_price.get(
            "SPX", 0.0
        )
        if cum_premium >= 1000.0 and spot > 0.0 and delta_premium > 0.0:
            self._flow_sum_up += spot * delta_premium
            self._flow_sum_p += delta_premium
            if self._flow_sum_p > 0.0:
                _upsert_1m_scalar(
                    self._flow_vwap_1m,
                    minute_ts,
                    minute_iso,
                    self._flow_sum_up / self._flow_sum_p,
                )

        dir_sign = 0
        if (right == "C" and is_buy) or (right == "P" and is_sell):
            dir_sign = 1
        elif (right == "P" and is_buy) or (right == "C" and is_sell):
            dir_sign = -1

        if dir_sign != 0 and delta_contracts > 0 and spot > 0.0:
            opt_delta = self._spx_delta_lookup.get((round(min_k, 4), right), 0.0)
            signed_notional = dir_sign * delta_contracts * 100.0 * abs(opt_delta) * spot
            if signed_notional != 0.0:
                row["net_delta_thrust_usd"] += signed_notional
                self._delta_thrust_session[strike_key] = (
                    self._delta_thrust_session.get(strike_key, 0.0) + signed_notional
                )
                self._update_thrust_15m(minute_ts, strike_key, signed_notional)

    def _record_whale(
        self, agg_id: str, data: dict[str, Any], contracts: int, premium: float
    ) -> None:
        if agg_id and agg_id in self._whale_refs:
            existing = self._whale_refs[agg_id]
            existing["contracts"] = contracts
            existing["premium_usd"] = premium
            existing["avg_fill_usd"] = _to_float(data.get("avg_fill_usd"))
            return

        whale = {
            "aggregate_id": agg_id,
            "kind": data.get("kind"),
            "occurred_at": data.get("occurred_at"),
            "contract_symbol": data.get("contract_symbol"),
            "expiration": data.get("expiration"),
            "right": data.get("right"),
            "side": data.get("side"),
            "min_strike_usd": data.get("min_strike_usd"),
            "max_strike_usd": data.get("max_strike_usd"),
            "min_dte": data.get("min_dte"),
            "contracts": contracts,
            "premium_usd": premium,
            "avg_fill_usd": data.get("avg_fill_usd"),
            "underlying_price_usd": data.get("underlying_price_usd"),
            "has_sweep": bool(data.get("has_sweep")),
            "volume_greater_than_oi": bool(data.get("volume_greater_than_oi")),
        }
        if len(self._recent_whales) == MAX_WHALES:
            evicted = self._recent_whales[0]
            evicted_id = evicted.get("aggregate_id")
            if evicted_id:
                self._whale_refs.pop(str(evicted_id), None)
        self._recent_whales.append(whale)
        if agg_id:
            self._whale_refs[agg_id] = whale

    def _update_flow_minute_bucket(
        self,
        minute_ts: int,
        minute_iso: str,
        right: str,
        is_buy: bool,
        delta_premium: float,
    ) -> None:
        buckets = self._flow_minute_buckets
        if buckets and buckets[-1]["minute_ts"] == minute_ts:
            bucket = buckets[-1]
        elif not buckets or minute_ts > buckets[-1]["minute_ts"]:
            bucket = {
                "minute_ts": minute_ts,
                "ts_utc": minute_iso,
                "call_buy": 0.0,
                "call_sell": 0.0,
                "put_buy": 0.0,
                "put_sell": 0.0,
            }
            buckets.append(bucket)
        else:
            bucket = None
            insert_idx = 0
            for idx in range(len(buckets) - 1, -1, -1):
                cur_ts = buckets[idx]["minute_ts"]
                if cur_ts == minute_ts:
                    bucket = buckets[idx]
                    break
                if cur_ts < minute_ts:
                    insert_idx = idx + 1
                    break

            if bucket is None:
                maxlen = buckets.maxlen or MAX_BARS_1M
                if len(buckets) >= maxlen:
                    if insert_idx == 0:
                        return
                    buckets.popleft()
                    insert_idx -= 1
                bucket = {
                    "minute_ts": minute_ts,
                    "ts_utc": minute_iso,
                    "call_buy": 0.0,
                    "call_sell": 0.0,
                    "put_buy": 0.0,
                    "put_sell": 0.0,
                }
                buckets.insert(insert_idx, bucket)

        if right == "C":
            key = "call_buy" if is_buy else "call_sell"
        else:
            key = "put_buy" if is_buy else "put_sell"
        bucket[key] += delta_premium

    def _update_thrust_15m(
        self, minute_ts: int, strike_key: str, signed_notional: float
    ) -> None:
        buckets = self._thrust_15m_buckets
        latest_ts = max(minute_ts, buckets[-1][0]) if buckets else minute_ts
        cutoff = latest_ts - 15 * 60
        while buckets and buckets[0][0] <= cutoff:
            _, expired = buckets.popleft()
            for sk, val in expired.items():
                new_val = self._delta_thrust_15m.get(sk, 0.0) - val
                if abs(new_val) < 1e-6:
                    self._delta_thrust_15m.pop(sk, None)
                else:
                    self._delta_thrust_15m[sk] = new_val

        if minute_ts <= cutoff:
            return

        if buckets and buckets[-1][0] == minute_ts:
            bucket = buckets[-1][1]
        elif not buckets or minute_ts > buckets[-1][0]:
            bucket = {}
            buckets.append((minute_ts, bucket))
        else:
            bucket = None
            insert_idx = 0
            for idx in range(len(buckets) - 1, -1, -1):
                cur_ts, cur_bucket = buckets[idx]
                if cur_ts == minute_ts:
                    bucket = cur_bucket
                    break
                if cur_ts < minute_ts:
                    insert_idx = idx + 1
                    break
            if bucket is None:
                bucket = {}
                buckets.insert(insert_idx, (minute_ts, bucket))

        bucket[strike_key] = bucket.get(strike_key, 0.0) + signed_notional
        self._delta_thrust_15m[strike_key] = (
            self._delta_thrust_15m.get(strike_key, 0.0) + signed_notional
        )

    def _build_vwap_state(self, ticker: str) -> dict[str, Any]:
        acc = self._vwap_acc.get(ticker, [0.0, 0.0])
        spy_acc = self._vwap_acc.get("SPY", [0.0, 0.0])
        tk_vwap = (acc[0] / acc[1]) if acc[1] > 0.0 else None
        spy_vwap = (spy_acc[0] / spy_acc[1]) if spy_acc[1] > 0.0 else None
        spx_syn = (
            spy_vwap * self._spx_spy_ratio_ema
            if (spy_vwap is not None and self._spx_spy_ratio_ema is not None)
            else None
        )
        flow_vwap = (
            self._flow_sum_up / self._flow_sum_p if self._flow_sum_p > 0.0 else None
        )
        return {
            "sum_pv": acc[0],
            "sum_v": acc[1],
            "vwap": tk_vwap,
            "spy_sum_pv": spy_acc[0],
            "spy_sum_v": spy_acc[1],
            "spy_vwap": spy_vwap,
            "spx_spy_ratio_ema": self._spx_spy_ratio_ema,
            "spx_synthetic_vwap": spx_syn,
            "flow_sum_up": self._flow_sum_up,
            "flow_sum_p": self._flow_sum_p,
            "flow_vwap": flow_vwap,
        }

    def export_bootstrap(self, ticker: str = "SPX") -> dict[str, Any]:
        """Export a <2MB JSON-serializable warm-start payload for the requested ticker."""
        self._maybe_reset()
        norm_ticker = ticker.strip().upper() if ticker else "SPX"
        if not norm_ticker:
            norm_ticker = "SPX"

        is_spx = norm_ticker == "SPX"
        active_ids: dict[str, list[Any]] = {}
        if is_spx and self._flow_lru:
            cutoff = self._latest_flow_ts_epoch - self._active_export_sec
            for agg_id, (contracts, prem, ts_ep) in self._flow_lru.items():
                if ts_ep >= cutoff:
                    active_ids[agg_id] = [contracts, prem, ts_ep]

        return {
            "session_date": self._session_date,
            "ticker": norm_ticker,
            "last_seq": self._last_seq,
            "ts_utc": self._last_ts_utc or _utc_now_iso(),
            "bars_1m": list(self._bars_1m.get(norm_ticker, ())),
            "vwap_state": self._build_vwap_state(norm_ticker),
            "spx_vwap_1m": list(self._spx_vwap_1m) if is_spx else [],
            "flow_vwap_1m": list(self._flow_vwap_1m) if is_spx else [],
            "atm_iv_1m": list(self._atm_iv_1m) if is_spx else [],
            "dealer_gex_history": list(self._dealer_gex_history.get(norm_ticker, ())),
            "latest_heatmap": self._latest_heatmap.get(norm_ticker),
            "latest_chain_snapshot": self._latest_chain_snapshot.get(norm_ticker),
            "latest_darkpool_levels": dict(self._latest_darkpool_levels),
            "flow_ladder_0dte": (
                {k: dict(v) for k, v in self._flow_ladder_0dte.items()}
                if is_spx
                else {}
            ),
            "flow_minute_buckets": list(self._flow_minute_buckets) if is_spx else [],
            "delta_thrust_session": dict(self._delta_thrust_session) if is_spx else {},
            "delta_thrust_15m": dict(self._delta_thrust_15m) if is_spx else {},
            "recent_whales": list(self._recent_whales) if is_spx else [],
            "active_aggregate_ids": active_ids,
        }
