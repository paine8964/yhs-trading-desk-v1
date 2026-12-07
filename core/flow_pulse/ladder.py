"""Parameterized C净/P净 rolling curves, NET ASK-BUY BIAS, 0DTE strike ladder, delta thrust & whale tape."""

from __future__ import annotations

import math
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from core.engine.dedup import FlowAggregateDiffer
from core.engine.schemas import FlowMinuteBucket, StrikeLadderRow, WhalePrint, parse_utc_ts

ACTIVE_BUY_SIDES = frozenset({"at_ask", "above_ask", "above_mid"})
ACTIVE_SELL_SIDES = frozenset({"at_bid", "below_bid", "below_mid"})

_VALID_WHALE_FILTERS = frozenset({"all", "sweep", "large50k", "0dte", "package"})
_LARGE_WHALE_MIN_USD = 50_000.0
_THRUST_EPS = 1e-9


def _finite_float(val: Any) -> float | None:
    t = type(val)
    if t is float:
        return val if math.isfinite(val) else None
    if t is int:
        return float(val)
    if val is None or t is bool:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _non_negative_float(val: Any) -> float | None:
    num = _finite_float(val)
    if num is None or num < 0.0:
        return None
    return num


def _non_negative_int(val: Any) -> int | None:
    num = _finite_float(val)
    if num is None or num < 0.0:
        return None
    return int(num)


def _int_or_none(val: Any) -> int | None:
    num = _finite_float(val)
    if num is None:
        return None
    return int(num)


def _norm_strike(strike: float) -> float:
    return round(float(strike), 4)


_MIN_EP_CACHE: tuple[datetime, datetime, int] | None = None


def _minute_epoch(dt: datetime) -> int:
    global _MIN_EP_CACHE
    if type(dt) is datetime and dt.tzinfo is timezone.utc:
        c = _MIN_EP_CACHE
        if c is not None and c[0] <= dt < c[1]:
            return c[2]
        ep = (int(dt.timestamp()) // 60) * 60
        b_start = datetime.fromtimestamp(ep, tz=timezone.utc)
        _MIN_EP_CACHE = (b_start, b_start + timedelta(minutes=1), ep)
        return ep
    return (int(dt.timestamp()) // 60) * 60


def _validate_window_min(window_min: int | None) -> None:
    if window_min is None:
        return
    if isinstance(window_min, bool) or not isinstance(window_min, int) or window_min < 1:
        raise ValueError(f"window_min must be a positive integer or None, got {window_min!r}")


def _extract_event_ts(record: dict[str, Any]) -> datetime | None:
    for key in ("occurred_at", "bucket_end_at", "bucket_start_at", "_received_at"):
        raw = record.get(key)
        if raw is None or raw == "":
            continue
        if type(raw) is datetime and raw.tzinfo is timezone.utc:
            return raw
        try:
            return parse_utc_ts(raw)
        except ValueError:
            return None
    return None


def _resolve_strike_bounds(record: dict[str, Any]) -> tuple[float | None, float | None]:
    min_k = _finite_float(record.get("min_strike_usd"))
    max_k = _finite_float(record.get("max_strike_usd"))
    if min_k is None and max_k is None:
        single_k = _finite_float(record.get("strike_usd"))
        if single_k is not None:
            min_k = single_k
            max_k = single_k
    if min_k is not None and min_k <= 0.0:
        min_k = None
    if max_k is not None and max_k <= 0.0:
        max_k = None
    return min_k, max_k


def _resolve_single_strike(min_k: float | None, max_k: float | None) -> float | None:
    if min_k is None or max_k is None:
        return None
    if min_k == max_k or math.isclose(min_k, max_k, rel_tol=0.0, abs_tol=1e-6):
        return _norm_strike(min_k)
    return None


def _norm_right(raw: Any) -> str | None:
    if type(raw) is str and (raw == "C" or raw == "P"):
        return raw
    if raw is None:
        return None
    val = str(raw).strip().upper()
    return val if val in ("C", "P") else None


def _norm_side(raw: Any) -> str | None:
    if type(raw) is str and (raw in ACTIVE_BUY_SIDES or raw in ACTIVE_SELL_SIDES):
        return raw
    if raw is None:
        return None
    val = str(raw).strip().lower()
    return val or None


def _whale_from_dict(item: dict[str, Any], default_ticker: str, fallback_ts: Any) -> WhalePrint | None:
    raw_ts = item.get("occurred_at_utc") or item.get("occurred_at") or fallback_ts
    if raw_ts is None or raw_ts == "":
        return None
    try:
        dt = parse_utc_ts(raw_ts)
    except ValueError:
        return None

    kind = str(item.get("kind") or item.get("record_type") or "order").strip().lower()
    contracts = _non_negative_int(item.get("contracts"))
    premium = _non_negative_float(item.get("premium_usd"))
    if contracts is None or premium is None:
        return None

    explicit_strike = _finite_float(item.get("strike_usd"))
    if explicit_strike is not None and explicit_strike > 0.0:
        strike_usd: float | None = _norm_strike(explicit_strike)
    else:
        min_k, max_k = _resolve_strike_bounds(item)
        strike_usd = _resolve_single_strike(min_k, max_k)

    leg_count = _int_or_none(item.get("leg_count"))
    if leg_count is None or leg_count < 1:
        leg_count = 2 if kind == "package" else 1

    return WhalePrint(
        aggregate_id=str(item.get("aggregate_id") or "").strip(),
        occurred_at_utc=dt,
        ticker=str(item.get("ticker") or default_ticker or "SPX").strip().upper() or "SPX",
        kind=kind,
        contract_symbol=str(item.get("contract_symbol") or ""),
        right=_norm_right(item.get("right")),
        strike_usd=strike_usd,
        min_dte=_int_or_none(item.get("min_dte")),
        side=_norm_side(item.get("side")),
        contracts=contracts,
        premium_usd=premium,
        avg_fill_usd=_non_negative_float(item.get("avg_fill_usd")),
        underlying_price_usd=_finite_float(item.get("underlying_price_usd")),
        has_sweep=bool(item.get("has_sweep", False)),
        volume_greater_than_oi=bool(item.get("volume_greater_than_oi", False)),
        leg_count=leg_count,
    )


class SpxFlowLadderEngine:
    """Layer-1 stateful engine for SPX 0DTE flow ladder, rolling C/P net, delta thrust, and whales."""

    def __init__(
        self,
        whale_min_usd: float = 25_000.0,
        sweep_min_usd: float = 10_000.0,
        max_whales: int = 200,
        max_lru: int = 10_000,
    ) -> None:
        if isinstance(max_whales, bool) or not isinstance(max_whales, int) or max_whales <= 0:
            raise ValueError(f"max_whales must be a positive integer, got {max_whales!r}")
        self.whale_min_usd = float(whale_min_usd)
        self.sweep_min_usd = float(sweep_min_usd)
        self.max_whales = max_whales
        self._differ = FlowAggregateDiffer(max_size=max_lru)
        self._ladder: dict[float, StrikeLadderRow] = {}
        self._minute_buckets: dict[int, FlowMinuteBucket] = {}
        self._minute_thrust: dict[int, dict[float, float]] = {}
        self._session_thrust: dict[float, float] = {}
        self._hydrated_thrust_15m: dict[float, float] = {}
        self._hydrated_thrust_ts: int | None = None
        self._latest_minute_ts: int | None = None
        self._package_prem_usd: float = 0.0
        self._package_count: int = 0
        self._seen_package_ids: set[str] = set()
        self._whales: deque[WhalePrint] = deque(maxlen=self.max_whales)
        self._whale_ids: set[str] = set()

    def reset(self) -> None:
        """Clear all ladder, flow bucket, delta thrust, whale tape, and dedup state."""
        self._differ.clear()
        self._ladder.clear()
        self._minute_buckets.clear()
        self._minute_thrust.clear()
        self._session_thrust.clear()
        self._hydrated_thrust_15m.clear()
        self._hydrated_thrust_ts = None
        self._latest_minute_ts = None
        self._package_prem_usd = 0.0
        self._package_count = 0
        self._seen_package_ids.clear()
        self._whales.clear()
        self._whale_ids.clear()

    def hydrate(self, boot_payload: dict[str, Any]) -> None:
        """Seed engine state from a `RelayBootstrapCache.export_bootstrap('SPX')` payload."""
        self.reset()
        if not isinstance(boot_payload, dict):
            return

        default_ticker = str(boot_payload.get("ticker") or "SPX").strip().upper() or "SPX"
        fallback_ts = boot_payload.get("ts_utc")

        self._hydrate_ladder(boot_payload.get("flow_ladder_0dte"))
        self._hydrate_minute_buckets(boot_payload.get("flow_minute_buckets"))
        self._hydrate_thrust(
            boot_payload.get("delta_thrust_session"),
            boot_payload.get("delta_thrust_15m"),
            fallback_ts,
        )
        self._hydrate_whales(boot_payload.get("recent_whales"), default_ticker, fallback_ts)

        pkg_prem = _non_negative_float(boot_payload.get("package_prem_usd"))
        pkg_cnt = _non_negative_int(boot_payload.get("package_count"))
        if pkg_prem is not None:
            self._package_prem_usd = pkg_prem
        if pkg_cnt is not None:
            self._package_count = pkg_cnt

        active_ids = boot_payload.get("active_aggregate_ids")
        if isinstance(active_ids, dict):
            self._differ.hydrate(active_ids)

    def _hydrate_ladder(self, raw_ladder: Any) -> None:
        items = raw_ladder.values() if isinstance(raw_ladder, dict) else raw_ladder
        if not isinstance(items, (list, tuple)) and not isinstance(raw_ladder, dict):
            return
        for row in items:
            if not isinstance(row, dict):
                continue
            strike_val = _finite_float(
                row.get("strike") if row.get("strike") is not None else row.get("strike_usd")
            )
            if strike_val is None or strike_val <= 0.0:
                continue
            strike = _norm_strike(strike_val)
            self._ladder[strike] = StrikeLadderRow(
                strike=strike,
                call_prem_usd=_non_negative_float(row.get("call_prem_usd")) or 0.0,
                call_contracts=_non_negative_int(row.get("call_contracts")) or 0,
                call_buy_prem=_non_negative_float(
                    row.get("call_buy_prem")
                    if row.get("call_buy_prem") is not None
                    else row.get("call_buy_prem_usd")
                )
                or 0.0,
                call_sell_prem=_non_negative_float(
                    row.get("call_sell_prem")
                    if row.get("call_sell_prem") is not None
                    else row.get("call_sell_prem_usd")
                )
                or 0.0,
                put_prem_usd=_non_negative_float(row.get("put_prem_usd")) or 0.0,
                put_contracts=_non_negative_int(row.get("put_contracts")) or 0,
                put_buy_prem=_non_negative_float(
                    row.get("put_buy_prem")
                    if row.get("put_buy_prem") is not None
                    else row.get("put_buy_prem_usd")
                )
                or 0.0,
                put_sell_prem=_non_negative_float(
                    row.get("put_sell_prem")
                    if row.get("put_sell_prem") is not None
                    else row.get("put_sell_prem_usd")
                )
                or 0.0,
            )

    def _hydrate_minute_buckets(self, raw_buckets: Any) -> None:
        if not isinstance(raw_buckets, (list, tuple)):
            return
        for item in raw_buckets:
            if not isinstance(item, dict):
                continue
            minute_ep = _int_or_none(item.get("minute_ts"))
            if minute_ep is None:
                raw_ts = item.get("ts_utc") or item.get("minute_ts_utc") or item.get("time")
                if raw_ts is None:
                    continue
                try:
                    minute_ep = _minute_epoch(parse_utc_ts(raw_ts))
                except ValueError:
                    continue
            else:
                minute_ep = (minute_ep // 60) * 60

            dt_utc = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
            bucket = self._minute_buckets.get(minute_ep)
            if bucket is None:
                bucket = FlowMinuteBucket(minute_ts_utc=dt_utc)
                self._minute_buckets[minute_ep] = bucket
            bucket.call_buy += _non_negative_float(item.get("call_buy")) or 0.0
            bucket.call_sell += _non_negative_float(item.get("call_sell")) or 0.0
            bucket.put_buy += _non_negative_float(item.get("put_buy")) or 0.0
            bucket.put_sell += _non_negative_float(item.get("put_sell")) or 0.0
            if self._latest_minute_ts is None or minute_ep > self._latest_minute_ts:
                self._latest_minute_ts = minute_ep

    def _hydrate_thrust(
        self, raw_session: Any, raw_15m: Any, fallback_ts: Any
    ) -> None:
        if isinstance(raw_session, dict):
            for k, v in raw_session.items():
                strike_val = _finite_float(k)
                thrust_val = _finite_float(v)
                if strike_val is not None and strike_val > 0.0 and thrust_val is not None:
                    strike = _norm_strike(strike_val)
                    self._session_thrust[strike] = self._session_thrust.get(strike, 0.0) + thrust_val

        if isinstance(raw_15m, dict):
            for k, v in raw_15m.items():
                strike_val = _finite_float(k)
                thrust_val = _finite_float(v)
                if strike_val is not None and strike_val > 0.0 and thrust_val is not None:
                    strike = _norm_strike(strike_val)
                    self._hydrated_thrust_15m[strike] = (
                        self._hydrated_thrust_15m.get(strike, 0.0) + thrust_val
                    )

        if self._latest_minute_ts is not None:
            self._hydrated_thrust_ts = self._latest_minute_ts
        elif fallback_ts:
            try:
                self._hydrated_thrust_ts = _minute_epoch(parse_utc_ts(fallback_ts))
            except ValueError:
                self._hydrated_thrust_ts = None

    def _hydrate_whales(
        self, raw_whales: Any, default_ticker: str, fallback_ts: Any
    ) -> None:
        if not isinstance(raw_whales, (list, tuple)):
            return
        for item in raw_whales:
            if not isinstance(item, dict):
                continue
            whale = _whale_from_dict(item, default_ticker, fallback_ts)
            if whale is not None:
                self._upsert_whale(whale)

    def _upsert_whale(self, whale: WhalePrint) -> None:
        agg_id = whale.aggregate_id
        if agg_id and agg_id in self._whale_ids:
            for idx, existing in enumerate(self._whales):
                if existing.aggregate_id == agg_id:
                    self._whales[idx] = whale
                    return
            self._whale_ids.discard(agg_id)
        if len(self._whales) == self.max_whales:
            evicted = self._whales[0]
            if evicted.aggregate_id:
                self._whale_ids.discard(evicted.aggregate_id)
        self._whales.append(whale)
        if agg_id:
            self._whale_ids.add(agg_id)

    def on_flow(
        self,
        record: dict[str, Any],
        delta_lookup: Callable[[float, str, float], float] | None = None,
    ) -> WhalePrint | None:
        """Ingest one option flow event (live WS or replay) idempotently via FlowAggregateDiffer."""
        if not isinstance(record, dict):
            return None

        raw_ticker = record.get("ticker")
        if raw_ticker == "SPX" or raw_ticker is None:
            ticker = "SPX"
        else:
            ticker = str(raw_ticker).strip().upper()
            if not ticker:
                ticker = "SPX"
        if ticker != "SPX":
            return None

        contracts = _non_negative_int(record.get("contracts"))
        premium_usd = _non_negative_float(record.get("premium_usd"))
        if contracts is None or premium_usd is None:
            return None

        dt = _extract_event_ts(record)
        if dt is None:
            return None
        ts_epoch = dt.timestamp()
        minute_ep = _minute_epoch(dt)

        agg_id = str(record.get("aggregate_id") or "").strip()
        if agg_id:
            delta_contracts, delta_premium = self._differ.diff(
                agg_id, contracts, premium_usd, ts_epoch
            )
        else:
            delta_contracts, delta_premium = contracts, premium_usd

        if delta_contracts == 0 and delta_premium == 0.0:
            return None

        if self._latest_minute_ts is None or minute_ep > self._latest_minute_ts:
            self._latest_minute_ts = minute_ep

        kind = str(record.get("kind") or record.get("record_type") or "order").strip().lower()
        min_dte = _int_or_none(record.get("min_dte"))
        right = _norm_right(record.get("right"))
        side = _norm_side(record.get("side"))
        min_k, max_k = _resolve_strike_bounds(record)
        single_strike = _resolve_single_strike(min_k, max_k)
        spot = _finite_float(record.get("underlying_price_usd"))
        if spot is not None and spot <= 0.0:
            spot = None

        if kind == "package":
            self._package_prem_usd += delta_premium
            if not agg_id or agg_id not in self._seen_package_ids:
                self._package_count += 1
                if agg_id:
                    self._seen_package_ids.add(agg_id)
        elif kind == "order" and min_dte == 0 and single_strike is not None and right is not None:
            self._apply_single_leg_0dte(
                strike=single_strike,
                right=right,
                side=side,
                minute_ep=minute_ep,
                delta_contracts=delta_contracts,
                delta_premium=delta_premium,
                spot=spot,
                delta_lookup=delta_lookup,
            )

        has_sweep = bool(record.get("has_sweep", False))
        qualifies_whale = premium_usd >= self.whale_min_usd or (
            has_sweep and premium_usd >= self.sweep_min_usd
        )
        if not qualifies_whale:
            return None

        leg_count = _int_or_none(record.get("leg_count"))
        if leg_count is None or leg_count < 1:
            leg_count = 2 if kind == "package" else 1

        whale = WhalePrint(
            aggregate_id=agg_id,
            occurred_at_utc=dt,
            ticker=ticker,
            kind=kind,
            contract_symbol=str(record.get("contract_symbol") or ""),
            right=right,
            strike_usd=single_strike,
            min_dte=min_dte,
            side=side,
            contracts=contracts,
            premium_usd=premium_usd,
            avg_fill_usd=_non_negative_float(record.get("avg_fill_usd")),
            underlying_price_usd=spot,
            has_sweep=has_sweep,
            volume_greater_than_oi=bool(record.get("volume_greater_than_oi", False)),
            leg_count=leg_count,
        )
        self._upsert_whale(whale)
        return whale

    def _apply_single_leg_0dte(
        self,
        strike: float,
        right: str,
        side: str | None,
        minute_ep: int,
        delta_contracts: int,
        delta_premium: float,
        spot: float | None,
        delta_lookup: Callable[[float, str, float], float] | None,
    ) -> None:
        is_buy = side in ACTIVE_BUY_SIDES if side is not None else False
        is_sell = side in ACTIVE_SELL_SIDES if side is not None else False

        row = self._ladder.get(strike)
        if row is None:
            row = StrikeLadderRow(strike=strike)
            self._ladder[strike] = row

        if right == "C":
            row.call_contracts += delta_contracts
            row.call_prem_usd += delta_premium
            if is_buy:
                row.call_buy_prem += delta_premium
            elif is_sell:
                row.call_sell_prem += delta_premium
        else:
            row.put_contracts += delta_contracts
            row.put_prem_usd += delta_premium
            if is_buy:
                row.put_buy_prem += delta_premium
            elif is_sell:
                row.put_sell_prem += delta_premium

        if is_buy or is_sell:
            bucket = self._minute_buckets.get(minute_ep)
            if bucket is None:
                bucket = FlowMinuteBucket(
                    minute_ts_utc=datetime.fromtimestamp(minute_ep, tz=timezone.utc)
                )
                self._minute_buckets[minute_ep] = bucket
            if right == "C":
                if is_buy:
                    bucket.call_buy += delta_premium
                else:
                    bucket.call_sell += delta_premium
            else:
                if is_buy:
                    bucket.put_buy += delta_premium
                else:
                    bucket.put_sell += delta_premium

        dir_sign = 0
        if (right == "C" and is_buy) or (right == "P" and is_sell):
            dir_sign = 1
        elif (right == "P" and is_buy) or (right == "C" and is_sell):
            dir_sign = -1

        if dir_sign != 0 and delta_contracts > 0 and spot is not None and delta_lookup is not None:
            opt_delta = _finite_float(delta_lookup(strike, right, spot))
            if opt_delta is not None and abs(opt_delta) > 0.0:
                signed_notional = dir_sign * delta_contracts * 100.0 * abs(opt_delta) * spot
                self._session_thrust[strike] = (
                    self._session_thrust.get(strike, 0.0) + signed_notional
                )
                m_map = self._minute_thrust.get(minute_ep)
                if m_map is None:
                    m_map = {}
                    self._minute_thrust[minute_ep] = m_map
                m_map[strike] = m_map.get(strike, 0.0) + signed_notional

    def get_cp_net_series(self, window_min: int | None = 10) -> dict[str, Any]:
        """Compute rolling C净/P净 curves (over `window_min` or full day) and cumulative NET ASK-BUY BIAS."""
        _validate_window_min(window_min)
        if not self._minute_buckets:
            return {
                "window_min": window_min,
                "series": [],
                "latest": {
                    "c_net": 0.0,
                    "p_net": 0.0,
                    "diff": 0.0,
                    "net_bias": 0.0,
                    "bar_net": 0.0,
                },
            }

        series: list[dict[str, Any]] = []
        win_q: deque[tuple[int, float, float]] = deque()
        win_c_net = 0.0
        win_p_net = 0.0
        cum_net_bias = 0.0

        for minute_ep in sorted(self._minute_buckets):
            b = self._minute_buckets[minute_ep]
            c_bar = b.call_buy - b.call_sell
            p_bar = b.put_buy - b.put_sell
            bar_net = c_bar - p_bar
            cum_net_bias += bar_net

            win_q.append((minute_ep, c_bar, p_bar))
            win_c_net += c_bar
            win_p_net += p_bar

            if window_min is not None:
                cutoff = minute_ep - (window_min - 1) * 60
                while win_q and win_q[0][0] < cutoff:
                    _, old_c, old_p = win_q.popleft()
                    win_c_net -= old_c
                    win_p_net -= old_p

            series.append(
                {
                    "time": minute_ep,
                    "c_net": win_c_net,
                    "p_net": win_p_net,
                    "diff": win_c_net - win_p_net,
                    "net_bias": cum_net_bias,
                    "bar_net": bar_net,
                }
            )

        last = series[-1]
        return {
            "window_min": window_min,
            "series": series,
            "latest": {
                "c_net": last["c_net"],
                "p_net": last["p_net"],
                "diff": last["diff"],
                "net_bias": last["net_bias"],
                "bar_net": last["bar_net"],
            },
        }

    def get_strike_ladder(
        self, spot: float | None = None, window_strikes: int = 24
    ) -> dict[str, Any]:
        """Return 0DTE strike ladder sorted descending by strike, optionally sliced around `spot`."""
        if (
            isinstance(window_strikes, bool)
            or not isinstance(window_strikes, int)
            or window_strikes < 1
        ):
            raise ValueError(
                f"window_strikes must be a positive integer, got {window_strikes!r}"
            )

        sorted_rows = sorted(self._ladder.values(), key=lambda r: r.strike, reverse=True)
        totals = {
            "call_prem_usd": sum(r.call_prem_usd for r in sorted_rows),
            "call_contracts": sum(r.call_contracts for r in sorted_rows),
            "put_prem_usd": sum(r.put_prem_usd for r in sorted_rows),
            "put_contracts": sum(r.put_contracts for r in sorted_rows),
            "package_prem_usd": self._package_prem_usd,
            "package_count": self._package_count,
        }

        spot_val = _finite_float(spot)
        if spot_val is not None and spot_val > 0.0 and len(sorted_rows) > window_strikes:
            center = min(
                range(len(sorted_rows)),
                key=lambda i: abs(sorted_rows[i].strike - spot_val),
            )
            half = window_strikes // 2
            start = max(0, center - half)
            end = start + window_strikes
            if end > len(sorted_rows):
                end = len(sorted_rows)
                start = max(0, end - window_strikes)
            selected = sorted_rows[start:end]
        else:
            selected = sorted_rows

        return {
            "totals": totals,
            "rows": [
                {
                    "strike": r.strike,
                    "call_prem_usd": r.call_prem_usd,
                    "call_contracts": r.call_contracts,
                    "call_buy_pct": r.call_buy_pct,
                    "put_prem_usd": r.put_prem_usd,
                    "put_contracts": r.put_contracts,
                    "put_buy_pct": r.put_buy_pct,
                }
                for r in selected
            ],
        }

    def get_delta_thrust_profile(self, window_min: int | None = None) -> dict[float, float]:
        """Return signed net delta-thrust notional ($) per strike over the session or rolling window."""
        _validate_window_min(window_min)
        if window_min is None:
            return {k: v for k, v in self._session_thrust.items() if abs(v) > _THRUST_EPS}

        latest_ts = self._latest_minute_ts
        if self._minute_thrust:
            max_thrust_ts = max(self._minute_thrust)
            latest_ts = max_thrust_ts if latest_ts is None else max(latest_ts, max_thrust_ts)

        acc: dict[float, float] = {}
        if latest_ts is not None:
            cutoff = latest_ts - (window_min - 1) * 60
            for m_ts, strike_map in self._minute_thrust.items():
                if cutoff <= m_ts <= latest_ts:
                    for strike, val in strike_map.items():
                        acc[strike] = acc.get(strike, 0.0) + val

        if window_min == 15 and self._hydrated_thrust_15m:
            within_15m = (
                latest_ts is None
                or self._hydrated_thrust_ts is None
                or (latest_ts - self._hydrated_thrust_ts) < 15 * 60
            )
            if within_15m:
                for strike, val in self._hydrated_thrust_15m.items():
                    acc[strike] = acc.get(strike, 0.0) + val

        return {k: v for k, v in acc.items() if abs(v) > _THRUST_EPS}

    def get_whales(self, filter_mode: str = "all") -> list[WhalePrint]:
        """Return qualifying whale prints (newest first) filtered by `filter_mode`."""
        if filter_mode not in _VALID_WHALE_FILTERS:
            raise ValueError(
                f"Unsupported filter_mode {filter_mode!r}; expected one of {sorted(_VALID_WHALE_FILTERS)}"
            )

        ordered = sorted(reversed(self._whales), key=lambda w: w.occurred_at_utc, reverse=True)
        if filter_mode == "all":
            return ordered
        if filter_mode == "sweep":
            return [w for w in ordered if w.has_sweep]
        if filter_mode == "large50k":
            return [w for w in ordered if w.premium_usd >= _LARGE_WHALE_MIN_USD]
        if filter_mode == "0dte":
            return [w for w in ordered if w.min_dte == 0]
        return [w for w in ordered if w.kind == "package"]
