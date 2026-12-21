"""Layer-2 CoreEngine orchestrator coordinating Layer-1 plugins, CausalClock, and seq cutover."""

from __future__ import annotations

import math
import threading
from collections import deque
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Callable

from core.darkpool.levels import DarkPoolLevelsEngine
from core.engine.clock import ET_ZONE, CausalClock
from core.engine.dedup import FlowAggregateDiffer
from core.engine.registry import PluginRegistry
from core.engine.schemas import (
    ChainGeneration,
    DealerGexNode,
    DealerGexSnapshot,
    DealerHeatmapCell,
    DealerHeatmapSnapshot,
    EventEnvelope,
    OhlcBar,
    OptionContract,
    SignalEvent,
    parse_utc_ts,
    to_dict,
)
from core.flow_pulse.ladder import SpxFlowLadderEngine
from core.greek_surface import GreekSurfaceEngine, VolSurfaceInput
from core.market_bars.aggregator import MultiTfBarAggregator
from core.market_bars.vwap import SpxVwapCalculator
from core.options_math.bsm import bsm_greeks, estimate_forward_and_atm_iv, tau_years_act365
from core.options_math.expected_move import ExpectedMoveTracker
from core.options_math.gex import GexFusionEngine
from core.options_math.spatial_field import SpatialFieldEngine

DEFAULT_ATM_IV = 0.25
MIN_FLOW_VWAP_PREM_USD = 1000.0
MAX_SIGNAL_EVENTS = 200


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


def _finite_pos(val: Any) -> float | None:
    t = type(val)
    if t is float:
        return val if (val > 0.0 and math.isfinite(val)) else None
    if t is int:
        return float(val) if val > 0 else None
    num = _finite_float(val)
    return num if num is not None and num > 0.0 else None


def _nonneg_int_or_none(val: Any) -> int | None:
    num = _finite_float(val)
    if num is None or num < 0.0:
        return None
    return int(num)


def _int_or_none(val: Any) -> int | None:
    num = _finite_float(val)
    return int(num) if num is not None else None


def _safe_parse_ts(val: Any) -> datetime | None:
    if val is None or val == "":
        return None
    if type(val) is datetime:
        if val.tzinfo is timezone.utc:
            return val
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
    if isinstance(val, datetime):
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
    try:
        return parse_utc_ts(val)
    except ValueError:
        return None


def _parse_date(val: Any, fallback_dt: datetime) -> date:
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, str) and val.strip():
        try:
            return date.fromisoformat(val.strip()[:10])
        except ValueError:
            pass
    return fallback_dt.astimezone(ET_ZONE).date()


def _seconds_to_rth_close_at(ts_utc: datetime) -> float:
    et = ts_utc.astimezone(ET_ZONE)
    if et.weekday() >= 5:
        return 0.0
    close_dt = et.replace(hour=16, minute=0, second=0, microsecond=0)
    return max(0.0, (close_dt - et).total_seconds())


def _iso_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    norm = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return norm.isoformat().replace("+00:00", "Z")


def _epoch_ms(dt: datetime | None) -> int | None:
    if dt is None:
        return None
    return int(round(dt.timestamp() * 1000))


def _validate_positive_int(val: Any, name: str, allow_none: bool = False) -> int | None:
    if val is None and allow_none:
        return None
    if isinstance(val, bool) or not isinstance(val, int) or val < 1:
        raise ValueError(f"{name} must be a positive integer, got {val!r}")
    return val


class _GexWallsPlugin:
    plugin_id = "gex_walls"

    def __init__(self, gex: GexFusionEngine) -> None:
        self._gex = gex

    def reset(self) -> None:
        self._gex.reset()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        state = self._gex.latest(norm)
        if state is None:
            return {
                "ticker": norm,
                "as_of_utc": None,
                "spot_usd": None,
                "total_gex_usd": None,
                "call_wall": None,
                "put_wall": None,
                "king_strike": None,
                "gamma_flip": None,
                "walls_repaired": False,
                "top_nodes": [],
            }
        return {
            "ticker": state.ticker,
            "as_of_utc": _iso_utc(state.as_of_utc),
            "spot_usd": state.spot_usd,
            "total_gex_usd": state.total_gex_usd,
            "call_wall": state.call_wall,
            "put_wall": state.put_wall,
            "king_strike": state.king_strike,
            "gamma_flip": state.gamma_flip,
            "walls_repaired": state.walls_repaired,
            "top_nodes": [to_dict(n) for n in state.top_nodes],
        }


class _EmBandsPlugin:
    plugin_id = "em_bands"

    def __init__(self, get_tracker: Callable[[str], ExpectedMoveTracker | None], reset_cb: Callable[[], None]) -> None:
        self._get_tracker = get_tracker
        self._reset_cb = reset_cb

    def reset(self) -> None:
        self._reset_cb()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        tracker = self._get_tracker(norm)
        if tracker is None:
            return {"series": [], "latest": None}
        series = tracker.get_series()
        return {"series": series, "latest": dict(series[-1]) if series else None}


class _VwapPlugin:
    plugin_id = "vwap"

    def __init__(self, vwap: SpxVwapCalculator) -> None:
        self._vwap = vwap

    def reset(self) -> None:
        self._vwap.reset()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        ratio = self._vwap.latest_spx_spy_ratio()
        if norm == "SPX":
            spx_series = self._vwap.get_vwap_series("SPX")
            flow_series = self._vwap.get_flow_vwap_series()
            latest_spx = self._vwap.latest_spx_vwap()
            latest_flow = flow_series[-1]["value"] if flow_series else None
            return {
                "ticker": norm,
                "spx_vwap": spx_series,
                "flow_vwap": flow_series,
                "native_vwap": spx_series,
                "series": spx_series,
                "latest_spx_vwap": latest_spx,
                "latest_flow_vwap": latest_flow,
                "latest_vwap": latest_spx,
                "spx_spy_ratio": ratio,
            }

        native_series = self._vwap.get_vwap_series(norm)
        latest_native = native_series[-1]["value"] if native_series else None
        return {
            "ticker": norm,
            "spx_vwap": [],
            "flow_vwap": [],
            "native_vwap": native_series,
            "series": native_series,
            "latest_spx_vwap": None,
            "latest_flow_vwap": None,
            "latest_vwap": latest_native,
            "spx_spy_ratio": ratio,
        }


class _CpNetFlowPlugin:
    plugin_id = "cp_net_flow"

    def __init__(self, flow_ladder: SpxFlowLadderEngine) -> None:
        self._flow = flow_ladder

    def reset(self) -> None:
        self._flow.reset()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        win_min = params.get("flow_win_min", 10)
        if norm != "SPX":
            return {
                "window_min": win_min,
                "series": [],
                "latest": {
                    "c_net": 0.0,
                    "p_net": 0.0,
                    "diff": 0.0,
                    "net_bias": 0.0,
                    "bar_net": 0.0,
                },
            }
        return self._flow.get_cp_net_series(window_min=win_min)


class _RightProfilePlugin:
    plugin_id = "right_profile"

    def __init__(
        self,
        gex: GexFusionEngine,
        flow_ladder: SpxFlowLadderEngine,
        greek_surface: GreekSurfaceEngine | None = None,
    ) -> None:
        self._gex = gex
        self._flow = flow_ladder
        self._greek_surface = greek_surface

    def reset(self) -> None:
        # GexFusionEngine & SpxFlowLadderEngine resets are already owned by dedicated plugins.
        pass

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        delta_win_min = params.get("delta_win_min")
        gex_state = self._gex.latest(norm)
        dealer = dict(gex_state.dealer_profile) if gex_state else {}
        if norm == "SPX" and self._greek_surface is not None:
            live_dealer = self._greek_surface.get_live_dealer_profile(
                norm, slot=str(params.get("greek_slot") or "0dte")
            )
            if live_dealer:
                dealer = live_dealer
        standard_oi = dict(gex_state.standard_oi_profile) if gex_state else {}
        divergent = list(gex_state.divergent_strikes) if gex_state else []
        delta_thrust = (
            self._flow.get_delta_thrust_profile(window_min=delta_win_min)
            if norm == "SPX"
            else {}
        )
        return {
            "delta_win_min": delta_win_min,
            "dealer": dealer,
            "standard_oi": standard_oi,
            "delta_thrust": delta_thrust,
            "divergent_strikes": divergent,
        }


class _DarkPoolPlugin:
    plugin_id = "darkpool_levels"

    def __init__(self, darkpool: DarkPoolLevelsEngine) -> None:
        self._darkpool = darkpool

    def reset(self) -> None:
        self._darkpool.reset()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        spot = params.get("spot")
        ratio = params.get("spx_spy_ratio")
        levels = self._darkpool.get_levels(norm, spot=spot, spx_spy_ratio=ratio)
        return {
            "ticker": norm,
            "source_ticker": "SPY" if norm == "SPX" else norm,
            "spx_spy_ratio": ratio,
            "levels": levels,
        }


class _SpatialFieldPlugin:
    plugin_id = "spatial_field"

    def __init__(
        self,
        spatial_field: SpatialFieldEngine,
        get_darkpool_levels_cb: Callable[
            [str, float | None, float | None], list[dict[str, Any]]
        ],
    ) -> None:
        self._spatial_field = spatial_field
        self._get_darkpool_levels = get_darkpool_levels_cb

    def reset(self) -> None:
        self._spatial_field.reset()

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        norm = ticker.strip().upper() or "SPX"
        spot = params.get("spot")
        ratio = params.get("spx_spy_ratio")
        levels = self._get_darkpool_levels(norm, spot, ratio)
        return self._spatial_field.snapshot(norm, darkpool_levels=levels)


class CoreEngine:
    """Thread-safe causal analytics runtime decoupling Live/Replay feeds from Layer-1 plugins."""

    _SHADOW_SIDECAR_CHANNELS: frozenset[str] = frozenset(
        {
            "option_quotes_batch",
            "chain_snapshot_multiplane",
            "flow_gapfill",
            "macro_ref",
            "flow_shadow",
        }
    )

    def __init__(
        self,
        *,
        spatial_track_mode: str = "auto",
        enable_spatial_field_overlay: bool = False,
        enable_flow_ladder: bool = True,
        enable_greek_surface: bool = True,
        include_skew_micro: bool = False,
        skew_config: Any = None,
    ) -> None:
        self._lock = threading.RLock()
        self._enable_flow_ladder = bool(enable_flow_ladder)
        self._include_skew_micro = bool(include_skew_micro)
        self._skew_config = skew_config
        self.skew_micro: Any = None
        self.clock = CausalClock()
        self.bars = MultiTfBarAggregator()
        self.vwap = SpxVwapCalculator()
        self.gex = GexFusionEngine()
        self.flow_ladder = SpxFlowLadderEngine()
        self.darkpool = DarkPoolLevelsEngine()
        self.spatial_field = SpatialFieldEngine(track_mode=spatial_track_mode)
        self.greek_surface = GreekSurfaceEngine()
        self._em_trackers: dict[str, ExpectedMoveTracker] = {}
        self._flow_vwap_differ = FlowAggregateDiffer(max_size=10_000)
        self._greek_flow_differ = FlowAggregateDiffer(max_size=10_000)

        self.registry = PluginRegistry()
        self.registry.register(_GexWallsPlugin(self.gex))
        self.registry.register(
            _EmBandsPlugin(
                lambda tk: self._em_trackers.get(tk),
                self._em_trackers.clear,
            )
        )
        self.registry.register(_VwapPlugin(self.vwap))
        self.registry.register(_CpNetFlowPlugin(self.flow_ladder))
        self.registry.register(_RightProfilePlugin(self.gex, self.flow_ladder, self.greek_surface))
        self.registry.register(_DarkPoolPlugin(self.darkpool))
        if enable_spatial_field_overlay:
            self.registry.register(
                _SpatialFieldPlugin(
                    self.spatial_field,
                    lambda tk, sp, ratio: self.darkpool.get_levels(
                        tk, spot=sp, spx_spy_ratio=ratio
                    ),
                )
            )

        self._events: deque[SignalEvent] = deque(maxlen=MAX_SIGNAL_EVENTS)
        self.last_applied_seq: int = 0
        self._last_spot: dict[str, float] = {}
        self._open_0930: dict[str, tuple[date, float]] = {}
        self._open_0930_recorded: set[str] = set()
        self._spx_delta_cache: dict[tuple[float, str], float] = {}
        self._latest_atm_iv: dict[str, float] = {}
        self._rth_0930_bounds_cache: tuple[datetime, datetime, datetime | None, datetime | None, date] | None = None
        self._flow_event_ts: datetime | None = None
        self._flow_bsm_ctx: tuple[datetime, datetime, float, float] | None = None
        self._flow_bsm_cache: dict[tuple[float, float, str], float] = {}
        self._flow_gamma_cache: dict[tuple[float, float], float] = {}
        self._defer_greek_surface: bool = not bool(enable_greek_surface)

    def reset(self) -> None:
        """Reset all clocks, Layer-1 engines, plugin states, and caches."""
        with self._lock:
            self.clock.reset()
            self.bars.reset()
            self.registry.reset_all()
            self.spatial_field.reset()
            self.greek_surface.reset()
            self._flow_vwap_differ.clear()
            self._greek_flow_differ.clear()
            self._events.clear()
            self.last_applied_seq = 0
            self._last_spot.clear()
            self._open_0930.clear()
            self._open_0930_recorded.clear()
            self._spx_delta_cache.clear()
            self._latest_atm_iv.clear()
            self._rth_0930_bounds_cache = None
            self._flow_event_ts = None
            self._flow_bsm_ctx = None
            self._flow_bsm_cache.clear()
            self._flow_gamma_cache.clear()

    def _get_em_tracker(self, norm_ticker: str) -> ExpectedMoveTracker:
        tracker = self._em_trackers.get(norm_ticker)
        if tracker is None:
            tracker = ExpectedMoveTracker()
            self._em_trackers[norm_ticker] = tracker
        return tracker

    def _rth_0930_minute_window(
        self, dt_utc: datetime
    ) -> tuple[datetime, datetime, datetime | None, datetime | None, date]:
        """Return UTC bounds (day_start, day_end, open_0930_start, open_0930_end, et_date)."""
        if dt_utc.tzinfo is None:
            dt_utc = dt_utc.replace(tzinfo=timezone.utc)
        elif dt_utc.tzinfo is not timezone.utc:
            dt_utc = dt_utc.astimezone(timezone.utc)
        cache = self._rth_0930_bounds_cache
        if cache is not None and cache[0] <= dt_utc < cache[1]:
            return cache
        dt_et = dt_utc.astimezone(ET_ZONE)
        et_date = dt_et.date()
        day_start_et = dt_et.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end_et = day_start_et + timedelta(days=1)
        if dt_et.weekday() < 5:
            open_start_utc: datetime | None = day_start_et.replace(
                hour=9, minute=30
            ).astimezone(timezone.utc)
            open_end_utc: datetime | None = open_start_utc + timedelta(minutes=1)
        else:
            open_start_utc = None
            open_end_utc = None
        if cache is None or cache[4] != et_date:
            self._open_0930_recorded.clear()
        bounds = (
            day_start_et.astimezone(timezone.utc),
            day_end_et.astimezone(timezone.utc),
            open_start_utc,
            open_end_utc,
            et_date,
        )
        self._rth_0930_bounds_cache = bounds
        return bounds

    def _record_open_0930(
        self, norm_ticker: str, dt_utc: datetime, open_px: float, *, overwrite: bool = False
    ) -> None:
        if dt_utc.tzinfo is None:
            dt_utc = dt_utc.replace(tzinfo=timezone.utc)
        elif dt_utc.tzinfo is not timezone.utc:
            dt_utc = dt_utc.astimezone(timezone.utc)
        cache = self._rth_0930_bounds_cache
        if not overwrite and norm_ticker in self._open_0930_recorded:
            if cache is not None and cache[0] <= dt_utc < cache[1]:
                return
        if cache is None or not (cache[0] <= dt_utc < cache[1]):
            cache = self._rth_0930_minute_window(dt_utc)
        open_start_utc = cache[2]
        open_end_utc = cache[3]
        if open_start_utc is None or open_end_utc is None:
            return
        if not (open_start_utc <= dt_utc < open_end_utc):
            return
        et_date = cache[4]
        if not overwrite:
            existing = self._open_0930.get(norm_ticker)
            if existing is not None and existing[0] == et_date:
                self._open_0930_recorded.add(norm_ticker)
                return
        self._open_0930[norm_ticker] = (et_date, float(open_px))
        self._open_0930_recorded.add(norm_ticker)

    def _get_open_0930(self, norm_ticker: str) -> float | None:
        entry = self._open_0930.get(norm_ticker)
        if entry is None:
            return None
        now_et = self.clock.now_et()
        if now_et is not None and entry[0] != now_et.date():
            return None
        return entry[1]

    def seed_bars_1m(self, ticker: str, bars: list[OhlcBar]) -> None:
        """Seed pre-WS or bootstrap 1m bars and advance causal clock/09:30 open cleanly."""
        norm_ticker = ticker.strip().upper() if ticker else ""
        if not norm_ticker or not bars:
            return
        with self._lock:
            self.bars.seed_bars_1m(norm_ticker, bars)
            valid_bars = [
                b for b in bars if _finite_pos(b.open) and _finite_pos(b.close)
            ]
            if not valid_bars:
                return
            valid_bars.sort(key=lambda b: b.bar_start_utc)
            for b in valid_bars:
                self._record_open_0930(
                    norm_ticker, b.bar_start_utc, float(b.open), overwrite=True
                )
            latest_bar = valid_bars[-1]
            self._last_spot[norm_ticker] = float(latest_bar.close)
            self.clock.advance(latest_bar.bar_start_utc)
            self.spatial_field.on_index_tick(
                norm_ticker, latest_bar.bar_start_utc, float(latest_bar.close)
            )
            if norm_ticker == "SPX" and not self._defer_greek_surface:
                self.greek_surface.on_spot_tick(
                    norm_ticker, latest_bar.bar_start_utc, float(latest_bar.close)
                )

    def hydrate_from_bootstrap(
        self, boot: dict[str, Any], *, defer_greek_surface: bool = False
    ) -> None:
        """Warm-start CoreEngine from Dell `GET /bootstrap/{ticker}` payload with seq cutover."""
        with self._lock:
            saved_gs = None
            boot_tk = "SPX"
            if isinstance(boot, dict):
                raw_b_date = boot.get("session_date")
                boot_tk = str(boot.get("ticker") or "SPX").strip().upper() or "SPX"
                cur_gs_date = self.greek_surface.session_date_et(boot_tk)
                if (
                    isinstance(raw_b_date, str)
                    and cur_gs_date is not None
                    and cur_gs_date.isoformat() == raw_b_date.strip()
                ):
                    saved_gs = self.greek_surface._tickers.get(boot_tk)

            self.reset()
            if saved_gs is not None:
                self.greek_surface._tickers[boot_tk] = saved_gs
            if not isinstance(boot, dict):
                return

            prev_defer = self._defer_greek_surface
            self._defer_greek_surface = bool(defer_greek_surface or (saved_gs is not None))
            try:
                boot_ticker = str(boot.get("ticker") or "SPX").strip().upper() or "SPX"
                self.last_applied_seq = max(0, _nonneg_int_or_none(boot.get("last_seq")) or 0)

                boot_ts = _safe_parse_ts(boot.get("ts_utc"))
                if boot_ts is not None:
                    self.clock.advance(boot_ts)

                bars_by_ticker = self._parse_bootstrap_bars(boot.get("bars_1m"), boot_ticker)
                for tk, bar_list in bars_by_ticker.items():
                    self.seed_bars_1m(tk, bar_list)
                # Ensure boot_ts clock isn't behind bar_start if boot_ts was provided
                if boot_ts is not None:
                    self.clock.advance(boot_ts)

                vwap_state = boot.get("vwap_state")
                if isinstance(vwap_state, dict) or boot.get("spx_vwap_1m") or boot.get("flow_vwap_1m"):
                    self.vwap.hydrate(
                        vwap_state if isinstance(vwap_state, dict) else {},
                        boot.get("spx_vwap_1m") or [],
                        boot.get("flow_vwap_1m") or [],
                        ticker=boot_ticker,
                    )

                atm_iv_1m = boot.get("atm_iv_1m") or []
                if isinstance(atm_iv_1m, list) and atm_iv_1m:
                    raw_bars_for_em = boot.get("bars_1m")
                    if isinstance(raw_bars_for_em, dict):
                        raw_bars_for_em = raw_bars_for_em.get(boot_ticker, [])
                    self._get_em_tracker(boot_ticker).hydrate(
                        atm_iv_1m,
                        self._get_open_0930(boot_ticker),
                        bars_1m=raw_bars_for_em if isinstance(raw_bars_for_em, list) else None,
                    )
                    last_iv = _finite_pos(
                        atm_iv_1m[-1].get("value")
                        if isinstance(atm_iv_1m[-1], dict)
                        else None
                    )
                    if last_iv is not None:
                        self._latest_atm_iv[boot_ticker] = last_iv

                fallback_ts = boot_ts or self.clock.now_utc() or datetime(1970, 1, 1, tzinfo=timezone.utc)
                latest_chain = boot.get("latest_chain_snapshot")
                if isinstance(latest_chain, dict) and latest_chain:
                    chain_ts = _extract_channel_ts("chain_snapshot", fallback_ts, latest_chain)
                    self._handle_chain(boot_ticker, latest_chain, chain_ts, update_em=False)

                latest_hm = boot.get("latest_heatmap")
                if isinstance(latest_hm, dict) and latest_hm:
                    hm_ts = _extract_channel_ts("dealer_heatmap", fallback_ts, latest_hm)
                    self._handle_dealer_heatmap(boot_ticker, latest_hm, hm_ts)

                gex_hist = boot.get("dealer_gex_history") or []
                if isinstance(gex_hist, list):
                    for item in gex_hist:
                        if not isinstance(item, dict):
                            continue
                        gex_ts = _extract_channel_ts("dealer_gex", fallback_ts, item)
                        self._handle_dealer_gex(boot_ticker, item, gex_ts)

                dp_map = boot.get("latest_darkpool_levels")
                if isinstance(dp_map, dict) and dp_map:
                    self.darkpool.hydrate(dp_map)

                norm_boot = self._normalize_flow_bootstrap(boot, boot_ticker)
                self.flow_ladder.hydrate(norm_boot)

                active_ids = boot.get("active_aggregate_ids")
                if isinstance(active_ids, dict):
                    self._flow_vwap_differ.hydrate(active_ids)
                    self._greek_flow_differ.hydrate(active_ids)
            finally:
                self._defer_greek_surface = prev_defer

    @staticmethod
    def _parse_bootstrap_bars(
        raw_bars: Any, default_ticker: str
    ) -> dict[str, list[OhlcBar]]:
        if not raw_bars:
            return {}
        if isinstance(raw_bars, dict):
            items = [(str(tk).strip().upper(), lst) for tk, lst in raw_bars.items()]
        elif isinstance(raw_bars, list):
            items = [(default_ticker, raw_bars)]
        else:
            return {}

        out: dict[str, list[OhlcBar]] = {}
        for tk, bar_list in items:
            if not tk or not isinstance(bar_list, list):
                continue
            parsed: list[OhlcBar] = []
            for row in bar_list:
                if not isinstance(row, dict):
                    continue
                b_start = _safe_parse_ts(
                    row.get("bar_start_utc")
                    or row.get("ts_utc")
                    or row.get("bar_at")
                    or row.get("time")
                )
                if b_start is None:
                    continue
                b_end = _safe_parse_ts(row.get("bar_end_utc")) or (
                    b_start + timedelta(minutes=1)
                )
                o = _finite_pos(row.get("open") if row.get("open") is not None else row.get("open_usd"))
                h = _finite_pos(row.get("high") if row.get("high") is not None else row.get("high_usd"))
                l_px = _finite_pos(row.get("low") if row.get("low") is not None else row.get("low_usd"))
                c = _finite_pos(row.get("close") if row.get("close") is not None else row.get("close_usd"))
                if o is None or h is None or l_px is None or c is None:
                    continue
                vol = _nonneg_int_or_none(
                    row.get("volume") if row.get("volume") is not None else row.get("volume_shares")
                ) or 0
                parsed.append(
                    OhlcBar(
                        bar_start_utc=b_start,
                        bar_end_utc=b_end,
                        open=o,
                        high=h,
                        low=l_px,
                        close=c,
                        volume=vol,
                    )
                )
            if parsed:
                out[tk] = parsed
        return out

    @staticmethod
    def _normalize_flow_bootstrap(
        boot: dict[str, Any], boot_ticker: str
    ) -> dict[str, Any]:
        raw_ladder = boot.get("flow_ladder_0dte")
        if not isinstance(raw_ladder, dict):
            return boot
        norm_ladder: dict[str, Any] = {}
        for k, row in raw_ladder.items():
            if not isinstance(row, dict):
                continue
            if row.get("strike") is None and row.get("strike_usd") is None:
                entry = dict(row)
                entry["strike"] = k
                norm_ladder[k] = entry
            else:
                norm_ladder[k] = row
        norm_boot = dict(boot)
        norm_boot["ticker"] = boot_ticker
        norm_boot["flow_ladder_0dte"] = norm_ladder
        return norm_boot

    def on_event(self, env: EventEnvelope) -> list[SignalEvent]:
        """Apply one normalized EventEnvelope idempotently, advancing CausalClock."""
        with self._lock:
            return self._on_event_unlocked(env)

    def on_events(self, envs: list[EventEnvelope] | tuple[EventEnvelope, ...]) -> list[SignalEvent]:
        """Apply a batch of EventEnvelopes under one lock acquisition."""
        if not envs:
            return []
        all_sigs: list[SignalEvent] = []
        with self._lock:
            for env in envs:
                sigs = self._on_event_unlocked(env)
                if sigs:
                    all_sigs.extend(sigs)
        return all_sigs

    def _on_event_unlocked(
        self, env: EventEnvelope, *, allow_flow_spot_fill: bool = False
    ) -> list[SignalEvent]:
        if env.seq > 0:
            if env.seq <= self.last_applied_seq:
                return []
            self.last_applied_seq = env.seq

        channel = env.channel
        if "-" in channel or not channel.islower():
            channel = channel.strip().lower().replace("-", "_")
        data = env.data if isinstance(env.data, dict) else {}
        if channel == "capabilities":
            self.spatial_field.on_capabilities(data)
            self.greek_surface.on_capabilities(data)
            return []

        norm_ticker = env.ticker
        if not norm_ticker:
            norm_ticker = str(data.get("ticker") or "").strip().upper()
        env_ts = _safe_parse_ts(env.ts_utc) or self.clock.now_utc()
        if env_ts is None:
            return []

        if channel in self._SHADOW_SIDECAR_CHANNELS:
            if self.skew_micro is not None and hasattr(
                self.skew_micro, "on_sidecar_event"
            ):
                return self.skew_micro.on_sidecar_event(
                    channel, norm_ticker, data, env_ts
                )
            return []

        event_ts = _extract_channel_ts(channel, env_ts, data)
        self.clock.advance(event_ts)

        if channel == "index_price":
            self._handle_index_price(norm_ticker, data, event_ts)
            return []

        if channel == "stock_trades":
            self._handle_stock_trade(norm_ticker, data, event_ts)
            return []

        if channel == "flow":
            self._handle_flow(
                norm_ticker or "SPX",
                data,
                event_ts,
                allow_spot_fill=allow_flow_spot_fill,
            )
            return []

        if channel == "dealer_gex":
            return self._handle_dealer_gex(norm_ticker, data, event_ts)

        if channel == "dealer_heatmap":
            self._handle_dealer_heatmap(norm_ticker, data, event_ts)
            return []

        if channel == "dealer_gex_live":
            self._handle_dealer_gex_live(norm_ticker, data, event_ts)
            return []

        if channel == "dealer_heatmap_live_gex":
            self._handle_dealer_heatmap_live_gex(norm_ticker, data, event_ts)
            return []

        if channel == "dealer_heatmap_live_vex":
            return []

        if channel in ("chain_snapshot", "chain_greeks"):
            self._handle_chain(norm_ticker, data, event_ts, update_em=True)
            return []

        if channel == "darkpool_levels":
            if norm_ticker:
                self.darkpool.on_darkpool_levels(norm_ticker, data)
            return []

        return []

    def apply_replay_batch(
        self,
        items: list[tuple[Any, ...]],
    ) -> list[SignalEvent]:
        """Apply pre-parsed replay tuples `(ts_utc, kind_code, ticker, ...)` under one lock."""
        if not items:
            return []
        all_sigs: list[SignalEvent] = []
        with self._lock:
            for item in items:
                ts_utc = item[0]
                code = item[1]
                ticker = item[2]
                if code == 1:
                    self.clock.advance(ts_utc)
                    self._apply_index_tick_unlocked(ticker, ts_utc, item[3])
                elif code == 2:
                    self.clock.advance(ts_utc)
                    self._apply_stock_trade_unlocked(ticker, ts_utc, item[3], item[4])
                elif item[3] == "flow":
                    self.clock.advance(ts_utc)
                    self._handle_flow(ticker or "SPX", item[4], ts_utc, allow_spot_fill=True)
                else:
                    sigs = self._on_event_unlocked(
                        EventEnvelope(
                            seq=0,
                            channel=item[3],
                            ticker=ticker,
                            ts_utc=ts_utc,
                            data=item[4],
                        ),
                        allow_flow_spot_fill=True,
                    )
                    if sigs:
                        all_sigs.extend(sigs)
        return all_sigs

    def _apply_index_tick_unlocked(
        self, norm_ticker: str, event_ts: datetime, price: float
    ) -> None:
        if not norm_ticker or not (price > 0.0 and math.isfinite(price)):
            return
        self._last_spot[norm_ticker] = price
        self._record_open_0930(norm_ticker, event_ts, price)
        self.bars.on_tick(norm_ticker, event_ts, price, 0, return_copy=False)
        self.vwap.on_index_tick(norm_ticker, event_ts, price)
        self.spatial_field.on_index_tick(norm_ticker, event_ts, price)
        if norm_ticker == "SPX" and not self._defer_greek_surface:
            self.greek_surface.on_spot_tick(norm_ticker, event_ts, price)

    def _apply_stock_trade_unlocked(
        self, norm_ticker: str, event_ts: datetime, price: float, size: int
    ) -> None:
        if not norm_ticker or not (price > 0.0 and math.isfinite(price)):
            return
        self.bars.on_tick(norm_ticker, event_ts, price, size, return_copy=False)
        accepted = self.vwap.on_stock_trade(norm_ticker, event_ts, price, size)
        if accepted or norm_ticker not in self._last_spot:
            self._last_spot[norm_ticker] = price
            self._record_open_0930(norm_ticker, event_ts, price)

    def _handle_index_price(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> None:
        if not norm_ticker:
            return
        price = _finite_pos(
            data.get("index_points")
            if data.get("index_points") is not None
            else (
                data.get("price_usd")
                if data.get("price_usd") is not None
                else data.get("price")
            )
        )
        if price is None:
            return
        self._apply_index_tick_unlocked(norm_ticker, event_ts, price)

    def _handle_stock_trade(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> None:
        if not norm_ticker:
            return
        price = _finite_pos(
            data.get("price_usd")
            if data.get("price_usd") is not None
            else data.get("price")
        )
        if price is None:
            return
        size = _nonneg_int_or_none(data.get("size")) or 0
        self._apply_stock_trade_unlocked(norm_ticker, event_ts, price, size)

    def _handle_flow(
        self,
        norm_ticker: str,
        data: dict[str, Any],
        event_ts: datetime,
        *,
        allow_spot_fill: bool = False,
    ) -> None:
        if norm_ticker != "SPX":
            return

        raw_spot = _finite_pos(data.get("underlying_price_usd"))
        spot = raw_spot if raw_spot is not None else self._last_spot.get("SPX")
        flow_record = data
        if raw_spot is None and spot is not None:
            if allow_spot_fill:
                data["underlying_price_usd"] = spot
            else:
                flow_record = dict(data)
                flow_record["underlying_price_usd"] = spot

        self._flow_event_ts = event_ts
        if self._enable_flow_ladder:
            self.flow_ladder.on_flow(
                flow_record,
                delta_lookup=self._lookup_spx_delta,
            )
        self.spatial_field.on_flow(flow_record, event_ts=event_ts)

        if spot is None:
            return
        min_dte = _int_or_none(data.get("min_dte"))
        if min_dte != 0:
            return
        raw_kind = data.get("kind") or data.get("record_type") or "order"
        kind = raw_kind if raw_kind == "order" else str(raw_kind).strip().lower()
        if kind != "order":
            return
        min_k = _finite_pos(data.get("min_strike_usd"))
        max_k = _finite_pos(data.get("max_strike_usd"))
        if min_k is None or max_k is None or (min_k != max_k and not math.isclose(min_k, max_k, abs_tol=1e-6)):
            return
        premium = _finite_pos(data.get("premium_usd"))
        contracts = _nonneg_int_or_none(data.get("contracts"))
        if contracts is None:
            return

        raw_agg = data.get("aggregate_id")
        agg_id = raw_agg.strip() if type(raw_agg) is str else str(raw_agg or "").strip()

        # 1. Institutional 0DTE single-leg flow GEX delta for GreekSurfaceEngine (>=10 contracts or >=$25k)
        if not self._defer_greek_surface and (
            contracts >= 10 or (premium is not None and premium >= 25_000.0)
        ):
            if agg_id:
                gs_dc, _ = self._greek_flow_differ.diff(
                    agg_id, contracts, premium or 0.0, event_ts.timestamp()
                )
            else:
                gs_dc = contracts
            if gs_dc > 0:
                side = data.get("side")
                if side in ("at_bid", "below_bid", "below_mid", "bid", "sell"):
                    dealer_sign = 1.0
                elif side in ("at_ask", "above_ask", "above_mid", "ask", "buy"):
                    dealer_sign = -1.0
                else:
                    s_low = str(side or "").strip().lower()
                    dealer_sign = (
                        1.0
                        if s_low in ("at_bid", "below_bid", "below_mid", "bid", "sell")
                        else (
                            -1.0
                            if s_low in ("at_ask", "above_ask", "above_mid", "ask", "buy")
                            else 0.0
                        )
                    )
                if dealer_sign != 0.0:
                    sigma_f = self._latest_atm_iv.get("SPX") or DEFAULT_ATM_IV
                    ctx = self._flow_bsm_ctx
                    if ctx is not None and ctx[0] <= event_ts < ctx[1] and ctx[2] == sigma_f:
                        tau_f = ctx[3]
                    else:
                        minute_ep = (int(event_ts.timestamp()) // 60) * 60
                        min_start = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
                        min_end = min_start + timedelta(minutes=1)
                        tau_f = tau_years_act365(_seconds_to_rth_close_at(event_ts))
                        self._flow_bsm_ctx = (min_start, min_end, sigma_f, tau_f)
                        self._flow_bsm_cache.clear()
                        self._flow_gamma_cache.clear()

                    g_key = (round(spot, 0), round(min_k, 1))
                    gam_f = self._flow_gamma_cache.get(g_key)
                    if gam_f is None:
                        try:
                            gam_f = bsm_greeks(spot, min_k, tau_f, sigma_f, "C")["gamma"]
                        except ValueError:
                            gam_f = 0.0
                        self._flow_gamma_cache[g_key] = gam_f
                    if gam_f > 0.0:
                        self.greek_surface.on_0dte_flow_gex_delta(
                            "SPX", event_ts, min_k, dealer_sign * float(gs_dc) * gam_f * spot * spot
                        )

        # 2. Whale Flow-VWAP filter (>= MIN_FLOW_VWAP_PREM_USD)
        if premium is None or premium < MIN_FLOW_VWAP_PREM_USD:
            return
        if agg_id:
            _, dp = self._flow_vwap_differ.diff(
                agg_id, contracts, premium, event_ts.timestamp()
            )
        else:
            dp = premium

        if dp >= MIN_FLOW_VWAP_PREM_USD:
            self.vwap.on_spx_0dte_flow(event_ts, spot, dp)

    def _lookup_spx_delta(self, strike: float, right: str, spot: float) -> float:
        norm_right = right if (right == "C" or right == "P") else right.strip().upper()
        if norm_right not in ("C", "P"):
            return 0.0
        k_norm = round(float(strike), 4)
        cached = self._spx_delta_cache.get((k_norm, norm_right))
        if cached is not None:
            return cached
        flow_ts = self._flow_event_ts
        if spot <= 0.0 or strike <= 0.0 or flow_ts is None:
            return 0.0

        sigma = self._latest_atm_iv.get("SPX") or DEFAULT_ATM_IV
        ctx = self._flow_bsm_ctx
        if ctx is not None and ctx[0] <= flow_ts < ctx[1] and ctx[2] == sigma:
            tau = ctx[3]
        else:
            minute_ep = (int(flow_ts.timestamp()) // 60) * 60
            min_start = datetime.fromtimestamp(minute_ep, tz=timezone.utc)
            min_end = min_start + timedelta(minutes=1)
            sec_left = _seconds_to_rth_close_at(flow_ts)
            tau = tau_years_act365(sec_left)
            self._flow_bsm_ctx = (min_start, min_end, sigma, tau)
            self._flow_bsm_cache.clear()
            self._flow_gamma_cache.clear()

        key = (round(spot, 1), k_norm, norm_right)
        cached_bsm = self._flow_bsm_cache.get(key)
        if cached_bsm is not None:
            return cached_bsm

        try:
            delta_val = bsm_greeks(spot, strike, tau, sigma, norm_right)["delta"]
        except ValueError:
            return 0.0
        self._flow_bsm_cache[key] = delta_val
        return delta_val

    def _parse_dealer_gex_snapshot(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> DealerGexSnapshot | None:
        if not norm_ticker:
            return None
        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        summary = inner.get("summary") if isinstance(inner.get("summary"), dict) else inner

        spot = (
            _finite_pos(inner.get("spot_usd"))
            or _finite_pos(summary.get("spot_usd"))
            or _finite_pos(summary.get("underlying_price_usd"))
            or _finite_pos(data.get("spot_usd"))
            or self._last_spot.get(norm_ticker)
        )
        if spot is None:
            return None

        raw_strikes = inner.get("strikes") or []
        nodes: list[DealerGexNode] = []
        if isinstance(raw_strikes, list):
            for s in raw_strikes:
                if not isinstance(s, dict):
                    continue
                k_val = _finite_pos(s.get("strike_usd"))
                net_gex = _finite_float(s.get("net_gex_usd"))
                if k_val is None or net_gex is None:
                    continue
                nodes.append(
                    DealerGexNode(
                        strike_usd=k_val,
                        net_gex_usd=net_gex,
                        node_type=s.get("node_type"),
                        rank=_int_or_none(s.get("rank")),
                        relative_strength=_finite_float(s.get("relative_strength")),
                    )
                )

        return DealerGexSnapshot(
            ticker=norm_ticker,
            snapshot_at_utc=event_ts,
            spot_usd=spot,
            total_gex_usd=_finite_float(summary.get("total_gex_usd")) or 0.0,
            king_strike_usd=_finite_pos(summary.get("king_strike_usd")),
            gamma_flip_usd=_finite_pos(summary.get("gamma_flip_usd")),
            call_wall_strike_usd=_finite_pos(summary.get("call_wall_strike_usd")),
            put_wall_strike_usd=_finite_pos(summary.get("put_wall_strike_usd")),
            major_positive_strike_usd=_finite_pos(summary.get("major_positive_strike_usd")),
            major_negative_strike_usd=_finite_pos(summary.get("major_negative_strike_usd")),
            strikes=nodes,
        )

    def _handle_dealer_gex(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> list[SignalEvent]:
        snap = self._parse_dealer_gex_snapshot(norm_ticker, data, event_ts)
        if snap is None:
            return []
        _, sigs = self.gex.on_dealer_gex(snap)
        self.spatial_field.on_dealer_gex(snap)
        for sig in sigs:
            self._events.append(sig)
        return sigs

    def _handle_dealer_gex_live(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> None:
        snap = self._parse_dealer_gex_snapshot(norm_ticker, data, event_ts)
        if snap is None:
            return
        self.spatial_field.on_dealer_gex_live(snap)

    def _parse_dealer_heatmap_snapshot(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> DealerHeatmapSnapshot | None:
        if not norm_ticker:
            return None
        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        spot = (
            _finite_pos(inner.get("spot_usd"))
            or _finite_pos(data.get("spot_usd"))
            or self._last_spot.get(norm_ticker)
        )
        if spot is None:
            return None

        raw_exps = inner.get("expirations") or []
        exps: list[date] = []
        if isinstance(raw_exps, list):
            for e in raw_exps:
                exps.append(_parse_date(e, event_ts))

        cells: list[DealerHeatmapCell] = []
        raw_cells = inner.get("cells")
        is_full_matrix = False
        if isinstance(raw_cells, list) and raw_cells:
            for c in raw_cells:
                if not isinstance(c, dict):
                    continue
                k_val = _finite_pos(c.get("strike_usd"))
                raw_gex = (
                    c.get("net_dealer_gex_usd")
                    if c.get("net_dealer_gex_usd") is not None
                    else c.get("net_usd")
                )
                gex_val = _finite_float(raw_gex)
                if k_val is None or gex_val is None:
                    continue
                cells.append(
                    DealerHeatmapCell(
                        strike_usd=k_val,
                        expiration=_parse_date(c.get("expiration"), event_ts),
                        net_dealer_gex_usd=gex_val,
                    )
                )
        else:
            raw_strikes = inner.get("strikes_usd")
            raw_net = inner.get("net_usd")
            if isinstance(raw_strikes, list) and isinstance(raw_net, list) and exps:
                is_full_matrix = True
                is_2d_strikes = any(isinstance(row, list) for row in raw_strikes)
                for exp_idx, exp_date in enumerate(exps):
                    if exp_idx >= len(raw_net):
                        break
                    net_row = raw_net[exp_idx]
                    if not isinstance(net_row, list):
                        continue
                    if is_2d_strikes:
                        if exp_idx >= len(raw_strikes) or not isinstance(
                            raw_strikes[exp_idx], list
                        ):
                            continue
                        strike_row = raw_strikes[exp_idx]
                    else:
                        strike_row = raw_strikes
                    for raw_k, raw_g in zip(strike_row, net_row):
                        k_val = _finite_pos(raw_k)
                        gex_val = _finite_float(raw_g)
                        if k_val is None or gex_val is None:
                            continue
                        cells.append(
                            DealerHeatmapCell(
                                strike_usd=k_val,
                                expiration=exp_date,
                                net_dealer_gex_usd=gex_val,
                            )
                        )

        if not cells:
            return None

        source_at_utc: datetime | None = None
        for cand in (
            inner.get("source_at"),
            data.get("source_at"),
            inner.get("generated_at"),
            data.get("generated_at"),
        ):
            if cand is not None:
                try:
                    source_at_utc = parse_utc_ts(cand)
                    break
                except ValueError:
                    continue

        return DealerHeatmapSnapshot(
            ticker=norm_ticker,
            generated_at_utc=event_ts,
            spot_usd=spot,
            expirations=exps,
            cells=cells,
            source_at_utc=source_at_utc,
            is_full_matrix=is_full_matrix,
        )

    def _handle_dealer_heatmap(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> None:
        snap = self._parse_dealer_heatmap_snapshot(norm_ticker, data, event_ts)
        if snap is None:
            return
        self.gex.on_dealer_heatmap(snap)
        self.spatial_field.on_dealer_heatmap(snap)
        if norm_ticker == "SPX" and not self._defer_greek_surface:
            self.greek_surface.on_heatmap_snapshot(snap, is_pro_plus=False)

    def _handle_dealer_heatmap_live_gex(
        self, norm_ticker: str, data: dict[str, Any], event_ts: datetime
    ) -> None:
        snap = self._parse_dealer_heatmap_snapshot(norm_ticker, data, event_ts)
        if snap is None:
            return
        self.gex.on_dealer_heatmap(snap)
        self.spatial_field.on_dealer_heatmap_live_gex(snap)
        if norm_ticker == "SPX" and not self._defer_greek_surface:
            self.greek_surface.on_heatmap_snapshot(snap, is_pro_plus=True)

    def _handle_chain(
        self,
        norm_ticker: str,
        data: dict[str, Any],
        event_ts: datetime,
        *,
        update_em: bool,
    ) -> None:
        if not norm_ticker:
            return
        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        raw_contracts = inner.get("contracts") or []
        if not isinstance(raw_contracts, list) or not raw_contracts:
            return

        expiration = _parse_date(
            inner.get("expiration") or data.get("expiration"), event_ts
        )
        spot = (
            _finite_pos(inner.get("underlying_price_usd"))
            or _finite_pos(inner.get("spot_usd"))
            or _finite_pos(data.get("underlying_price_usd"))
            or _finite_pos(data.get("spot_usd"))
        )
        if spot is None:
            for c in raw_contracts:
                if isinstance(c, dict):
                    spot = _finite_pos(c.get("underlying_price_usd"))
                    if spot is not None:
                        break
        if spot is None:
            spot = self._last_spot.get(norm_ticker)
        if spot is None:
            return

        contracts: list[OptionContract] = []
        new_spx_deltas: dict[tuple[float, str], float] = {}
        for c in raw_contracts:
            if not isinstance(c, dict):
                continue
            k_val = _finite_pos(c.get("strike_usd"))
            raw_right = str(c.get("right") or "").strip().upper()
            if raw_right in ("C", "CALL"):
                right = "C"
            elif raw_right in ("P", "PUT"):
                right = "P"
            else:
                continue
            if k_val is None:
                continue

            iv_val = _finite_float(
                c.get("implied_vol_pct")
                if c.get("implied_vol_pct") is not None
                else c.get("implied_vol")
            )
            delta_val = _finite_float(c.get("delta"))
            if delta_val is not None and norm_ticker == "SPX":
                new_spx_deltas[(round(k_val, 4), right)] = delta_val

            contracts.append(
                OptionContract(
                    contract_symbol=str(c.get("contract_symbol") or ""),
                    strike_usd=k_val,
                    right=right,
                    bid_usd=_finite_float(c.get("bid_usd")),
                    ask_usd=_finite_float(c.get("ask_usd")),
                    open_interest=_nonneg_int_or_none(c.get("open_interest")),
                    implied_vol=iv_val,
                    delta=delta_val,
                    gamma=_finite_float(c.get("gamma")),
                    vega=_finite_float(c.get("vega")),
                    theta=_finite_float(c.get("theta")),
                    charm=_finite_float(c.get("charm")),
                )
            )

        if not contracts:
            return

        session_date_et = event_ts.astimezone(ET_ZONE).date()
        is_0dte = expiration == session_date_et
        if norm_ticker == "SPX" and new_spx_deltas and (is_0dte or not self._spx_delta_cache):
            self._spx_delta_cache = new_spx_deltas

        sec_to_close = _seconds_to_rth_close_at(event_ts)
        tau = tau_years_act365(sec_to_close)
        chain_gen = ChainGeneration(
            ticker=norm_ticker,
            expiration=expiration,
            as_of_utc=event_ts,
            spot_usd=spot,
            contracts=contracts,
        )

        forward: float | None = None
        atm_iv: float | None = None
        synced: bool | None = None
        if is_0dte or norm_ticker == "SPX":
            forward, atm_iv, synced = estimate_forward_and_atm_iv(chain_gen, tau)
            if synced and atm_iv is not None and atm_iv > 0.0:
                self._latest_atm_iv[norm_ticker] = atm_iv
                if update_em:
                    self._get_em_tracker(norm_ticker).on_iv(
                        event_ts,
                        spot,
                        atm_iv,
                        self._get_open_0930(norm_ticker),
                        sec_to_close,
                    )

        self.gex.on_chain(chain_gen, tau)
        self.spatial_field.on_chain(
            chain_gen,
            tau,
            sec_to_close,
            forward=forward,
            atm_iv=atm_iv,
            synced=synced,
        )
        if norm_ticker == "SPX" and is_0dte and not self._defer_greek_surface:
            iv_buckets: dict[float, list[float]] = {}
            for c in contracts:
                if c.implied_vol is not None and 0.01 < c.implied_vol < 3.5:
                    iv_buckets.setdefault(round(c.strike_usd, 4), []).append(c.implied_vol)
            strike_ivs = {k: sum(vs) / len(vs) for k, vs in iv_buckets.items()}
            eff_atm = (
                atm_iv
                if (atm_iv is not None and atm_iv > 0.0)
                else (self._latest_atm_iv.get("SPX") or DEFAULT_ATM_IV)
            )
            eff_fwd = forward if (forward is not None and forward > 0.0) else spot
            self.greek_surface.on_vol_update(
                "SPX",
                VolSurfaceInput(
                    as_of_utc=event_ts,
                    spot_usd=spot,
                    forward_usd=eff_fwd,
                    atm_iv=eff_atm,
                    strike_ivs=strike_ivs,
                    iv_source="chain_0dte" if (strike_ivs or atm_iv) else "fallback_const",
                ),
            )

    def replay_greek_surface_catchup(
        self, records: list[tuple[datetime, str, dict[str, Any]]]
    ) -> None:
        """Chronologically replay intraday chain/heatmap snapshots into SPX GreekSurfaceEngine only."""
        if not records:
            return
        with self._lock:
            existing_st = self.greek_surface._tickers.get("SPX")
            if (
                existing_st is not None
                and len(existing_st.slots["0dte"].columns.frozen_columns) == 0
                and len(existing_st.slots["next"].columns.frozen_columns) == 0
            ):
                # Cold start where bootstrap seeded only the latest single snapshot:
                # reset SPX surface state so 09:30..now history replays cleanly in causal order.
                self.greek_surface._tickers.pop("SPX", None)

            bars_1m = self.bars.get_bars("SPX", 1)
            bar_idx = 0
            n_bars = len(bars_1m)
            for ts_utc, channel, data in sorted(records, key=lambda r: r[0]):
                while bar_idx < n_bars and bars_1m[bar_idx].bar_start_utc <= ts_utc:
                    b = bars_1m[bar_idx]
                    self.greek_surface.on_spot_tick("SPX", b.bar_start_utc, float(b.close))
                    bar_idx += 1

                if channel == "chain_snapshot":
                    inner = data.get("data") if isinstance(data.get("data"), dict) else data
                    raw_cs = inner.get("contracts") or []
                    spot = (
                        _finite_pos(inner.get("underlying_price_usd"))
                        or _finite_pos(inner.get("spot_usd"))
                        or self._last_spot.get("SPX")
                    )
                    if spot and isinstance(raw_cs, list) and raw_cs:
                        iv_b: dict[float, list[float]] = {}
                        parsed_cs: list[OptionContract] = []
                        for c in raw_cs:
                            if not isinstance(c, dict):
                                continue
                            kv = _finite_pos(c.get("strike_usd"))
                            ivv = _finite_float(c.get("implied_vol_pct") or c.get("implied_vol"))
                            rv = str(c.get("right") or "").strip().upper()
                            if kv and rv in ("C", "CALL", "P", "PUT"):
                                norm_r = "C" if rv.startswith("C") else "P"
                                if ivv and 0.01 < ivv < 3.5:
                                    iv_b.setdefault(round(kv, 4), []).append(ivv)
                                parsed_cs.append(
                                    OptionContract(
                                        contract_symbol="",
                                        strike_usd=kv,
                                        right=norm_r,
                                        bid_usd=_finite_float(c.get("bid_usd")),
                                        ask_usd=_finite_float(c.get("ask_usd")),
                                        implied_vol=ivv,
                                    )
                                )
                        exp_d = _parse_date(inner.get("expiration") or data.get("expiration"), ts_utc)
                        if exp_d == ts_utc.astimezone(ET_ZONE).date() and parsed_cs:
                            tau = tau_years_act365(_seconds_to_rth_close_at(ts_utc))
                            cg = ChainGeneration("SPX", exp_d, ts_utc, spot, parsed_cs)
                            fwd, a_iv, _ = estimate_forward_and_atm_iv(cg, tau)
                            s_ivs = {k: sum(vs) / len(vs) for k, vs in iv_b.items()}
                            self.greek_surface.on_vol_update(
                                "SPX",
                                VolSurfaceInput(
                                    as_of_utc=ts_utc,
                                    spot_usd=spot,
                                    forward_usd=fwd if (fwd and fwd > 0) else spot,
                                    atm_iv=a_iv if (a_iv and a_iv > 0) else DEFAULT_ATM_IV,
                                    strike_ivs=s_ivs,
                                    iv_source="chain_0dte",
                                ),
                            )
                elif channel in ("dealer_heatmap_live_gex", "dealer_heatmap"):
                    snap = self._parse_dealer_heatmap_snapshot("SPX", data, ts_utc)
                    if snap is not None:
                        self.greek_surface.on_heatmap_snapshot(
                            snap, is_pro_plus=(channel == "dealer_heatmap_live_gex")
                        )

            while bar_idx < n_bars:
                b = bars_1m[bar_idx]
                self.greek_surface.on_spot_tick("SPX", b.bar_start_utc, float(b.close))
                bar_idx += 1

    def get_spatial_field(self, ticker: str = "SPX") -> dict[str, Any]:
        """Return a thread-safe, JSON-ready spatial_field.v1 snapshot for ticker."""
        norm_ticker = ticker.strip().upper() if ticker else "SPX"
        if not norm_ticker:
            norm_ticker = "SPX"
        with self._lock:
            spot = self._last_spot.get(norm_ticker)
            if spot is None:
                bars = self.bars.get_bars(norm_ticker, 1)
                if bars:
                    spot = bars[-1].close
            if spot is None:
                gex_state = self.gex.latest(norm_ticker)
                if gex_state is not None:
                    spot = gex_state.spot_usd
            ratio = self.vwap.latest_spx_spy_ratio()
            levels = self.darkpool.get_levels(norm_ticker, spot=spot, spx_spy_ratio=ratio)
            return self.spatial_field.snapshot(norm_ticker, darkpool_levels=levels)

    def get_state(
        self,
        ticker: str = "SPX",
        tf_min: int = 1,
        flow_win_min: int | None = 10,
        delta_win_min: int | None = None,
    ) -> dict[str, Any]:
        """Return a thread-safe, JSON-ready snapshot of bars, overlays, ladder, whales, and signals."""
        valid_tf = _validate_positive_int(tf_min, "tf_min")
        assert valid_tf is not None
        valid_flow_win = _validate_positive_int(flow_win_min, "flow_win_min", allow_none=True)
        valid_delta_win = _validate_positive_int(delta_win_min, "delta_win_min", allow_none=True)

        norm_ticker = ticker.strip().upper() if ticker else "SPX"
        if not norm_ticker:
            norm_ticker = "SPX"

        with self._lock:
            bars = self.bars.get_bars(norm_ticker, valid_tf)
            candles = [
                {
                    "time": int(b.bar_start_utc.timestamp()),
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "volume": b.volume,
                }
                for b in bars
            ]

            spot = self._last_spot.get(norm_ticker)
            if spot is None and bars:
                spot = bars[-1].close
            if spot is None:
                gex_state = self.gex.latest(norm_ticker)
                if gex_state is not None:
                    spot = gex_state.spot_usd

            open_0930 = self._get_open_0930(norm_ticker)
            clock_dt = self.clock.now_utc()
            bar_end_dt = self.bars.current_bar_end_utc(norm_ticker, valid_tf)

            spx_spy_ratio = self.vwap.latest_spx_spy_ratio()
            overlays = self.registry.snapshot_all(
                norm_ticker,
                {
                    "spot": spot,
                    "spx_spy_ratio": spx_spy_ratio,
                    "flow_win_min": valid_flow_win,
                    "delta_win_min": valid_delta_win,
                },
            )

            if norm_ticker == "SPX":
                strike_ladder = self.flow_ladder.get_strike_ladder(spot)
                whales = [to_dict(w) for w in self.flow_ladder.get_whales("all")]
            else:
                strike_ladder = {
                    "totals": {
                        "call_prem_usd": 0.0,
                        "call_contracts": 0,
                        "put_prem_usd": 0.0,
                        "put_contracts": 0,
                        "package_prem_usd": 0.0,
                        "package_count": 0,
                    },
                    "rows": [],
                }
                whales = []

            return {
                "ticker": norm_ticker,
                "tf_min": valid_tf,
                "flow_win_min": valid_flow_win,
                "delta_win_min": valid_delta_win,
                "spot": spot,
                "open_0930": open_0930,
                "clock_utc": _iso_utc(clock_dt),
                "clock_epoch_ms": _epoch_ms(clock_dt),
                "bar_end_utc": _iso_utc(bar_end_dt),
                "bar_end_epoch_ms": _epoch_ms(bar_end_dt),
                "candles": candles,
                "overlays": overlays,
                "strike_ladder": strike_ladder,
                "whales": whales,
                "events": [to_dict(e) for e in reversed(self._events)],
            }


def _extract_channel_ts(
    channel: str, fallback_ts: datetime, data: dict[str, Any]
) -> datetime:
    if channel == "index_price":
        cand = data.get("as_of")
        if cand is fallback_ts:
            return fallback_ts
        return _safe_parse_ts(cand) or fallback_ts
    if channel == "stock_trades":
        cand = data.get("reported_at")
        if cand is fallback_ts:
            return fallback_ts
        return _safe_parse_ts(cand) or fallback_ts
    if channel == "flow":
        cand = data.get("occurred_at")
        if cand is fallback_ts:
            return fallback_ts
        if cand is not None:
            parsed = _safe_parse_ts(cand)
            if parsed is not None:
                return parsed
        for key in ("bucket_end_at", "bucket_start_at"):
            parsed = _safe_parse_ts(data.get(key))
            if parsed is not None:
                return parsed
        return fallback_ts

    inner = data.get("data") if isinstance(data.get("data"), dict) else data
    candidates: tuple[Any, ...]
    if channel in ("dealer_gex", "dealer_gex_live"):
        candidates = (
            inner.get("snapshot_at"),
            data.get("snapshot_at"),
            data.get("_polled_at"),
        )
    elif channel in (
        "dealer_heatmap",
        "dealer_heatmap_live_gex",
        "dealer_heatmap_live_vex",
    ):
        candidates = (
            inner.get("generated_at"),
            data.get("generated_at"),
            data.get("_polled_at"),
        )
    elif channel == "capabilities":
        candidates = (
            inner.get("generated_at"),
            data.get("generated_at"),
            inner.get("ts_utc"),
            data.get("ts_utc"),
            data.get("as_of"),
        )
    elif channel in ("chain_snapshot", "chain_greeks"):
        candidates = (
            inner.get("quote_as_of"),
            inner.get("snapshot_at"),
            inner.get("as_of"),
            data.get("as_of"),
            data.get("_polled_at"),
        )
    elif channel == "darkpool_levels":
        candidates = (inner.get("as_of"), data.get("_polled_at"))
    else:
        candidates = (
            data.get("as_of"),
            data.get("reported_at"),
            data.get("occurred_at"),
            data.get("snapshot_at"),
        )

    for cand in candidates:
        parsed = _safe_parse_ts(cand)
        if parsed is not None:
            return parsed
    return fallback_ts
