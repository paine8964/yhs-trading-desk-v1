"""Unified Layer-1 GreekSurfaceEngine coordinating dual-slot surfaces, flips, CEX, HedgeFlow, and guards."""

from __future__ import annotations

from collections import deque
from dataclasses import asdict
from datetime import date, datetime, time as dt_time, timezone
import math
from typing import Any
from zoneinfo import ZoneInfo

from core.engine.schemas import DealerHeatmapSnapshot, to_dict
from core.greek_surface.black76 import ACT365_MINUTES
from core.greek_surface.charm_and_flow import (
    compute_discrete_cex_slice,
    compute_net_hedge_flow,
)
from core.greek_surface.contracts import (
    FlipAlertEvent,
    GreekSurfaceConfig,
    HedgeFlowReading,
    SurfaceColumn,
    VolSurfaceInput,
)
from core.greek_surface.gamma_surface import GammaColumnStore
from core.greek_surface.guards import (
    FlipCrossingGuard,
    TailGammaShiftMonitor,
    evaluate_freshness,
)
from core.greek_surface.positions import DualSlotPositionStore, expiry_tau_years
from core.greek_surface.vanna_flip import RollingMedianTracker, compute_scenario_flips

_ET_TZ = ZoneInfo("America/New_York")
_VALID_SLOTS = ("0dte", "next")


class _SlotRuntime:
    def __init__(self, cfg: GreekSurfaceConfig) -> None:
        self.columns = GammaColumnStore(
            span_pct=cfg.grid_span_pct,
            rel_step=cfg.grid_rel_step,
            kernel_rel_bw=cfg.kernel_rel_bw,
            max_frozen_columns=cfg.max_frozen_columns,
        )
        self.vanna_median = RollingMedianTracker(window=cfg.flip_median_window)
        self.gamma_median = RollingMedianTracker(window=cfg.flip_median_window)
        self.crossing_guard = FlipCrossingGuard(
            buffer_pct=cfg.cross_buffer_pct,
            buffer_pts=cfg.cross_buffer_pts,
            buffer_mode=cfg.cross_buffer_mode,
            debounce_sec=cfg.cross_debounce_sec,
            iv_gate_threshold=cfg.iv_gate_threshold,
        )
        self.last_raw_vanna_flip: float | None = None
        self.last_raw_gamma_flip: float | None = None
        self.smoothed_vanna_flip: float | None = None
        self.smoothed_gamma_flip: float | None = None
        self.last_flip_eval_ts: datetime | None = None
        self.last_flip_eval_spot: float | None = None
        self.latest_frozen_col: SurfaceColumn | None = None
        self.live_dirty: bool = True


class _TickerSurfaceState:
    def __init__(self, cfg: GreekSurfaceConfig) -> None:
        self.session_date: date | None = None
        self.positions = DualSlotPositionStore()
        self.slots: dict[str, _SlotRuntime] = {
            s: _SlotRuntime(cfg) for s in _VALID_SLOTS
        }
        self.tail_monitor = TailGammaShiftMonitor()
        self.latest_vol: VolSurfaceInput | None = None
        self.prev_real_vol: VolSurfaceInput | None = None
        self.vol_history: deque[VolSurfaceInput] = deque(maxlen=720)
        self.last_spot: float | None = None
        self.last_ts: datetime | None = None
        self.alerts: deque[FlipAlertEvent] = deque(maxlen=40)


def _col_to_dict(col: SurfaceColumn | None) -> dict[str, Any] | None:
    if col is None:
        return None
    return {
        "col_seq": col.col_seq,
        "col_time_sec": col.col_time_sec,
        "source_kind": col.source_kind,
        "values_musd": list(col.values_musd),
        "vanna_flip_px": col.vanna_flip_px,
        "gamma_flip_px": col.gamma_flip_px,
    }


class GreekSurfaceEngine:
    """Standalone sibling-isolated engine for Gamma Surface, Vanna Flip, CEX, and NetHedgeFlow."""

    def __init__(self, config: GreekSurfaceConfig | None = None) -> None:
        self.config = config or GreekSurfaceConfig()
        self._tickers: dict[str, _TickerSurfaceState] = {}
        self._active_poll_interval_sec: int = self.config.default_poll_interval_sec

    def reset(self) -> None:
        self._tickers.clear()
        self._active_poll_interval_sec = self.config.default_poll_interval_sec

    def _state(self, ticker: str) -> _TickerSurfaceState:
        tk = ticker.strip().upper()
        st = self._tickers.get(tk)
        if st is None:
            st = _TickerSurfaceState(self.config)
            self._tickers[tk] = st
        return st

    def _maybe_rollover(self, st: _TickerSurfaceState, ts_utc: datetime) -> date:
        et_date = ts_utc.astimezone(_ET_TZ).date()
        if st.session_date != et_date:
            st.session_date = et_date
            st.positions.reset()
            st.slots = {s: _SlotRuntime(self.config) for s in _VALID_SLOTS}
            st.tail_monitor.reset()
            st.latest_vol = None
            st.prev_real_vol = None
            st.vol_history.clear()
            st.alerts.clear()
        return et_date

    def session_date_et(self, ticker: str) -> date | None:
        st = self._tickers.get(ticker.strip().upper())
        return st.session_date if st is not None else None

    def on_capabilities(self, caps: dict[str, Any]) -> None:
        if not isinstance(caps, dict):
            return
        pp = caps.get("pro_plus")
        if isinstance(pp, dict):
            raw_int = pp.get("active_heatmap_gex_interval_sec")
            if isinstance(raw_int, (int, float)) and raw_int >= 30:
                self._active_poll_interval_sec = int(raw_int)

    def _current_vol(self, st: _TickerSurfaceState, ts_utc: datetime, spot: float) -> VolSurfaceInput:
        if st.latest_vol is None:
            return VolSurfaceInput(
                as_of_utc=ts_utc,
                spot_usd=spot,
                forward_usd=spot,
                atm_iv=0.16,
                strike_ivs={},
                iv_source="fallback_const",
            )
        basis = st.latest_vol.forward_usd - st.latest_vol.spot_usd
        return VolSurfaceInput(
            as_of_utc=ts_utc,
            spot_usd=spot,
            forward_usd=max(1e-6, spot + basis),
            atm_iv=st.latest_vol.atm_iv,
            strike_ivs=st.latest_vol.strike_ivs,
            iv_source=st.latest_vol.iv_source,
        )

    def _prior_vol(self, st: _TickerSurfaceState, now_utc: datetime, window_min: int) -> VolSurfaceInput | None:
        if not st.vol_history:
            return None
        target_sec = window_min * 60.0
        for v in reversed(st.vol_history):
            if (now_utc - v.as_of_utc).total_seconds() >= target_sec:
                return v
        return st.vol_history[0]

    def _effective_poll_interval_sec(
        self, now_utc: datetime, source_tier: str
    ) -> int:
        base = self._active_poll_interval_sec
        if source_tier == "pro_plus_full":
            et_t = now_utc.astimezone(_ET_TZ).time()
            if dt_time(15, 0) <= et_t <= dt_time(16, 0):
                return min(base, 180)
        return base

    def on_vol_update(self, ticker: str, vol: VolSurfaceInput) -> None:
        if vol.spot_usd <= 0.0 or not math.isfinite(vol.spot_usd):
            return
        st = self._state(ticker)
        self._maybe_rollover(st, vol.as_of_utc)
        if st.latest_vol is not None and vol.as_of_utc <= st.latest_vol.as_of_utc:
            return
        if st.latest_vol is not None:
            st.prev_real_vol = st.latest_vol
        st.latest_vol = vol
        if st.last_ts is None or vol.as_of_utc >= st.last_ts:
            st.last_spot = vol.spot_usd
            st.last_ts = vol.as_of_utc
        if not st.vol_history or vol.as_of_utc >= st.vol_history[-1].as_of_utc:
            st.vol_history.append(vol)
        for s_name in _VALID_SLOTS:
            st.slots[s_name].last_flip_eval_ts = None
            st.slots[s_name].live_dirty = True

    def _ensure_slot_materialized(
        self,
        st: _TickerSurfaceState,
        slot: str,
        ts_utc: datetime,
        spot_usd: float,
        *,
        source_kind: str = "flow_interp",
        force_flip_eval: bool = False,
    ) -> None:
        rt = st.slots[slot]
        if not rt.live_dirty and not force_flip_eval:
            return
        vol_now = self._current_vol(st, ts_utc, spot_usd)
        book, strikes = st.positions.effective_strikes(slot, vol_now, ts_utc)
        if book is None or not strikes or book.expiration is None:
            rt.live_dirty = False
            return

        if rt.columns.ensure_grid(spot_usd) and rt.columns.frozen_columns:
            rt.latest_frozen_col = rt.columns.frozen_columns[-1]
        need_flip = (
            force_flip_eval
            or rt.last_flip_eval_ts is None
            or rt.last_flip_eval_spot is None
            or abs(spot_usd - rt.last_flip_eval_spot) >= 2.0
            or (ts_utc - rt.last_flip_eval_ts).total_seconds() >= 30.0
        )
        if need_flip:
            tau_now = expiry_tau_years(book.expiration, ts_utc)
            basis = vol_now.forward_usd - vol_now.spot_usd
            raw_vf, raw_gf = compute_scenario_flips(
                strikes,
                rt.columns.y_grid,
                spot_usd=spot_usd,
                basis_f_minus_s=basis,
                tau_years=tau_now,
                prev_vanna_flip=rt.last_raw_vanna_flip,
                prev_gamma_flip=rt.last_raw_gamma_flip,
            )
            rt.last_raw_vanna_flip = raw_vf
            rt.last_raw_gamma_flip = raw_gf
            rt.smoothed_vanna_flip = rt.vanna_median.push(raw_vf)
            rt.smoothed_gamma_flip = rt.gamma_median.push(raw_gf)
            rt.last_flip_eval_ts = ts_utc
            rt.last_flip_eval_spot = spot_usd

        frozen = rt.columns.update_at(
            ts_utc,
            {k: p.gex_1pct_usd for k, p in strikes.items()},
            spot_usd=spot_usd,
            source_kind=source_kind,
            vanna_flip_px=rt.smoothed_vanna_flip,
            gamma_flip_px=rt.smoothed_gamma_flip,
        )
        if frozen is not None:
            rt.latest_frozen_col = frozen
        rt.live_dirty = False

    def on_heatmap_snapshot(
        self, snap: DealerHeatmapSnapshot, *, is_pro_plus: bool
    ) -> None:
        if snap.spot_usd <= 0.0 or not math.isfinite(snap.spot_usd):
            return
        st = self._state(snap.ticker)
        ts = snap.generated_at_utc
        et_date = self._maybe_rollover(st, ts)

        vol_for_anchor = self._current_vol(st, ts, snap.spot_usd)
        accepted = st.positions.ingest_heatmap(
            snap, et_date, vol_for_anchor, is_pro_plus=is_pro_plus
        )
        if not accepted:
            return

        if st.last_ts is None or ts >= st.last_ts:
            st.last_spot = snap.spot_usd
            st.last_ts = ts
        eval_ts = st.last_ts if (st.last_ts is not None and st.last_ts > ts) else ts
        eval_spot = st.last_spot if (st.last_spot is not None and st.last_ts == eval_ts) else snap.spot_usd

        if not st.vol_history:
            st.vol_history.append(self._current_vol(st, eval_ts, eval_spot))

        b0 = st.positions.slots.get("0dte")
        if b0 is not None and b0.expiration is not None:
            anchor_ts = snap.source_at_utc or ts
            tau_min = expiry_tau_years(b0.expiration, anchor_ts) * ACT365_MINUTES
            st.tail_monitor.on_anchor(
                anchor_ts,
                spot_usd=snap.spot_usd,
                tau_min=tau_min,
                strikes_gex={k: p.gex_1pct_usd for k, p in b0.strikes.items()},
                source_dropped=b0.source_dropped,
            )

        for s_name in _VALID_SLOTS:
            st.slots[s_name].live_dirty = True
            self._ensure_slot_materialized(
                st,
                s_name,
                eval_ts,
                eval_spot,
                source_kind="anchor",
                force_flip_eval=True,
            )

    def on_0dte_flow_gex_delta(
        self,
        ticker: str,
        ts_utc: datetime,
        strike_usd: float,
        delta_gex_1pct_usd: float,
    ) -> None:
        """Strictly O(1) flow bucket accumulation; kernel smoothing deferred to minute freeze or read."""
        st = self._state(ticker)
        self._maybe_rollover(st, ts_utc)
        st.positions.ingest_0dte_flow_gex_delta(ts_utc, strike_usd, delta_gex_1pct_usd)
        st.slots["0dte"].live_dirty = True

    def on_spot_tick(
        self, ticker: str, ts_utc: datetime, spot_usd: float
    ) -> list[FlipAlertEvent]:
        """O(1) intra-minute tick path: only materializes columns when crossing a 1m boundary."""
        if spot_usd <= 0.0 or not math.isfinite(spot_usd):
            return []
        st = self._state(ticker)
        self._maybe_rollover(st, ts_utc)
        if st.last_ts is not None and ts_utc < st.last_ts:
            return []
        st.last_spot = spot_usd
        st.last_ts = ts_utc

        if not st.vol_history or (ts_utc - st.vol_history[-1].as_of_utc).total_seconds() >= 30.0:
            if not st.vol_history or ts_utc >= st.vol_history[-1].as_of_utc:
                st.vol_history.append(self._current_vol(st, ts_utc, spot_usd))

        minute_sec = (int(ts_utc.timestamp()) // 60) * 60
        for s_name in _VALID_SLOTS:
            book = st.positions.slots.get(s_name)
            if book is None or not book.strikes:
                continue
            rt = st.slots[s_name]
            rt.live_dirty = True
            live_c = rt.columns.live_column
            if live_c is None or minute_sec > live_c.col_time_sec:
                self._ensure_slot_materialized(
                    st,
                    s_name,
                    ts_utc,
                    spot_usd,
                    source_kind="flow_interp",
                    force_flip_eval=(rt.smoothed_vanna_flip is None),
                )

        emitted: list[FlipAlertEvent] = []
        rt0 = st.slots["0dte"]
        if rt0.smoothed_vanna_flip is not None:
            latest_vol = st.latest_vol
            cur_iv = latest_vol.atm_iv if latest_vol is not None else 0.16
            cur_iv_src = latest_vol.iv_source if latest_vol is not None else "fallback_const"
            prev_v = self._prior_vol(st, ts_utc, self.config.hedge_window_min)
            d_iv = (cur_iv - prev_v.atm_iv) if prev_v is not None else 0.0
            evt = rt0.crossing_guard.evaluate(
                ts_utc,
                spot_usd=spot_usd,
                flip_px=rt0.smoothed_vanna_flip,
                delta_iv=d_iv,
                iv_source=cur_iv_src,
            )
            if evt is not None:
                st.alerts.append(evt)
                emitted.append(evt)
        return emitted

    def _slot_metadata(self, st: _TickerSurfaceState) -> dict[str, Any]:
        avail: dict[str, str | None] = {}
        for s_name in _VALID_SLOTS:
            b = st.positions.slots.get(s_name)
            avail[s_name] = (
                b.expiration.isoformat()
                if (b is not None and b.expiration is not None and b.strikes)
                else None
            )
        return avail

    def get_live_dealer_profile(
        self, ticker: str, slot: str = "0dte"
    ) -> dict[str, float]:
        """Return live spot/tau-revalued strike GEX profile for right-axis bars."""
        norm_tk = ticker.strip().upper()
        norm_slot = slot if slot in _VALID_SLOTS else "0dte"
        st = self._tickers.get(norm_tk)
        if st is None or st.last_spot is None:
            return {}
        now_utc = st.last_ts or datetime.now(timezone.utc)
        vol_now = self._current_vol(st, now_utc, st.last_spot)
        book, strikes = st.positions.effective_strikes(norm_slot, vol_now, now_utc)
        if book is None or not strikes:
            return {}
        return {
            f"{k:.1f}": pos.gex_1pct_usd
            for k, pos in strikes.items()
            if math.isfinite(pos.gex_1pct_usd) and abs(pos.gex_1pct_usd) >= 1.0
        }

    def get_matrix_payload(self, ticker: str, slot: str = "0dte") -> dict[str, Any]:
        norm_tk = ticker.strip().upper()
        norm_slot = slot if slot in _VALID_SLOTS else "0dte"
        st = self._tickers.get(norm_tk)
        if st is None:
            return {
                "ticker": norm_tk,
                "slot": norm_slot,
                "expiration": None,
                "available_slots": {"0dte": None, "next": None},
                "session_date_et": None,
                "y_grid": [],
                "col_times_sec": [],
                "gex_cols_musd": [],
                "live_col": None,
                "vanna_flip_series": [],
                "gamma_flip_series": [],
                "freshness": to_dict(
                    evaluate_freshness(
                        None,
                        datetime.now(timezone.utc),
                        self._active_poll_interval_sec,
                        "none",
                    )
                ),
            }

        now_utc = st.last_ts or datetime.now(timezone.utc)
        if st.last_spot is not None:
            self._ensure_slot_materialized(st, norm_slot, now_utc, st.last_spot)
        rt = st.slots[norm_slot]
        book = st.positions.slots.get(norm_slot)
        src_tier = book.source_tier if book is not None else "none"
        freshness = evaluate_freshness(
            book.source_at_utc if book is not None else None,
            now_utc,
            self._effective_poll_interval_sec(now_utc, src_tier),
            src_tier,
        )

        frozen_list = list(rt.columns.frozen_columns)
        col_times = [c.col_time_sec for c in frozen_list]
        gex_cols = [list(c.values_musd) for c in frozen_list]
        vf_series = [
            {"time": c.col_time_sec, "value": c.vanna_flip_px}
            for c in frozen_list
            if c.vanna_flip_px is not None
        ]
        gf_series = [
            {"time": c.col_time_sec, "value": c.gamma_flip_px}
            for c in frozen_list
            if c.gamma_flip_px is not None
        ]
        if rt.columns.live_column is not None and rt.columns.live_column.vanna_flip_px is not None:
            live_t = rt.columns.live_column.col_time_sec
            if not vf_series or vf_series[-1]["time"] < live_t:
                vf_series.append(
                    {"time": live_t, "value": rt.columns.live_column.vanna_flip_px}
                )

        return {
            "ticker": norm_tk,
            "slot": norm_slot,
            "expiration": (
                book.expiration.isoformat()
                if (book is not None and book.expiration is not None)
                else None
            ),
            "available_slots": self._slot_metadata(st),
            "session_date_et": (
                st.session_date.isoformat() if st.session_date is not None else None
            ),
            "y_grid": list(rt.columns.y_grid),
            "col_times_sec": col_times,
            "gex_cols_musd": gex_cols,
            "live_col": _col_to_dict(rt.columns.live_column),
            "vanna_flip_series": vf_series,
            "gamma_flip_series": gf_series,
            "freshness": to_dict(freshness),
        }

    def get_realtime_overlay(
        self,
        ticker: str,
        slot: str = "0dte",
        *,
        last_col_seq: int | None = None,
    ) -> dict[str, Any]:
        norm_tk = ticker.strip().upper()
        norm_slot = slot if slot in _VALID_SLOTS else "0dte"
        st = self._tickers.get(norm_tk)
        if st is None or st.last_spot is None:
            empty_fresh = evaluate_freshness(
                None,
                datetime.now(timezone.utc),
                self._active_poll_interval_sec,
                "none",
            )
            return {
                "active": False,
                "ticker": norm_tk,
                "slot": norm_slot,
                "expiration": None,
                "available_slots": {"0dte": None, "next": None},
                "iv_source": "none",
                "y_grid_meta": None,
                "latest_frozen_col": None,
                "live_col": None,
                "vanna_flip_px": None,
                "gamma_flip_px": None,
                "cex_slice": None,
                "hedging_hud": to_dict(
                    HedgeFlowReading(
                        window_min=self.config.hedge_window_min,
                        net_hedge_flow_usd=0.0,
                        gamma_flow_usd=0.0,
                        vanna_flow_usd=0.0,
                        charm_flow_usd=0.0,
                        cross_residual_usd=0.0,
                        dominant_driver="neutral",
                        is_stale=True,
                    )
                ),
                "tail_monitor": to_dict(TailGammaShiftMonitor().latest),
                "freshness": to_dict(empty_fresh),
                "recent_alerts": [],
            }

        now_utc = st.last_ts or datetime.now(timezone.utc)
        spot = st.last_spot
        self._ensure_slot_materialized(st, norm_slot, now_utc, spot)
        vol_now = self._current_vol(st, now_utc, spot)
        iv_source = (
            "0dte_skew_proxy"
            if (norm_slot == "next" and vol_now.iv_source == "chain_0dte")
            else vol_now.iv_source
        )

        rt = st.slots[norm_slot]
        book, strikes = st.positions.effective_strikes(norm_slot, vol_now, now_utc)
        src_tier = book.source_tier if book is not None else "none"
        freshness = evaluate_freshness(
            book.source_at_utc if book is not None else None,
            now_utc,
            self._effective_poll_interval_sec(now_utc, src_tier),
            src_tier,
        )

        y_grid = rt.columns.y_grid
        grid_meta = (
            {
                "min": y_grid[0],
                "max": y_grid[-1],
                "step": round(y_grid[1] - y_grid[0], 4) if len(y_grid) > 1 else 2.5,
                "count": len(y_grid),
            }
            if y_grid
            else None
        )

        if book is not None and book.expiration is not None and strikes:
            tau_now = expiry_tau_years(book.expiration, now_utc)
            cex_slice = compute_discrete_cex_slice(
                strikes,
                forward_usd=vol_now.forward_usd,
                tau_years=tau_now,
                horizon_min=self.config.cex_horizon_min,
            )
            prev_vol = self._prior_vol(st, now_utc, self.config.hedge_window_min) or vol_now
            tau_prev = expiry_tau_years(book.expiration, prev_vol.as_of_utc)

            # [Change 2026-12-16 | Scheme A: 5m-scaled IV rate fallback between ~15m chain_snapshot polls]
            # Reason:
            #   Upstream SPX chain_snapshot refreshes every ~15m (median ~904s) while HUD window is 5m.
            #   During the ~10m between refreshes, on_spot_tick copies the same atm_iv into vol_history,
            #   so (vol_now.atm_iv - prev_vol.atm_iv) == 0 and vanna_flow_usd stayed 0 for ~2/3 of the day.
            # Math:
            #   If the 5m window has a real IV change, use it directly ("window"). Otherwise, when we have
            #   two distinct real chain_snapshot updates (sigma_{k-1} at t_{k-1}, sigma_k at t_k) and the
            #   latest snapshot is <= 30m old, scale the real snapshot IV rate to the HUD window:
            #     d_sigma_window = (sigma_k - sigma_{k-1}) * min(dt_snap, window_sec) / dt_snap
            #   Capping the numerator by dt_snap prevents upscaling if two snapshots ever arrive < window_sec apart.
            raw_window_d_sigma = vol_now.atm_iv - prev_vol.atm_iv
            d_sigma_override: float | None = None
            vanna_iv_mode = "flat"
            if abs(raw_window_d_sigma) > 1e-9:
                vanna_iv_mode = "window"
            elif st.latest_vol is not None and st.prev_real_vol is not None:
                snap_age_sec = (now_utc - st.latest_vol.as_of_utc).total_seconds()
                dt_snap_sec = (
                    st.latest_vol.as_of_utc - st.prev_real_vol.as_of_utc
                ).total_seconds()
                snap_d_sigma = st.latest_vol.atm_iv - st.prev_real_vol.atm_iv
                if (
                    0.0 <= snap_age_sec <= 1800.0
                    and dt_snap_sec >= 60.0
                    and abs(snap_d_sigma) > 1e-9
                ):
                    window_sec = max(60.0, float(self.config.hedge_window_min) * 60.0)
                    d_sigma_override = snap_d_sigma * (
                        min(dt_snap_sec, window_sec) / dt_snap_sec
                    )
                    vanna_iv_mode = "scaled_snapshot"

            hedge = compute_net_hedge_flow(
                strikes,
                vol_now=vol_now,
                vol_prev=prev_vol,
                tau_now=tau_now,
                tau_prev=tau_prev,
                window_min=self.config.hedge_window_min,
                moneyness_window=self.config.hedge_moneyness_window,
                is_stale=freshness.is_stale,
                d_sigma_override=d_sigma_override,
            )
        else:
            cex_slice = None
            vanna_iv_mode = "flat"
            hedge = HedgeFlowReading(
                window_min=self.config.hedge_window_min,
                net_hedge_flow_usd=0.0,
                gamma_flow_usd=0.0,
                vanna_flow_usd=0.0,
                charm_flow_usd=0.0,
                cross_residual_usd=0.0,
                dominant_driver="neutral",
                is_stale=freshness.is_stale,
            )

        hud_dict = asdict(hedge)
        hud_dict["iv_source"] = iv_source
        hud_dict["vanna_iv_mode"] = vanna_iv_mode

        latest_frozen_payload = (
            None
            if (
                last_col_seq is not None
                and rt.latest_frozen_col is not None
                and rt.latest_frozen_col.col_seq == last_col_seq
            )
            else _col_to_dict(rt.latest_frozen_col)
        )

        return {
            "active": bool(strikes),
            "ticker": norm_tk,
            "slot": norm_slot,
            "expiration": (
                book.expiration.isoformat()
                if (book is not None and book.expiration is not None)
                else None
            ),
            "available_slots": self._slot_metadata(st),
            "iv_source": iv_source,
            "y_grid_meta": grid_meta,
            "latest_frozen_col": latest_frozen_payload,
            "live_col": _col_to_dict(rt.columns.live_column),
            "vanna_flip_px": rt.smoothed_vanna_flip,
            "gamma_flip_px": rt.smoothed_gamma_flip,
            "cex_slice": cex_slice,
            "hedging_hud": hud_dict,
            "tail_monitor": to_dict(st.tail_monitor.latest),
            "freshness": to_dict(freshness),
            "recent_alerts": [to_dict(a) for a in list(st.alerts)[-5:]],
        }
