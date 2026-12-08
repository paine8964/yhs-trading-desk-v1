"""Unit-isolated Dual-Track Hybrid Live GEX Engine with BSM revaluation, O(1) flow buckets, and dg/dt."""

from __future__ import annotations

import math
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from statistics import median
from typing import Any

from core.engine.clock import ET_ZONE
from core.engine.dedup import FlowAggregateDiffer
from core.engine.schemas import (
    ChainGeneration,
    DealerGexSnapshot,
    DealerHeatmapSnapshot,
    HybridGexSnapshot,
    OptionContract,
    parse_utc_ts,
)
from core.options_math.bsm import MAX_IV, bsm_greeks, solve_forward_iv, tau_years_act365

VALID_TRACK_MODES = frozenset({"auto", "pro_only", "pro_plus_only"})
ACTIVE_BUY_SIDES = frozenset({"at_ask", "above_ask", "above_mid"})
ACTIVE_SELL_SIDES = frozenset({"at_bid", "below_bid", "below_mid"})
CAPABILITY_UNAVAILABLE_STATUSES = frozenset(
    {"disabled", "tier_unavailable", "paused_quota", "unavailable", "unauthorized", "off", "false"}
)

DEFAULT_ATM_IV = 0.25
DEEP_OTM_GAMMA_FLOOR = 1e-6
FLOW_BUCKET_SEC = 15
FLOW_MAX_BUCKETS = 80
HISTORY_BUCKET_SEC = 15
HISTORY_MAX_FRAMES = 40
FLOW_SATURATION_MULT = 1.5
WEIGHT_VOL_GT_OI = 1.25
WEIGHT_VOL_LE_OI = 0.75
WEIGHT_SWEEP = 1.20
WALL_EROSION_RATE_THRESHOLD = 0.15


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


def _norm_ticker(ticker: Any) -> str:
    if type(ticker) is str:
        return ticker.strip().upper()
    if ticker is None:
        return ""
    return str(ticker).strip().upper()


def _norm_strike(strike: float) -> float:
    return round(float(strike), 4)


def _ensure_utc(ts: Any) -> datetime:
    if type(ts) is datetime and ts.tzinfo is timezone.utc:
        return ts
    return parse_utc_ts(ts)


def _extract_event_ts(record: dict[str, Any]) -> datetime | None:
    for key in ("occurred_at", "bucket_end_at", "bucket_start_at", "_received_at", "ts_utc"):
        raw = record.get(key)
        if raw is None or raw == "":
            continue
        if type(raw) is datetime and raw.tzinfo is timezone.utc:
            return raw
        try:
            return parse_utc_ts(raw)
        except ValueError:
            continue
    return None


def _seconds_to_rth_close(ts_utc: datetime) -> float:
    et = ts_utc.astimezone(ET_ZONE)
    if et.weekday() >= 5:
        return 0.0
    close_dt = et.replace(hour=16, minute=0, second=0, microsecond=0)
    return max(0.0, (close_dt - et).total_seconds())


def _fmt_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _stringify_profile(profile: dict[float, float]) -> dict[str, float]:
    return {str(float(k)): float(v) for k, v in sorted(profile.items())}


def hybrid_gex_snapshot_to_dict(snap: HybridGexSnapshot) -> dict[str, Any]:
    """Serialize HybridGexSnapshot to JSON-ready dict matching Spec §5.4."""
    return {
        "ticker": snap.ticker,
        "as_of_utc": _fmt_utc(snap.as_of_utc),
        "spot_usd": snap.spot_usd,
        "track_mode": snap.track_mode,
        "active_track": snap.active_track,
        "surface_anchor_as_of_utc": _fmt_utc(snap.surface_anchor_as_of_utc),
        "orb_anchor_as_of_utc": _fmt_utc(snap.orb_anchor_as_of_utc),
        "anchor_source": snap.anchor_source,
        "orb_source": snap.orb_source,
        "total_gex_usd": snap.total_gex_usd,
        "orb_total_gex_usd": snap.orb_total_gex_usd,
        "call_wall": snap.call_wall,
        "put_wall": snap.put_wall,
        "king_strike": snap.king_strike,
        "gamma_flip": snap.gamma_flip,
        "walls_repaired": snap.walls_repaired,
        "surface_call_wall": snap.surface_call_wall,
        "surface_put_wall": snap.surface_put_wall,
        "surface_gamma_flip": snap.surface_gamma_flip,
        "regime": snap.regime,
        "orb_regime": snap.orb_regime,
        "model_divergence": snap.model_divergence,
        "hybrid_profile": _stringify_profile(snap.hybrid_profile),
        "anchor_profile": _stringify_profile(snap.anchor_profile),
        "flow_delta_profile": _stringify_profile(snap.flow_delta_profile),
        "dg_dt_60s": _stringify_profile(snap.dg_dt_60s),
        "dg_dt_300s": _stringify_profile(snap.dg_dt_300s),
        "total_gex_dg_dt_60s": snap.total_gex_dg_dt_60s,
        "total_gex_dg_dt_300s": snap.total_gex_dg_dt_300s,
        "orb_total_gex_dg_dt_60s": snap.orb_total_gex_dg_dt_60s,
        "orb_total_gex_dg_dt_300s": snap.orb_total_gex_dg_dt_300s,
        "wall_erosion_flags": list(snap.wall_erosion_flags),
    }


def _select_walls_from_profile(
    profile: dict[float, float], spot: float
) -> tuple[float | None, float | None]:
    """Match gex.py wall selection verbatim: Call Wall (K>=S, G>0), Put Wall (K<=S, prefer G<0)."""
    call_candidates = [(k, v) for k, v in profile.items() if k >= spot and v > 0.0]
    call_wall = (
        max(call_candidates, key=lambda kv: (kv[1], -abs(kv[0] - spot), kv[0]))[0]
        if call_candidates
        else None
    )

    put_neg = [(k, v) for k, v in profile.items() if k <= spot and v < 0.0]
    if put_neg:
        put_wall = max(put_neg, key=lambda kv: (abs(kv[1]), -abs(kv[0] - spot), -kv[0]))[0]
    else:
        put_pos = [(k, v) for k, v in profile.items() if k <= spot and v > 0.0]
        put_wall = (
            max(put_pos, key=lambda kv: (kv[1], -abs(kv[0] - spot), -kv[0]))[0]
            if put_pos
            else None
        )

    return call_wall, put_wall


def _nearest_zero_crossing(profile: dict[float, float], spot: float) -> float | None:
    """Match gex.py gamma flip linear interpolation verbatim."""
    if len(profile) < 2:
        return None
    items = sorted(profile.items())
    crossings: list[float] = []
    for idx in range(len(items) - 1):
        k0, v0 = items[idx]
        k1, v1 = items[idx + 1]
        if v0 == 0.0:
            crossings.append(k0)
        elif (v0 < 0.0 < v1) or (v0 > 0.0 > v1):
            crossings.append(k0 + (k1 - k0) * (abs(v0) / (abs(v0) + abs(v1))))
    if items[-1][1] == 0.0:
        crossings.append(items[-1][0])
    if not crossings:
        return None
    return min(crossings, key=lambda x: abs(x - spot))


def _resolve_contract_gamma(
    contract: OptionContract,
    spot: float,
    tau_years: float,
    norm_right: str,
    fallback_iv: float | None = None,
) -> float | None:
    gamma = _finite_float(contract.gamma)
    if gamma is not None and gamma >= 0.0:
        return gamma

    sigma: float | None = None
    bid = _finite_float(contract.bid_usd)
    ask = _finite_float(contract.ask_usd)
    if bid is not None and ask is not None and bid > 0.0 and ask >= bid and (ask - bid) <= 25.0:
        mid = 0.5 * (bid + ask)
        if mid >= 0.10:
            sigma = solve_forward_iv(spot, contract.strike_usd, tau_years, mid, norm_right)

    if sigma is None:
        up_iv = _finite_float(contract.implied_vol)
        if up_iv is not None and 0.0 < up_iv <= MAX_IV:
            sigma = up_iv

    if sigma is None and fallback_iv is not None and 0.0 < fallback_iv <= MAX_IV:
        sigma = fallback_iv

    if sigma is None:
        return None

    return bsm_greeks(spot, contract.strike_usd, tau_years, sigma, norm_right)["gamma"]


def _extract_0dte_heatmap_profile(
    snap: DealerHeatmapSnapshot,
    as_of: datetime,
) -> dict[float, float]:
    """Extract nearest upcoming expiration (exp >= session_date_et) per-1%-move profile."""
    session_date_et = as_of.astimezone(ET_ZONE).date()
    valid_cells: list[tuple[date, float, float]] = []
    for cell in snap.cells:
        k_val = _finite_float(cell.strike_usd)
        gex_val = _finite_float(cell.net_dealer_gex_usd)
        if k_val is None or k_val <= 0.0 or gex_val is None:
            continue
        raw_exp = cell.expiration
        if isinstance(raw_exp, datetime):
            exp_date = raw_exp.date()
        elif isinstance(raw_exp, date):
            exp_date = raw_exp
        elif isinstance(raw_exp, str):
            try:
                exp_date = date.fromisoformat(raw_exp.strip())
            except ValueError:
                continue
        else:
            continue
        valid_cells.append((exp_date, _norm_strike(k_val), gex_val))

    if not valid_cells:
        return {}

    cell_exps = {exp for exp, _, _ in valid_cells}
    upcoming = [exp for exp in cell_exps if exp >= session_date_et]
    target_exp = min(upcoming) if upcoming else max(cell_exps)

    profile: dict[float, float] = {}
    for exp, k_val, gex_val in valid_cells:
        if exp == target_exp:
            profile[k_val] = profile.get(k_val, 0.0) + gex_val
    return dict(sorted(profile.items()))


def _classify_regime(total_gex: float | None) -> str:
    if total_gex is None or not math.isfinite(total_gex):
        return "neutral"
    if total_gex > 0.0:
        return "positive_gamma"
    if total_gex < 0.0:
        return "negative_gamma"
    return "neutral"


@dataclass
class _SurfaceAnchor:
    profile: dict[float, float]
    anchor_ts: datetime
    anchor_spot: float
    anchor_tau: float
    anchor_iv: float
    anchor_iv_known: bool
    source: str


@dataclass
class _OrbAnchor:
    snap: DealerGexSnapshot
    anchor_ts: datetime
    source: str


@dataclass
class _FlowBucket:
    bucket_start: int
    first_ts: float
    last_ts: float
    strikes: dict[float, float] = field(default_factory=dict)


@dataclass
class _HistoryFrame:
    ts_epoch: float
    bucket_15s: int
    anchor_seq: int
    hybrid_profile: dict[float, float]
    total_gex_usd: float
    orb_total_gex_usd: float | None


@dataclass
class _TickerState:
    last_ts: datetime | None = None
    last_spot: float | None = None
    last_atm_iv: float | None = None
    anchor_seq: int = 0
    pro_surface: _SurfaceAnchor | None = None
    pro_plus_surface: _SurfaceAnchor | None = None
    warmup_surface: _SurfaceAnchor | None = None
    pro_orb: _OrbAnchor | None = None
    pro_plus_orb: _OrbAnchor | None = None
    flow_buckets: OrderedDict[int, _FlowBucket] = field(default_factory=OrderedDict)
    latest_flow_bucket_key: int = -1
    history: deque[_HistoryFrame] = field(default_factory=lambda: deque(maxlen=HISTORY_MAX_FRAMES))


class HybridGexEngine:
    """Dual-track (Pro / Pro+) Hybrid Live GEX Engine with strict Surface vs Orb unit isolation."""

    def __init__(
        self,
        *,
        track_mode: str = "auto",
        dealer_absorption_lambda: float = 0.35,
        flow_half_life_sec: float = 300.0,
        rho_min: float = 0.25,
        rho_max: float = 3.0,
        pro_plus_stale_sec: float = 600.0,
    ) -> None:
        if track_mode not in VALID_TRACK_MODES:
            raise ValueError(
                f"track_mode must be one of {sorted(VALID_TRACK_MODES)}, got {track_mode!r}"
            )
        lam = _finite_float(dealer_absorption_lambda)
        if lam is None or lam < 0.0:
            raise ValueError(
                f"dealer_absorption_lambda must be finite >= 0, got {dealer_absorption_lambda!r}"
            )
        half_life = _finite_float(flow_half_life_sec)
        if half_life is None or half_life <= 0.0:
            raise ValueError(
                f"flow_half_life_sec must be finite > 0, got {flow_half_life_sec!r}"
            )
        r_min = _finite_float(rho_min)
        r_max = _finite_float(rho_max)
        if r_min is None or r_min <= 0.0 or r_max is None or r_max < r_min:
            raise ValueError(f"Invalid rho bounds: rho_min={rho_min!r}, rho_max={rho_max!r}")
        stale = _finite_float(pro_plus_stale_sec)
        if stale is None or stale <= 0.0:
            raise ValueError(
                f"pro_plus_stale_sec must be finite > 0, got {pro_plus_stale_sec!r}"
            )

        self.track_mode = track_mode
        self.dealer_absorption_lambda = lam
        self.flow_half_life_sec = half_life
        self.rho_min = r_min
        self.rho_max = r_max
        self.pro_plus_stale_sec = stale

        self._tickers: dict[str, _TickerState] = {}
        self._differ = FlowAggregateDiffer(max_size=10_000)
        self._capabilities: dict[str, str] = {}

    def reset(self) -> None:
        """Clear all per-ticker anchors, flow buckets, history ring buffers, and dedup LRU."""
        self._tickers.clear()
        self._differ.clear()
        self._capabilities.clear()

    @property
    def capabilities(self) -> dict[str, str]:
        """Return defensive copy of Pro+ channel capability statuses."""
        return {
            "dealer_gex_live": self._capabilities.get("dealer_gex_live", "unknown"),
            "dealer_heatmap_live_gex": self._capabilities.get("dealer_heatmap_live_gex", "unknown"),
            "dealer_heatmap_live_vex": self._capabilities.get("dealer_heatmap_live_vex", "unknown"),
        }

    def _is_pro_plus_channel_disabled(self, channel: str) -> bool:
        status = self._capabilities.get(channel)
        return status is not None and status in CAPABILITY_UNAVAILABLE_STATUSES

    def on_capabilities(self, caps: dict[str, Any]) -> None:
        """Record Relay /capabilities Pro+ channel availability metadata."""
        if not isinstance(caps, dict):
            return
        channels_obj: Any = None
        pro_plus = caps.get("pro_plus")
        if isinstance(pro_plus, dict) and isinstance(pro_plus.get("channels"), dict):
            channels_obj = pro_plus["channels"]
        elif isinstance(caps.get("channels"), dict):
            channels_obj = caps["channels"]
        else:
            channels_obj = caps

        if not isinstance(channels_obj, dict):
            return
        for key in ("dealer_gex_live", "dealer_heatmap_live_gex", "dealer_heatmap_live_vex"):
            val = channels_obj.get(key)
            if val is not None:
                self._capabilities[key] = str(val).strip().lower()

    def on_index_tick(self, ticker: str, ts_utc: datetime, spot: float) -> None:
        """O(1) update of latest underlying spot and monotonic clock per ticker."""
        norm = _norm_ticker(ticker)
        s_val = _finite_float(spot)
        if not norm or s_val is None or s_val <= 0.0:
            return
        ts = _ensure_utc(ts_utc)
        state = self._tickers.setdefault(norm, _TickerState())
        if state.last_ts is None or ts >= state.last_ts:
            state.last_ts = ts
            state.last_spot = s_val

    def on_chain(
        self,
        chain: ChainGeneration,
        tau_years: float,
        atm_iv: float | None = None,
    ) -> None:
        """Update cached ATM IV and compute cold-start Standard OI surface (per-1%-move scale)."""
        norm = _norm_ticker(chain.ticker)
        spot = _finite_float(chain.spot_usd)
        tau = _finite_float(tau_years)
        if not norm or spot is None or spot <= 0.0 or tau is None or tau <= 0.0:
            return

        as_of = _ensure_utc(chain.as_of_utc)
        state = self._tickers.setdefault(norm, _TickerState())
        if state.last_ts is None or as_of >= state.last_ts:
            state.last_ts = as_of
            state.last_spot = spot

        iv_val = _finite_float(atm_iv)
        if iv_val is not None and 0.0 < iv_val <= MAX_IV:
            state.last_atm_iv = iv_val
        elif chain.contracts:
            near_ivs: list[float] = []
            for contract in chain.contracts:
                k_val = _finite_float(contract.strike_usd)
                c_iv = _finite_float(contract.implied_vol)
                if (
                    k_val is not None
                    and abs(k_val - spot) <= 15.0
                    and c_iv is not None
                    and 0.0 < c_iv <= MAX_IV
                ):
                    near_ivs.append(c_iv)
            if near_ivs:
                state.last_atm_iv = float(median(near_ivs))

        resolved_iv = state.last_atm_iv if state.last_atm_iv is not None else DEFAULT_ATM_IV

        has_oi = False
        profile: dict[float, float] = {}
        scale = 100.0 * (spot * spot) * 0.01

        for contract in chain.contracts:
            oi = contract.open_interest
            if oi is None or isinstance(oi, bool) or oi < 0:
                continue
            k_val = _finite_float(contract.strike_usd)
            if k_val is None or k_val <= 0.0:
                continue
            right_raw = contract.right.strip().upper() if isinstance(contract.right, str) else ""
            if right_raw in ("C", "CALL"):
                norm_right = "C"
                sign = 1.0
            elif right_raw in ("P", "PUT"):
                norm_right = "P"
                sign = -1.0
            else:
                continue

            has_oi = True
            gamma = _resolve_contract_gamma(
                contract, spot, tau, norm_right, fallback_iv=resolved_iv
            )
            if gamma is None:
                continue
            k_key = _norm_strike(k_val)
            profile[k_key] = profile.get(k_key, 0.0) + sign * float(oi) * gamma * scale

        if has_oi and profile:
            state.warmup_surface = _SurfaceAnchor(
                profile=dict(sorted(profile.items())),
                anchor_ts=as_of,
                anchor_spot=spot,
                anchor_tau=tau,
                anchor_iv=resolved_iv,
                anchor_iv_known=state.last_atm_iv is not None,
                source="warmup_std_oi",
            )
            state.anchor_seq += 1

    def on_dealer_heatmap(self, snap: DealerHeatmapSnapshot) -> None:
        """Ingest Pro 5m dealer_heatmap (per-1%-move $10^9 scale) surface anchor."""
        if self.track_mode == "pro_plus_only":
            return
        self._ingest_surface_heatmap(snap, is_pro_plus=False)

    def on_dealer_heatmap_live_gex(self, snap: DealerHeatmapSnapshot) -> None:
        """Ingest Pro+ dealer_heatmap_live_gex (per-1%-move $10^9 scale) surface anchor."""
        if self.track_mode == "pro_only":
            return
        self._ingest_surface_heatmap(snap, is_pro_plus=True)

    def _ingest_surface_heatmap(
        self, snap: DealerHeatmapSnapshot, *, is_pro_plus: bool
    ) -> None:
        norm = _norm_ticker(snap.ticker)
        spot = _finite_float(snap.spot_usd)
        if not norm or spot is None or spot <= 0.0:
            return

        as_of = _ensure_utc(snap.generated_at_utc)
        profile = _extract_0dte_heatmap_profile(snap, as_of)
        if not profile:
            return

        state = self._tickers.setdefault(norm, _TickerState())
        existing = state.pro_plus_surface if is_pro_plus else state.pro_surface
        if existing is not None and as_of < existing.anchor_ts:
            return

        anchor_tau = tau_years_act365(_seconds_to_rth_close(as_of))
        anchor_iv_known = state.last_atm_iv is not None
        anchor_iv = state.last_atm_iv if anchor_iv_known else DEFAULT_ATM_IV
        anchor = _SurfaceAnchor(
            profile=profile,
            anchor_ts=as_of,
            anchor_spot=spot,
            anchor_tau=anchor_tau,
            anchor_iv=anchor_iv,
            anchor_iv_known=anchor_iv_known,
            source="pro_plus_heatmap" if is_pro_plus else "pro_heatmap",
        )

        if is_pro_plus:
            state.pro_plus_surface = anchor
        else:
            state.pro_surface = anchor

        state.anchor_seq += 1
        if state.last_ts is None or as_of >= state.last_ts:
            state.last_ts = as_of
            state.last_spot = spot

        self._prune_flow_buckets(state)
        self._record_anchor_history(state, as_of, spot)

    def on_dealer_gex(self, snap: DealerGexSnapshot) -> None:
        """Ingest Pro 5m dealer_gex Orb authority snapshot (isolated from Surface profile)."""
        if self.track_mode == "pro_plus_only":
            return
        self._ingest_orb_snapshot(snap, is_pro_plus=False)

    def on_dealer_gex_live(self, snap: DealerGexSnapshot) -> None:
        """Ingest Pro+ 60s dealer_gex_live Orb authority snapshot (isolated from Surface profile)."""
        if self.track_mode == "pro_only":
            return
        self._ingest_orb_snapshot(snap, is_pro_plus=True)

    def _ingest_orb_snapshot(self, snap: DealerGexSnapshot, *, is_pro_plus: bool) -> None:
        norm = _norm_ticker(snap.ticker)
        spot = _finite_float(snap.spot_usd)
        if not norm or spot is None or spot <= 0.0:
            return

        as_of = _ensure_utc(snap.snapshot_at_utc)
        state = self._tickers.setdefault(norm, _TickerState())
        existing = state.pro_plus_orb if is_pro_plus else state.pro_orb
        if existing is not None and as_of < existing.anchor_ts:
            return

        anchor = _OrbAnchor(
            snap=snap,
            anchor_ts=as_of,
            source="pro_plus_gex" if is_pro_plus else "pro_gex",
        )
        if is_pro_plus:
            state.pro_plus_orb = anchor
        else:
            state.pro_orb = anchor

        state.anchor_seq += 1
        if state.last_ts is None or as_of >= state.last_ts:
            state.last_ts = as_of
            state.last_spot = spot

        self._record_anchor_history(state, as_of, spot)

    def on_flow(self, record: dict[str, Any], event_ts: datetime | None = None) -> None:
        """Strictly O(1) incremental 0DTE single-leg flow bucketing; never evaluates BSM."""
        if not isinstance(record, dict):
            return

        rec_get = record.get

        raw_dte = rec_get("min_dte")
        if type(raw_dte) is int:
            if raw_dte != 0:
                return
        elif _int_or_none(raw_dte) != 0:
            return

        raw_side = rec_get("side")
        if type(raw_side) is str:
            if raw_side in ACTIVE_BUY_SIDES:
                s_aggr = 1.0
            elif raw_side in ACTIVE_SELL_SIDES:
                s_aggr = -1.0
            else:
                norm_side = raw_side.strip().lower()
                if norm_side in ACTIVE_BUY_SIDES:
                    s_aggr = 1.0
                elif norm_side in ACTIVE_SELL_SIDES:
                    s_aggr = -1.0
                else:
                    return
        else:
            return

        raw_kind = rec_get("kind")
        if raw_kind is None:
            raw_kind = rec_get("record_type") or "order"
        if raw_kind != "order" and str(raw_kind).strip().lower() != "order":
            return

        raw_right = rec_get("right")
        if raw_right != "C" and raw_right != "P":
            if not (isinstance(raw_right, str) and raw_right.strip().upper() in ("C", "P", "CALL", "PUT")):
                return

        raw_min_k = rec_get("min_strike_usd")
        raw_max_k = rec_get("max_strike_usd")
        if type(raw_min_k) is float and type(raw_max_k) is float:
            if raw_min_k <= 0.0 or raw_max_k <= 0.0 or not math.isfinite(raw_min_k):
                return
            if raw_min_k != raw_max_k and abs(raw_min_k - raw_max_k) > 1e-6:
                return
            strike = round(raw_min_k, 4)
        else:
            min_k = _finite_float(raw_min_k)
            max_k = _finite_float(raw_max_k)
            if min_k is None and max_k is None:
                single_k = _finite_float(rec_get("strike_usd"))
                if single_k is None or single_k <= 0.0:
                    return
                strike = round(single_k, 4)
            else:
                if min_k is None or max_k is None or min_k <= 0.0 or max_k <= 0.0:
                    return
                if min_k != max_k and abs(min_k - max_k) > 1e-6:
                    return
                strike = round(min_k, 4)

        raw_contracts = rec_get("contracts")
        if type(raw_contracts) is int:
            if raw_contracts <= 0:
                return
            contracts = raw_contracts
        else:
            c_val = _non_negative_int(raw_contracts)
            if c_val is None or c_val <= 0:
                return
            contracts = c_val

        if event_ts is not None:
            ts = (
                event_ts
                if (type(event_ts) is datetime and event_ts.tzinfo is timezone.utc)
                else _ensure_utc(event_ts)
            )
        else:
            ts = _extract_event_ts(record)
            if ts is None:
                return
        ts_epoch = ts.timestamp()

        raw_ticker = rec_get("ticker")
        ticker = "SPX" if (raw_ticker is None or raw_ticker == "SPX") else _norm_ticker(raw_ticker)
        if not ticker:
            ticker = "SPX"

        raw_prem = rec_get("premium_usd")
        if type(raw_prem) is float and raw_prem >= 0.0 and math.isfinite(raw_prem):
            premium_usd = raw_prem
        else:
            premium = _finite_float(raw_prem)
            premium_usd = premium if (premium is not None and premium >= 0.0) else 0.0

        raw_agg = rec_get("aggregate_id")
        if type(raw_agg) is str and raw_agg:
            agg_id = raw_agg if (raw_agg[0] != " " and raw_agg[-1] != " ") else raw_agg.strip()
        else:
            agg_id = str(raw_agg or "").strip()
        if agg_id:
            delta_contracts, _ = self._differ.diff(agg_id, contracts, premium_usd, ts_epoch)
        else:
            delta_contracts = contracts

        if delta_contracts <= 0:
            return

        weight = (
            WEIGHT_VOL_GT_OI
            if rec_get("volume_greater_than_oi")
            else WEIGHT_VOL_LE_OI
        )
        if rec_get("has_sweep"):
            weight *= WEIGHT_SWEEP

        # Both Calls and Puts have positive Gamma: client buy (+1) -> dealer short Gamma (-1).
        signed_qty = weight * (-s_aggr) * float(delta_contracts)

        state = self._tickers.setdefault(ticker, _TickerState())
        if state.last_ts is None or ts > state.last_ts:
            state.last_ts = ts

        bucket_key = (int(ts_epoch) // FLOW_BUCKET_SEC) * FLOW_BUCKET_SEC
        if (
            state.latest_flow_bucket_key >= 0
            and bucket_key <= state.latest_flow_bucket_key - FLOW_MAX_BUCKETS * FLOW_BUCKET_SEC
        ):
            return

        bucket = state.flow_buckets.get(bucket_key)
        if bucket is None:
            bucket = _FlowBucket(
                bucket_start=bucket_key,
                first_ts=ts_epoch,
                last_ts=ts_epoch,
                strikes={strike: signed_qty},
            )
            state.flow_buckets[bucket_key] = bucket
            if bucket_key > state.latest_flow_bucket_key:
                state.latest_flow_bucket_key = bucket_key
            while len(state.flow_buckets) > FLOW_MAX_BUCKETS:
                oldest_key = min(state.flow_buckets)
                del state.flow_buckets[oldest_key]
        else:
            if ts_epoch < bucket.first_ts:
                bucket.first_ts = ts_epoch
            if ts_epoch > bucket.last_ts:
                bucket.last_ts = ts_epoch
            bucket.strikes[strike] = bucket.strikes.get(strike, 0.0) + signed_qty

    def _prune_flow_buckets(self, state: _TickerState) -> None:
        """Prune flow buckets <= oldest live surface anchor so historical flow never double-counts."""
        if not state.flow_buckets:
            return
        anchor_epochs: list[float] = []
        if self.track_mode == "pro_only":
            if state.pro_surface is not None:
                anchor_epochs.append(state.pro_surface.anchor_ts.timestamp())
        elif self.track_mode == "pro_plus_only":
            if state.pro_plus_surface is not None:
                anchor_epochs.append(state.pro_plus_surface.anchor_ts.timestamp())
        else:
            if state.pro_surface is not None:
                anchor_epochs.append(state.pro_surface.anchor_ts.timestamp())
            if state.pro_plus_surface is not None:
                anchor_epochs.append(state.pro_plus_surface.anchor_ts.timestamp())

        if not anchor_epochs:
            return
        cutoff = min(anchor_epochs)
        stale_keys = [
            key for key, bucket in state.flow_buckets.items() if bucket.last_ts <= cutoff
        ]
        for key in stale_keys:
            del state.flow_buckets[key]

    def _select_tracks(
        self, state: _TickerState, as_of: datetime
    ) -> tuple[_SurfaceAnchor | None, _OrbAnchor | None, str]:
        as_of_ep = as_of.timestamp()

        if self.track_mode == "pro_only":
            surface = state.pro_surface or state.warmup_surface
            orb = state.pro_orb
            return surface, orb, "pro"

        if self.track_mode == "pro_plus_only":
            has_pro_plus = state.pro_plus_surface is not None or state.pro_plus_orb is not None
            surface = state.pro_plus_surface or state.warmup_surface
            orb = state.pro_plus_orb
            return surface, orb, ("pro_plus" if has_pro_plus else "warmup")

        # track_mode == "auto"
        surface_cap_ok = not self._is_pro_plus_channel_disabled("dealer_heatmap_live_gex")
        orb_cap_ok = not self._is_pro_plus_channel_disabled("dealer_gex_live")
        pp_surface_fresh = (
            surface_cap_ok
            and state.pro_plus_surface is not None
            and (as_of_ep - state.pro_plus_surface.anchor_ts.timestamp()) <= self.pro_plus_stale_sec
        )
        pp_orb_fresh = (
            orb_cap_ok
            and state.pro_plus_orb is not None
            and (as_of_ep - state.pro_plus_orb.anchor_ts.timestamp()) <= self.pro_plus_stale_sec
        )

        if pp_surface_fresh:
            surface = state.pro_plus_surface
        elif state.pro_surface is not None:
            surface = state.pro_surface
        else:
            surface = state.warmup_surface

        if pp_orb_fresh:
            orb = state.pro_plus_orb
        elif state.pro_orb is not None:
            orb = state.pro_orb
        else:
            orb = None

        if pp_surface_fresh or pp_orb_fresh:
            active_track = "pro_plus"
        elif state.pro_surface is not None or state.pro_orb is not None:
            active_track = "pro"
        else:
            active_track = "warmup"

        return surface, orb, active_track

    def _evaluate_profiles(
        self,
        state: _TickerState,
        surface: _SurfaceAnchor | None,
        as_of: datetime,
        spot: float,
        tau_t: float,
        sigma_t: float,
    ) -> tuple[dict[float, float], dict[float, float], dict[float, float]]:
        anchor_profile: dict[float, float] = dict(surface.profile) if surface is not None else {}
        reval_profile: dict[float, float] = {}

        if surface is not None:
            s0 = surface.anchor_spot
            tau0 = surface.anchor_tau
            iv0 = surface.anchor_iv if surface.anchor_iv_known else sigma_t
            same_state = (
                spot == s0
                and abs(tau_t - tau0) <= 1e-12
                and abs(sigma_t - iv0) <= 1e-12
            )
            spot_ratio_sq = (spot / s0) ** 2
            for strike, g_anchor in surface.profile.items():
                if same_state:
                    rho = 1.0
                else:
                    gamma_0 = bsm_greeks(s0, strike, tau0, iv0, "C")["gamma"]
                    if gamma_0 < DEEP_OTM_GAMMA_FLOOR:
                        rho = 1.0
                    else:
                        gamma_t = bsm_greeks(spot, strike, tau_t, sigma_t, "C")["gamma"]
                        raw_rho = (gamma_t / gamma_0) * spot_ratio_sq
                        rho = min(self.rho_max, max(self.rho_min, raw_rho))
                reval_profile[strike] = g_anchor * rho

        as_of_ep = as_of.timestamp()
        anchor_ep = surface.anchor_ts.timestamp() if surface is not None else None

        weighted_qty: dict[float, float] = {}
        for bucket in state.flow_buckets.values():
            if anchor_ep is not None and bucket.last_ts <= anchor_ep:
                continue
            if bucket.first_ts > as_of_ep:
                continue
            age_sec = max(0.0, as_of_ep - bucket.last_ts)
            decay = 2.0 ** (-age_sec / self.flow_half_life_sec)
            for strike, qty in bucket.strikes.items():
                weighted_qty[strike] = weighted_qty.get(strike, 0.0) + decay * qty

        peak_anchor = max((abs(v) for v in anchor_profile.values()), default=0.0)
        flow_cap = FLOW_SATURATION_MULT * peak_anchor if peak_anchor > 0.0 else None

        flow_delta_profile: dict[float, float] = {}
        scale = 100.0 * (spot * spot) * 0.01
        for strike in sorted(weighted_qty):
            q_eff = weighted_qty[strike]
            if abs(q_eff) < 1e-12:
                continue
            gamma_t = bsm_greeks(spot, strike, tau_t, sigma_t, "C")["gamma"]
            delta_g = self.dealer_absorption_lambda * q_eff * gamma_t * scale
            if flow_cap is not None:
                if delta_g > flow_cap:
                    delta_g = flow_cap
                elif delta_g < -flow_cap:
                    delta_g = -flow_cap
            if math.isfinite(delta_g):
                flow_delta_profile[strike] = delta_g

        all_strikes = sorted(set(reval_profile.keys()) | set(flow_delta_profile.keys()))
        hybrid_profile = {
            k: reval_profile.get(k, 0.0) + flow_delta_profile.get(k, 0.0)
            for k in all_strikes
        }
        return anchor_profile, flow_delta_profile, hybrid_profile

    def _record_history_frame(
        self,
        state: _TickerState,
        as_of: datetime,
        hybrid_profile: dict[float, float],
        total_gex_usd: float,
        orb_total_gex_usd: float | None,
    ) -> None:
        if not hybrid_profile and orb_total_gex_usd is None:
            return
        ts_epoch = as_of.timestamp()
        bucket_15s = int(ts_epoch) // HISTORY_BUCKET_SEC
        frame = _HistoryFrame(
            ts_epoch=ts_epoch,
            bucket_15s=bucket_15s,
            anchor_seq=state.anchor_seq,
            hybrid_profile=dict(hybrid_profile),
            total_gex_usd=total_gex_usd,
            orb_total_gex_usd=orb_total_gex_usd,
        )
        if not state.history:
            state.history.append(frame)
            return

        last = state.history[-1]
        if ts_epoch < last.ts_epoch:
            return
        if bucket_15s > last.bucket_15s:
            state.history.append(frame)
        elif state.anchor_seq > last.anchor_seq:
            if ts_epoch > last.ts_epoch:
                state.history.append(frame)
            else:
                state.history[-1] = frame

    def _record_anchor_history(
        self, state: _TickerState, as_of: datetime, spot: float
    ) -> None:
        surface, orb, _ = self._select_tracks(state, as_of)
        tau_t = tau_years_act365(_seconds_to_rth_close(as_of))
        sigma_t = (
            state.last_atm_iv
            if state.last_atm_iv is not None
            else (surface.anchor_iv if surface is not None else DEFAULT_ATM_IV)
        )
        _, _, hybrid_profile = self._evaluate_profiles(
            state, surface, as_of, spot, tau_t, sigma_t
        )
        total_gex = sum(hybrid_profile.values())
        orb_total = _finite_float(orb.snap.total_gex_usd) if orb is not None else None
        self._record_history_frame(state, as_of, hybrid_profile, total_gex, orb_total)

    def _compute_dg_dt(
        self,
        history: deque[_HistoryFrame],
        as_of_ep: float,
        hybrid_profile: dict[float, float],
        total_gex_usd: float,
        orb_total_gex_usd: float | None,
        window_sec: float,
    ) -> tuple[dict[float, float], float | None, float | None, _HistoryFrame | None]:
        min_dt = 0.5 * window_sec
        target = as_of_ep - window_sec
        want_surface = bool(hybrid_profile)
        want_orb = orb_total_gex_usd is not None
        if not want_surface and not want_orb:
            return {}, None, None, None

        best_prev_surface: _HistoryFrame | None = None
        best_surface_err = float("inf")
        best_prev_orb: _HistoryFrame | None = None
        best_orb_err = float("inf")

        for frame in history:
            dt_act = as_of_ep - frame.ts_epoch
            if dt_act < min_dt:
                continue
            err = abs(frame.ts_epoch - target)
            if want_surface and frame.hybrid_profile and err < best_surface_err:
                best_surface_err = err
                best_prev_surface = frame
            if want_orb and frame.orb_total_gex_usd is not None and err < best_orb_err:
                best_orb_err = err
                best_prev_orb = frame

        dg_dt: dict[float, float] = {}
        total_dg_dt: float | None = None
        if best_prev_surface is not None:
            dt_min_surface = (as_of_ep - best_prev_surface.ts_epoch) / 60.0
            if dt_min_surface > 0.0:
                strikes = sorted(
                    set(hybrid_profile.keys()) | set(best_prev_surface.hybrid_profile.keys())
                )
                dg_dt = {
                    k: (
                        hybrid_profile.get(k, 0.0)
                        - best_prev_surface.hybrid_profile.get(k, 0.0)
                    )
                    / dt_min_surface
                    for k in strikes
                }
                total_dg_dt = (total_gex_usd - best_prev_surface.total_gex_usd) / dt_min_surface
            else:
                best_prev_surface = None

        orb_dg_dt: float | None = None
        if (
            best_prev_orb is not None
            and orb_total_gex_usd is not None
            and best_prev_orb.orb_total_gex_usd is not None
        ):
            dt_min_orb = (as_of_ep - best_prev_orb.ts_epoch) / 60.0
            if dt_min_orb > 0.0:
                orb_dg_dt = (orb_total_gex_usd - best_prev_orb.orb_total_gex_usd) / dt_min_orb

        return dg_dt, total_dg_dt, orb_dg_dt, best_prev_surface

    def _apply_wall_and_flip_guard(
        self,
        orb_snap: DealerGexSnapshot,
        spot: float,
        hybrid_profile: dict[float, float],
        warmup_profile: dict[float, float],
    ) -> tuple[float | None, float | None, float | None, bool]:
        """Wall Anti-Collapse Guard matching gex.py verbatim, repairing from hybrid_profile."""
        raw_cw = _finite_float(orb_snap.call_wall_strike_usd)
        raw_pw = _finite_float(orb_snap.put_wall_strike_usd)
        raw_flip = _finite_float(orb_snap.gamma_flip_usd)

        profiles = [p for p in (hybrid_profile, warmup_profile) if p]
        walls_collapsed = (
            raw_cw is None
            or raw_pw is None
            or raw_pw > spot * 1.002
            or raw_cw < spot * 0.998
            or (raw_cw - raw_pw) < spot * 0.001
        )

        walls_repaired = False
        if walls_collapsed:
            rep_cw: float | None = None
            rep_pw: float | None = None
            for prof in profiles:
                cw_p, pw_p = _select_walls_from_profile(prof, spot)
                if rep_cw is None:
                    rep_cw = cw_p
                if rep_pw is None:
                    rep_pw = pw_p
                if rep_cw is not None and rep_pw is not None:
                    break

            call_wall = rep_cw if rep_cw is not None else raw_cw
            put_wall = rep_pw if rep_pw is not None else raw_pw
            if (rep_cw is not None or rep_pw is not None) and (
                call_wall != raw_cw or put_wall != raw_pw
            ):
                walls_repaired = True
        else:
            call_wall = raw_cw
            put_wall = raw_pw

        bound_prof = (
            hybrid_profile
            if len(hybrid_profile) >= 2
            else (warmup_profile if len(warmup_profile) >= 2 else None)
        )
        out_of_bounds = False
        if bound_prof is not None and raw_flip is not None:
            min_k = min(bound_prof)
            max_k = max(bound_prof)
            out_of_bounds = raw_flip < min_k or raw_flip > max_k

        flip_collapsed_to_wall = (
            walls_collapsed
            and raw_flip is not None
            and raw_cw is not None
            and raw_pw is not None
            and raw_cw == raw_pw
            and abs(raw_flip - raw_cw) < 1e-6
        )

        needs_flip_repair = (
            raw_flip is None
            or raw_flip <= 0.0
            or out_of_bounds
            or flip_collapsed_to_wall
        )

        if needs_flip_repair:
            rep_flip: float | None = None
            for prof in profiles:
                rep_flip = _nearest_zero_crossing(prof, spot)
                if rep_flip is not None:
                    break
            if rep_flip is not None:
                gamma_flip: float | None = rep_flip
                walls_repaired = True
            else:
                gamma_flip = raw_flip if (raw_flip is not None and raw_flip > 0.0) else None
        else:
            gamma_flip = raw_flip

        return call_wall, put_wall, gamma_flip, walls_repaired

    def _compute_wall_erosion_flags(
        self,
        *,
        call_wall: float | None,
        put_wall: float | None,
        surface_call_wall: float | None,
        surface_put_wall: float | None,
        hybrid_profile: dict[float, float],
        prev_60s: _HistoryFrame | None,
        dg_dt_60s: dict[float, float],
    ) -> list[str]:
        if prev_60s is None or not dg_dt_60s:
            return []

        flags: list[str] = []

        cw = (
            call_wall
            if (
                call_wall is not None
                and (call_wall in hybrid_profile or call_wall in prev_60s.hybrid_profile)
            )
            else surface_call_wall
        )
        if cw is not None and cw in dg_dt_60s:
            g_curr = hybrid_profile.get(cw, 0.0)
            g_prev = prev_60s.hybrid_profile.get(cw, 0.0)
            rate = dg_dt_60s[cw]
            ref = abs(g_prev) if abs(g_prev) > 0.0 else abs(g_curr)
            if (g_prev > 0.0 and g_curr <= 0.0) or (
                ref > 0.0 and rate < -WALL_EROSION_RATE_THRESHOLD * ref
            ):
                flags.append("call_wall_eroding")
            elif g_curr > 0.0 and ref > 0.0 and rate > WALL_EROSION_RATE_THRESHOLD * ref:
                flags.append("call_wall_reinforcing")

        pw = (
            put_wall
            if (
                put_wall is not None
                and (put_wall in hybrid_profile or put_wall in prev_60s.hybrid_profile)
            )
            else surface_put_wall
        )
        if pw is not None and pw in dg_dt_60s:
            g_curr = hybrid_profile.get(pw, 0.0)
            g_prev = prev_60s.hybrid_profile.get(pw, 0.0)
            rate = dg_dt_60s[pw]
            ref = abs(g_prev) if abs(g_prev) > 0.0 else abs(g_curr)
            if (g_prev > 0.0 and g_curr <= 0.0) or (
                ref > 0.0 and rate < -WALL_EROSION_RATE_THRESHOLD * ref
            ):
                flags.append("put_wall_eroding")
            elif ref > 0.0 and rate > WALL_EROSION_RATE_THRESHOLD * ref:
                flags.append("put_wall_reinforcing")

        return flags

    def materialize(
        self,
        ticker: str,
        *,
        as_of_utc: datetime | None = None,
        spot: float | None = None,
        tau_years: float | None = None,
        atm_iv: float | None = None,
    ) -> HybridGexSnapshot | None:
        """Materialize current unit-isolated Hybrid Live GEX snapshot and deformation rates."""
        norm = _norm_ticker(ticker)
        if not norm:
            return None

        state = self._tickers.get(norm)
        if state is None:
            if as_of_utc is None or spot is None:
                return None
            s_val = _finite_float(spot)
            if s_val is None or s_val <= 0.0:
                return None
            state = _TickerState(last_ts=_ensure_utc(as_of_utc), last_spot=s_val)
            self._tickers[norm] = state

        as_of = _ensure_utc(as_of_utc) if as_of_utc is not None else state.last_ts
        s_val = _finite_float(spot) if spot is not None else state.last_spot
        if as_of is None or s_val is None or s_val <= 0.0:
            return None

        surface, orb, active_track = self._select_tracks(state, as_of)

        tau_override = _finite_float(tau_years)
        tau_t = (
            tau_override
            if (tau_override is not None and tau_override > 0.0)
            else tau_years_act365(_seconds_to_rth_close(as_of))
        )

        iv_override = _finite_float(atm_iv)
        if iv_override is not None and 0.0 < iv_override <= MAX_IV:
            sigma_t = iv_override
        elif state.last_atm_iv is not None:
            sigma_t = state.last_atm_iv
        elif surface is not None:
            sigma_t = surface.anchor_iv
        else:
            sigma_t = DEFAULT_ATM_IV

        anchor_profile, flow_delta_profile, hybrid_profile = self._evaluate_profiles(
            state, surface, as_of, s_val, tau_t, sigma_t
        )
        total_gex_usd = sum(hybrid_profile.values())

        surface_call_wall, surface_put_wall = _select_walls_from_profile(hybrid_profile, s_val)
        surface_king = (
            max(hybrid_profile.items(), key=lambda kv: abs(kv[1]))[0]
            if hybrid_profile
            else None
        )
        surface_gamma_flip = _nearest_zero_crossing(hybrid_profile, s_val)

        warmup_profile = state.warmup_surface.profile if state.warmup_surface is not None else {}

        orb_total_gex_usd: float | None = None
        if orb is not None:
            orb_snap = orb.snap
            orb_total_gex_usd = _finite_float(orb_snap.total_gex_usd)
            call_wall, put_wall, gamma_flip, walls_repaired = self._apply_wall_and_flip_guard(
                orb_snap=orb_snap,
                spot=s_val,
                hybrid_profile=hybrid_profile,
                warmup_profile=warmup_profile,
            )
            king_strike = _finite_float(orb_snap.king_strike_usd)
            if king_strike is None:
                for node in orb_snap.strikes:
                    if node.node_type == "king" and _finite_float(node.strike_usd) is not None:
                        king_strike = _norm_strike(node.strike_usd)
                        break
            if king_strike is None:
                king_strike = surface_king
        else:
            call_wall = surface_call_wall
            put_wall = surface_put_wall
            king_strike = surface_king
            gamma_flip = surface_gamma_flip
            walls_repaired = False

        surface_regime = _classify_regime(total_gex_usd if hybrid_profile else None)
        orb_regime = _classify_regime(orb_total_gex_usd)
        model_divergence = (
            surface_regime != "neutral"
            and orb_regime != "neutral"
            and orb_regime != surface_regime
        )

        as_of_ep = as_of.timestamp()
        dg_dt_60s, total_dg_dt_60s, orb_dg_dt_60s, prev_60s = self._compute_dg_dt(
            state.history, as_of_ep, hybrid_profile, total_gex_usd, orb_total_gex_usd, 60.0
        )
        dg_dt_300s, total_dg_dt_300s, orb_dg_dt_300s, _ = self._compute_dg_dt(
            state.history, as_of_ep, hybrid_profile, total_gex_usd, orb_total_gex_usd, 300.0
        )

        wall_erosion_flags = self._compute_wall_erosion_flags(
            call_wall=call_wall,
            put_wall=put_wall,
            surface_call_wall=surface_call_wall,
            surface_put_wall=surface_put_wall,
            hybrid_profile=hybrid_profile,
            prev_60s=prev_60s,
            dg_dt_60s=dg_dt_60s,
        )

        self._record_history_frame(state, as_of, hybrid_profile, total_gex_usd, orb_total_gex_usd)

        return HybridGexSnapshot(
            ticker=norm,
            as_of_utc=as_of,
            spot_usd=s_val,
            track_mode=self.track_mode,
            active_track=active_track,
            surface_anchor_as_of_utc=surface.anchor_ts if surface is not None else None,
            orb_anchor_as_of_utc=orb.anchor_ts if orb is not None else None,
            anchor_source=surface.source if surface is not None else "none",
            orb_source=orb.source if orb is not None else "none",
            total_gex_usd=total_gex_usd,
            orb_total_gex_usd=orb_total_gex_usd,
            call_wall=call_wall,
            put_wall=put_wall,
            king_strike=king_strike,
            gamma_flip=gamma_flip,
            walls_repaired=walls_repaired,
            surface_call_wall=surface_call_wall,
            surface_put_wall=surface_put_wall,
            surface_gamma_flip=surface_gamma_flip,
            regime=surface_regime,
            orb_regime=orb_regime,
            model_divergence=model_divergence,
            hybrid_profile=hybrid_profile,
            anchor_profile=anchor_profile,
            flow_delta_profile=flow_delta_profile,
            dg_dt_60s=dg_dt_60s,
            dg_dt_300s=dg_dt_300s,
            total_gex_dg_dt_60s=total_dg_dt_60s,
            total_gex_dg_dt_300s=total_dg_dt_300s,
            orb_total_gex_dg_dt_60s=orb_dg_dt_60s,
            orb_total_gex_dg_dt_300s=orb_dg_dt_300s,
            wall_erosion_flags=wall_erosion_flags,
        )

    def latest_ts(self, ticker: str) -> datetime | None:
        """Return latest causal timestamp observed for ticker, or None."""
        state = self._tickers.get(_norm_ticker(ticker))
        return state.last_ts if state is not None else None

    def snapshot_dict(
        self,
        ticker: str,
        *,
        as_of_utc: datetime | None = None,
        spot: float | None = None,
        tau_years: float | None = None,
        atm_iv: float | None = None,
    ) -> dict[str, Any] | None:
        """Return JSON-ready dictionary matching Spec §5.4 with stringified float strike keys."""
        snap = self.materialize(
            ticker,
            as_of_utc=as_of_utc,
            spot=spot,
            tau_years=tau_years,
            atm_iv=atm_iv,
        )
        if snap is None:
            return None
        return hybrid_gex_snapshot_to_dict(snap)
