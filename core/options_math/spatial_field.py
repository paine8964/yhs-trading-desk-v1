"""Unified Spatial Potential Field v1 facade combining Hybrid Live GEX and Model-Free RND cones."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from core.engine.schemas import (
    ChainGeneration,
    DealerGexSnapshot,
    DealerHeatmapSnapshot,
    HybridGexSnapshot,
    RndConeSnapshot,
    RndDensityPoint,
    SpatialSynthesis,
    parse_utc_ts,
    to_dict,
)
from core.options_math.hybrid_gex import HybridGexEngine, hybrid_gex_snapshot_to_dict
from core.options_math.rnd_cone import RndConeTracker

SCHEMA_VERSION = "spatial_field.v1"

PINNING_STRONG_PTS = 5.0
PINNING_MODERATE_PTS = 15.0
WALL_CONTESTED_DIST_PTS = 15.0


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
    num = _finite_float(val)
    return num if (num is not None and num > 0.0) else None


def _norm_ticker(ticker: Any) -> str:
    if type(ticker) is str:
        return ticker.strip().upper()
    if ticker is None:
        return ""
    return str(ticker).strip().upper()


def _ensure_utc(ts: Any) -> datetime:
    if type(ts) is datetime and ts.tzinfo is timezone.utc:
        return ts
    return parse_utc_ts(ts)


def _fmt_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    norm = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return norm.isoformat().replace("+00:00", "Z")


def _interpolate_spot_cdf(spot: float | None, density_curve: list[RndDensityPoint]) -> float | None:
    if spot is None or not math.isfinite(spot) or not density_curve:
        return None
    pts = sorted(density_curve, key=lambda p: p.strike)
    if len(pts) == 1:
        return min(1.0, max(0.0, float(pts[0].cdf)))
    if spot <= pts[0].strike:
        return min(1.0, max(0.0, float(pts[0].cdf)))
    if spot >= pts[-1].strike:
        return min(1.0, max(0.0, float(pts[-1].cdf)))

    for idx in range(len(pts) - 1):
        p0 = pts[idx]
        p1 = pts[idx + 1]
        if p0.strike <= spot <= p1.strike:
            span = p1.strike - p0.strike
            if span <= 0.0:
                cdf = p1.cdf
            else:
                frac = (spot - p0.strike) / span
                cdf = p0.cdf + frac * (p1.cdf - p0.cdf)
            return min(1.0, max(0.0, float(cdf)))
    return min(1.0, max(0.0, float(pts[-1].cdf)))


def _nearest_darkpool_level(
    spot: float | None, darkpool_levels: list[dict[str, Any]] | None
) -> float | None:
    if spot is None or not darkpool_levels:
        return None
    best_px: float | None = None
    best_dist = float("inf")
    for item in darkpool_levels:
        if not isinstance(item, dict):
            continue
        px = _finite_pos(item.get("mapped_price_usd"))
        if px is None:
            px = _finite_pos(item.get("price_usd"))
        if px is None:
            continue
        dist = abs(px - spot)
        if dist < best_dist or (dist == best_dist and best_px is not None and px < best_px):
            best_dist = dist
            best_px = px
    return best_px


def _compute_synthesis(
    *,
    spot: float | None,
    hybrid_snap: HybridGexSnapshot | None,
    rnd_latest: RndConeSnapshot | None,
    darkpool_levels: list[dict[str, Any]] | None,
) -> SpatialSynthesis:
    spot_rnd_percentile = (
        _interpolate_spot_cdf(spot, rnd_latest.density_curve) if rnd_latest is not None else None
    )

    pinning_alignment_pts: float | None = None
    pinning_resonance = "unknown"
    if (
        rnd_latest is not None
        and hybrid_snap is not None
        and hybrid_snap.king_strike is not None
    ):
        align = abs(rnd_latest.mode_strike - hybrid_snap.king_strike)
        if math.isfinite(align):
            pinning_alignment_pts = align
            if align <= PINNING_STRONG_PTS:
                pinning_resonance = "strong"
            elif align <= PINNING_MODERATE_PTS:
                pinning_resonance = "moderate"
            else:
                pinning_resonance = "weak"

    dist_to_call_wall_pts: float | None = None
    dist_to_put_wall_pts: float | None = None
    dist_to_flip_pts: float | None = None
    if spot is not None and hybrid_snap is not None:
        if hybrid_snap.call_wall is not None:
            dist_to_call_wall_pts = hybrid_snap.call_wall - spot
        if hybrid_snap.put_wall is not None:
            dist_to_put_wall_pts = spot - hybrid_snap.put_wall
        if hybrid_snap.gamma_flip is not None:
            dist_to_flip_pts = spot - hybrid_snap.gamma_flip

    asymmetry_ratio: float | None = None
    if rnd_latest is not None and rnd_latest.right_wing_1s > 1e-9:
        ratio = rnd_latest.left_wing_1s / rnd_latest.right_wing_1s
        if math.isfinite(ratio):
            asymmetry_ratio = ratio

    nearest_darkpool_usd = _nearest_darkpool_level(spot, darkpool_levels)

    # Deterministic potential_regime precedence per Spec §5.4:
    # 1. event_bimodal > 2. trending_negative > 3. wall_contested > 4. pinned_positive > 5. neutral
    if rnd_latest is not None and rnd_latest.is_bimodal:
        potential_regime = "event_bimodal"
    elif hybrid_snap is not None and hybrid_snap.regime == "negative_gamma":
        potential_regime = "trending_negative"
    elif hybrid_snap is not None and (
        (
            "call_wall_eroding" in hybrid_snap.wall_erosion_flags
            and dist_to_call_wall_pts is not None
            and abs(dist_to_call_wall_pts) <= WALL_CONTESTED_DIST_PTS
        )
        or (
            "put_wall_eroding" in hybrid_snap.wall_erosion_flags
            and dist_to_put_wall_pts is not None
            and abs(dist_to_put_wall_pts) <= WALL_CONTESTED_DIST_PTS
        )
    ):
        potential_regime = "wall_contested"
    elif (
        hybrid_snap is not None
        and hybrid_snap.regime == "positive_gamma"
        and pinning_resonance == "strong"
        and spot is not None
        and hybrid_snap.put_wall is not None
        and hybrid_snap.call_wall is not None
        and hybrid_snap.put_wall <= spot <= hybrid_snap.call_wall
    ):
        potential_regime = "pinned_positive"
    else:
        potential_regime = "neutral"

    return SpatialSynthesis(
        spot_rnd_percentile=spot_rnd_percentile,
        pinning_alignment_pts=pinning_alignment_pts,
        pinning_resonance=pinning_resonance,
        dist_to_call_wall_pts=dist_to_call_wall_pts,
        dist_to_put_wall_pts=dist_to_put_wall_pts,
        dist_to_flip_pts=dist_to_flip_pts,
        asymmetry_ratio=asymmetry_ratio,
        nearest_darkpool_usd=nearest_darkpool_usd,
        potential_regime=potential_regime,
    )


@dataclass
class _TickerContext:
    last_ts: datetime | None = None
    last_spot: float | None = None
    last_chain_ts: datetime | None = None
    last_tau_years: float | None = None
    last_atm_iv: float | None = None


class SpatialFieldEngine:
    """Layer-1 orchestrator combining HybridGexEngine and RndConeTracker into spatial_field.v1."""

    def __init__(self, *, track_mode: str = "auto", **hybrid_kwargs: Any) -> None:
        self.hybrid_gex = HybridGexEngine(track_mode=track_mode, **hybrid_kwargs)
        self.rnd_cone = RndConeTracker()
        self._contexts: dict[str, _TickerContext] = {}

    @property
    def track_mode(self) -> str:
        return self.hybrid_gex.track_mode

    def reset(self) -> None:
        """Clear Hybrid Live GEX, RND cone tracker, capabilities, and per-ticker context."""
        self.hybrid_gex.reset()
        self.rnd_cone.reset()
        self._contexts.clear()

    def _touch_context(self, ticker: str, ts_utc: datetime, spot: float | None) -> _TickerContext:
        ctx = self._contexts.setdefault(ticker, _TickerContext())
        if ctx.last_ts is None or ts_utc >= ctx.last_ts:
            ctx.last_ts = ts_utc
            if spot is not None and spot > 0.0:
                ctx.last_spot = spot
        elif ctx.last_spot is None and spot is not None and spot > 0.0:
            ctx.last_spot = spot
        return ctx

    def on_capabilities(self, caps: dict[str, Any]) -> None:
        """Propagate Relay /capabilities Pro+ channel availability statuses."""
        self.hybrid_gex.on_capabilities(caps)

    def on_index_tick(self, ticker: str, ts_utc: datetime, spot: float) -> None:
        """O(1) update of underlying spot and causal clock."""
        norm = _norm_ticker(ticker)
        s_val = _finite_pos(spot)
        if not norm or s_val is None:
            return
        ts = _ensure_utc(ts_utc)
        self._touch_context(norm, ts, s_val)
        self.hybrid_gex.on_index_tick(norm, ts, s_val)

    def on_flow(self, record: dict[str, Any], event_ts: datetime | None = None) -> None:
        """O(1) passthrough of 0DTE single-leg flow to HybridGexEngine."""
        self.hybrid_gex.on_flow(record, event_ts=event_ts)

    def on_chain(
        self,
        chain: ChainGeneration,
        tau_years: float,
        seconds_to_close: float,
        forward: float | None = None,
        atm_iv: float | None = None,
        synced: bool | None = None,
    ) -> None:
        """Update Model-Free RND cone and HybridGexEngine ATM IV / cold-start StdOI surface."""
        norm = _norm_ticker(chain.ticker)
        spot = _finite_pos(chain.spot_usd)
        tau = _finite_pos(tau_years)
        if not norm or spot is None or tau is None:
            return

        as_of = _ensure_utc(chain.as_of_utc)
        rnd_snap = self.rnd_cone.on_chain(
            chain,
            tau_years=tau,
            seconds_to_close=seconds_to_close,
            forward=forward,
            atm_iv=atm_iv,
            synced=synced,
        )

        resolved_iv = _finite_pos(atm_iv)
        if resolved_iv is None and rnd_snap is not None:
            resolved_iv = _finite_pos(rnd_snap.atm_iv)

        ctx = self._touch_context(norm, as_of, spot)
        if ctx.last_chain_ts is None or as_of >= ctx.last_chain_ts:
            ctx.last_chain_ts = as_of
            ctx.last_tau_years = tau
            if resolved_iv is not None:
                ctx.last_atm_iv = resolved_iv

        self.hybrid_gex.on_chain(chain, tau_years=tau, atm_iv=resolved_iv)

    def on_dealer_gex(self, snap: DealerGexSnapshot) -> None:
        """Ingest Pro 5m dealer_gex Orb authority snapshot."""
        if self.track_mode == "pro_plus_only":
            return
        norm = _norm_ticker(snap.ticker)
        spot = _finite_pos(snap.spot_usd)
        if norm and spot is not None:
            self._touch_context(norm, _ensure_utc(snap.snapshot_at_utc), spot)
        self.hybrid_gex.on_dealer_gex(snap)

    def on_dealer_heatmap(self, snap: DealerHeatmapSnapshot) -> None:
        """Ingest Pro 5m dealer_heatmap surface anchor."""
        if self.track_mode == "pro_plus_only":
            return
        norm = _norm_ticker(snap.ticker)
        spot = _finite_pos(snap.spot_usd)
        if norm and spot is not None:
            self._touch_context(norm, _ensure_utc(snap.generated_at_utc), spot)
        self.hybrid_gex.on_dealer_heatmap(snap)

    def on_dealer_gex_live(self, snap: DealerGexSnapshot) -> None:
        """Ingest Pro+ 60s dealer_gex_live Orb authority snapshot."""
        if self.track_mode == "pro_only":
            return
        norm = _norm_ticker(snap.ticker)
        spot = _finite_pos(snap.spot_usd)
        if norm and spot is not None:
            self._touch_context(norm, _ensure_utc(snap.snapshot_at_utc), spot)
        self.hybrid_gex.on_dealer_gex_live(snap)

    def on_dealer_heatmap_live_gex(self, snap: DealerHeatmapSnapshot) -> None:
        """Ingest Pro+ dealer_heatmap_live_gex surface anchor."""
        if self.track_mode == "pro_only":
            return
        norm = _norm_ticker(snap.ticker)
        spot = _finite_pos(snap.spot_usd)
        if norm and spot is not None:
            self._touch_context(norm, _ensure_utc(snap.generated_at_utc), spot)
        self.hybrid_gex.on_dealer_heatmap_live_gex(snap)

    def snapshot(
        self,
        ticker: str,
        *,
        darkpool_levels: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Build a versioned spatial_field.v1 JSON-ready snapshot for ticker."""
        norm = _norm_ticker(ticker) or "SPX"
        ctx = self._contexts.get(norm)
        as_of = ctx.last_ts if ctx is not None else None
        hybrid_ts = self.hybrid_gex.latest_ts(norm)
        if hybrid_ts is not None and (as_of is None or hybrid_ts > as_of):
            as_of = hybrid_ts
        spot = ctx.last_spot if ctx is not None else None
        tau_override = (
            ctx.last_tau_years
            if (
                ctx is not None
                and ctx.last_tau_years is not None
                and ctx.last_chain_ts is not None
                and as_of == ctx.last_chain_ts
            )
            else None
        )
        iv_override = ctx.last_atm_iv if ctx is not None else None

        hybrid_snap = self.hybrid_gex.materialize(
            norm,
            as_of_utc=as_of,
            spot=spot,
            tau_years=tau_override,
            atm_iv=iv_override,
        )
        rnd_latest = self.rnd_cone.latest(norm)
        rnd_dict = self.rnd_cone.snapshot_dict(norm)

        if as_of is None:
            if hybrid_snap is not None:
                as_of = hybrid_snap.as_of_utc
            elif rnd_latest is not None:
                as_of = rnd_latest.as_of_utc

        if spot is None:
            if hybrid_snap is not None:
                spot = hybrid_snap.spot_usd
            elif rnd_latest is not None:
                spot = rnd_latest.spot_usd

        if hybrid_snap is not None:
            active_track = hybrid_snap.active_track
            hybrid_dict: dict[str, Any] | None = hybrid_gex_snapshot_to_dict(hybrid_snap)
        else:
            active_track = "pro" if self.track_mode == "pro_only" else "warmup"
            hybrid_dict = None

        all_caps = self.hybrid_gex.capabilities
        caps_out = {
            "dealer_gex_live": all_caps.get("dealer_gex_live", "unknown"),
            "dealer_heatmap_live_gex": all_caps.get("dealer_heatmap_live_gex", "unknown"),
        }

        synthesis = _compute_synthesis(
            spot=spot,
            hybrid_snap=hybrid_snap,
            rnd_latest=rnd_latest,
            darkpool_levels=darkpool_levels,
        )

        return {
            "schema_version": SCHEMA_VERSION,
            "ticker": norm,
            "as_of_utc": _fmt_utc(as_of),
            "spot_usd": spot,
            "track_mode": self.track_mode,
            "active_track": active_track,
            "capabilities": caps_out,
            "hybrid_gex": hybrid_dict,
            "rnd_cone": rnd_dict,
            "synthesis": to_dict(synthesis),
        }
