"""Canonical Layer-0 snake_case schemas, UTC timestamp parser, and dict serialization."""

from __future__ import annotations

import math
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import date, datetime, timezone
from typing import Any


def parse_utc_ts(val: Any) -> datetime:
    """Parse an ISO-8601 string, datetime, or numeric epoch (s/ms/us/ns) into UTC datetime."""
    if type(val) is datetime and val.tzinfo is timezone.utc:
        return val

    if val is None or isinstance(val, bool):
        raise ValueError(f"Invalid timestamp value: {val!r}")

    if isinstance(val, datetime):
        if val.tzinfo is None:
            return val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc)

    if isinstance(val, (int, float)):
        num = float(val)
        if not math.isfinite(num):
            raise ValueError(f"Non-finite numeric timestamp: {val!r}")
        abs_num = abs(num)
        if abs_num >= 1e17:
            sec = num / 1e9
        elif abs_num >= 1e14:
            sec = num / 1e6
        elif abs_num >= 1e11:
            sec = num / 1e3
        else:
            sec = num
        try:
            return datetime.fromtimestamp(sec, tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(f"Numeric timestamp out of range: {val!r}") from exc

    if isinstance(val, str):
        raw = val.strip()
        if not raw:
            raise ValueError("Empty timestamp string")
        if raw.endswith(("Z", "z")):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(f"Invalid ISO timestamp: {val!r}") from exc
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    raise ValueError(f"Unsupported timestamp type {type(val).__name__}: {val!r}")


def to_dict(obj: Any) -> Any:
    """Recursively convert dataclasses, datetimes (ISO UTC), and dates (YYYY-MM-DD) to plain dicts."""
    if is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: to_dict(getattr(obj, f.name)) for f in fields(obj)}
    if isinstance(obj, datetime):
        dt = obj.replace(tzinfo=timezone.utc) if obj.tzinfo is None else obj.astimezone(timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {k: to_dict(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_dict(v) for v in obj]
    return obj


@dataclass(frozen=True)
class EventEnvelope:
    """Normalized transport envelope for live WS or historical replay events."""

    seq: int
    channel: str
    ticker: str
    ts_utc: datetime
    data: dict[str, Any]


@dataclass
class OhlcBar:
    """Mutable OHLC bar for 1m/5m/15m/1h aggregation."""

    bar_start_utc: datetime
    bar_end_utc: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int = 0


@dataclass(frozen=True)
class OptionContract:
    """Single option contract quote and Greeks record."""

    contract_symbol: str
    strike_usd: float
    right: str
    bid_usd: float | None = None
    ask_usd: float | None = None
    open_interest: int | None = None
    implied_vol: float | None = None
    delta: float | None = None
    gamma: float | None = None
    vega: float | None = None
    theta: float | None = None
    charm: float | None = None


@dataclass(frozen=True)
class ChainGeneration:
    """Immutable snapshot generation for a single expiration's option chain."""

    ticker: str
    expiration: date
    as_of_utc: datetime
    spot_usd: float
    contracts: list[OptionContract]


@dataclass(frozen=True)
class DealerGexNode:
    """Ranked strike node in a dealer GEX snapshot."""

    strike_usd: float
    net_gex_usd: float
    node_type: str | None = None
    rank: int | None = None
    relative_strength: float | None = None


@dataclass(frozen=True)
class DealerGexSnapshot:
    """Canonical dealer GEX snapshot across strikes."""

    ticker: str
    snapshot_at_utc: datetime
    spot_usd: float
    total_gex_usd: float
    king_strike_usd: float | None = None
    gamma_flip_usd: float | None = None
    call_wall_strike_usd: float | None = None
    put_wall_strike_usd: float | None = None
    major_positive_strike_usd: float | None = None
    major_negative_strike_usd: float | None = None
    strikes: list[DealerGexNode] = field(default_factory=list)


@dataclass(frozen=True)
class DealerHeatmapCell:
    """Single (strike, expiration) cell in a dealer GEX heatmap."""

    strike_usd: float
    expiration: date
    net_dealer_gex_usd: float


@dataclass(frozen=True)
class DealerHeatmapSnapshot:
    """Multi-expiration dealer GEX heatmap surface."""

    ticker: str
    generated_at_utc: datetime
    spot_usd: float
    expirations: list[date] = field(default_factory=list)
    cells: list[DealerHeatmapCell] = field(default_factory=list)
    source_at_utc: datetime | None = None
    is_full_matrix: bool = False


@dataclass
class GexStructureState:
    """Derived GEX structure comparing dealer profile vs standard OI profile."""

    ticker: str
    as_of_utc: datetime
    spot_usd: float
    total_gex_usd: float
    call_wall: float | None = None
    put_wall: float | None = None
    king_strike: float | None = None
    gamma_flip: float | None = None
    walls_repaired: bool = False
    dealer_profile: dict[float, float] = field(default_factory=dict)
    standard_oi_profile: dict[float, float] = field(default_factory=dict)
    divergent_strikes: list[float] = field(default_factory=list)
    top_nodes: list[DealerGexNode] = field(default_factory=list)


@dataclass
class StrikeLadderRow:
    """Cumulative 0DTE call/put flow statistics at a single strike."""

    strike: float
    call_prem_usd: float = 0.0
    call_contracts: int = 0
    call_buy_prem: float = 0.0
    call_sell_prem: float = 0.0
    put_prem_usd: float = 0.0
    put_contracts: int = 0
    put_buy_prem: float = 0.0
    put_sell_prem: float = 0.0

    @property
    def call_buy_pct(self) -> float:
        """Percentage of directional call premium executed on the buy side."""
        total = self.call_buy_prem + self.call_sell_prem
        if total <= 0.0:
            return 0.0
        return (self.call_buy_prem / total) * 100.0

    @property
    def put_buy_pct(self) -> float:
        """Percentage of directional put premium executed on the buy side."""
        total = self.put_buy_prem + self.put_sell_prem
        if total <= 0.0:
            return 0.0
        return (self.put_buy_prem / total) * 100.0


@dataclass
class FlowMinuteBucket:
    """One-minute bucket of directional call/put buy and sell premium."""

    minute_ts_utc: datetime
    call_buy: float = 0.0
    call_sell: float = 0.0
    put_buy: float = 0.0
    put_sell: float = 0.0


@dataclass(frozen=True)
class WhalePrint:
    """Significant options print surfaced on the live whale tape."""

    aggregate_id: str
    occurred_at_utc: datetime
    ticker: str
    kind: str
    contract_symbol: str
    right: str | None
    strike_usd: float | None
    min_dte: int | None
    side: str | None
    contracts: int
    premium_usd: float
    avg_fill_usd: float | None = None
    underlying_price_usd: float | None = None
    has_sweep: bool = False
    volume_greater_than_oi: bool = False
    leg_count: int = 1


@dataclass(frozen=True)
class SignalEvent:
    """Actionable signal emitted by the analytics engine."""

    event_id: str
    event_type: str
    ticker: str
    ts_utc: datetime
    severity: str
    title: str
    detail: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SessionQualityReport:
    """Completeness and gap diagnostics for an archived trading session."""

    session_date: str
    ticker: str
    coverage_start_et: str | None
    coverage_end_et: str | None
    max_gap_sec: float | None
    gex_snapshot_count: int
    bars_1m_count: int
    index_tick_count: int
    is_complete_rth: bool


@dataclass(frozen=True)
class RndDensityPoint:
    """Single strike point on the risk-neutral probability density curve."""

    strike: float
    pdf: float
    cdf: float


@dataclass(frozen=True)
class RndConeSnapshot:
    """Model-free PAVA Breeden-Litzenberger (or BSM fallback) RND probability cone snapshot."""

    ticker: str
    as_of_utc: datetime
    method: str
    spot_usd: float
    forward_usd: float
    atm_iv: float | None
    interior_mass: float
    p05: float
    p16: float
    p25: float
    p50: float
    p75: float
    p84: float
    p95: float
    mode_strike: float
    mode_strike_grid: float
    is_bimodal: bool
    secondary_mode_strike: float | None
    rnd_mean: float
    rnd_std: float
    rnd_skew: float
    rnd_excess_kurtosis: float
    left_wing_1s: float
    right_wing_1s: float
    tail_asymmetry_pts: float
    density_curve: list[RndDensityPoint] = field(default_factory=list)


@dataclass(frozen=True)
class HybridGexSnapshot:
    """Dual-track Hybrid Live GEX terrain snapshot with deformation rates and wall flags."""

    ticker: str
    as_of_utc: datetime
    spot_usd: float
    track_mode: str
    active_track: str
    surface_anchor_as_of_utc: datetime | None = None
    orb_anchor_as_of_utc: datetime | None = None
    anchor_source: str = "none"
    orb_source: str = "none"
    total_gex_usd: float = 0.0
    orb_total_gex_usd: float | None = None
    call_wall: float | None = None
    put_wall: float | None = None
    king_strike: float | None = None
    gamma_flip: float | None = None
    walls_repaired: bool = False
    surface_call_wall: float | None = None
    surface_put_wall: float | None = None
    surface_gamma_flip: float | None = None
    regime: str = "neutral"
    orb_regime: str = "neutral"
    model_divergence: bool = False
    hybrid_profile: dict[float, float] = field(default_factory=dict)
    anchor_profile: dict[float, float] = field(default_factory=dict)
    flow_delta_profile: dict[float, float] = field(default_factory=dict)
    dg_dt_60s: dict[float, float] = field(default_factory=dict)
    dg_dt_300s: dict[float, float] = field(default_factory=dict)
    total_gex_dg_dt_60s: float | None = None
    total_gex_dg_dt_300s: float | None = None
    orb_total_gex_dg_dt_60s: float | None = None
    orb_total_gex_dg_dt_300s: float | None = None
    wall_erosion_flags: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class SpatialSynthesis:
    """Synthesized geometric alignment between Hybrid GEX terrain and RND probability cone."""

    spot_rnd_percentile: float | None = None
    pinning_alignment_pts: float | None = None
    pinning_resonance: str = "none"
    dist_to_call_wall_pts: float | None = None
    dist_to_put_wall_pts: float | None = None
    dist_to_flip_pts: float | None = None
    asymmetry_ratio: float | None = None
    nearest_darkpool_usd: float | None = None
    potential_regime: str = "neutral"


@dataclass(frozen=True)
class SpatialFieldSnapshot:
    """Versioned Spatial Potential Field v1 unified state snapshot."""

    schema_version: str
    ticker: str
    as_of_utc: datetime | None
    spot_usd: float | None
    track_mode: str
    active_track: str
    capabilities: dict[str, Any] = field(default_factory=dict)
    hybrid_gex: HybridGexSnapshot | None = None
    rnd_cone: dict[str, Any] = field(default_factory=dict)
    synthesis: SpatialSynthesis | None = None
