"""Immutable contracts and configuration for core/greek_surface (sibling-isolated)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime


@dataclass(frozen=True)
class GreekSurfaceConfig:
    """Tunable parameters for Gamma Surface, Vanna Flip, CEX, NetHedgeFlow, and guards."""

    grid_span_pct: float = 0.04
    grid_rel_step: float = 0.00035
    kernel_rel_bw: float = 0.0012
    cex_horizon_min: float = 30.0
    hedge_window_min: int = 5
    hedge_moneyness_window: float = 0.03
    flip_median_window: int = 5
    cross_buffer_pct: float = 0.001
    cross_buffer_pts: float = 3.0
    cross_buffer_mode: str = "pct"
    cross_debounce_sec: float = 25.0
    iv_gate_threshold: float = 0.005
    default_poll_interval_sec: int = 300
    max_frozen_columns: int = 420


@dataclass(frozen=True)
class VolSurfaceInput:
    """Layer-2 injected forward price and implied volatility surface snapshot."""

    as_of_utc: datetime
    spot_usd: float
    forward_usd: float
    atm_iv: float
    strike_ivs: dict[float, float] = field(default_factory=dict)
    iv_source: str = "chain_0dte"


@dataclass(frozen=True)
class SpotMicrostructureReading:
    """Phase-2 reserved contract for spot OIMS / active buy-sell flow cross-validation."""

    as_of_utc: datetime
    net_active_flow_usd: float
    oims_imbalance: float


@dataclass(frozen=True)
class StrikePosition:
    """Discrete strike GEX exposure and inverted equivalent Black-76 net contracts."""

    strike_usd: float
    gex_1pct_usd: float
    sigma: float
    net_contracts: float | None


@dataclass
class ExpirySlotBook:
    """Isolated position book for a single expiry slot ('0dte' or 'next')."""

    slot: str
    expiration: date | None
    source_at_utc: datetime | None
    anchor_spot: float
    tau_years: float
    source_tier: str
    strikes: dict[float, StrikePosition] = field(default_factory=dict)
    source_dropped: bool = False
    anchor_atm_iv: float = 0.16


@dataclass(frozen=True)
class SurfaceColumn:
    """Single 1-minute vertical slice of the smoothed Gamma Surface ($1M units)."""

    col_seq: int
    col_time_sec: int
    source_kind: str
    values_musd: tuple[float, ...]
    vanna_flip_px: float | None = None
    gamma_flip_px: float | None = None


@dataclass(frozen=True)
class HedgeFlowReading:
    """Dealer Net Hedging Flow reading decomposed into Gamma, Vanna, Charm, and cross residual."""

    window_min: int
    net_hedge_flow_usd: float
    gamma_flow_usd: float
    vanna_flow_usd: float
    charm_flow_usd: float
    cross_residual_usd: float
    dominant_driver: str
    is_stale: bool


@dataclass(frozen=True)
class TailShiftReading:
    """0DTE final-60-minute Gamma peak shift & decay proxy monitor."""

    active: bool
    status: str
    major_pos_strike: float | None = None
    major_neg_strike: float | None = None
    prev_major_strike: float | None = None
    decay_pct_per_5m: float | None = None


@dataclass(frozen=True)
class FlipAlertEvent:
    """Debounced Vanna Flip crossing alert classified by IV gate."""

    ts_utc: datetime
    level: str
    direction: str
    spot_usd: float
    flip_px: float
    delta_iv: float
    message: str


@dataclass(frozen=True)
class FreshnessReading:
    """Upstream source_at freshness status against 2x active poll interval."""

    source_at_utc: datetime | None
    age_sec: float | None
    threshold_sec: float
    is_stale: bool
    source_tier: str
