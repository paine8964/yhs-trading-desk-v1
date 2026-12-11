"""Configuration and timeframe/peer helpers for the isolated ICT v19.1 module."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class IctConfig:
    """Immutable configuration mirroring ICT-AIO-v19.1 parameters."""

    # Clean chart & lookback
    clean_mode: bool = True
    calc_bars: int = 4200

    # Auto RR
    enable_auto_rr: bool = True
    min_rr_target: float = 1.8
    max_rr_target: float = 3.0
    strict_htf_gate: bool = True
    climax_lock_on: bool = True
    rr_max_hold_bars: int = 65
    risk_usd: float = 500.0
    rr_session_mode: str = "ny_core"  # ny_core | ny_london | macro | all

    # CISD
    enable_cisd: bool = True
    show_invalid_cisd: bool = False
    cisd_min_swing_r: float = 0.22
    cisd_max_ext: int = 22
    cisd_neutral_pct: float = 16.0

    # SMT & Quarter SSMT
    enable_quad_smt: bool = True
    enable_qt_ssmt: bool = True
    smt_max_slope_atr: float = 1.65
    qt_min_to_cnt: int = 2

    # Unfilled FVG & LTF->HTF Fusion
    show_htf_fvg: bool = True
    show_first_930: bool = True
    show_htf_ifvg: bool = True
    show_ltf_disp_fvg: bool = True
    fuse_ltf_fvg: bool = True
    show_ob_breaker: bool = False
    show_bpr: bool = False
    keep_filled_stop: bool = False
    r_gap_ratio: float = 0.14

    # Skyline Liquidity, R/EQH-L, Sweeps
    show_swing_liq: bool = True
    show_pdr_sess: bool = True
    show_key_opens: bool = True
    show_eq_hl: bool = True
    show_sweep_lines: bool = True
    req_tol_atr: float = 0.18

    # AMT Balance Box, Macros, Confluence, PO3
    show_mtf_range: bool = True
    keep_day_maj_rng: bool = True
    show_conf_badges: bool = True
    min_conf_score: int = 3
    show_macro_boxes: bool = True
    show_po3_gauge: bool = True

    # Caching
    cache_size: int = 32


def tf_label(tf_min: int) -> str:
    """Human-readable label for a bar timeframe in minutes."""
    if tf_min >= 1440:
        return "1D"
    if tf_min == 240:
        return "H4"
    if tf_min == 60:
        return "H1"
    return f"M{tf_min}"


def tf_rank(label: str) -> int:
    """Numeric hierarchy rank for timeframe labels."""
    if label == "1D":
        return 500
    if label == "H4":
        return 400
    if label == "H1":
        return 300
    if label == "M15":
        return 200
    if label == "M5":
        return 100
    return 60


def resolve_smt_peers(ticker: str, cfg: IctConfig | None = None) -> tuple[str, ...]:
    """Return ordered cross-market SMT comparison tickers for equities/indices."""
    _ = cfg
    up = (ticker or "").strip().upper()
    if up in ("SPX", "SPY", "ES", "ES1!"):
        return ("QQQ", "DIA", "IWM")
    if up in ("QQQ", "NDX", "NQ", "NQ1!"):
        return ("SPY", "SPX", "DIA")
    if up in ("DIA", "YM", "YM1!"):
        return ("SPY", "QQQ", "IWM")
    if up in ("IWM", "RTY", "RTY1!"):
        return ("SPY", "QQQ", "DIA")
    return ("QQQ", "SPY")
