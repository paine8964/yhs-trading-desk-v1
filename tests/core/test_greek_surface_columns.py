"""Tests for dual-slot position inversion (0dte vs next) and mass-conserving Gamma surface columns."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from core.engine.schemas import DealerHeatmapCell, DealerHeatmapSnapshot
from core.greek_surface.contracts import VolSurfaceInput


def _make_vol(ts: datetime, spot: float = 7000.0, atm_iv: float = 0.16) -> VolSurfaceInput:
    return VolSurfaceInput(
        as_of_utc=ts,
        spot_usd=spot,
        forward_usd=spot + 0.5,
        atm_iv=atm_iv,
        strike_ivs={6950.0: 0.18, 7000.0: 0.16, 7050.0: 0.15},
        iv_source="chain_0dte",
    )


def test_dual_slot_strict_isolation_and_0dte_drop_guard() -> None:
    from core.greek_surface.positions import DualSlotPositionStore

    store = DualSlotPositionStore()
    session_day = date(2026, 12, 14)
    next_day = date(2026, 12, 15)
    t1 = datetime(2026, 12, 14, 18, 0, 0, tzinfo=timezone.utc)  # 13:00 ET
    vol = _make_vol(t1, spot=7000.0)

    snap1 = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t1,
        source_at_utc=t1,
        spot_usd=7000.0,
        expirations=[session_day, next_day],
        cells=[
            DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=120_000_000.0),
            DealerHeatmapCell(strike_usd=7025.0, expiration=session_day, net_dealer_gex_usd=-80_000_000.0),
            DealerHeatmapCell(strike_usd=7000.0, expiration=next_day, net_dealer_gex_usd=45_000_000.0),
            DealerHeatmapCell(strike_usd=7050.0, expiration=next_day, net_dealer_gex_usd=90_000_000.0),
        ],
        is_full_matrix=True,
    )
    store.ingest_heatmap(snap1, session_day, vol, is_pro_plus=True)

    b_0dte, s_0dte = store.effective_strikes("0dte", vol, t1)
    b_next, s_next = store.effective_strikes("next", vol, t1)

    assert b_0dte is not None and b_0dte.expiration == session_day
    assert b_0dte.source_dropped is False
    assert set(s_0dte.keys()) == {7000.0, 7025.0}
    assert s_0dte[7000.0].gex_1pct_usd == pytest.approx(120_000_000.0)
    assert s_0dte[7000.0].net_contracts is not None and s_0dte[7000.0].net_contracts > 0.0

    assert b_next is not None and b_next.expiration == next_day
    assert set(s_next.keys()) == {7000.0, 7050.0}
    assert s_next[7000.0].gex_1pct_usd == pytest.approx(45_000_000.0)

    # Final minute frame (15:59:55 ET = 20:59:55 UTC): upstream drops 2026-12-14 row!
    t_close = datetime(2026, 12, 14, 20, 59, 55, tzinfo=timezone.utc)
    snap_dropped = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t_close,
        source_at_utc=t_close,
        spot_usd=7010.0,
        expirations=[next_day, date(2026, 12, 16)],
        cells=[
            DealerHeatmapCell(strike_usd=7000.0, expiration=next_day, net_dealer_gex_usd=55_000_000.0),
            DealerHeatmapCell(strike_usd=7050.0, expiration=next_day, net_dealer_gex_usd=95_000_000.0),
        ],
        is_full_matrix=True,
    )
    store.ingest_heatmap(snap_dropped, session_day, _make_vol(t_close, 7010.0), is_pro_plus=True)

    b_0dte_after, s_0dte_after = store.effective_strikes("0dte", _make_vol(t_close, 7010.0), t_close)
    b_next_after, s_next_after = store.effective_strikes("next", _make_vol(t_close, 7010.0), t_close)

    assert b_0dte_after is not None
    assert b_0dte_after.expiration == session_day
    assert b_0dte_after.source_dropped is True
    # 0DTE book was NOT overwritten with next_day's 55M/95M strikes; net_contracts strictly preserved
    assert set(s_0dte_after.keys()) == {7000.0, 7025.0}
    assert s_0dte_after[7000.0].net_contracts == pytest.approx(s_0dte[7000.0].net_contracts)
    assert s_0dte_after[7000.0].gex_1pct_usd != pytest.approx(55_000_000.0)
    assert b_next_after is not None and s_next_after[7000.0].gex_1pct_usd == pytest.approx(55_000_000.0)


def test_live_spot_tau_revaluation_shifts_peak_to_atm_strike() -> None:
    """When spot drops 20pt near expiration, the old ATM strike decays and the new ATM strike dominates."""
    from core.greek_surface.positions import DualSlotPositionStore

    store = DualSlotPositionStore()
    session_day = date(2026, 12, 15)
    t_anchor = datetime(2026, 12, 15, 20, 50, 0, tzinfo=timezone.utc)  # 15:50 ET (10m left)
    vol_anchor = _make_vol(t_anchor, spot=6915.0, atm_iv=0.18)

    # At 15:50 ET (spot=6915), 6915 is ATM (-$100M) and 6900 is 15pt OTM (-$5M, actually large net_contracts!)
    snap = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t_anchor,
        source_at_utc=t_anchor,
        spot_usd=6915.0,
        expirations=[session_day],
        cells=[
            DealerHeatmapCell(strike_usd=6915.0, expiration=session_day, net_dealer_gex_usd=-100_000_000.0),
            DealerHeatmapCell(strike_usd=6900.0, expiration=session_day, net_dealer_gex_usd=-15_000_000.0),
        ],
        is_full_matrix=True,
    )
    store.ingest_heatmap(snap, session_day, vol_anchor, is_pro_plus=True)

    # At 15:58 ET (2m left), spot drops to 6899.0 (right on 6900, 16pt below 6915)
    t_live = datetime(2026, 12, 15, 20, 58, 0, tzinfo=timezone.utc)
    vol_live = _make_vol(t_live, spot=6899.0, atm_iv=0.18)
    _, s_live = store.effective_strikes("0dte", vol_live, t_live)

    # 6915 decays dramatically (~95%) as it moves 16pt OTM; 6900 explodes into the dominant strike
    assert abs(s_live[6900.0].gex_1pct_usd) > abs(s_live[6915.0].gex_1pct_usd) * 5.0
    assert abs(s_live[6915.0].gex_1pct_usd) < 10_000_000.0


def test_mass_conserving_kernel_handles_mixed_spx_spacings() -> None:
    from core.greek_surface.gamma_surface import (
        build_price_grid,
        choose_price_step,
        smooth_strike_density_musd,
    )

    assert choose_price_step(7000.0) == pytest.approx(2.5)
    assert choose_price_step(300.0) == pytest.approx(0.1)

    y_grid = build_price_grid(7000.0, span_pct=0.05, rel_step=0.00035)
    assert y_grid[1] - y_grid[0] == pytest.approx(2.5)

    # Mixed SPX spacings: 5pt near ATM, 25pt mid, 100pt wing, each holding $50M total in its neighborhood
    strikes_gex = {
        6995.0: 15_000_000.0,
        7000.0: 50_000_000.0,
        7005.0: 15_000_000.0,
        7100.0: -30_000_000.0,
        7125.0: -30_000_000.0,
        7200.0: 50_000_000.0,  # 75-100pt gap: wider local kernel spreads density without taller spike
    }
    col = smooth_strike_density_musd(strikes_gex, y_grid, spot_usd=7000.0, kernel_rel_bw=0.0012)
    assert len(col) == len(y_grid)

    total_gex_musd = sum(strikes_gex.values()) / 1e6
    assert sum(col) == pytest.approx(total_gex_musd, rel=0.03)

    # Peak around 7000 (5pt spacing, $50M + neighbors) must exceed peak at isolated 100pt-spaced 7200 ($50M)
    idx_7000 = min(range(len(y_grid)), key=lambda i: abs(y_grid[i] - 7000.0))
    idx_7200 = min(range(len(y_grid)), key=lambda i: abs(y_grid[i] - 7200.0))
    assert col[idx_7000] > col[idx_7200] * 1.5


def test_causal_column_freeze_and_flow_pruning() -> None:
    from core.greek_surface.gamma_surface import GammaColumnStore
    from core.greek_surface.positions import DualSlotPositionStore

    pos = DualSlotPositionStore()
    cols = GammaColumnStore(max_frozen_columns=420)
    session_day = date(2026, 12, 14)

    t_1001_10 = datetime(2026, 12, 14, 15, 1, 10, tzinfo=timezone.utc)  # 10:01:10 ET
    vol = _make_vol(t_1001_10, 7000.0)
    snap1 = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t_1001_10,
        source_at_utc=t_1001_10,
        spot_usd=7000.0,
        expirations=[session_day],
        cells=[DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=100_000_000.0)],
        is_full_matrix=True,
    )
    pos.ingest_heatmap(snap1, session_day, vol, is_pro_plus=True)
    cols.ensure_grid(7000.0)

    _, eff1 = pos.effective_strikes("0dte", vol, t_1001_10)
    cols.update_at(
        t_1001_10,
        {k: p.gex_1pct_usd for k, p in eff1.items()},
        spot_usd=7000.0,
        source_kind="anchor",
        vanna_flip_px=7015.0,
        gamma_flip_px=6990.0,
    )
    assert len(cols.frozen_columns) == 0
    assert cols.live_column is not None
    idx_7000 = min(range(len(cols.y_grid)), key=lambda i: abs(cols.y_grid[i] - 7000.0))
    val_before_flow = cols.live_column.values_musd[idx_7000]

    # Interim 0DTE flow delta at 10:01:40 ET boosts 7000 GEX by +$50M immediately in live_column
    t_1001_40 = t_1001_10 + timedelta(seconds=30)
    pos.ingest_0dte_flow_gex_delta(t_1001_40, 7000.0, 50_000_000.0)
    _, eff_flow = pos.effective_strikes("0dte", vol, t_1001_40)
    cols.update_at(
        t_1001_40,
        {k: p.gex_1pct_usd for k, p in eff_flow.items()},
        spot_usd=7000.0,
        source_kind="flow_interp",
        vanna_flip_px=7018.0,
        gamma_flip_px=6992.0,
    )
    assert cols.live_column.values_musd[idx_7000] == pytest.approx(val_before_flow * 1.5, rel=1e-3)

    # Crossing into 10:02:05 ET freezes the 10:01 column permanently
    t_1002_05 = datetime(2026, 12, 14, 15, 2, 5, tzinfo=timezone.utc)
    cols.update_at(
        t_1002_05,
        {k: p.gex_1pct_usd for k, p in eff_flow.items()},
        spot_usd=7002.0,
        source_kind="flow_interp",
        vanna_flip_px=7018.0,
        gamma_flip_px=6992.0,
    )
    assert len(cols.frozen_columns) == 1
    frozen_1001 = cols.frozen_columns[0]
    assert frozen_1001.col_time_sec == int(datetime(2026, 12, 14, 15, 1, 0, tzinfo=timezone.utc).timestamp())

    # New anchor at 10:05 ET prunes old 10:01:40 flow delta AND never mutates frozen 10:01 column
    t_1005_00 = datetime(2026, 12, 14, 15, 5, 0, tzinfo=timezone.utc)
    snap2 = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t_1005_00,
        source_at_utc=t_1005_00,
        spot_usd=7005.0,
        expirations=[session_day],
        cells=[DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=80_000_000.0)],
        is_full_matrix=True,
    )
    pos.ingest_heatmap(snap2, session_day, _make_vol(t_1005_00, 7005.0), is_pro_plus=True)
    _, eff2 = pos.effective_strikes("0dte", _make_vol(t_1005_00, 7005.0), t_1005_00)
    assert eff2[7000.0].gex_1pct_usd == pytest.approx(80_000_000.0)  # Old +50M flow pruned!
    assert cols.frozen_columns[0] == frozen_1001  # Causal immutability preserved!


def test_dynamic_y_grid_extension_on_large_spot_move() -> None:
    from core.greek_surface.gamma_surface import GammaColumnStore

    cols = GammaColumnStore(span_pct=0.04, rel_step=0.0005, kernel_rel_bw=0.0012)
    t1 = datetime(2026, 12, 14, 15, 0, 10, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 14, 15, 1, 10, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 14, 15, 2, 10, tzinfo=timezone.utc)

    cols.update_at(t1, {7000.0: 100e6}, spot_usd=7000.0, source_kind="anchor", vanna_flip_px=None, gamma_flip_px=None)
    orig_len = len(cols.y_grid)
    orig_max = cols.y_grid[-1]
    orig_sum = sum(cols.live_column.values_musd)

    # Freeze minute 1
    cols.update_at(t2, {7000.0: 100e6}, spot_usd=7005.0, source_kind="flow_interp", vanna_flip_px=None, gamma_flip_px=None)
    assert len(cols.frozen_columns) == 1

    # Move spot +5% (> 4% span) -> y_grid must dynamically extend upward and zero-pad frozen columns
    extended = cols.ensure_grid(7350.0)
    assert extended is True
    assert cols.y_grid[-1] > 7350.0
    assert cols.y_grid[-1] > orig_max
    assert len(cols.y_grid) > orig_len
    assert len(cols.frozen_columns[0].values_musd) == len(cols.y_grid)
    assert sum(cols.frozen_columns[0].values_musd) == pytest.approx(orig_sum, rel=1e-6)

    cols.update_at(t3, {7350.0: 80e6}, spot_usd=7350.0, source_kind="anchor", vanna_flip_px=None, gamma_flip_px=None)
    assert len(cols.live_column.values_musd) == len(cols.y_grid)
    assert max(cols.live_column.values_musd) > 0.0


def test_resolve_strike_iv_moneyness_and_anchor_atm_shift() -> None:
    from core.greek_surface.positions import resolve_strike_iv

    vol = VolSurfaceInput(
        as_of_utc=datetime(2026, 12, 14, 15, 0, 0, tzinfo=timezone.utc),
        spot_usd=7000.0,
        forward_usd=7000.0,
        atm_iv=0.20,  # ATM IV rose +4pt from 0.16 anchor
        strike_ivs={6860.0: 0.22, 7000.0: 0.16, 7140.0: 0.14},  # -2%, 0%, +2%
    )
    # With anchor_atm_iv=0.16, strike 7000 should shift up from 0.16 to 0.20
    assert resolve_strike_iv(7000.0, vol, anchor_atm_iv=0.16) == pytest.approx(0.20)
    assert resolve_strike_iv(6860.0, vol, anchor_atm_iv=0.16) == pytest.approx(0.26)

    # Moneyness mapping when next-expiry forward is 7070 (+1%): 7070 * 0.98 = 6928.6 maps to -2% skew (0.22 -> +0.04 = 0.26)
    iv_next_otm_put = resolve_strike_iv(
        6928.6, vol, anchor_atm_iv=0.16, use_moneyness=True, ref_forward_usd=7070.0
    )
    assert iv_next_otm_put == pytest.approx(0.26)
