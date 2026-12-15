"""Tests for IV-gated debounce crossing alerts, 0DTE tail shift monitor, freshness guard, and GreekSurfaceEngine."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import time

import pytest

from core.engine.schemas import DealerHeatmapCell, DealerHeatmapSnapshot
from core.greek_surface.contracts import VolSurfaceInput


def test_crossing_debounce_rejects_chatter_and_upgrades_brittle_break() -> None:
    from core.greek_surface.guards import FlipCrossingGuard

    guard = FlipCrossingGuard(buffer_pct=0.001, buffer_pts=3.0, buffer_mode="pct", debounce_sec=25.0, iv_gate_threshold=0.005)
    t0 = datetime(2026, 12, 14, 15, 0, 0, tzinfo=timezone.utc)
    flip = 7000.0  # ±0.1% buffer => [6993.0, 7007.0]

    # Seed below flip
    assert guard.evaluate(t0, spot_usd=6990.0, flip_px=flip, delta_iv=0.0, iv_source="chain_0dte") is None

    # 1. Rapid chatter within ±0.05% (6996.5 .. 7003.5) for 60s -> 0 false alerts
    for sec in range(1, 61):
        px = 7003.5 if sec % 2 == 1 else 6996.5
        evt = guard.evaluate(t0 + timedelta(seconds=sec), spot_usd=px, flip_px=flip, delta_iv=0.008, iv_source="chain_0dte")
        assert evt is None

    # 2. Break above buffer (7011.0 > 7007.0) for 15s then dip back inside buffer -> resets timer!
    t_b1 = t0 + timedelta(seconds=70)
    assert guard.evaluate(t_b1, spot_usd=7011.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte") is None
    assert guard.evaluate(t_b1 + timedelta(seconds=15), spot_usd=7011.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte") is None
    assert guard.evaluate(t_b1 + timedelta(seconds=18), spot_usd=7002.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte") is None

    # 3. Sustained breakout above buffer for 26s with calm IV (d_sigma = +0.001) -> REGULAR_CROSS
    t_b2 = t0 + timedelta(seconds=100)
    assert guard.evaluate(t_b2, spot_usd=7012.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte") is None
    evt_reg = guard.evaluate(t_b2 + timedelta(seconds=26), spot_usd=7013.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte")
    assert evt_reg is not None
    assert evt_reg.level == "REGULAR_CROSS"
    assert evt_reg.direction == "UP"

    # Staying above does not duplicate-spam
    assert guard.evaluate(t_b2 + timedelta(seconds=40), spot_usd=7015.0, flip_px=flip, delta_iv=0.001, iv_source="chain_0dte") is None

    # 4. Break DOWN below buffer (< 6993.0) sustained 26s WITH IV spike (+0.006 >= +0.005) -> BRITTLE_BREAK
    t_b3 = t0 + timedelta(seconds=160)
    assert guard.evaluate(t_b3, spot_usd=6988.0, flip_px=flip, delta_iv=0.006, iv_source="chain_0dte") is None
    evt_brit = guard.evaluate(t_b3 + timedelta(seconds=26), spot_usd=6985.0, flip_px=flip, delta_iv=0.006, iv_source="chain_0dte")
    assert evt_brit is not None
    assert evt_brit.level == "BRITTLE_BREAK"
    assert evt_brit.direction == "DOWN"


def test_freshness_uses_source_at_not_polled_time() -> None:
    from core.greek_surface.engine import GreekSurfaceEngine

    eng = GreekSurfaceEngine()
    eng.on_capabilities({"pro_plus": {"active_heatmap_gex_interval_sec": 300}})

    session_day = date(2026, 12, 14)
    t_source = datetime(2026, 12, 14, 15, 0, 0, tzinfo=timezone.utc)
    t_polled = datetime(2026, 12, 14, 15, 8, 0, tzinfo=timezone.utc)
    eng.on_vol_update("SPX", VolSurfaceInput(t_source, 7000.0, 7000.0, 0.16, {7000.0: 0.16}, "chain_0dte"))

    snap = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t_polled,
        source_at_utc=t_source,  # Upstream frozen at 15:00:00!
        spot_usd=7000.0,
        expirations=[session_day],
        cells=[DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=150_000_000.0)],
        is_full_matrix=True,
    )
    eng.on_heatmap_snapshot(snap, is_pro_plus=True)

    # Fresh spot tick arrives at 15:10:05 UTC (605s after source_at > 2*300s=600s threshold)
    t_tick = datetime(2026, 12, 14, 15, 10, 5, tzinfo=timezone.utc)
    eng.on_spot_tick("SPX", t_tick, 7001.0)

    rt = eng.get_realtime_overlay("SPX", slot="0dte")
    assert rt["freshness"]["is_stale"] is True
    assert rt["freshness"]["age_sec"] == pytest.approx(605.0)
    assert rt["freshness"]["threshold_sec"] == pytest.approx(600.0)
    assert rt["hedging_hud"]["is_stale"] is True


def test_tail_monitor_detects_shift_decay_and_source_dropped() -> None:
    from core.greek_surface.guards import TailGammaShiftMonitor

    mon = TailGammaShiftMonitor()
    # Outside final 60m (e.g. 120m remaining) -> INACTIVE
    t_early = datetime(2026, 12, 14, 19, 0, 0, tzinfo=timezone.utc)  # 14:00 ET
    r0 = mon.on_anchor(t_early, spot_usd=7000.0, tau_min=120.0, strikes_gex={7000.0: 200e6}, source_dropped=False)
    assert r0.active is False and r0.status == "INACTIVE"

    # Enter final 60m: 15:15 ET (45m remaining) -> initial anchor STABLE
    t1 = datetime(2026, 12, 14, 20, 15, 0, tzinfo=timezone.utc)
    r1 = mon.on_anchor(t1, spot_usd=7000.0, tau_min=45.0, strikes_gex={7000.0: 200e6, 7010.0: 80e6}, source_dropped=False)
    assert r1.active is True and r1.status == "STABLE"
    assert r1.major_pos_strike == 7000.0

    # 15:20 ET (40m left): 7000 drops from 200M -> 120M (-40% in 5m > 25% threshold) -> FAST_DECAY
    t2 = datetime(2026, 12, 14, 20, 20, 0, tzinfo=timezone.utc)
    r2 = mon.on_anchor(t2, spot_usd=7002.0, tau_min=40.0, strikes_gex={7000.0: 120e6, 7010.0: 90e6}, source_dropped=False)
    assert r2.status == "FAST_DECAY"
    assert r2.decay_pct_per_5m is not None and r2.decay_pct_per_5m <= -25.0

    # 15:25 ET (35m left): peak jumps from 7000 (90M) to 7010 (160M >= 1.15 * 90M) -> SHIFTED
    t3 = datetime(2026, 12, 14, 20, 25, 0, tzinfo=timezone.utc)
    r3 = mon.on_anchor(t3, spot_usd=7008.0, tau_min=35.0, strikes_gex={7000.0: 90e6, 7010.0: 160e6}, source_dropped=False)
    assert r3.status == "SHIFTED"
    assert r3.prev_major_strike == 7000.0
    assert r3.major_pos_strike == 7010.0

    # 15:59 ET: upstream drops 0DTE row -> SOURCE_DROPPED
    t4 = datetime(2026, 12, 14, 20, 59, 0, tzinfo=timezone.utc)
    r4 = mon.on_anchor(t4, spot_usd=7010.0, tau_min=1.0, strikes_gex={7000.0: 90e6, 7010.0: 160e6}, source_dropped=True)
    assert r4.status == "SOURCE_DROPPED"


def test_single_tick_recompute_latency_under_50ms_sla() -> None:
    from core.greek_surface.engine import GreekSurfaceEngine
    from tests.core.test_greek_surface_math import test_greek_surface_ast_zero_sibling_imports

    # Re-verify AST sibling isolation over all newly added core/greek_surface/*.py modules
    test_greek_surface_ast_zero_sibling_imports()

    eng = GreekSurfaceEngine()
    session_day = date(2026, 12, 14)
    next_day = date(2026, 12, 15)
    t0 = datetime(2026, 12, 14, 15, 30, 0, tzinfo=timezone.utc)

    # 200 strikes per expiry (400 cells total)
    strikes = [6500.0 + 5.0 * i for i in range(200)]
    iv_map = {k: 0.15 + 0.12 * abs(k - 7000.0) / 7000.0 for k in strikes}
    eng.on_vol_update("SPX", VolSurfaceInput(t0, 7000.0, 7000.5, 0.15, iv_map, "chain_0dte"))

    cells: list[DealerHeatmapCell] = []
    for idx, k in enumerate(strikes):
        sign = 1.0 if k >= 7010.0 else -1.0
        mag = 80_000_000.0 / (1.0 + ((k - 7000.0) / 40.0) ** 2)
        cells.append(DealerHeatmapCell(strike_usd=k, expiration=session_day, net_dealer_gex_usd=sign * mag))
        cells.append(DealerHeatmapCell(strike_usd=k, expiration=next_day, net_dealer_gex_usd=0.7 * sign * mag))

    snap = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=t0,
        source_at_utc=t0,
        spot_usd=7000.0,
        expirations=[session_day, next_day],
        cells=cells,
        is_full_matrix=True,
    )
    eng.on_heatmap_snapshot(snap, is_pro_plus=True)

    durations_ms: list[float] = []
    for step in range(1, 21):
        ts = t0 + timedelta(seconds=step * 4)
        px = 7000.0 + 0.6 * step
        start = time.perf_counter()
        eng.on_spot_tick("SPX", ts, px)
        overlay = eng.get_realtime_overlay("SPX", slot="0dte")
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        durations_ms.append(elapsed_ms)
        assert overlay["live_col"] is not None

    avg_ms = sum(durations_ms) / len(durations_ms)
    max_ms = max(durations_ms)
    assert avg_ms < 25.0, f"Average tick recompute {avg_ms:.2f}ms exceeded 25ms target"
    assert max_ms < 50.0, f"Max tick recompute {max_ms:.2f}ms exceeded 50ms spec SLA"

    mat = eng.get_matrix_payload("SPX", slot="0dte")
    assert mat["ticker"] == "SPX"
    assert mat["slot"] == "0dte"
    assert len(mat["y_grid"]) > 100
    assert "0dte" in mat["available_slots"] and "next" in mat["available_slots"]


def test_pro_top20_ignored_when_pro_plus_active_and_out_of_order_rest_does_not_regress_clock() -> None:
    from core.greek_surface.engine import GreekSurfaceEngine

    eng = GreekSurfaceEngine()
    session_day = date(2026, 12, 14)
    # 15:20 ET (40m left -> tail monitor active)
    t1 = datetime(2026, 12, 14, 20, 20, 0, tzinfo=timezone.utc)
    eng.on_vol_update("SPX", VolSurfaceInput(t1, 7000.0, 7000.0, 0.16, {7000.0: 0.16, 7010.0: 0.16}, "chain_0dte"))

    eng.on_heatmap_snapshot(
        DealerHeatmapSnapshot(
            ticker="SPX",
            generated_at_utc=t1,
            source_at_utc=t1,
            spot_usd=7000.0,
            expirations=[session_day],
            cells=[
                DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=200e6),
                DealerHeatmapCell(strike_usd=7010.0, expiration=session_day, net_dealer_gex_usd=80e6),
            ],
            is_full_matrix=True,
        ),
        is_pro_plus=True,
    )
    # 15:25 ET Pro+ shifts peak to 7010 -> SHIFTED
    t2 = datetime(2026, 12, 14, 20, 25, 0, tzinfo=timezone.utc)
    eng.on_heatmap_snapshot(
        DealerHeatmapSnapshot(
            ticker="SPX",
            generated_at_utc=t2,
            source_at_utc=t2,
            spot_usd=7008.0,
            expirations=[session_day],
            cells=[
                DealerHeatmapCell(strike_usd=7000.0, expiration=session_day, net_dealer_gex_usd=90e6),
                DealerHeatmapCell(strike_usd=7010.0, expiration=session_day, net_dealer_gex_usd=180e6),
            ],
            is_full_matrix=True,
        ),
        is_pro_plus=True,
    )
    assert eng.get_realtime_overlay("SPX")["tail_monitor"]["status"] == "SHIFTED"

    # 15:25:10 ET: concurrent Pro 5m Top-20 heatmap arrives -> MUST NOT reset SHIFTED back to STABLE!
    t_pro = datetime(2026, 12, 14, 20, 25, 10, tzinfo=timezone.utc)
    eng.on_heatmap_snapshot(
        DealerHeatmapSnapshot(
            ticker="SPX",
            generated_at_utc=t_pro,
            source_at_utc=t_pro,
            spot_usd=7008.0,
            expirations=[session_day],
            cells=[DealerHeatmapCell(strike_usd=7010.0, expiration=session_day, net_dealer_gex_usd=180e6)],
            is_full_matrix=False,
        ),
        is_pro_plus=False,
    )
    assert eng.get_realtime_overlay("SPX")["tail_monitor"]["status"] == "SHIFTED"

    # Tail hour (15:32 ET) automatically tightens freshness threshold to 2 * 180s = 360s even without new /capabilities
    t_tick = datetime(2026, 12, 14, 20, 32, 0, tzinfo=timezone.utc)  # 420s > 360s after t2 (20:25)!
    eng.on_spot_tick("SPX", t_tick, 7012.0)
    rt_tail = eng.get_realtime_overlay("SPX")
    assert rt_tail["freshness"]["threshold_sec"] == pytest.approx(360.0)
    assert rt_tail["freshness"]["is_stale"] is True

    # Late REST snapshot with slightly older timestamp (20:31:55 < 20:32:00) must NOT regress last_ts/last_spot
    # AND must still refresh the live 20:32 column with new strikes!
    t_late_anchor = datetime(2026, 12, 14, 20, 31, 55, tzinfo=timezone.utc)
    eng.on_heatmap_snapshot(
        DealerHeatmapSnapshot(
            ticker="SPX",
            generated_at_utc=t_late_anchor,
            source_at_utc=t_late_anchor,
            spot_usd=7011.0,
            expirations=[session_day],
            cells=[DealerHeatmapCell(strike_usd=7015.0, expiration=session_day, net_dealer_gex_usd=320e6)],
            is_full_matrix=True,
        ),
        is_pro_plus=True,
    )
    assert eng._tickers["SPX"].last_ts == t_tick
    assert eng._tickers["SPX"].last_spot == pytest.approx(7012.0)
    rt_fresh = eng.get_realtime_overlay("SPX")
    assert rt_fresh["freshness"]["is_stale"] is False


def test_intra_minute_vanna_flip_median_filter_and_col_seq_omission() -> None:
    from core.greek_surface.engine import GreekSurfaceEngine

    eng = GreekSurfaceEngine()
    session_day = date(2026, 12, 14)
    t0 = datetime(2026, 12, 14, 15, 0, 5, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 14, 15, 1, 5, tzinfo=timezone.utc)

    # Seed balanced GEX with a clean Vanna Flip root
    cells = [
        DealerHeatmapCell(strike_usd=6970.0, expiration=session_day, net_dealer_gex_usd=-180e6),
        DealerHeatmapCell(strike_usd=6990.0, expiration=session_day, net_dealer_gex_usd=-90e6),
        DealerHeatmapCell(strike_usd=7010.0, expiration=session_day, net_dealer_gex_usd=110e6),
        DealerHeatmapCell(strike_usd=7030.0, expiration=session_day, net_dealer_gex_usd=210e6),
    ]
    eng.on_heatmap_snapshot(
        DealerHeatmapSnapshot(
            ticker="SPX",
            generated_at_utc=t0,
            source_at_utc=t0,
            spot_usd=7000.0,
            expirations=[session_day],
            cells=cells,
            is_full_matrix=True,
        ),
        is_pro_plus=True,
    )
    # Advance minute to freeze column 1
    eng.on_spot_tick("SPX", t1, 7001.0)
    rt1 = eng.get_realtime_overlay("SPX")
    assert rt1["latest_frozen_col"] is not None
    seq1 = rt1["latest_frozen_col"]["col_seq"]

    # Passing matching last_col_seq omits unchanged latest_frozen_col
    rt_omitted = eng.get_realtime_overlay("SPX", last_col_seq=seq1)
    assert rt_omitted["latest_frozen_col"] is None

    # Intra-minute spot tick >= 2pt must push into rolling median tracker (not bypass it)
    slot_rt = eng._tickers["SPX"].slots["0dte"]
    buf_len_before = len(slot_rt.vanna_median._buf)
    eng.on_spot_tick("SPX", datetime(2026, 12, 14, 15, 1, 20, tzinfo=timezone.utc), 7004.0)
    eng.get_realtime_overlay("SPX")
    assert len(slot_rt.vanna_median._buf) > buf_len_before
