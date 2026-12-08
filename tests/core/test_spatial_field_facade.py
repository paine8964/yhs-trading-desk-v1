"""Unit tests for SpatialFieldEngine unified facade and spatial_field.v1 synthesis."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from core.engine.schemas import (
    ChainGeneration,
    DealerGexSnapshot,
    DealerHeatmapCell,
    DealerHeatmapSnapshot,
    OptionContract,
)
from core.options_math.bsm import bsm_greeks, tau_years_act365
from core.options_math.spatial_field import SCHEMA_VERSION, SpatialFieldEngine


def _utc(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(2026, 12, 7, hour, minute, second, tzinfo=timezone.utc)


def _make_bsm_chain(
    *,
    ts: datetime,
    spot: float,
    forward: float,
    tau_years: float,
    iv: float = 0.16,
    ticker: str = "SPX",
) -> ChainGeneration:
    contracts: list[OptionContract] = []
    center = round(forward / 5.0) * 5.0
    for offset in range(-150, 155, 5):
        strike = center + float(offset)
        for right in ("C", "P"):
            g = bsm_greeks(forward, strike, tau_years, iv, right)
            px = g["price"]
            spread = max(0.10, min(2.0, 0.02 * px + 0.10))
            bid = max(0.05, px - 0.5 * spread)
            ask = bid + spread
            contracts.append(
                OptionContract(
                    contract_symbol=f"SPXW261207{right}{int(strike * 1000):08d}",
                    strike_usd=strike,
                    right=right,
                    bid_usd=bid,
                    ask_usd=ask,
                    open_interest=500,
                    implied_vol=iv,
                    gamma=g["gamma"],
                )
            )
    return ChainGeneration(
        ticker=ticker,
        expiration=date(2026, 12, 7),
        as_of_utc=ts,
        spot_usd=spot,
        contracts=contracts,
    )


def _make_bimodal_chain(
    *,
    ts: datetime,
    spot: float,
    tau_years: float,
    mode_a: float = 7240.0,
    mode_b: float = 7310.0,
    iv: float = 0.08,
) -> ChainGeneration:
    """50/50 mixture of two narrow lognormals centered at mode_a and mode_b."""
    forward = 0.5 * (mode_a + mode_b)
    contracts: list[OptionContract] = []
    for strike in range(7150, 7405, 5):
        k = float(strike)
        for right in ("C", "P"):
            p_a = bsm_greeks(mode_a, k, tau_years, iv, right)["price"]
            p_b = bsm_greeks(mode_b, k, tau_years, iv, right)["price"]
            mid = 0.5 * (p_a + p_b)
            spread = 0.10
            bid = max(0.05, mid - 0.5 * spread)
            ask = bid + spread
            contracts.append(
                OptionContract(
                    contract_symbol=f"SPXW261207{right}{strike * 1000:08d}",
                    strike_usd=k,
                    right=right,
                    bid_usd=bid,
                    ask_usd=ask,
                    open_interest=500,
                    implied_vol=iv,
                )
            )
    return ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 7),
        as_of_utc=ts,
        spot_usd=spot,
        contracts=contracts,
    )


def _make_heatmap(
    *,
    ts: datetime,
    spot: float,
    cells_map: dict[float, float],
    ticker: str = "SPX",
) -> DealerHeatmapSnapshot:
    exp = date(2026, 12, 7)
    return DealerHeatmapSnapshot(
        ticker=ticker,
        generated_at_utc=ts,
        spot_usd=spot,
        expirations=[exp],
        cells=[
            DealerHeatmapCell(strike_usd=k, expiration=exp, net_dealer_gex_usd=v)
            for k, v in cells_map.items()
        ],
    )


def _make_orb(
    *,
    ts: datetime,
    spot: float,
    total_gex_usd: float,
    call_wall: float,
    put_wall: float,
    king_strike: float,
    gamma_flip: float,
) -> DealerGexSnapshot:
    return DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=ts,
        spot_usd=spot,
        total_gex_usd=total_gex_usd,
        call_wall_strike_usd=call_wall,
        put_wall_strike_usd=put_wall,
        king_strike_usd=king_strike,
        gamma_flip_usd=gamma_flip,
    )


def test_spatial_field_schema_v1_contract_and_pinned_positive_regime() -> None:
    """Verify spatial_field.v1 contract keys, synthesis geometry, darkpool lookup, and pinned_positive regime."""
    engine = SpatialFieldEngine(track_mode="auto")
    t0 = _utc(15, 30, 0)
    spot = 7275.5
    sec_to_close = 19_800.0
    tau = tau_years_act365(sec_to_close)

    engine.on_index_tick("SPX", t0, spot)
    # Chain peaked near 7300 (forward=7300 -> mode ~7300)
    chain = _make_bsm_chain(ts=t0, spot=spot, forward=7300.0, tau_years=tau, iv=0.14)
    engine.on_chain(
        chain,
        tau_years=tau,
        seconds_to_close=sec_to_close,
        forward=7300.0,
        atm_iv=0.14,
        synced=True,
    )
    # Positive GEX heatmap with king=7300, call_wall=7310, put_wall=7250
    engine.on_dealer_heatmap(
        _make_heatmap(
            ts=t0,
            spot=spot,
            cells_map={
                7250.0: -120_000_000.0,
                7270.0: -10_000_000.0,
                7275.0: 50_000_000.0,
                7300.0: 320_000_000.0,
                7310.0: 350_000_000.0,
            },
        )
    )
    engine.on_dealer_gex(
        _make_orb(
            ts=t0,
            spot=spot,
            total_gex_usd=45_000_000.0,
            call_wall=7310.0,
            put_wall=7250.0,
            king_strike=7300.0,
            gamma_flip=7270.4,
        )
    )

    snap = engine.snapshot(
        "SPX",
        darkpool_levels=[
            {"mapped_price_usd": 7268.0, "off_volume": 300_000},
            {"mapped_price_usd": 7295.0, "off_volume": 250_000},
        ],
    )

    assert SCHEMA_VERSION == "spatial_field.v1"
    assert snap["schema_version"] == "spatial_field.v1"
    assert set(snap.keys()) == {
        "schema_version",
        "ticker",
        "as_of_utc",
        "spot_usd",
        "track_mode",
        "active_track",
        "capabilities",
        "hybrid_gex",
        "rnd_cone",
        "synthesis",
    }
    assert snap["ticker"] == "SPX"
    assert snap["as_of_utc"] == "2026-12-07T15:30:00Z"
    assert snap["spot_usd"] == pytest.approx(spot)
    assert snap["track_mode"] == "auto"
    assert snap["active_track"] == "pro"
    assert snap["capabilities"] == {
        "dealer_gex_live": "unknown",
        "dealer_heatmap_live_gex": "unknown",
    }
    assert snap["hybrid_gex"] is not None
    assert snap["rnd_cone"]["latest"] is not None
    assert len(snap["rnd_cone"]["series"]) == 1

    syn = snap["synthesis"]
    assert syn["nearest_darkpool_usd"] == pytest.approx(7268.0)
    assert syn["pinning_alignment_pts"] is not None
    assert syn["pinning_alignment_pts"] <= 5.0
    assert syn["pinning_resonance"] == "strong"
    assert syn["dist_to_call_wall_pts"] == pytest.approx(7310.0 - spot)
    assert syn["dist_to_put_wall_pts"] == pytest.approx(spot - 7250.0)
    assert syn["dist_to_flip_pts"] == pytest.approx(spot - 7270.4)
    assert syn["asymmetry_ratio"] is not None and syn["asymmetry_ratio"] > 0.0
    assert syn["spot_rnd_percentile"] is not None
    assert 0.0 <= syn["spot_rnd_percentile"] <= 1.0
    assert syn["potential_regime"] == "pinned_positive"


def test_potential_regime_precedence_rules() -> None:
    """Verify exact precedence: event_bimodal > trending_negative > wall_contested > pinned_positive > neutral."""
    # 0. Clean empty snapshot when no data ingested yet
    empty_eng = SpatialFieldEngine()
    empty_snap = empty_eng.snapshot("SPX")
    assert empty_snap["schema_version"] == "spatial_field.v1"
    assert empty_snap["as_of_utc"] is None
    assert empty_snap["spot_usd"] is None
    assert empty_snap["hybrid_gex"] is None
    assert empty_snap["rnd_cone"] == {"latest": None, "series": []}
    assert empty_snap["synthesis"]["potential_regime"] == "neutral"
    assert empty_snap["synthesis"]["pinning_resonance"] == "unknown"
    assert empty_snap["synthesis"]["spot_rnd_percentile"] is None

    t0 = _utc(15, 0, 0)
    spot = 7275.0
    sec_to_close = 21_600.0
    tau = tau_years_act365(sec_to_close)

    # 1. event_bimodal wins even in negative_gamma
    eng_bi = SpatialFieldEngine()
    eng_bi.on_index_tick("SPX", t0, spot)
    eng_bi.on_chain(
        _make_bimodal_chain(ts=t0, spot=spot, tau_years=tau),
        tau_years=tau,
        seconds_to_close=sec_to_close,
        forward=7275.0,
        atm_iv=0.14,
        synced=True,
    )
    eng_bi.on_dealer_heatmap(
        _make_heatmap(ts=t0, spot=spot, cells_map={7250.0: -400_000_000.0, 7310.0: 100_000_000.0})
    )
    snap_bi = eng_bi.snapshot("SPX")
    assert snap_bi["rnd_cone"]["latest"]["is_bimodal"] is True
    assert snap_bi["hybrid_gex"]["regime"] == "negative_gamma"
    assert snap_bi["synthesis"]["potential_regime"] == "event_bimodal"

    # 2. trending_negative when hybrid_gex.regime == "negative_gamma" (and unimodal)
    eng_neg = SpatialFieldEngine()
    eng_neg.on_index_tick("SPX", t0, spot)
    eng_neg.on_chain(
        _make_bsm_chain(ts=t0, spot=spot, forward=7275.0, tau_years=tau, iv=0.16),
        tau_years=tau,
        seconds_to_close=sec_to_close,
        forward=7275.0,
        atm_iv=0.16,
        synced=True,
    )
    eng_neg.on_dealer_heatmap(
        _make_heatmap(ts=t0, spot=spot, cells_map={7250.0: -400_000_000.0, 7310.0: 100_000_000.0})
    )
    snap_neg = eng_neg.snapshot("SPX")
    assert snap_neg["rnd_cone"]["latest"]["is_bimodal"] is False
    assert snap_neg["synthesis"]["potential_regime"] == "trending_negative"

    # 3. wall_contested when call_wall_eroding and dist_to_call_wall <= 15 pts (in positive gamma)
    eng_wc = SpatialFieldEngine()
    spot_near_cw = 7300.0  # 10 pts below Call Wall 7310
    eng_wc.on_index_tick("SPX", t0, spot_near_cw)
    eng_wc.on_dealer_heatmap(
        _make_heatmap(ts=t0, spot=spot_near_cw, cells_map={7250.0: -100_000_000.0, 7310.0: 400_000_000.0})
    )
    eng_wc.snapshot("SPX")  # record baseline at t0

    t1 = t0 + timedelta(seconds=60)
    eng_wc.on_index_tick("SPX", t1, spot_near_cw)
    # Call Wall drops -25%/min (400M -> 300M) -> triggers call_wall_eroding while still positive gamma
    eng_wc.on_dealer_heatmap(
        _make_heatmap(ts=t1, spot=spot_near_cw, cells_map={7250.0: -100_000_000.0, 7310.0: 300_000_000.0})
    )
    eng_wc.on_chain(
        _make_bsm_chain(ts=t1, spot=spot_near_cw, forward=7310.0, tau_years=tau, iv=0.14),
        tau_years=tau,
        seconds_to_close=sec_to_close - 60.0,
        forward=7310.0,
        atm_iv=0.14,
        synced=True,
    )
    snap_wc = eng_wc.snapshot("SPX")
    assert "call_wall_eroding" in snap_wc["hybrid_gex"]["wall_erosion_flags"]
    assert snap_wc["synthesis"]["dist_to_call_wall_pts"] == pytest.approx(10.0)
    assert snap_wc["synthesis"]["potential_regime"] == "wall_contested"

    # 4. neutral when positive_gamma + strong pinning BUT spot is outside put_wall..call_wall (or weak pinning)
    eng_neu = SpatialFieldEngine()
    spot_above_cw = 7320.0
    eng_neu.on_index_tick("SPX", t0, spot_above_cw)
    eng_neu.on_chain(
        _make_bsm_chain(ts=t0, spot=spot_above_cw, forward=7300.0, tau_years=tau, iv=0.14),
        tau_years=tau,
        seconds_to_close=sec_to_close,
        forward=7300.0,
        atm_iv=0.14,
        synced=True,
    )
    eng_neu.on_dealer_heatmap(
        _make_heatmap(ts=t0, spot=spot_above_cw, cells_map={7250.0: -50_000_000.0, 7300.0: 300_000_000.0})
    )
    eng_neu.on_dealer_gex(
        _make_orb(
            ts=t0,
            spot=spot_above_cw,
            total_gex_usd=30_000_000.0,
            call_wall=7310.0,
            put_wall=7250.0,
            king_strike=7300.0,
            gamma_flip=7270.0,
        )
    )
    snap_neu = eng_neu.snapshot("SPX", darkpool_levels=[{"price_usd": 7318.0}])
    assert snap_neu["synthesis"]["pinning_resonance"] == "strong"
    assert snap_neu["synthesis"]["nearest_darkpool_usd"] == pytest.approx(7318.0)
    # spot (7320) > call_wall (7310) -> NOT pinned_positive -> neutral
    assert snap_neu["synthesis"]["potential_regime"] == "neutral"


def test_capabilities_propagation_pro_plus_routing_and_reset() -> None:
    """Verify /capabilities propagation, Pro+ routing, and complete reset()."""
    engine = SpatialFieldEngine(track_mode="auto")
    t0 = _utc(15, 0, 0)
    spot = 7280.0
    tau = tau_years_act365(21_600.0)

    engine.on_capabilities(
        {
            "pro_plus": {
                "channels": {
                    "dealer_gex_live": "active",
                    "dealer_heatmap_live_gex": "active",
                }
            }
        }
    )
    engine.on_index_tick("SPX", t0, spot)
    engine.on_dealer_heatmap_live_gex(
        _make_heatmap(ts=t0, spot=spot, cells_map={7250.0: -100_000_000.0, 7310.0: 300_000_000.0})
    )
    engine.on_dealer_gex_live(
        _make_orb(
            ts=t0,
            spot=spot,
            total_gex_usd=25_000_000.0,
            call_wall=7315.0,
            put_wall=7245.0,
            king_strike=7310.0,
            gamma_flip=7270.0,
        )
    )
    engine.on_chain(
        _make_bsm_chain(ts=t0, spot=spot, forward=7280.0, tau_years=tau, iv=0.16),
        tau_years=tau,
        seconds_to_close=21_600.0,
        forward=7280.0,
        atm_iv=0.16,
        synced=True,
    )

    snap = engine.snapshot("SPX")
    assert snap["active_track"] == "pro_plus"
    assert snap["capabilities"] == {
        "dealer_gex_live": "active",
        "dealer_heatmap_live_gex": "active",
    }
    assert snap["hybrid_gex"]["anchor_source"] == "pro_plus_heatmap"
    assert snap["hybrid_gex"]["orb_source"] == "pro_plus_gex"
    assert snap["rnd_cone"]["latest"] is not None

    # Flow arriving after anchor advances snapshot clock and updates flow_delta_profile without a new index tick
    t_flow = t0 + timedelta(seconds=30)
    engine.on_flow(
        {
            "aggregate_id": "facade_flow_1",
            "ticker": "SPX",
            "kind": "order",
            "occurred_at": t_flow.isoformat().replace("+00:00", "Z"),
            "min_dte": 0,
            "min_strike_usd": 7310.0,
            "max_strike_usd": 7310.0,
            "right": "C",
            "side": "at_ask",
            "contracts": 200,
            "premium_usd": 200_000.0,
            "volume_greater_than_oi": True,
            "has_sweep": True,
        }
    )
    snap_flow = engine.snapshot("SPX")
    assert snap_flow["as_of_utc"] == "2026-12-07T15:00:30Z"
    assert "7310.0" in snap_flow["hybrid_gex"]["flow_delta_profile"]
    assert snap_flow["hybrid_gex"]["flow_delta_profile"]["7310.0"] < 0.0

    engine.reset()
    snap_after = engine.snapshot("SPX")
    assert snap_after["as_of_utc"] is None
    assert snap_after["spot_usd"] is None
    assert snap_after["hybrid_gex"] is None
    assert snap_after["rnd_cone"] == {"latest": None, "series": []}
    assert snap_after["capabilities"] == {
        "dealer_gex_live": "unknown",
        "dealer_heatmap_live_gex": "unknown",
    }
    assert snap_after["synthesis"]["potential_regime"] == "neutral"
