from __future__ import annotations

from datetime import date, timedelta
import math
import pytest

from core.engine.schemas import (
    ChainGeneration,
    DealerGexNode,
    DealerGexSnapshot,
    DealerHeatmapCell,
    DealerHeatmapSnapshot,
    OptionContract,
    parse_utc_ts,
)
from core.options_math.bsm import (
    bsm_greeks,
    estimate_forward_and_atm_iv,
    solve_forward_iv,
    tau_years_act365,
)
from core.options_math.expected_move import ExpectedMoveTracker
from core.options_math.gex import GexFusionEngine


def test_bsm_matches_real_2026_12_04_spx_0dte_call_and_higher_order_greeks() -> None:
    # Real 2026-12-04 10:19:54 ET (5.67h = 20406s left): spot=7330.04, K=7330 C, mid=22.15, iv=0.2960
    tau = tau_years_act365(20406.0)
    g = bsm_greeks(7330.04, 7330.0, tau, 0.2960, "C")
    assert g["price"] == pytest.approx(22.15, abs=0.35)
    assert 0.49 <= g["delta"] <= 0.53
    assert g["gamma"] > 0 and g["vega"] > 0
    for key in (
        "vanna",
        "charm_per_year",
        "vomma",
        "veta_per_year",
        "speed",
        "zomma",
        "color_per_year",
        "ultima",
    ):
        assert math.isfinite(g[key])
    solved = solve_forward_iv(7330.04, 7330.0, tau, 22.15, "C")
    assert solved is not None and solved == pytest.approx(0.2960, abs=0.005)


@pytest.mark.parametrize("right", ["C", "P"])
@pytest.mark.parametrize("r", [0.0, 0.045])
@pytest.mark.parametrize("strike", [7250.0, 7330.0, 7410.0])
def test_bsm_higher_order_partials_match_central_finite_differences(
    right: str, r: float, strike: float
) -> None:
    spot = 7330.04
    tau = tau_years_act365(14400.0)  # 4 hours remaining
    sigma = 0.245
    g = bsm_greeks(spot, strike, tau, sigma, right, r=r)

    # Central finite differences w.r.t. spot (small relative to 0DTE vol width)
    ds = spot * 1e-6
    g_sp = bsm_greeks(spot + ds, strike, tau, sigma, right, r=r)
    g_sm = bsm_greeks(spot - ds, strike, tau, sigma, right, r=r)
    fd_delta = (g_sp["price"] - g_sm["price"]) / (2.0 * ds)
    fd_gamma = (g_sp["delta"] - g_sm["delta"]) / (2.0 * ds)
    fd_speed = (g_sp["gamma"] - g_sm["gamma"]) / (2.0 * ds)

    assert g["delta"] == pytest.approx(fd_delta, rel=1e-5, abs=1e-7)
    assert g["gamma"] == pytest.approx(fd_gamma, rel=1e-5, abs=1e-9)
    assert g["speed"] == pytest.approx(fd_speed, rel=1e-4, abs=1e-9)

    # Central finite differences w.r.t. volatility sigma
    dsig = 1e-5
    g_vp = bsm_greeks(spot, strike, tau, sigma + dsig, right, r=r)
    g_vm = bsm_greeks(spot, strike, tau, sigma - dsig, right, r=r)
    fd_vega = (g_vp["price"] - g_vm["price"]) / (2.0 * dsig)
    fd_vanna = (g_vp["delta"] - g_vm["delta"]) / (2.0 * dsig)
    fd_zomma = (g_vp["gamma"] - g_vm["gamma"]) / (2.0 * dsig)
    fd_vomma = (g_vp["vega"] - g_vm["vega"]) / (2.0 * dsig)
    fd_ultima = (g_vp["vomma"] - g_vm["vomma"]) / (2.0 * dsig)

    assert g["vega"] == pytest.approx(fd_vega, rel=1e-5, abs=1e-5)
    assert g["vanna"] == pytest.approx(fd_vanna, rel=1e-4, abs=1e-6)
    assert g["zomma"] == pytest.approx(fd_zomma, rel=1e-4, abs=1e-7)
    assert g["vomma"] == pytest.approx(fd_vomma, rel=1e-4, abs=1e-4)
    assert g["ultima"] == pytest.approx(fd_ultima, rel=1e-3, abs=1e-2)

    # Central finite differences w.r.t. calendar time t (d/dt = -d/dtau)
    dtau = tau * 1e-4
    g_tp = bsm_greeks(spot, strike, tau + dtau, sigma, right, r=r)
    g_tm = bsm_greeks(spot, strike, tau - dtau, sigma, right, r=r)
    fd_theta = -(g_tp["price"] - g_tm["price"]) / (2.0 * dtau)
    fd_charm = -(g_tp["delta"] - g_tm["delta"]) / (2.0 * dtau)
    fd_veta = -(g_tp["vega"] - g_tm["vega"]) / (2.0 * dtau)
    fd_color = -(g_tp["gamma"] - g_tm["gamma"]) / (2.0 * dtau)

    assert g["theta"] == pytest.approx(fd_theta, rel=1e-4, abs=1e-3)
    assert g["charm_per_year"] == pytest.approx(fd_charm, rel=1e-4, abs=1e-3)
    assert g["veta_per_year"] == pytest.approx(fd_veta, rel=1e-4, abs=1e-2)
    assert g["color_per_year"] == pytest.approx(fd_color, rel=1e-4, abs=1e-5)


def test_tau_floor_and_solve_forward_iv_edge_cases() -> None:
    floor_tau = 15.0 / (365.0 * 86400.0)
    assert tau_years_act365(0.0) == pytest.approx(floor_tau)
    assert tau_years_act365(-120.0) == pytest.approx(floor_tau)
    assert tau_years_act365(15.0) == pytest.approx(floor_tau)

    tau = tau_years_act365(18000.0)
    # Solve for ITM Put, OTM Put, high-vol Put, and far-wing OTM Call
    for k, right, sig in (
        (7380.0, "P", 0.22),
        (7280.0, "P", 0.35),
        (7330.0, "P", 1.40),
        (7550.0, "C", 0.35),
    ):
        px = bsm_greeks(7330.0, k, tau, sig, right)["price"]
        solved = solve_forward_iv(7330.0, k, tau, px, right)
        assert solved is not None and solved == pytest.approx(sig, abs=5e-4)

    # Intrinsic / non-finite / arbitrage bound violations return None
    assert solve_forward_iv(7330.0, 7300.0, tau, 30.0, "C") is None
    assert solve_forward_iv(7330.0, 7300.0, tau, 29.5, "C") is None
    assert solve_forward_iv(7330.0, 7360.0, tau, 30.0, "P") is None
    assert solve_forward_iv(7330.0, 7330.0, tau, float("nan"), "C") is None
    assert solve_forward_iv(7330.0, 7330.0, tau, 7335.0, "C") is None


def test_call_only_legacy_chain_falls_back_to_spot_for_atm_iv() -> None:
    tau = tau_years_act365(20406.0)
    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 4),
        as_of_utc=parse_utc_ts("2026-12-04T15:19:54Z"),
        spot_usd=7330.04,
        contracts=[
            OptionContract("SPXW261204C07330000", 7330.0, "C", 22.1, 22.2, None, 0.2960),
            OptionContract("SPXW261204C07335000", 7335.0, "C", 19.4, 19.6, None, 0.2928),
        ],
    )
    fwd, atm_iv, synced = estimate_forward_and_atm_iv(chain, tau)
    assert synced is True and fwd == pytest.approx(7330.04)
    assert atm_iv is not None and atm_iv == pytest.approx(0.295, abs=0.01)


def test_parity_forward_estimation_and_unsynced_open_guard() -> None:
    tau = tau_years_act365(21600.0)
    spot = 7300.0
    true_fwd = 7304.0  # within max(25, 7300 * 0.01 = 73)
    true_iv = 0.24

    contracts: list[OptionContract] = []
    for k in (7290.0, 7300.0, 7310.0):
        c_mid = bsm_greeks(true_fwd, k, tau, true_iv, "C")["price"]
        p_mid = bsm_greeks(true_fwd, k, tau, true_iv, "P")["price"]
        contracts.append(OptionContract(f"C{int(k)}", k, "C", c_mid - 0.1, c_mid + 0.1, 100, None))
        contracts.append(OptionContract(f"P{int(k)}", k, "P", p_mid - 0.1, p_mid + 0.1, 100, None))

    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 4),
        as_of_utc=parse_utc_ts("2026-12-04T15:00:00Z"),
        spot_usd=spot,
        contracts=contracts,
    )
    fwd, atm_iv, synced = estimate_forward_and_atm_iv(chain, tau)
    assert synced is True
    assert fwd == pytest.approx(true_fwd, abs=1e-4)
    assert atm_iv == pytest.approx(true_iv, abs=1e-4)

    # Unsynced open frame: parity forward implies 7400 when spot is 7300 (diff=100 > 73)
    unsynced_contracts: list[OptionContract] = []
    for k in (7295.0, 7300.0):
        c_mid = bsm_greeks(7400.0, k, tau, 0.25, "C")["price"]
        p_mid = bsm_greeks(7400.0, k, tau, 0.25, "P")["price"]
        unsynced_contracts.append(OptionContract(f"C{int(k)}", k, "C", c_mid - 0.1, c_mid + 0.1))
        unsynced_contracts.append(OptionContract(f"P{int(k)}", k, "P", p_mid - 0.1, p_mid + 0.1))

    unsynced_chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 4),
        as_of_utc=parse_utc_ts("2026-12-04T14:30:01Z"),
        spot_usd=spot,
        contracts=unsynced_contracts,
    )
    fwd_u, iv_u, synced_u = estimate_forward_and_atm_iv(unsynced_chain, tau)
    assert (fwd_u, iv_u, synced_u) == (None, None, False)


def test_wall_anti_collapse_repairs_real_2026_12_04_collapsed_walls_and_detects_shift() -> None:
    eng = GexFusionEngine()
    hm = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7322.05,
        expirations=[date(2026, 12, 4)],
        cells=[
            DealerHeatmapCell(7350.0, date(2026, 12, 4), +330_000_000.0),
            DealerHeatmapCell(7330.0, date(2026, 12, 4), +180_000_000.0),
            DealerHeatmapCell(7310.0, date(2026, 12, 4), -210_000_000.0),
            DealerHeatmapCell(7275.0, date(2026, 12, 4), +750_000_000.0),
        ],
    )
    eng.on_dealer_heatmap(hm)
    # Real 2026-12-04 collapsed walls: both call_wall and put_wall == 7350 > spot 7322.05!
    gex1 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7322.05,
        total_gex_usd=27_697_777.0,
        king_strike_usd=7330.0,
        gamma_flip_usd=7325.53,
        call_wall_strike_usd=7350.0,
        put_wall_strike_usd=7350.0,
        strikes=[DealerGexNode(7330.0, 2_781_353.0, "king", 2, 1.0)],
    )
    state1, events1 = eng.on_dealer_gex(gex1)
    assert state1.walls_repaired is True
    assert state1.call_wall == 7350.0
    assert state1.put_wall == 7310.0  # largest negative GEX below spot!
    assert state1.king_strike == 7330.0
    assert events1 == []

    # Shift call_wall 7350 -> 7380 and flip across spot -> must emit STRUCTURAL_SHIFT
    gex2 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:20:00Z"),
        spot_usd=7320.0,
        total_gex_usd=-5_000_000.0,
        king_strike_usd=7330.0,
        gamma_flip_usd=7335.0,
        call_wall_strike_usd=7380.0,
        put_wall_strike_usd=7310.0,
        strikes=[DealerGexNode(7330.0, 2_500_000.0, "king", 1, 1.0)],
    )
    state2, events2 = eng.on_dealer_gex(gex2)
    assert state2.walls_repaired is False
    assert any(e.event_type == "STRUCTURAL_SHIFT" for e in events2)


def test_gex_fusion_standard_oi_divergence_gamma_flip_repair_and_flip_crossing_shift() -> None:
    eng = GexFusionEngine()
    tau = tau_years_act365(18000.0)
    spot = 7320.0

    # Heatmap has multiple expirations: must isolate nearest/0DTE (2026-12-04) and NOT mix scales
    hm = DealerHeatmapSnapshot(
        ticker="SPX",
        generated_at_utc=parse_utc_ts("2026-12-04T15:00:00Z"),
        spot_usd=spot,
        expirations=[date(2026, 12, 4), date(2026, 12, 11)],
        cells=[
            DealerHeatmapCell(7300.0, date(2026, 12, 4), +120_000_000.0),
            DealerHeatmapCell(7310.0, date(2026, 12, 4), +80_000_000.0),
            DealerHeatmapCell(7330.0, date(2026, 12, 4), -90_000_000.0),
            DealerHeatmapCell(7350.0, date(2026, 12, 4), +200_000_000.0),
            # Next-week expiration must not overwrite 0DTE profile
            DealerHeatmapCell(7330.0, date(2026, 12, 11), +999_000_000.0),
        ],
    )
    eng.on_dealer_heatmap(hm)

    # Chain with open_interest (gamma omitted on 7330C so BSM fallback computes it!)
    chain = ChainGeneration(
        ticker="SPX",
        expiration=date(2026, 12, 4),
        as_of_utc=parse_utc_ts("2026-12-04T15:01:00Z"),
        spot_usd=spot,
        contracts=[
            # 7300: put_oi > call_oi -> standard_oi negative, dealer_profile positive (+120M) -> DIVERGENT!
            OptionContract("C7300", 7300.0, "C", open_interest=100, implied_vol=0.25, gamma=0.004),
            OptionContract("P7300", 7300.0, "P", open_interest=500, implied_vol=0.25, gamma=0.004),
            # 7330: call_oi > put_oi -> standard_oi positive, dealer_profile negative (-90M) -> DIVERGENT!
            OptionContract("C7330", 7330.0, "C", open_interest=800, implied_vol=0.25, gamma=None),
            OptionContract("P7330", 7330.0, "P", open_interest=100, implied_vol=0.25, gamma=0.005),
        ],
    )
    st_chain = eng.on_chain(chain, tau)
    assert st_chain is not None
    assert st_chain.standard_oi_profile[7300.0] < 0.0
    assert st_chain.standard_oi_profile[7330.0] > 0.0
    assert st_chain.divergent_strikes == [7300.0, 7330.0]

    # Dealer GEX with out-of-range gamma_flip=7500 (outside [7300, 7350]) and collapsed put_wall=7350
    # Nearest-to-spot zero crossing in 0DTE heatmap is between 7310 (+80M) and 7330 (-90M)
    # and between 7330 (-90M) and 7350 (+200M):
    # cross1 = 7310 + 20*(80/170) = 7319.4118 (dist to 7320 = 0.588)
    # cross2 = 7330 + 20*(90/290) = 7336.2069 (dist to 7320 = 16.207)
    # Nearest to 7320 is 7319.4118; put_wall falls back to positive 7300 (+120M) since no negative <= 7320
    gex1 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:05:00Z"),
        spot_usd=spot,
        total_gex_usd=10_000_000.0,
        king_strike_usd=7350.0,
        gamma_flip_usd=7500.0,
        call_wall_strike_usd=7350.0,
        put_wall_strike_usd=7350.0,
    )
    st1, ev1 = eng.on_dealer_gex(gex1)
    assert ev1 == []
    assert st1.walls_repaired is True
    assert st1.put_wall == 7300.0
    assert st1.call_wall == 7350.0
    assert st1.gamma_flip == pytest.approx(7310.0 + 20.0 * (80.0 / 170.0), abs=1e-4)
    assert st1.divergent_strikes == [7300.0, 7330.0]

    # Next GEX update keeps walls identical, only spot drops below gamma_flip (flip sign crossing) -> STRUCTURAL_SHIFT
    gex2 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:10:00Z"),
        spot_usd=7315.0,
        total_gex_usd=-2_000_000.0,
        king_strike_usd=7350.0,
        gamma_flip_usd=7319.4,
        call_wall_strike_usd=7350.0,
        put_wall_strike_usd=7300.0,
    )
    st2, ev2 = eng.on_dealer_gex(gex2)
    assert len(ev2) == 1
    assert ev2[0].event_type == "STRUCTURAL_SHIFT"
    assert "负γ" in ev2[0].title or "负" in ev2[0].title

    # Minor move < 5pt with same flip side -> NO shift
    gex3 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7314.0,
        total_gex_usd=-2_100_000.0,
        king_strike_usd=7350.0,
        gamma_flip_usd=7318.0,
        call_wall_strike_usd=7350.0,
        put_wall_strike_usd=7300.0,
    )
    _, ev3 = eng.on_dealer_gex(gex3)
    assert ev3 == []

    # Put wall and king strike >= 5pt jumps also emit STRUCTURAL_SHIFT
    gex4 = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:20:00Z"),
        spot_usd=7314.0,
        total_gex_usd=-2_500_000.0,
        king_strike_usd=7345.0,
        gamma_flip_usd=7318.0,
        call_wall_strike_usd=7350.0,
        put_wall_strike_usd=7295.0,
    )
    _, ev4 = eng.on_dealer_gex(gex4)
    assert len(ev4) == 1
    assert "put_wall" in ev4[0].metadata["changes"]
    assert "king_strike" in ev4[0].metadata["changes"]

    # Fallback repair purely from standard_oi_profile when no heatmap exists (e.g. TSLA)
    tsla_chain = ChainGeneration(
        ticker="TSLA",
        expiration=date(2026, 12, 4),
        as_of_utc=parse_utc_ts("2026-12-04T15:20:00Z"),
        spot_usd=250.0,
        contracts=[
            OptionContract("TSLA_C260", 260.0, "C", open_interest=1000, implied_vol=0.5, gamma=0.04),
            OptionContract("TSLA_P240", 240.0, "P", open_interest=1200, implied_vol=0.5, gamma=0.04),
        ],
    )
    eng.on_chain(tsla_chain, tau)
    tsla_st, _ = eng.on_dealer_gex(
        DealerGexSnapshot(
            ticker="TSLA",
            snapshot_at_utc=parse_utc_ts("2026-12-04T15:20:00Z"),
            spot_usd=250.0,
            total_gex_usd=100_000.0,
            call_wall_strike_usd=None,
            put_wall_strike_usd=None,
            gamma_flip_usd=None,
        )
    )
    assert tsla_st.walls_repaired is True
    assert tsla_st.call_wall == 260.0
    assert tsla_st.put_wall == 240.0
    assert tsla_st.gamma_flip == pytest.approx(240.0 + 20.0 * (1200.0 / 2200.0), abs=1e-4)

    eng.reset()
    assert eng.latest("SPX") is None
    assert eng.latest("TSLA") is None


def test_sparse_top5_dealer_gex_before_heatmap_preserves_valid_gamma_flip() -> None:
    eng = GexFusionEngine()
    # All Top-5 ranked nodes sit strictly above spot/gamma_flip (e.g. 7330..7425)
    # while on_dealer_gex arrives before any on_dealer_heatmap.
    gex = DealerGexSnapshot(
        ticker="SPX",
        snapshot_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7322.05,
        total_gex_usd=27_697_777.0,
        king_strike_usd=7330.0,
        gamma_flip_usd=7325.53,
        call_wall_strike_usd=7380.0,
        put_wall_strike_usd=7300.0,
        strikes=[
            DealerGexNode(7330.0, 2_781_353.0, "king", 1, 1.0),
            DealerGexNode(7350.0, 1_900_000.0, "gatekeeper", 2, 0.7),
            DealerGexNode(7380.0, 2_200_000.0, None, 3, 0.8),
            DealerGexNode(7400.0, -1_500_000.0, None, 4, 0.5),
            DealerGexNode(7425.0, 1_100_000.0, None, 5, 0.4),
        ],
    )
    state, events = eng.on_dealer_gex(gex)
    assert events == []
    assert state.walls_repaired is False
    assert state.gamma_flip == pytest.approx(7325.53)
    assert state.call_wall == 7380.0
    assert state.put_wall == 7300.0


def test_expected_move_cone_equals_session_at_0930_open() -> None:
    em = ExpectedMoveTracker()
    pt = em.on_iv(
        parse_utc_ts("2026-12-04T14:30:00Z"),
        spot=7330.0,
        atm_iv=0.296,
        open_0930=7330.0,
        seconds_to_close=23400.0,
    )
    assert pt["cone_up"] == pytest.approx(pt["session_up"], abs=1e-6)
    assert pt["cone_down"] == pytest.approx(pt["session_down"], abs=1e-6)


def test_expected_move_hydrate_ascending_unique_and_reset() -> None:
    em = ExpectedMoveTracker()
    t0 = parse_utc_ts("2026-12-04T14:30:00Z")
    t1 = t0 + timedelta(minutes=30)
    em.hydrate(
        atm_iv_1m=[
            {"time": int(t1.timestamp()), "ts_utc": "2026-12-04T15:00:00Z", "value": 0.25},
            {"time": int(t0.timestamp()), "ts_utc": "2026-12-04T14:30:00Z", "value": 0.28},
        ],
        open_0930=7300.0,
    )
    # Upsert same minute t1 with new spot & iv, plus anchor fallback when open_0930 is None
    em.on_iv(t1 + timedelta(seconds=35), spot=7320.0, atm_iv=0.24, open_0930=None, seconds_to_close=21600.0)
    series = em.get_series()
    assert [p["time"] for p in series] == [int(t0.timestamp()), int(t1.timestamp())]
    assert series[1]["session_up"] == pytest.approx(
        7320.0 + 7320.0 * 0.24 * math.sqrt(6.5 / 8760.0), abs=1e-6
    )

    em.reset()
    assert em.get_series() == []
