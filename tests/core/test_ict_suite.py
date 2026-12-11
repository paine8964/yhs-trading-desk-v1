"""Standalone unit tests and AST isolation guard for core/ict."""

from __future__ import annotations

import ast
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from core.engine.schemas import OhlcBar

ET_ZONE = ZoneInfo("America/New_York")


def _make_1m_bar(
    et_dt: datetime,
    o: float,
    h: float,
    l: float,
    c: float,
    v: int = 100,
) -> OhlcBar:
    start_utc = et_dt.replace(tzinfo=ET_ZONE).astimezone(timezone.utc)
    return OhlcBar(
        bar_start_utc=start_utc,
        bar_end_utc=start_utc + timedelta(minutes=1),
        open=o,
        high=h,
        low=l,
        close=c,
        volume=v,
    )


def _is_pkg(name: str, pkg: str) -> bool:
    return name == pkg or name.startswith(f"{pkg}.")


def test_ict_ast_zero_sibling_imports() -> None:
    """Enforce zero imports of sibling Layer-1 modules, collector, or web inside core/ict."""
    ict_dir = Path("core") / "ict"
    assert ict_dir.is_dir(), "core/ict package must exist"
    py_files = list(ict_dir.rglob("*.py"))
    assert py_files, "core/ict must contain Python modules"

    forbidden_prefixes = (
        "core.market_bars",
        "core.options_math",
        "core.flow_pulse",
        "core.darkpool",
        "collector",
        "web",
    )
    for py in py_files:
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for forbidden in forbidden_prefixes:
                    assert not _is_pkg(
                        node.module, forbidden
                    ), f"{py} illegally imports {node.module}"
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in forbidden_prefixes:
                        assert not _is_pkg(
                            alias.name, forbidden
                        ), f"{py} illegally imports {alias.name}"


def test_resample_ohlc_rth_aligned_and_filters_dirty_bars() -> None:
    from core.ict.resampler import resample_ohlc

    base = datetime(2026, 12, 7, 9, 30)
    bars_1m = [
        _make_1m_bar(base + timedelta(minutes=0), 6000.0, 6002.0, 5999.0, 6001.0, 10),
        _make_1m_bar(base + timedelta(minutes=1), 6001.0, 6005.0, 6000.5, 6004.0, 20),
        _make_1m_bar(base + timedelta(minutes=2), math.nan, 6006.0, 6000.0, 6003.0, 15),  # dirty
        _make_1m_bar(base + timedelta(minutes=3), -10.0, 6006.0, 6000.0, 6003.0, 15),  # dirty
        _make_1m_bar(base + timedelta(minutes=4), 6004.0, 6006.0, 6002.0, 6005.0, 30),
        _make_1m_bar(base + timedelta(minutes=5), 6005.0, 6008.0, 6004.0, 6007.0, 40),
    ]

    bars_5m = resample_ohlc(bars_1m, 5)
    assert len(bars_5m) == 2
    assert bars_5m[0].bar_start_utc.astimezone(ET_ZONE).strftime("%H:%M") == "09:30"
    assert bars_5m[0].open == pytest.approx(6000.0)
    assert bars_5m[0].high == pytest.approx(6006.0)
    assert bars_5m[0].low == pytest.approx(5999.0)
    assert bars_5m[0].close == pytest.approx(6005.0)
    assert bars_5m[0].volume == 60
    assert bars_5m[1].bar_start_utc.astimezone(ET_ZONE).strftime("%H:%M") == "09:35"
    assert bars_5m[1].close == pytest.approx(6007.0)


def test_resolve_smt_peers_mapping() -> None:
    from core.ict.config import IctConfig, resolve_smt_peers

    cfg = IctConfig()
    assert resolve_smt_peers("SPX", cfg) == ("QQQ", "DIA", "IWM")
    assert resolve_smt_peers("SPY", cfg) == ("QQQ", "DIA", "IWM")
    assert resolve_smt_peers("QQQ", cfg) == ("SPY", "SPX", "DIA")
    assert resolve_smt_peers("DIA", cfg) == ("SPY", "QQQ", "IWM")
    assert resolve_smt_peers("IWM", cfg) == ("SPY", "QQQ", "DIA")
    assert resolve_smt_peers("TSLA", cfg) == ("QQQ", "SPY")


def _build_series_from_ohlc(
    start_et: datetime,
    rows: list[tuple[float, float, float, float]],
    step_min: int = 1,
) -> list[OhlcBar]:
    bars: list[OhlcBar] = []
    for i, (o, h, l, c) in enumerate(rows):
        bars.append(_make_1m_bar(start_et + timedelta(minutes=i * step_min), o, h, l, c, 100 + i))
    return bars


def test_empty_and_tiny_bars_safe() -> None:
    from core.ict import IctSuiteEngine

    eng = IctSuiteEngine()
    for n in (0, 1, 2):
        base = datetime(2026, 12, 7, 9, 30)
        bars = [_make_1m_bar(base + timedelta(minutes=i), 6000.0 + i, 6001.0 + i, 5999.0 + i, 6000.5 + i) for i in range(n)]
        snap = eng.compute(bars, tf_min=1, ticker="SPX")
        assert snap["meta"]["ticker"] == "SPX"
        assert snap["meta"]["tf_min"] == 1
        assert snap["meta"]["bar_count"] == n
        for key in ("zones", "cisds", "consols", "liquidity", "sweeps", "eq_hl", "smts", "qt_ssmts", "macros", "confs", "po3"):
            assert isinstance(snap[key], list)
        assert snap["auto_rr"] is None


def test_fvg_unfilled_wick_shrink_and_0930_first_fvg_inversion() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 9, 30)
    # 09:30 bar 0: [6000..6002]
    # 09:31 bar 1: strong bullish displacement [6002..6010]
    # 09:32 bar 2: [6008..6012] -> creates 09:30 1st bull FVG [6002..6008]
    # 09:33 bar 3: wick dips to 6005 (partial fill)
    rows = [
        (6000.0, 6002.0, 5999.5, 6001.5),
        (6001.5, 6010.0, 6001.5, 6009.5),
        (6009.5, 6012.0, 6008.0, 6011.5),
        (6011.5, 6012.0, 6005.0, 6010.5),
    ]
    bars = _build_series_from_ohlc(base, rows)
    eng = IctSuiteEngine()
    snap = eng.compute(bars, tf_min=1, ticker="SPX")
    first_zones = [z for z in snap["zones"] if z["kind"] == 1]
    assert len(first_zones) == 1
    assert first_zones[0]["tag"] == "★09:30·1st"
    assert first_zones[0]["dir"] == 1

    # Now add a strong bearish body close below 6002 -> flips 09:30 1st FVG into 1st·iFVG
    rows_flip = rows + [
        (6010.5, 6011.0, 5998.0, 5999.0),
    ]
    snap_flip = eng.compute(_build_series_from_ohlc(base, rows_flip), tf_min=1, ticker="SPX")
    first_ifvg = [z for z in snap_flip["zones"] if z["kind"] == 1]
    assert len(first_ifvg) == 1
    assert first_ifvg[0]["state"] == 1
    assert first_ifvg[0]["dir"] == -1
    assert "iFVG" in first_ifvg[0]["tag"]


def test_ltf_fvg_fusion_into_htf() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 10, 0)
    # Build warmup bars + two consecutive bullish displacement FVGs on the same leg
    rows: list[tuple[float, float, float, float]] = []
    px = 6000.0
    for i in range(15):
        rows.append((px, px + 1.0, px - 1.0, px + 0.2))
    # Leg: gap 1 between bar 15 high (6001.0) and bar 17 low (6003.5)
    rows.append((6000.0, 6001.0, 5999.5, 6000.8))
    rows.append((6000.8, 6004.5, 6000.8, 6004.2))
    rows.append((6004.2, 6005.0, 6003.5, 6004.8))
    # Gap 2 between bar 17 high (6005.0) and bar 19 low (6007.5)
    rows.append((6004.8, 6008.5, 6004.8, 6008.2))
    rows.append((6008.2, 6009.5, 6007.5, 6009.2))
    rows.append((6009.2, 6010.0, 6008.8, 6009.8))

    eng = IctSuiteEngine()
    snap = eng.compute(_build_series_from_ohlc(base, rows), tf_min=1, ticker="SPX")
    fused = [z for z in snap["zones"] if z["fused_count"] >= 2]
    assert len(fused) >= 1
    assert "·融" in fused[0]["tag"]


def test_progressive_cisd_and_invalidation() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 10, 0)
    # Bullish leg up from 6000 -> 6015, then strong bearish close below bullish origin -> bearish CISD
    rows = [
        (6000.0, 6001.0, 5999.5, 5999.8),
        (5999.8, 6005.0, 5999.8, 6004.5),
        (6004.5, 6010.0, 6004.0, 6009.5),
        (6009.5, 6015.0, 6009.0, 6014.5),
        # Bearish close below 6000 origin
        (6014.5, 6015.0, 5996.0, 5997.0),
        (5997.0, 5999.0, 5994.0, 5995.0),
    ]
    eng = IctSuiteEngine()
    snap = eng.compute(_build_series_from_ohlc(base, rows), tf_min=1, ticker="SPX")
    bear_cisds = [c for c in snap["cisds"] if c["dir"] == -1]
    assert len(bear_cisds) >= 1

    # Now pierce above the swing high (6015) -> bearish CISD must be invalidated & removed in clean_mode
    rows_inv = rows + [
        (5995.0, 6020.0, 5995.0, 6019.0),
    ]
    snap_inv = eng.compute(_build_series_from_ohlc(base, rows_inv), tf_min=1, ticker="SPX")
    bear_cisds_after = [c for c in snap_inv["cisds"] if c["dir"] == -1]
    assert len(bear_cisds_after) == 0


def test_amt_balance_box_breakout_and_judas_trap() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 10, 0)
    rows: list[tuple[float, float, float, float]] = []
    # 38 warmup bars with moderate volatility (~3pt range)
    for i in range(38):
        mid = 6000.0 + (1.5 if i % 2 == 0 else -1.5)
        rows.append((mid - 0.8, mid + 1.5, mid - 1.5, mid + 0.8))
    # 16 compact horizontal balance bars oscillating inside [6000..6003]
    for i in range(16):
        if i % 2 == 0:
            rows.append((6000.4, 6003.0, 6000.1, 6002.6))
        else:
            rows.append((6002.6, 6002.9, 6000.0, 6000.4))
    # Judas poke above VAH (6003) -> wick to 6005.2, close back below POC
    rows.append((6002.5, 6005.2, 6000.5, 6000.8))
    # Breakdown below VAL (6000) with displacement
    rows.append((6000.8, 6001.0, 5996.0, 5996.5))
    rows.append((5996.5, 5997.0, 5994.0, 5994.5))

    eng = IctSuiteEngine()
    snap = eng.compute(_build_series_from_ohlc(base, rows), tf_min=1, ticker="SPX")
    assert len(snap["consols"]) >= 1
    box = snap["consols"][-1]
    assert box["state"] in (-1, -2)
    assert box["trap_dir"] == -1 or box["label"] == "破位▼"


def test_rth_macro_windows_and_tf_gating() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 9, 45)
    # 09:45 .. 10:15 (31 1m bars) covers Macro 09:50 (09:50..10:09)
    rows = [(6000.0 + i * 0.2, 6001.0 + i * 0.2, 5999.0 + i * 0.2, 6000.5 + i * 0.2) for i in range(31)]
    bars = _build_series_from_ohlc(base, rows)
    eng = IctSuiteEngine()

    snap_5m = eng.compute(bars, tf_min=5, ticker="SPX")
    assert any(m["label"] == "Macro 09:50" for m in snap_5m["macros"])

    snap_30m = eng.compute(bars, tf_min=30, ticker="SPX")
    assert snap_30m["macros"] == []


def test_skyline_liquidity_and_sweep_invalidation() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 9, 30)
    # Bar 0: 09:30 Open at 6000.0 with lower wick LOD at 5994.0
    rows: list[tuple[float, float, float, float]] = [(6000.0, 6001.5, 5994.0, 6001.0)]
    for i in range(1, 10):
        p = 6000.0 + i * 2.0
        rows.append((p, p + 1.5, p - 0.5, p + 1.0))
    # Peak bar 10
    rows.append((6020.0, 6025.0, 6019.0, 6021.0))
    # Pullback 15 bars down to 6006
    for i in range(15):
        p = 6020.0 - i * 0.9
        rows.append((p, p + 0.8, p - 1.0, p - 0.6))

    eng = IctSuiteEngine()
    snap = eng.compute(_build_series_from_ohlc(base, rows), tf_min=1, ticker="SPX")
    tags = [liq["tag"] for liq in snap["liquidity"]]
    assert "HOD" in tags
    assert "LOD" in tags
    assert "09:30" in tags


def test_eq_hl_detection_and_body_break_invalidation() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 10, 0)
    # Two clean equal swing highs at 6020.0 separated by 10 bars
    rows: list[tuple[float, float, float, float]] = []
    # Ramp up to first peak at bar 5 (6020.0)
    for i in range(5):
        p = 6010.0 + i * 1.8
        rows.append((p, p + 1.0, p - 0.5, p + 0.8))
    rows.append((6018.5, 6020.0, 6018.0, 6019.0))  # bar 5 peak
    # Dip down
    for i in range(5):
        p = 6018.0 - i * 1.2
        rows.append((p, p + 0.5, p - 1.0, p - 0.8))
    # Ramp up to second equal peak at bar 15 (6020.0)
    for i in range(4):
        p = 6013.5 + i * 1.5
        rows.append((p, p + 1.0, p - 0.5, p + 0.8))
    rows.append((6018.5, 6020.0, 6018.0, 6019.0))  # bar 15 peak
    # Pull back 3 bars so fastR=2 confirms pivot
    rows.append((6019.0, 6019.2, 6017.0, 6017.5))
    rows.append((6017.5, 6018.0, 6016.0, 6016.5))
    rows.append((6016.5, 6017.0, 6015.0, 6015.5))

    eng = IctSuiteEngine()
    snap = eng.compute(_build_series_from_ohlc(base, rows), tf_min=1, ticker="SPX")
    eq_highs = [e for e in snap["eq_hl"] if e["is_high"]]
    assert len(eq_highs) >= 1
    assert "EQH" in eq_highs[0]["tag"]

    # Strong body close above 6020.0 -> EQH invalidated
    rows_brk = rows + [(6016.0, 6024.0, 6016.0, 6023.5)]
    snap_brk = eng.compute(_build_series_from_ohlc(base, rows_brk), tf_min=1, ticker="SPX")
    eq_highs_after = [e for e in snap_brk["eq_hl"] if e["is_high"]]
    assert len(eq_highs_after) == 0


def test_cross_market_smt_with_peer_and_graceful_missing_peer() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 10, 0)
    spx_rows: list[tuple[float, float, float, float]] = []
    qqq_rows: list[tuple[float, float, float, float]] = []

    # First peak at bar 5: SPX=6020, QQQ=520.0
    for i in range(5):
        spx_rows.append((6010.0 + i * 1.8, 6011.0 + i * 1.8, 6009.5 + i * 1.8, 6010.8 + i * 1.8))
        qqq_rows.append((510.0 + i * 1.8, 511.0 + i * 1.8, 509.5 + i * 1.8, 510.8 + i * 1.8))
    spx_rows.append((6018.5, 6020.0, 6018.0, 6019.0))
    qqq_rows.append((518.5, 520.0, 518.0, 519.0))
    # Pullback 5 bars
    for i in range(5):
        spx_rows.append((6018.0 - i * 1.2, 6018.5 - i * 1.2, 6017.0 - i * 1.2, 6017.2 - i * 1.2))
        qqq_rows.append((518.0 - i * 1.2, 518.5 - i * 1.2, 517.0 - i * 1.2, 517.2 - i * 1.2))
    # Second peak at bar 15: SPX makes HIGHER high (6021.5), QQQ makes LOWER high (518.0) -> Bearish SMT!
    for i in range(4):
        spx_rows.append((6013.5 + i * 1.8, 6014.5 + i * 1.8, 6013.0 + i * 1.8, 6014.2 + i * 1.8))
        qqq_rows.append((513.0 + i * 1.0, 514.0 + i * 1.0, 512.5 + i * 1.0, 513.8 + i * 1.0))
    spx_rows.append((6019.5, 6021.5, 6019.0, 6020.0))
    qqq_rows.append((517.0, 518.0, 516.5, 517.2))
    # Confirm pivot (3 bars down)
    for j in range(3):
        spx_rows.append((6019.0 - j * 1.5, 6019.2 - j * 1.5, 6017.0 - j * 1.5, 6017.5 - j * 1.5))
        qqq_rows.append((517.0 - j * 1.0, 517.2 - j * 1.0, 515.5 - j * 1.0, 516.0 - j * 1.0))

    spx_bars = _build_series_from_ohlc(base, spx_rows)
    qqq_bars = _build_series_from_ohlc(base, qqq_rows)

    eng = IctSuiteEngine()
    # Without peer -> graceful empty smts
    snap_no_peer = eng.compute(spx_bars, tf_min=1, ticker="SPX", peer_bars_1m=None)
    assert snap_no_peer["smts"] == []
    assert snap_no_peer["meta"]["peers_used"] == []

    # With QQQ peer -> Bearish SMT detected
    snap_with_peer = eng.compute(spx_bars, tf_min=1, ticker="SPX", peer_bars_1m={"QQQ": qqq_bars})
    assert snap_with_peer["meta"]["peers_used"] == ["QQQ"]
    bear_smts = [s for s in snap_with_peer["smts"] if s["is_high"]]
    assert len(bear_smts) >= 1
    assert "QQQ" in bear_smts[0]["label"]


def test_po3_and_signature_cache() -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 9, 30)
    rows = [(6000.0 + math.sin(i * 0.2) * 5.0, 6001.5 + math.sin(i * 0.2) * 5.0, 5998.5 + math.sin(i * 0.2) * 5.0, 6000.2 + math.sin(i * 0.2) * 5.0) for i in range(90)]
    bars = _build_series_from_ohlc(base, rows)

    eng = IctSuiteEngine()
    s1 = eng.compute(bars, tf_min=5, ticker="SPX")
    s2 = eng.compute(bars, tf_min=5, ticker="SPX")
    # Exact cache hit returns same dict instance
    assert s1 is s2
    # On 5m chart, PO3 should include 15m, 1H, 4H
    po3_tfs = [p["tf"] for p in s1["po3"]]
    assert "15m" in po3_tfs and "1H" in po3_tfs

    # On 60m chart, PO3 should NOT include 15m or 1H
    s60 = eng.compute(bars, tf_min=60, ticker="SPX")
    po3_60 = [p["tf"] for p in s60["po3"]]
    assert "15m" not in po3_60 and "1H" not in po3_60


@pytest.mark.parametrize("tf_min", [1, 2, 3, 5, 10, 15, 30, 60])
def test_all_supported_timeframes_matrix(tf_min: int) -> None:
    from core.ict import IctSuiteEngine

    base = datetime(2026, 12, 7, 9, 30)
    # Full 390-minute RTH session with multi-wave swings
    bars: list[OhlcBar] = []
    for i in range(390):
        wave = math.sin(i * 0.08) * 18.0 + math.cos(i * 0.025) * 10.0
        o = 6000.0 + wave
        c = 6000.0 + wave + (1.4 if (i % 7) < 4 else -1.3)
        h = max(o, c) + 1.2
        l = min(o, c) - 1.2
        bars.append(_make_1m_bar(base + timedelta(minutes=i), o, h, l, c, 200))

    eng = IctSuiteEngine()
    snap = eng.compute(bars, tf_min=tf_min, ticker="SPX")
    assert snap["meta"]["tf_min"] == tf_min
    assert snap["meta"]["bar_count"] > 0
    assert isinstance(snap["meta"]["last_bar_ts"], int)
    for z in snap["zones"]:
        assert isinstance(z["t1"], int) and isinstance(z["t2"], int)
        assert z["top"] > z["bottom"]
    for c_item in snap["cisds"]:
        assert isinstance(c_item["t1"], int) and isinstance(c_item["t2"], int)
    for liq in snap["liquidity"]:
        assert isinstance(liq["t1"], int)
    if tf_min > 15:
        assert snap["macros"] == []


