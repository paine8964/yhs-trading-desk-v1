"""Standalone ICT-AIO v19.1 institutional structure engine (Layer-1 isolated)."""

from __future__ import annotations

import math
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any

from core.engine.schemas import OhlcBar
from core.ict.config import IctConfig, resolve_smt_peers, tf_label, tf_rank
from core.ict.resampler import (
    compute_atr_series,
    compute_ema_series,
    dow_short,
    et_components,
    infer_min_tick,
    resample_ohlc,
)


# ---------------------------------------------------------------------------
# Internal UDT records (mirroring Pine Script v6 types)
# ---------------------------------------------------------------------------

@dataclass
class _ZoneRec:
    oT: float
    oB: float
    uT: float
    uB: float
    dir: int
    st: int  # 0=active FVG, 1=iFVG, 2=dead
    lB: int
    crB: int
    iB: int
    fillB: int
    filled: bool
    tf: str
    kind: int  # 0=FVG, 1=09:30 1st, 2=OB, 3=BPR
    dayId: int


@dataclass
class _FusedZone:
    uT: float
    uB: float
    dir: int
    st: int
    x1F: int
    xMaxF: int
    x2F: int
    rk: int
    kind: int
    filled: bool
    fCnt: int
    tag: str


@dataclass
class _TfBar:
    o: float
    h: float
    l: float
    c: float
    hiB: int
    loB: int
    opB: int
    p1H: float | None = None
    p1L: float | None = None
    p2H: float | None = None
    p2L: float | None = None
    p3H: float | None = None
    p3L: float | None = None


@dataclass
class _TfTracker:
    tf: str
    tf_min: int
    rk: int
    det_crt: bool
    emit_piv: bool
    curO: float = 0.0
    curH: float = 0.0
    curL: float = 0.0
    hiB: int = 0
    loB: int = 0
    opB: int = 0
    p1H: float | None = None
    p1L: float | None = None
    p2H: float | None = None
    p2L: float | None = None
    p3H: float | None = None
    p3L: float | None = None
    bars: list[_TfBar] = field(default_factory=list)
    initialized: bool = False


@dataclass
class _PivCand:
    isHi: bool
    b: int
    p: float
    p1: float | None
    p2: float | None
    p3: float | None
    tf: str
    rk: int
    atrTf: float


@dataclass
class _PivRec:
    b: int
    p: float
    isHi: bool
    rk: int
    tf: str
    sw: bool
    p1: float | None
    p2: float | None
    p3: float | None


@dataclass
class _PoolRec:
    p: float
    b: int
    isHi: bool
    tag: str
    shortTag: str
    dayId: int
    sw: bool
    kind: int  # 0=PDH/PDL, 1=Sess(Asia/Lon), 2=Swing(H4/H1/Skyline)
    rk: int


@dataclass
class _SweepRec:
    b1: int
    b2: int
    p: float
    extr: float
    isHi: bool
    prio: int
    txt: str
    tip: str
    alive: bool = True


@dataclass
class _EqRec:
    b1: int
    p1: float
    b2: int
    p2: float
    isHi: bool
    tag: str
    rk: int
    sw: bool = False


@dataclass
class _SmtRec:
    b1: int
    p1: float
    b2: int
    p2: float
    isHi: bool
    nm: str
    tf: str
    rk: int
    alive: bool = True


@dataclass
class _QtSlot:
    pH0: float | None = None
    pHB0: int = 0
    pL0: float | None = None
    pLB0: int = 0
    pH1: float | None = None
    pL1: float | None = None
    pH2: float | None = None
    pL2: float | None = None
    pH3: float | None = None
    pL3: float | None = None
    pSeq: str = ""
    cH0: float | None = None
    cHB0: int = 0
    cL0: float | None = None
    cLB0: int = 0
    cH1: float | None = None
    cL1: float | None = None
    cH2: float | None = None
    cL2: float | None = None
    cH3: float | None = None
    cL3: float | None = None
    cSeq: str = ""


@dataclass
class _QtSsmtRec:
    b1: int
    p1: float
    b2: int
    p2: float
    isHi: bool
    txt: str
    tip: str
    key: str
    alive: bool = True


@dataclass
class _CisdWave:
    tag: str
    tf_min: int
    rk: int
    isLtf: bool
    curO: float | None = None
    curH: float = 0.0
    curL: float = 0.0
    opB: int = 0
    hiB: int = 0
    loB: int = 0
    sDir: int = 0
    bullO: float = 0.0
    bullOB: int = 0
    bullPk: float = 0.0
    bullPkB: int = 0
    bullArm: bool = False
    bearO: float = 0.0
    bearOB: int = 0
    bearTr: float = 0.0
    bearTrB: int = 0
    bearArm: bool = False
    cBO: float | None = None
    cBOB: int = 0
    cBPk: float = 0.0
    cBPkB: int = 0
    cSO: float | None = None
    cSOB: int = 0
    cSTr: float = 0.0
    cSTrB: int = 0


@dataclass
class _CisdRec:
    oB: int
    bB: int
    eB: int
    p: float
    exB: int
    exP: float
    dir: int
    rk: int
    tag: str
    chain: str
    prom: bool = False
    term: bool = False
    inv: bool = False
    alive: bool = True


@dataclass
class _ConsolRec:
    sB: int
    eB: int
    brkB: int
    wT: float
    wB: float
    poc: float
    st: int  # 0=active, 1=breakout, -1=breakdown, 2=judas bull, -2=judas bear
    dayId: int
    swHB: int = 0
    swHP: float | None = None
    swLB: int = 0
    swLP: float | None = None
    trapD: int = 0


@dataclass
class _MacroRec:
    b1: int
    b2: int
    hi: float
    lo: float
    nm: str


@dataclass
class _ConfRec:
    b: int
    p: float
    dir: int
    cnt: int
    txt: str
    tip: str
    alive: bool = True


@dataclass
class _LiqCand:
    p: float
    b: int
    tag: str
    label: str
    tip: str
    isHi: bool
    maj: bool
    bench: bool


# ---------------------------------------------------------------------------
# Pure helper functions
# ---------------------------------------------------------------------------

def _opt_max(cur: float | None, val: float | None) -> float | None:
    if val is None:
        return cur
    if cur is None:
        return val
    return val if val > cur else cur


def _opt_min(cur: float | None, val: float | None) -> float | None:
    if val is None:
        return cur
    if cur is None:
        return val
    return val if val < cur else cur


def _macro_code(hm: int) -> str:
    if hm >= 1430 or hm < 10:
        return "23:50"
    if 110 <= hm < 130:
        return "01:50"
    if 153 <= hm < 180:
        return "02:33"
    if 243 <= hm < 270:
        return "04:03"
    if 530 <= hm < 550:
        return "08:50"
    if 590 <= hm < 610:
        return "09:50"
    if 650 <= hm < 670:
        return "10:50"
    if 710 <= hm < 730:
        return "11:50"
    if 790 <= hm < 820:
        return "13:10"
    if 830 <= hm < 850:
        return "13:50"
    if 915 <= hm < 945:
        return "15:15"
    return ""


def _add_chain_token(cur_chain: str, token: str) -> str:
    if not cur_chain:
        return token
    if f"->{token}->" in f"->{cur_chain}->":
        return cur_chain
    return f"{cur_chain}->{token}"


def _rth_bucket_id(day_ord: int, hm: int, interval_min: int) -> tuple[int, int]:
    return (day_ord, (hm - 570) // interval_min)


def _fmt_px(v: float) -> str:
    return f"{v:.1f}" if abs(v) >= 1000.0 else f"{v:.2f}"


# ---------------------------------------------------------------------------
# Main Engine
# ---------------------------------------------------------------------------

class IctSuiteEngine:
    """Isolated ICT-AIO v19.1 engine with signature-based LRU caching."""

    def __init__(self, default_config: IctConfig | None = None) -> None:
        self._default_config = default_config or IctConfig()
        self._cache: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()

    def clear_cache(self) -> None:
        """Clear cached snapshots."""
        self._cache.clear()

    def _empty_snapshot(self, ticker: str, tf_min: int, bar_count: int = 0) -> dict[str, Any]:
        return {
            "meta": {
                "ticker": ticker,
                "tf_min": tf_min,
                "tf_label": tf_label(tf_min),
                "bar_count": bar_count,
                "last_bar_ts": None,
                "peers_used": [],
            },
            "hud": {
                "htf_bias": 0,
                "htf_bias_score": 0,
                "htf_bias_text": "◆ 震荡 (0)",
                "exec_win": "○ 待机",
                "q4_lock": False,
                "q2_setup": False,
                "qt_seq": "--",
                "open_tier": 0,
                "auto_rr_text": "待命 · 净图运行",
            },
            "zones": [],
            "cisds": [],
            "consols": [],
            "liquidity": [],
            "sweeps": [],
            "eq_hl": [],
            "smts": [],
            "qt_ssmts": [],
            "macros": [],
            "confs": [],
            "po3": [],
            "auto_rr": None,
        }

    def compute(
        self,
        bars_1m: list[OhlcBar],
        tf_min: int = 1,
        ticker: str = "SPX",
        peer_bars_1m: dict[str, list[OhlcBar]] | None = None,
        config: IctConfig | None = None,
    ) -> dict[str, Any]:
        """Compute full ICT-AIO v19.1 snapshot from 1m bars for any chart timeframe."""
        cfg = config or self._default_config
        norm_ticker = (ticker or "SPX").strip().upper() or "SPX"
        valid_tf = max(1, int(tf_min))

        if not bars_1m:
            return self._empty_snapshot(norm_ticker, valid_tf, 0)

        # Build cache key from raw 1m signature + peer signatures
        last_raw = bars_1m[-1]
        peer_order = resolve_smt_peers(norm_ticker, cfg)
        peer_sig_parts: list[tuple[str, int, int, float]] = []
        active_peers: list[tuple[str, list[OhlcBar]]] = []
        if peer_bars_1m:
            for p_sym in peer_order:
                p_list = peer_bars_1m.get(p_sym)
                if p_list:
                    pl = p_list[-1]
                    peer_sig_parts.append(
                        (p_sym, len(p_list), int(pl.bar_start_utc.timestamp()), float(pl.close))
                    )
                    active_peers.append((p_sym, p_list))
                    if len(active_peers) >= 3:
                        break

        cache_key = (
            norm_ticker,
            valid_tf,
            len(bars_1m),
            int(last_raw.bar_start_utc.timestamp()),
            float(last_raw.high),
            float(last_raw.low),
            float(last_raw.close),
            tuple(peer_sig_parts),
            cfg,
        )
        cached = self._cache.get(cache_key)
        if cached is not None:
            self._cache.move_to_end(cache_key)
            return cached

        result = self._run(bars_1m, valid_tf, norm_ticker, active_peers, cfg)

        self._cache[cache_key] = result
        while len(self._cache) > max(1, cfg.cache_size):
            self._cache.popitem(last=False)
        return result

    def _run(
        self,
        bars_1m: list[OhlcBar],
        tf_min: int,
        ticker: str,
        active_peers: list[tuple[str, list[OhlcBar]]],
        cfg: IctConfig,
    ) -> dict[str, Any]:
        chart_bars = resample_ohlc(bars_1m, tf_min)
        n = len(chart_bars)
        if n < 3:
            snap = self._empty_snapshot(ticker, tf_min, n)
            if n > 0:
                snap["meta"]["last_bar_ts"] = int(chart_bars[-1].bar_start_utc.timestamp())
            return snap

        # Trim to calc_bars window
        if n > cfg.calc_bars:
            chart_bars = chart_bars[-cfg.calc_bars :]
            n = len(chart_bars)

        chart_sec = tf_min * 60
        chart_tag = tf_label(tf_min)
        mt = infer_min_tick(chart_bars)
        mt2 = mt * 2.0

        times = [int(b.bar_start_utc.timestamp()) for b in chart_bars]
        opens = [b.open for b in chart_bars]
        highs = [b.high for b in chart_bars]
        lows = [b.low for b in chart_bars]
        closes = [b.close for b in chart_bars]
        et_info = [et_components(b.bar_start_utc) for b in chart_bars]

        atr14 = compute_atr_series(chart_bars, 14)
        atr120 = compute_atr_series(chart_bars, 120)

        # Higher-TF ATR reference series (from 1m resampled to 5m/15m/60m)
        bars_5m = resample_ohlc(bars_1m, 5)
        bars_15m = resample_ohlc(bars_1m, 15)
        bars_60m = resample_ohlc(bars_1m, 60)
        atr5_map = {int(b.bar_start_utc.timestamp()): v for b, v in zip(bars_5m, compute_atr_series(bars_5m, 14))}
        atr15_map = {int(b.bar_start_utc.timestamp()): v for b, v in zip(bars_15m, compute_atr_series(bars_15m, 14))}
        ema15_map = {
            int(b.bar_start_utc.timestamp()): v
            for b, v in zip(bars_15m, compute_ema_series([b.close for b in bars_15m], 20))
        }
        atr60_map = {int(b.bar_start_utc.timestamp()): v for b, v in zip(bars_60m, compute_atr_series(bars_60m, 14))}

        # Align peer bars by chart bar timestamp
        peer_tags: list[str] = [p[0] for p in active_peers]
        peer_maps: list[dict[int, OhlcBar]] = []
        for _p_sym, p_bars_1m in active_peers:
            p_res = resample_ohlc(p_bars_1m, tf_min)
            peer_maps.append({int(b.bar_start_utc.timestamp()): b for b in p_res})

        def _peer_ohlc(p_idx: int, ts: int) -> OhlcBar | None:
            if p_idx < len(peer_maps):
                return peer_maps[p_idx].get(ts)
            return None

        # Precompute peer arrays aligned to chart_bars
        p1_h: list[float | None] = [None] * n
        p1_l: list[float | None] = [None] * n
        p1_o: list[float | None] = [None] * n
        p1_c: list[float | None] = [None] * n
        p2_h: list[float | None] = [None] * n
        p2_l: list[float | None] = [None] * n
        p3_h: list[float | None] = [None] * n
        p3_l: list[float | None] = [None] * n
        for i, ts in enumerate(times):
            b1 = _peer_ohlc(0, ts)
            if b1 is not None:
                p1_o[i], p1_h[i], p1_l[i], p1_c[i] = b1.open, b1.high, b1.low, b1.close
            b2 = _peer_ohlc(1, ts)
            if b2 is not None:
                p2_h[i], p2_l[i] = b2.high, b2.low
            b3 = _peer_ohlc(2, ts)
            if b3 is not None:
                p3_h[i], p3_l[i] = b3.high, b3.low

        ok_p1_any = len(peer_maps) >= 1
        ok_p2_any = len(peer_maps) >= 2
        ok_p3_any = len(peer_maps) >= 3

        # Adaptive pivot windows by timeframe
        fast_l = 4 if tf_min <= 15 else 3
        fast_r = 2
        if tf_min <= 1:
            sky_l, sky_r = 24, 8
        elif tf_min <= 3:
            sky_l, sky_r = 16, 5
        elif tf_min <= 5:
            sky_l, sky_r = 14, 5
        elif tf_min <= 15:
            sky_l, sky_r = 8, 3
        else:
            sky_l, sky_r = 5, 2

        vis_target = 260 if tf_min <= 1 else (900 if tf_min <= 5 else 500)

        def _sec_bars(sec: float) -> int:
            return max(1, int(round(sec / float(max(chart_sec, 60)))))

        # State containers
        zones: list[_ZoneRec] = []
        pools: list[_PoolRec] = []
        sweeps: list[_SweepRec] = []
        pivots: list[_PivRec] = []
        eq_pools: list[_EqRec] = []
        smts: list[_SmtRec] = []
        qt_ssmts: list[_QtSsmtRec] = []
        cisds: list[_CisdRec] = []
        consols: list[_ConsolRec] = []
        macros: list[_MacroRec] = []
        confs: list[_ConfRec] = []

        # Higher-TF Trackers
        tr5 = _TfTracker("M5", 5, 100, False, True)
        tr15 = _TfTracker("M15", 15, 200, True, True)
        tr60 = _TfTracker("H1", 60, 300, True, True)
        tr240 = _TfTracker("H4", 240, 400, True, True)
        trD = _TfTracker("1D", 1440, 500, False, False)

        # CISD waves (adaptive to chart tf_min)
        rk_b0 = 1 if tf_min == 1 else (2 if tf_min <= 3 else (4 if tf_min == 5 else 5))
        c_waves: list[_CisdWave] = [
            _CisdWave(chart_tag, tf_min, rk_b0, True),
            _CisdWave("M2", 2, 2, False),
            _CisdWave("M3", 3, 3, False),
            _CisdWave("M5", 5, 4, False),
            _CisdWave("M15", 15, 5, False),
            _CisdWave("H1", 60, 6, False),
            _CisdWave("H4", 240, 7, False),
        ]

        # Calendar & session state
        day_idx = 0
        cur_day_ord = -1
        cur_cme_h: float | None = None
        cur_cme_hb = 0
        cur_cme_l: float | None = None
        cur_cme_lb = 0
        cur_dow_tag = ""
        pdh: float | None = None
        pdl: float | None = None
        o93: float | None = None
        o93_b = -1
        d00: float | None = None
        d00_b = -1
        done_930 = False

        # Quarter SSMT slots
        q90 = _QtSlot()
        qmc = _QtSlot()
        prev_qt_daily = -1
        prev_qt_m90 = -1
        prev_qt_micro = -1
        tso_p: float | None = None
        t90_p: float | None = None
        qt_bear_b = -999
        qt_bull_b = -999
        pass_qt_bear = False
        pass_qt_bull = False

        # Sweep/SMT/Zone/CISD/Sync/RR live telemetry
        smt_bear_b = -999
        smt_bull_b = -999
        maj_hi_b = -999
        maj_lo_b = -999
        real_sw_hi_b = -999
        real_sw_lo_b = -999
        sw_peak: float | None = None
        sw_trgh: float | None = None
        any_hi_b = -999
        any_lo_b = -999
        eq_hi: float | None = None
        eq_lo: float | None = None
        bull_ce_b = -999
        bear_ce_b = -999
        last_htf_bull_cisd_b = -999
        last_htf_bear_cisd_b = -999

        # Sync 15m / Q1 / Q4 state
        s15_o = opens[0]
        s15_h = highs[0]
        s15_l = lows[0]
        s15_hb = 0
        s15_lb = 0
        s15_open_b = 0
        s15_op_tr = 0
        s_hr_open = opens[0]
        q1_dir = 0
        q1_open: float | None = None
        q1_pin: float | None = None
        q1_tgt: float | None = None
        q1_tier = 0
        q1_end_b = -999
        q1_brk = False
        q1_str = False
        q4_lock = False
        q4_dir = 0
        q4_start_b = -999
        rel15_h: float | None = None
        rel15_l: float | None = None
        prev15_h: float | None = None
        prev15_l: float | None = None

        # Auto RR state
        rr_act = False
        rr_dir = 0
        rr_start_b = 0
        rr_last_fire_b = -999
        rr_ent: float | None = None
        rr_sl: float | None = None
        rr_tp: float | None = None
        rr_mod = ""
        rr_dol = ""
        rr_q2_setup = False

        # HTF Bias tracking
        s15_struct = 0
        s60_struct = 0
        of15 = 0
        of60 = 0
        htf_bias = 0
        htf_bias_score = 0
        qt_seq_code = "--"
        live_open_tier = 0

        # Active ATR trackers
        cur_atr5 = atr14[0] * 1.8
        cur_atr15 = atr14[0] * 2.5
        cur_atr60 = atr14[0] * 4.0
        cur_ema15: float | None = None

        # Previous bucket keys
        prev_b2: tuple[int, int] | None = None
        prev_b3: tuple[int, int] | None = None
        prev_b5: tuple[int, int] | None = None
        prev_b15: tuple[int, int] | None = None
        prev_b60: tuple[int, int] | None = None
        prev_b240: tuple[int, int] | None = None
        prev_mac_lbl = ""

        # Helper closures
        def _push_pool(p_v: float, b_v: int, is_h: bool, tag: str, s_tag: str, d_id: int, kind: int, rk: int) -> None:
            pools.append(_PoolRec(p_v, b_v, is_h, tag, s_tag, d_id, False, kind, rk))
            cap = 360 if kind == 2 else 220
            if len(pools) > cap:
                pools.pop(0)

        def _register_sweep(orig_b: int, raid_b: int, lvl_p: float, raid_extr: float, is_hi: bool, prio: int, short_tag: str, full_name: str, cur_low: float, cur_high: float) -> None:
            detached = (cur_low > lvl_p) if is_hi else (cur_high < lvl_p)
            if orig_b >= 0 and raid_b > orig_b + 3 and not detached:
                lbl = f"✕ {short_tag}" if prio >= 2 else "✕"
                tip = f"{'BSL猎杀 ' if is_hi else 'SSL猎杀 '}{full_name} @ {_fmt_px(lvl_p)}"
                merge_idx = -1
                for k in range(len(sweeps) - 1, max(-1, len(sweeps) - 11), -1):
                    sr = sweeps[k]
                    if sr.alive and sr.isHi == is_hi and abs(sr.b2 - raid_b) <= 6:
                        merge_idx = k
                        break
                if merge_idx >= 0:
                    ex = sweeps[merge_idx]
                    if prio > ex.prio:
                        ex.b1, ex.b2, ex.p, ex.extr, ex.prio, ex.txt, ex.tip = orig_b, raid_b, lvl_p, raid_extr, prio, lbl, tip
                    else:
                        ex.extr = max(ex.extr, raid_extr) if is_hi else min(ex.extr, raid_extr)
                else:
                    sweeps.append(_SweepRec(orig_b, raid_b, lvl_p, raid_extr, is_hi, prio, lbl, tip, True))
                    if len(sweeps) > 60:
                        sweeps.pop(0)

        def _push_zone(top_v: float, bot_v: float, dir_v: int, wick_b: int, create_b: int, tf_str: str, kind_v: int, d_id: int) -> None:
            if top_v > bot_v and wick_b >= 0:
                for k in range(len(zones) - 1, max(-1, len(zones) - 21), -1):
                    zr = zones[k]
                    if zr.tf == tf_str and zr.kind == kind_v and abs(zr.oT - top_v) <= mt2 and abs(zr.oB - bot_v) <= mt2:
                        return
                zones.append(_ZoneRec(top_v, bot_v, top_v, bot_v, dir_v, 0, wick_b, create_b, wick_b, -999, False, tf_str, kind_v, d_id))
                if len(zones) > 220:
                    zones.pop(0)

        def _peers_div(is_hi: bool, m1: float, m2: float, p1a: float | None, p1b: float | None, p2a: float | None, p2b: float | None, p3a: float | None, p3b: float | None) -> str:
            parts: list[str] = []
            checks = (
                (ok_p1_any, p1a, p1b, peer_tags[0] if len(peer_tags) > 0 else ""),
                (ok_p2_any, p2a, p2b, peer_tags[1] if len(peer_tags) > 1 else ""),
                (ok_p3_any, p3a, p3b, peer_tags[2] if len(peer_tags) > 2 else ""),
            )
            m_ext = (m2 > m1) if is_hi else (m2 < m1)
            for ok_p, pa, pb, tg in checks:
                if ok_p and pa is not None and pb is not None:
                    p_ext = (pb > pa) if is_hi else (pb < pa)
                    if m_ext != p_ext:
                        parts.append(tg)
            return "+".join(parts)

        def _clean_wick_line(is_hi: bool, b1: int, y1: float, b2: int, y2: float, wick_tol: float, body_only: bool) -> bool:
            span = b2 - b1
            if span <= 1 or span > 3600:
                return True
            ext_hi = max(y1, y2) + wick_tol
            ext_lo = min(y1, y2) - wick_tol
            for step in range(1, span):
                idx = b1 + step
                y_line = y1 + (y2 - y1) * (float(step) / float(span))
                bh = max(opens[idx], closes[idx])
                bl = min(opens[idx], closes[idx])
                if body_only:
                    if is_hi and (bh > y_line + mt2 or highs[idx] > ext_hi):
                        return False
                    if not is_hi and (bl < y_line - mt2 or lows[idx] < ext_lo):
                        return False
                else:
                    if is_hi and highs[idx] > y_line + wick_tol:
                        return False
                    if not is_hi and lows[idx] < y_line - wick_tol:
                        return False
            return True

        def _upsert_cisd(orig_b: int, brk_b: int, price: float, ext_b: int, ext_p: float, direction: int, rank_v: int, tf_tag: str, same_peak_tol: float) -> None:
            if orig_b < 0 or brk_b <= orig_b:
                return
            primary_idx = -1
            merged_chain = ""
            same_peak_bars = max(4, _sec_bars(480.0))
            tf_bars_pad = (
                _sec_bars(14400.0) if rank_v >= 7 else
                (_sec_bars(3600.0) if rank_v >= 6 else
                 (_sec_bars(900.0) if rank_v >= 5 else
                  (_sec_bars(300.0) if rank_v >= 4 else 5)))
            )
            for k in range(len(cisds) - 1, -1, -1):
                cr = cisds[k]
                if cr.alive and not cr.inv and cr.dir == direction:
                    same_peak = abs(cr.exB - ext_b) <= same_peak_bars and abs(cr.exP - ext_p) <= same_peak_tol
                    same_origin = abs(cr.p - price) <= same_peak_tol * 1.2 and abs(cr.oB - orig_b) <= max(3, tf_bars_pad)
                    if same_peak or same_origin:
                        merged_chain = _add_chain_token(merged_chain, cr.chain)
                        if primary_idx < 0:
                            primary_idx = k
                        else:
                            pri = cisds[primary_idx]
                            if cr.rk > pri.rk:
                                pri.alive = False
                                primary_idx = k
                            else:
                                cr.alive = False
            if primary_idx >= 0:
                pri = cisds[primary_idx]
                pri.chain = _add_chain_token(merged_chain, tf_tag)
                if rank_v > pri.rk:
                    pri.oB, pri.bB, pri.eB, pri.p = orig_b, brk_b, brk_b + 2, price
                    pri.exB, pri.exP, pri.rk, pri.tag = ext_b, ext_p, rank_v, tf_tag
                    pri.prom, pri.term, pri.inv = True, False, False
                elif rank_v < pri.rk:
                    pri.prom = True
            else:
                cisds.append(_CisdRec(orig_b, brk_b, brk_b + 2, price, ext_b, ext_p, direction, rank_v, tf_tag, tf_tag))
                if len(cisds) > 160:
                    cisds.pop(0)

        def _step_tf_tracker(tr: _TfTracker, is_new: bool, i: int, atr_ref: float, gap_r: float, allow_ob: bool, piv_q: list[_PivCand]) -> None:
            nonlocal s15_struct, s60_struct, of15, of60
            if not tr.initialized:
                tr.initialized = True
                tr.curO, tr.curH, tr.curL = opens[i], highs[i], lows[i]
                tr.hiB = tr.loB = tr.opB = i
                tr.p1H, tr.p1L = p1_h[i], p1_l[i]
                tr.p2H, tr.p2L = p2_h[i], p2_l[i]
                tr.p3H, tr.p3L = p3_h[i], p3_l[i]
                return

            if is_new:
                if i > tr.opB:
                    tr.bars.append(
                        _TfBar(tr.curO, tr.curH, tr.curL, closes[i - 1], tr.hiB, tr.loB, tr.opB, tr.p1H, tr.p1L, tr.p2H, tr.p2L, tr.p3H, tr.p3L)
                    )
                    if len(tr.bars) > 28:
                        tr.bars.pop(0)
                    sz = len(tr.bars)
                    if sz >= 3:
                        c0, c1, c2 = tr.bars[sz - 3], tr.bars[sz - 2], tr.bars[sz - 1]
                        if (c2.l - c0.h) >= atr_ref * gap_r:
                            _push_zone(c2.l, c0.h, 1, c0.hiB, i - 1, tr.tf, 0, day_idx)
                            if tr.rk == 200:
                                of15 = 1
                            elif tr.rk == 300:
                                of60 = 1
                            if allow_ob and c0.c < c0.o:
                                _push_zone(c0.o, c0.l, 1, c0.opB, i - 1, tr.tf, 2, day_idx)
                        elif (c0.l - c2.h) >= atr_ref * gap_r:
                            _push_zone(c0.l, c2.h, -1, c0.loB, i - 1, tr.tf, 0, day_idx)
                            if tr.rk == 200:
                                of15 = -1
                            elif tr.rk == 300:
                                of60 = -1
                            if allow_ob and c0.c > c0.o:
                                _push_zone(c0.h, c0.o, -1, c0.opB, i - 1, tr.tf, 2, day_idx)
                        if tr.emit_piv:
                            if c1.h >= c0.h and c1.h >= c2.h and (c1.h > c0.h or c1.h > c2.h):
                                piv_q.append(_PivCand(True, c1.hiB, c1.h, c1.p1H, c1.p2H, c1.p3H, tr.tf, tr.rk, atr_ref))
                                amp = c1.h - min(c0.l, c2.l)
                                qual = tr.rk >= 400 or (tr.rk == 300 and amp >= atr_ref * 0.65) or (tr.rk == 200 and chart_sec >= 300 and amp >= atr_ref * 0.95)
                                if qual and highs[i] <= c1.h + mt:
                                    _push_pool(c1.h, c1.hiB, True, f"{tr.tf} External Buyside", f"{tr.tf}·BSL", day_idx, 2, tr.rk)
                                if tr.rk == 200 and closes[i - 1] > c1.h:
                                    s15_struct = 1
                                elif tr.rk == 300 and closes[i - 1] > c1.h:
                                    s60_struct = 1
                            if c1.l <= c0.l and c1.l <= c2.l and (c1.l < c0.l or c1.l < c2.l):
                                piv_q.append(_PivCand(False, c1.loB, c1.l, c1.p1L, c1.p2L, c1.p3L, tr.tf, tr.rk, atr_ref))
                                amp = max(c0.h, c2.h) - c1.l
                                qual = tr.rk >= 400 or (tr.rk == 300 and amp >= atr_ref * 0.65) or (tr.rk == 200 and chart_sec >= 300 and amp >= atr_ref * 0.95)
                                if qual and lows[i] >= c1.l - mt:
                                    _push_pool(c1.l, c1.loB, False, f"{tr.tf} External Sellside", f"{tr.tf}·SSL", day_idx, 2, tr.rk)
                                if tr.rk == 200 and closes[i - 1] < c1.l:
                                    s15_struct = -1
                                elif tr.rk == 300 and closes[i - 1] < c1.l:
                                    s60_struct = -1
                tr.curO, tr.curH, tr.curL = opens[i], highs[i], lows[i]
                tr.hiB = tr.loB = tr.opB = i
                tr.p1H, tr.p1L = p1_h[i], p1_l[i]
                tr.p2H, tr.p2L = p2_h[i], p2_l[i]
                tr.p3H, tr.p3L = p3_h[i], p3_l[i]
            else:
                if highs[i] >= tr.curH:
                    tr.curH, tr.hiB = highs[i], i
                if lows[i] <= tr.curL:
                    tr.curL, tr.loB = lows[i], i
                tr.p1H, tr.p1L = _opt_max(tr.p1H, p1_h[i]), _opt_min(tr.p1L, p1_l[i])
                tr.p2H, tr.p2L = _opt_max(tr.p2H, p2_h[i]), _opt_min(tr.p2L, p2_l[i])
                tr.p3H, tr.p3L = _opt_max(tr.p3H, p3_h[i]), _opt_min(tr.p3L, p3_l[i])

        def _eval_amt_balance(i: int, n_bars: int, min_allowed_sb: int, safe_atr: float, slow_atr: float, vis_span: float) -> tuple[bool, int, float, float, int, float | None, int, float | None]:
            sb = i - n_bars + 1
            open_chaos = chart_sec <= 180 and o93_b >= 0 and o93_b <= sb < o93_b + 12
            if i < n_bars + 10 or sb < min_allowed_sb or open_chaos:
                return False, sb, 0.0, 0.0, 0, None, 0, None

            h1 = -1e12
            h2 = -1e12
            l1 = 1e12
            l2 = 1e12
            b_t = -1e12
            b_b = 1e12
            h1_b = sb
            l1_b = sb
            t3 = max(3, n_bars // 3)
            s_a = 0.0
            s_b3 = 0.0
            s_c = 0.0
            sum_rng = 0.0
            raw_rng = 0.0
            for off in range(n_bars):
                idx = i - off
                hi_v, lo_v = highs[idx], lows[idx]
                bhi = max(opens[idx], closes[idx])
                blo = min(opens[idx], closes[idx])
                mid_v = 0.5 * (bhi + blo)
                if bhi > b_t:
                    b_t = bhi
                if blo < b_b:
                    b_b = blo
                raw_rng += hi_v - lo_v
                sum_rng += min(hi_v - lo_v, safe_atr * 2.3)
                if off < t3:
                    s_c += mid_v
                elif off < 2 * t3:
                    s_b3 += mid_v
                else:
                    s_a += mid_v
                if hi_v >= h1:
                    h2, h1, h1_b = h1, hi_v, idx
                elif hi_v > h2:
                    h2 = hi_v
                if lo_v <= l1:
                    l2, l1, l1_b = l1, lo_v, idx
                elif lo_v < l2:
                    l2 = lo_v

            b_span = max(b_t - b_b, mt)
            vah = max(b_t, min(h2, b_t + 0.25 * b_span))
            val = min(b_b, max(l2, b_b - 0.25 * b_span))
            box_h = vah - val
            ref_atr = min(safe_atr, slow_atr * 1.18)
            m_a = s_a / float(max(1, n_bars - 2 * t3))
            m_b = s_b3 / float(t3)
            m_c = s_c / float(t3)
            flat3 = (max(m_a, m_b, m_c) - min(m_a, m_b, m_c)) <= 0.27 * box_h
            quiet_ok = (raw_rng / float(n_bars)) <= slow_atr * 1.04
            cross_930 = chart_sec <= 300 and o93_b >= 0 and sb < o93_b - 2 and i >= o93_b + 2
            max_box_h = min(ref_atr * (1.42 + 0.032 * float(n_bars)), vis_span * 0.16)
            if (
                not cross_930
                and flat3
                and quiet_ok
                and box_h >= ref_atr * 0.85
                and box_h <= max_box_h
                and (sum_rng / max(box_h, mt)) >= max(2.6, float(n_bars) * 0.22)
            ):
                poc0 = 0.5 * (vah + val)
                u_z = poc0 + 0.22 * box_h
                l_z = poc0 - 0.22 * box_h
                u_h = d_h = m_hits = in_val = 0
                for off in range(n_bars):
                    idx = i - off
                    hi_v, lo_v = highs[idx], lows[idx]
                    bhi = max(opens[idx], closes[idx])
                    blo = min(opens[idx], closes[idx])
                    if bhi <= vah + 0.12 * box_h and blo >= val - 0.12 * box_h:
                        in_val += 1
                    if hi_v >= val + 0.26 * box_h and lo_v <= vah - 0.26 * box_h:
                        m_hits += 1
                    if hi_v >= u_z:
                        u_h += 1
                    if lo_v <= l_z:
                        d_h += 1
                if in_val * 5 >= n_bars * 4 and m_hits * 5 >= n_bars * 3 and u_h >= 2 and d_h >= 2:
                    mx_pk = max(box_h * 0.95, safe_atr * 1.45)
                    sw_hb, sw_hp = 0, None
                    sw_lb, sw_lp = 0, None
                    if h1 > vah + safe_atr * 0.16 and h1 <= vah + mx_pk:
                        sw_hb, sw_hp = h1_b, h1
                    if l1 < val - safe_atr * 0.16 and l1 >= val - mx_pk:
                        sw_lb, sw_lp = l1_b, l1
                    return True, sb, vah, val, sw_hb, sw_hp, sw_lb, sw_lp
            return False, sb, 0.0, 0.0, 0, None, 0, None

        # -------------------------------------------------------------------
        # Main bar-by-bar state machine loop
        # -------------------------------------------------------------------
        for i in range(n):
            o, h, l, c = opens[i], highs[i], lows[i], closes[i]
            ts = times[i]
            ny_h, ny_m, ny_hm, ny_dow, ny_ord = et_info[i]
            prev_hm = et_info[i - 1][2] if i > 0 else ny_hm
            body_hi = max(o, c)
            body_lo = min(o, c)
            safe_atr = max(atr14[i], mt * 4.0)
            slow_atr = max(atr120[i], safe_atr * 0.5)

            if ts in atr5_map:
                cur_atr5 = atr5_map[ts]
            if ts in atr15_map:
                cur_atr15 = atr15_map[ts]
            if ts in ema15_map:
                cur_ema15 = ema15_map[ts]
            if ts in atr60_map:
                cur_atr60 = atr60_map[ts]

            safe_atr5 = max(cur_atr5, safe_atr * 1.2)
            safe_atr15 = max(cur_atr15, safe_atr5 * 1.3)
            safe_atr60 = max(cur_atr60, safe_atr15 * 1.3)
            safe_atr240 = safe_atr60 * 1.6
            safe_daily_atr = max(safe_atr60 * 2.5, safe_atr15 * 3.5)

            vis_start = max(0, i - vis_target + 1)
            vis_hi = max(highs[vis_start : i + 1])
            vis_lo = min(lows[vis_start : i + 1])
            vis_span = max(vis_hi - vis_lo, safe_atr * 12.0)

            # Day & timeframe boundary detection
            new_day = i > 0 and ny_ord != cur_day_ord
            if i == 0:
                cur_day_ord = ny_ord
                cur_cme_h, cur_cme_hb = h, i
                cur_cme_l, cur_cme_lb = l, i
                cur_dow_tag = dow_short(ny_dow)
            elif new_day:
                day_idx += 1
                if cur_cme_h is not None and cur_cme_l is not None:
                    pdh, pdl = cur_cme_h, cur_cme_l
                    _push_pool(cur_cme_h, cur_cme_hb, True, f"PDH·{cur_dow_tag}", "PDH", day_idx - 1, 0, 450)
                    _push_pool(cur_cme_l, cur_cme_lb, False, f"PDL·{cur_dow_tag}", "PDL", day_idx - 1, 0, 450)
                cur_day_ord = ny_ord
                cur_cme_h, cur_cme_hb = h, i
                cur_cme_l, cur_cme_lb = l, i
                cur_dow_tag = dow_short(ny_dow)
                done_930 = False
                o93, o93_b = None, -1
            else:
                if cur_cme_h is None or h >= cur_cme_h:
                    cur_cme_h, cur_cme_hb = h, i
                if cur_cme_l is None or l <= cur_cme_l:
                    cur_cme_l, cur_cme_lb = l, i

            if ny_hm == 0 or (i > 0 and ny_ord != et_info[i - 1][4] and ny_hm < 60):
                d00, d00_b = o, i
            if (ny_hm >= 570 and (i == 0 or prev_hm < 570 or new_day)) and o93_b < 0:
                o93, o93_b = o, i

            # Quarter sequence codes
            cme_sec = ((ny_h * 3600 + ny_m * 60 - 64800) % 86400)
            qt_daily_q = (cme_sec // 21600) + 1
            qt_m90_q = ((cme_sec % 21600) // 5400) + 1
            qt_micro_q = ((cme_sec % 5400) // 1350) + 1
            qt_seq_code = f"{qt_daily_q}-{qt_m90_q}-{qt_micro_q}"

            b2_k = _rth_bucket_id(ny_ord, ny_hm, 2)
            b3_k = _rth_bucket_id(ny_ord, ny_hm, 3)
            b5_k = _rth_bucket_id(ny_ord, ny_hm, 5)
            b15_k = _rth_bucket_id(ny_ord, ny_hm, 15)
            b60_k = _rth_bucket_id(ny_ord, ny_hm, 60)
            b240_k = _rth_bucket_id(ny_ord, ny_hm, 240)

            chg2 = i > 0 and b2_k != prev_b2
            chg3 = i > 0 and b3_k != prev_b3
            chg5 = tf_min <= 5 and i > 0 and b5_k != prev_b5
            chg15 = tf_min <= 15 and i > 0 and b15_k != prev_b15
            chg60 = tf_min <= 60 and i > 0 and b60_k != prev_b60
            chg240 = tf_min <= 240 and i > 0 and b240_k != prev_b240
            prev_b2, prev_b3, prev_b5, prev_b15, prev_b60, prev_b240 = b2_k, b3_k, b5_k, b15_k, b60_k, b240_k

            live_open_tier = 2 if chg240 else (1 if chg60 else 0)

            # ---- 1. Liquidity Pool sweep check ----
            maj_hi_now = maj_lo_now = any_hi_now = any_lo_now = False
            for idx in range(len(pools) - 1, -1, -1):
                pl = pools[idx]
                if pl.sw:
                    pools.pop(idx)
                elif i > pl.b + 2:
                    touched = (h > pl.p + mt) if pl.isHi else (l < pl.p - mt)
                    if touched:
                        rec = (c < pl.p and l <= pl.p) if pl.isHi else (c > pl.p and h >= pl.p)
                        if rec:
                            if pl.kind == 0 or pl.rk >= 200:
                                maj_hi_now = maj_hi_now or pl.isHi
                                any_hi_now = any_hi_now or pl.isHi
                                maj_lo_now = maj_lo_now or (not pl.isHi)
                                any_lo_now = any_lo_now or (not pl.isHi)
                                _register_sweep(pl.b, i, pl.p, h if pl.isHi else l, pl.isHi, 4 if (pl.kind == 0 or pl.rk >= 300) else 3, pl.shortTag, pl.tag, l, h)
                            elif pl.kind == 1:
                                if pl.isHi:
                                    any_hi_now = True
                                else:
                                    any_lo_now = True
                                _register_sweep(pl.b, i, pl.p, h if pl.isHi else l, pl.isHi, 3, pl.shortTag, pl.tag, l, h)
                        pools.pop(idx)

            for sr in sweeps:
                if sr.alive and i > sr.b2:
                    if (sr.isHi and h > sr.extr + mt2) or (not sr.isHi and l < sr.extr - mt2):
                        sr.alive = False

            # ---- 2. Sync 15m / Q1 / Q4 Climax Lock ----
            if chg60 or (q4_lock and (i - q4_start_b) > _sec_bars(960.0)):
                s_hr_open = o
                q4_lock = False
                q4_dir = 0
            if tf_min <= 15:
                if chg15 and i > s15_open_b:
                    o0, h0, l0, c0 = s15_o, s15_h, s15_l, closes[i - 1]
                    rng0 = max(h0 - l0, mt)
                    if s15_op_tr > 0:
                        q1_up = (c0 - o0) >= 0.35 * rng0 and (o0 - l0) >= 0.20 * rng0 and rng0 >= 0.42 * safe_atr15 and s15_lb < s15_hb
                        q1_dn = not q1_up and (o0 - c0) >= 0.35 * rng0 and (h0 - o0) >= 0.20 * rng0 and rng0 >= 0.42 * safe_atr15 and s15_hb < s15_lb
                        q1_dir = 1 if q1_up else (-1 if q1_dn else 0)
                        if q1_dir != 0:
                            q1_open, q1_pin, q1_tgt = o0, (l0 if q1_up else h0), (h0 if q1_up else l0)
                            q1_tier, q1_end_b, q1_brk, q1_str = s15_op_tr, i - 1, False, (rng0 >= 0.82 * safe_atr15)
                    elif prev15_h is not None and prev15_l is not None:
                        if h0 > prev15_h:
                            rel15_h = h0
                        if l0 < prev15_l:
                            rel15_l = l0
                    prev15_h, prev15_l = h0, l0
                    s15_open_b, s15_o, s15_h, s15_l, s15_hb, s15_lb, s15_op_tr = i, o, h, l, i, i, live_open_tier
                else:
                    if h >= s15_h:
                        s15_h, s15_hb = h, i
                    if l <= s15_l:
                        s15_l, s15_lb = l, i
                if (q1_dir == 1 and q1_pin is not None and l < q1_pin) or (q1_dir == -1 and q1_pin is not None and h > q1_pin):
                    q1_brk, q1_dir = True, 0
                if cfg.climax_lock_on and (ny_m >= 45) and not q4_lock and (s15_h - s15_l) >= 1.85 * safe_atr15:
                    q13_move = s15_o - s_hr_open
                    if q13_move >= 1.60 * safe_atr15 and c > s15_o:
                        q4_lock, q4_dir, q4_start_b = True, 1, i
                    elif q13_move <= -1.60 * safe_atr15 and c < s15_o:
                        q4_lock, q4_dir, q4_start_b = True, -1, i

            # ---- 3. Multi-TF Trackers & Pivots ----
            piv_q: list[_PivCand] = []
            if tf_min < 1440:
                _step_tf_tracker(trD, new_day, i, safe_daily_atr, cfg.r_gap_ratio * 0.85, False, piv_q)
            if tf_min < 240:
                _step_tf_tracker(tr240, chg240, i, safe_atr240, cfg.r_gap_ratio, cfg.show_ob_breaker, piv_q)
            if tf_min < 60:
                _step_tf_tracker(tr60, chg60, i, safe_atr60, cfg.r_gap_ratio, cfg.show_ob_breaker, piv_q)
            if tf_min < 15:
                _step_tf_tracker(tr15, chg15, i, safe_atr15, cfg.r_gap_ratio, cfg.show_ob_breaker, piv_q)
            if tf_min <= 5:
                _step_tf_tracker(tr5, chg5, i, safe_atr5, cfg.r_gap_ratio * 1.15, False, piv_q)

            # Fast chart pivots
            if i >= fast_l + fast_r:
                pb = i - fast_r
                w_lo, w_hi = pb - fast_l, pb + fast_r + 1
                if highs[pb] == max(highs[w_lo:w_hi]) and highs[pb] > highs[pb - 1]:
                    p1_v = max((x for x in p1_h[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    p2_v = max((x for x in p2_h[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    p3_v = max((x for x in p3_h[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    piv_q.append(_PivCand(True, pb, highs[pb], p1_v, p2_v, p3_v, chart_tag, 50, safe_atr5 * 0.75))
                if lows[pb] == min(lows[w_lo:w_hi]) and lows[pb] < lows[pb - 1]:
                    p1_v = min((x for x in p1_l[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    p2_v = min((x for x in p2_l[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    p3_v = min((x for x in p3_l[max(0, pb - 1) : min(n, pb + 2)] if x is not None), default=None)
                    piv_q.append(_PivCand(False, pb, lows[pb], p1_v, p2_v, p3_v, chart_tag, 50, safe_atr5 * 0.75))

            # Skyline isolated external liquidity
            if tf_min <= 15 and i >= sky_l + sky_r:
                sb = i - sky_r
                min_sky_prom = max(safe_atr * 2.8, vis_span * 0.14)
                win_h = highs[sb - sky_l : i + 1]
                win_l = lows[sb - sky_l : i + 1]
                if highs[sb] == max(win_h):
                    lo_aft = min(lows[sb : i + 1])
                    lo_win = min(win_l)
                    if (highs[sb] - lo_aft) >= min_sky_prom * 0.85 and (highs[sb] - lo_win) >= min_sky_prom:
                        _push_pool(highs[sb], sb, True, "显性外部买方流动性 (Skyline BSL)", "BSL", day_idx, 2, 280)
                if lows[sb] == min(win_l):
                    hi_aft = max(highs[sb : i + 1])
                    hi_win = max(win_h)
                    if (hi_aft - lows[sb]) >= min_sky_prom * 0.85 and (hi_win - lows[sb]) >= min_sky_prom:
                        _push_pool(lows[sb], sb, False, "显性外部卖方流动性 (Skyline SSL)", "SSL", day_idx, 2, 280)

            # ---- 4. Zone Lifecycle (LTF disp FVG, 09:30 1st FVG, Wick-Fill Shrink, iFVG) ----
            f931_d = 0
            f_ifvg_d = 0
            if cfg.show_ltf_disp_fvg and tf_min <= 3 and i >= 2:
                mb1 = abs(closes[i - 1] - opens[i - 1])
                mr1 = max(highs[i - 1] - lows[i - 1], mt)
                if mb1 >= 0.42 * mr1 and mr1 >= safe_atr * 0.85:
                    l_up = (l - highs[i - 2]) >= safe_atr * 0.20
                    l_dn = not l_up and (lows[i - 2] - h) >= safe_atr * 0.20
                    if l_up:
                        _push_zone(l, highs[i - 2], 1, i - 2, i, chart_tag, 0, day_idx)
                    elif l_dn:
                        _push_zone(lows[i - 2], h, -1, i - 2, i, chart_tag, 0, day_idx)

            min_1st_gap = max(mt2, safe_atr * 0.12)
            if (
                cfg.show_first_930
                and not done_930
                and tf_min <= 5
                and o93_b >= 0
                and i >= o93_b + 2
                and ny_hm >= 570
                and et_info[i - 2][2] >= 570
                and ny_hm <= 620
            ):
                f_up = (l - highs[i - 2]) >= min_1st_gap
                f_dn = not f_up and (lows[i - 2] - h) >= min_1st_gap
                if f_up:
                    done_930 = True
                    _push_zone(l, highs[i - 2], 1, i - 2, i, chart_tag, 1, day_idx)
                elif f_dn:
                    done_930 = True
                    _push_zone(lows[i - 2], h, -1, i - 2, i, chart_tag, 1, day_idx)

            for z in zones:
                if z.st < 2 and (z.kind == 1 or z.st == 1) and z.dayId < day_idx:
                    z.st = 2
                if z.st < 2 and i > z.crB and i > z.lB + 2:
                    if z.kind != 1:
                        if z.st == 0 and not z.filled:
                            min_rem = max(mt * 4.0, (z.oT - z.oB) * 0.22)
                            if z.dir == 1:
                                if l < z.uT:
                                    z.uT = max(z.oB, l)
                                if l <= z.oB + mt2 or (z.uT - z.uB) <= min_rem:
                                    z.uT, z.filled, z.fillB = z.oB, True, i
                            else:
                                if h > z.uB:
                                    z.uB = min(z.oT, h)
                                if h >= z.oT - mt2 or (z.uT - z.uB) <= min_rem:
                                    z.uB, z.filled, z.fillB = z.oT, True, i
                        elif z.st == 1 and i > z.iB:
                            eff_d = -z.dir
                            min_core = max(mt * 4.0, (z.oT - z.oB) * 0.35)
                            if eff_d == 1 and body_lo < z.uT and body_hi >= z.uT:
                                z.uT = max(z.oB + min_core, body_lo)
                            elif eff_d == -1 and body_hi > z.uB and body_lo <= z.uB:
                                z.uB = min(z.oT - min_core, body_hi)

                    if z.st == 0:
                        is_bull = z.dir == 1
                        z_rk = tf_rank(z.tf)
                        if (z.kind == 1 or z_rk >= 100) and ((l <= z.oT and c >= z.oB) if is_bull else (h >= z.oB and c <= z.oT)):
                            if is_bull and l <= (z.oT - 0.35 * (z.oT - z.oB)):
                                bull_ce_b = i
                            elif not is_bull and h >= (z.oB + 0.35 * (z.oT - z.oB)):
                                bear_ce_b = i
                        brk = (c < z.oB - mt2) if is_bull else (c > z.oT + mt2)
                        if brk:
                            max_ifvg_age = 300 if tf_min <= 1 else 120
                            is_today_z = z.dayId == day_idx
                            qual_ltf = (100 <= z_rk <= 300) or (z.tf == chart_tag and (z.oT - z.oB) >= safe_atr * 0.24)
                            allow_ifvg = is_today_z and (
                                (z.kind == 1 and cfg.show_first_930)
                                or (cfg.show_htf_ifvg and z.kind == 0 and qual_ltf and (i - z.lB) <= max_ifvg_age)
                            )
                            if allow_ifvg:
                                z.st, z.iB, z.uT, z.uB, z.filled = 1, i, z.oT, z.oB, False
                                flip_d = -z.dir
                                if z.kind == 1:
                                    f931_d = flip_d
                                else:
                                    f_ifvg_d = flip_d
                            else:
                                z.st = 2
                    elif z.st == 1 and i > z.iB:
                        eff_bull = (-z.dir) == 1
                        rev_brk = (c < z.oB - mt2) if eff_bull else (c > z.oT + mt2)
                        if rev_brk:
                            z.st = 2
            zones = [z for z in zones if z.st < 2]

            # ---- 5. AMT Compact Balance Box & Judas Trap ----
            mtf_range_sig_dir = 0
            active_rng_liq_top: float | None = None
            active_rng_liq_bot: float | None = None
            last_consol_mid: float | None = None
            has_live_box = False
            last_done_b = 0
            for cr in consols:
                if cr.st != 0 and cr.eB > last_done_b:
                    last_done_b = cr.eB
                if cr.st == 0 and i > cr.eB:
                    box_h = max(cr.wT - cr.wB, mt)
                    max_poke = max(box_h * 0.95, safe_atr * 1.45)
                    disp_pad = max(safe_atr * 0.40, box_h * 0.28)
                    prev_c = closes[i - 1]
                    acc_up = (
                        (c > cr.wT + safe_atr * 0.15 and prev_c > cr.wT + mt2)
                        or (c > cr.wT + disp_pad and (c - o) >= safe_atr * 0.35)
                        or (c > cr.wT and h > cr.wT + max_poke)
                    )
                    acc_dn = not acc_up and (
                        (c < cr.wB - safe_atr * 0.15 and prev_c < cr.wB - mt2)
                        or (c < cr.wB - disp_pad and (o - c) >= safe_atr * 0.35)
                        or (c < cr.wB and l < cr.wB - max_poke)
                    )
                    if acc_up or acc_dn:
                        b_dir = 1 if acc_up else -1
                        is_j = (b_dir == 1 and cr.swLP is not None) or (b_dir == -1 and cr.swHP is not None)
                        cr.st = b_dir * 2 if is_j else b_dir
                        cr.eB = i
                        cr.brkB = i
                        last_done_b = i
                        if is_j or (c - o) * float(b_dir) >= safe_atr * 0.32:
                            mtf_range_sig_dir = b_dir
                            last_consol_mid = (cr.swLP if b_dir == 1 else cr.swHP) if is_j else cr.poc
                    else:
                        if h > cr.wT + safe_atr * 0.14 and (cr.swHP is None or h >= cr.swHP):
                            cr.swHB, cr.swHP = i, h
                        if l < cr.wB - safe_atr * 0.14 and (cr.swLP is None or l <= cr.swLP):
                            cr.swLB, cr.swLP = i, l
                        if cr.swHP is not None and (i - cr.swHB) <= 5 and c < cr.poc and (o - c) >= safe_atr * 0.30 and cr.trapD != -1:
                            cr.trapD, mtf_range_sig_dir, last_consol_mid = -1, -1, cr.swHP
                        if cr.swLP is not None and (i - cr.swLB) <= 5 and c > cr.poc and (c - o) >= safe_atr * 0.30 and cr.trapD != 1:
                            cr.trapD, mtf_range_sig_dir, last_consol_mid = 1, 1, cr.swLP
                        cr.eB = i
                        has_live_box = True
                        active_rng_liq_top = cr.wT if cr.swHP is None else None
                        active_rng_liq_bot = cr.wB if cr.swLP is None else None

            if cfg.show_mtf_range and not has_live_box and tf_min <= 30 and i > 35:
                win_lens = (26, 20, 14, 10) if tf_min <= 5 else (16, 12, 8)
                for wl in win_lens:
                    ok_b, sb_b, vah_b, val_b, s_hb, s_hp, s_lb, s_lp = _eval_amt_balance(i, wl, last_done_b + 4, safe_atr, slow_atr, vis_span)
                    if ok_b:
                        consols.append(_ConsolRec(sb_b, i, -999, vah_b, val_b, 0.5 * (vah_b + val_b), 0, day_idx, s_hb, s_hp, s_lb, s_lp, 0))
                        if len(consols) > 20:
                            consols.pop(0)
                        active_rng_liq_top = vah_b if s_hp is None else None
                        active_rng_liq_bot = val_b if s_lp is None else None
                        break

            # ---- 6. Quarter SSMT ----
            new_qt_6h = i > 0 and (new_day or qt_daily_q != prev_qt_daily)
            new_qt_m90 = i > 0 and (new_qt_6h or qt_m90_q != prev_qt_m90)
            new_qt_micro = i > 0 and (new_qt_m90 or qt_micro_q != prev_qt_micro)
            prev_qt_daily, prev_qt_m90, prev_qt_micro = qt_daily_q, qt_m90_q, qt_micro_q
            if new_qt_6h:
                tso_p = None
            if new_qt_m90:
                t90_p = None
                if qt_m90_q == 2:
                    tso_p = o
            if new_qt_micro and qt_micro_q == 2:
                t90_p = o

            def _step_qt(qs: _QtSlot, is_new_q: bool, seq_s: str) -> None:
                if new_day:
                    qs.pH0 = qs.pL0 = None
                if is_new_q or qs.cH0 is None:
                    if is_new_q:
                        qs.pH0, qs.pHB0, qs.pL0, qs.pLB0 = qs.cH0, qs.cHB0, qs.cL0, qs.cLB0
                        qs.pH1, qs.pL1, qs.pH2, qs.pL2, qs.pH3, qs.pL3 = qs.cH1, qs.cL1, qs.cH2, qs.cL2, qs.cH3, qs.cL3
                        qs.pSeq = qs.cSeq
                    qs.cH0, qs.cHB0, qs.cL0, qs.cLB0 = h, i, l, i
                    qs.cH1, qs.cL1, qs.cH2, qs.cL2, qs.cH3, qs.cL3 = p1_h[i], p1_l[i], p2_h[i], p2_l[i], p3_h[i], p3_l[i]
                    qs.cSeq = seq_s
                else:
                    if h >= qs.cH0:
                        qs.cH0, qs.cHB0 = h, i
                    if qs.cL0 is None or l <= qs.cL0:
                        qs.cL0, qs.cLB0 = l, i
                    qs.cH1, qs.cL1 = _opt_max(qs.cH1, p1_h[i]), _opt_min(qs.cL1, p1_l[i])
                    qs.cH2, qs.cL2 = _opt_max(qs.cH2, p2_h[i]), _opt_min(qs.cL2, p2_l[i])
                    qs.cH3, qs.cL3 = _opt_max(qs.cH3, p3_h[i]), _opt_min(qs.cL3, p3_l[i])

            _step_qt(q90, new_qt_m90, f"{qt_daily_q}-{qt_m90_q}")
            _step_qt(qmc, new_qt_micro, qt_seq_code)

            if cfg.enable_qt_ssmt and ok_p1_any:
                def _eval_qt(qs: _QtSlot, is_hi: bool) -> str:
                    p0 = qs.pH0 if is_hi else qs.pL0
                    c0 = qs.cH0 if is_hi else qs.cL0
                    if p0 is None or c0 is None:
                        return ""
                    return _peers_div(
                        is_hi, p0, c0,
                        qs.pH1 if is_hi else qs.pL1, qs.cH1 if is_hi else qs.cL1,
                        qs.pH2 if is_hi else qs.pL2, qs.cH2 if is_hi else qs.cL2,
                        qs.pH3 if is_hi else qs.pL3, qs.cH3 if is_hi else qs.cL3,
                    )
                m90_b = _eval_qt(q90, True) if tf_min <= 15 else ""
                m90_l = _eval_qt(q90, False) if tf_min <= 15 else ""
                mic_b = _eval_qt(qmc, True) if tf_min <= 5 else ""
                mic_l = _eval_qt(qmc, False) if tf_min <= 5 else ""
                abv_to = sum(1 for lv in (d00 if qt_daily_q >= 2 else None, tso_p, t90_p) if lv is not None and c > lv)
                blw_to = sum(1 for lv in (d00 if qt_daily_q >= 2 else None, tso_p, t90_p) if lv is not None and c < lv)
                pass_qt_bear = bool((m90_b and mic_b) or ((m90_b or mic_b) and abv_to >= cfg.qt_min_to_cnt))
                pass_qt_bull = bool((m90_l and mic_l) or ((m90_l or mic_l) and blw_to >= cfg.qt_min_to_cnt))
                if pass_qt_bear:
                    qt_bear_b = i
                if pass_qt_bull:
                    qt_bull_b = i
                for is_h, active_side, u90_s, mc_s in ((True, pass_qt_bear, m90_b, mic_b), (False, pass_qt_bull, m90_l, mic_l)):
                    if active_side:
                        u90 = bool(u90_s)
                        qs = q90 if u90 else qmc
                        qb1 = qs.pHB0 if is_h else qs.pLB0
                        qb2 = qs.cHB0 if is_h else qs.cLB0
                        qy1 = qs.pH0 if is_h else qs.pL0
                        qy2 = qs.cH0 if is_h else qs.cL0
                        if qb1 > 0 and qb2 > qb1 and qy1 is not None and qy2 is not None and abs(qy2 - qy1) <= safe_atr15 * 1.45:
                            prs = u90_s if u90 else mc_s
                            q_key = f"{'B_' if is_h else 'L_'}{day_idx}_{qs.cSeq if u90 else qt_seq_code}"
                            l_txt = f"{prs}·{'m90' if u90 else 'μQ'}"
                            t_txt = f"SSMT {qt_seq_code} : {prs}"
                            found = -1
                            for k in range(len(qt_ssmts) - 1, max(-1, len(qt_ssmts) - 13), -1):
                                if qt_ssmts[k].key == q_key:
                                    found = k
                                    break
                            if found >= 0:
                                qr = qt_ssmts[found]
                                qr.b2, qr.p2, qr.txt, qr.tip, qr.alive = qb2, qy2, l_txt, t_txt, True
                            else:
                                qt_ssmts.append(_QtSsmtRec(qb1, qy1, qb2, qy2, is_h, l_txt, t_txt, q_key, True))
                                if len(qt_ssmts) > 30:
                                    qt_ssmts.pop(0)
            for qr in qt_ssmts:
                if qr.alive and i > qr.b2:
                    if (qr.isHi and body_hi > max(qr.p1, qr.p2) + mt2) or (not qr.isHi and body_lo < min(qr.p1, qr.p2) - mt2):
                        qr.alive = False

            # ---- 7. Pivots -> R/EQH·L & Cross-Market SMT ----
            for pv in pivots:
                if not pv.sw and i > pv.b + 3 and ((h > pv.p + mt) if pv.isHi else (l < pv.p - mt)):
                    pv.sw = True
                    rec = (c < pv.p and l <= pv.p) if pv.isHi else (c > pv.p and h >= pv.p)
                    if rec and (pv.rk >= (100 if tf_min < 5 else 200) or (tf_min == 1 and pv.rk >= 50 and (i - pv.b) >= 12)):
                        any_hi_now = any_hi_now or pv.isHi
                        maj_hi_now = maj_hi_now or pv.isHi
                        any_lo_now = any_lo_now or (not pv.isHi)
                        maj_lo_now = maj_lo_now or (not pv.isHi)
                        _register_sweep(pv.b, i, pv.p, h if pv.isHi else l, pv.isHi, 3 if pv.rk >= 300 else 1, pv.tf, f"{pv.tf} {'Swing H' if pv.isHi else 'Swing L'}", l, h)

            for eq in eq_pools:
                if not eq.sw and i > eq.b2 + 1:
                    ref_p = max(eq.p1, eq.p2) if eq.isHi else min(eq.p1, eq.p2)
                    body_brk = (body_hi > ref_p + mt2) if eq.isHi else (body_lo < ref_p - mt2)
                    wick_sw = (h > ref_p + mt2 and c < ref_p) if eq.isHi else (l < ref_p - mt2 and c > ref_p)
                    if wick_sw:
                        if eq.isHi:
                            any_hi_now = True
                        else:
                            any_lo_now = True
                        _register_sweep(eq.b1, i, ref_p, h if eq.isHi else l, eq.isHi, 2 if eq.rk >= 200 else 1, eq.tag, eq.tag, l, h)
                        eq.sw = True
                    elif body_brk:
                        eq.sw = True

            for sm in smts:
                if sm.alive and i > sm.b2:
                    if (sm.isHi and body_hi > max(sm.p1, sm.p2) + mt2) or (not sm.isHi and body_lo < min(sm.p1, sm.p2) - mt2):
                        sm.alive = False

            lo12_now = min(lows[max(0, i - 11) : i + 1])
            hi12_now = max(highs[max(0, i - 11) : i + 1])
            for pc in piv_q:
                exists = False
                for k in range(len(pivots) - 1, max(-1, len(pivots) - 33), -1):
                    pr = pivots[k]
                    if pr.isHi == pc.isHi and pr.rk == pc.rk and abs(pr.b - pc.b) <= 2:
                        exists = True
                        break
                if exists:
                    continue
                body_pierced = False
                wick_pierced = False
                age = i - pc.b
                for off in range(0, min(age, 20)):
                    idx_o = i - off
                    bho, blo = max(opens[idx_o], closes[idx_o]), min(opens[idx_o], closes[idx_o])
                    if (pc.isHi and highs[idx_o] > pc.p + mt2) or (not pc.isHi and lows[idx_o] < pc.p - mt2):
                        wick_pierced = True
                    if (pc.isHi and bho > pc.p + mt2) or (not pc.isHi and blo < pc.p - mt2):
                        body_pierced = True
                        break
                linked_eq = False
                smt_spokes = 0
                last_spk_b = -999
                min_span = 6 if pc.rk >= 300 else 5
                max_span = 2800 if pc.rk >= 400 else (1600 if pc.rk >= 200 else (480 if pc.rk >= 100 else 210))
                eq_max_sp = max_span if pc.rk >= 200 else (240 if pc.rk >= 100 else 95)
                ltf_prom_ok = pc.rk >= 100 or ((pc.p - lo12_now >= safe_atr * 1.25) if pc.isHi else (hi12_now - pc.p >= safe_atr * 1.25))

                if not body_pierced and pivots:
                    for k in range(len(pivots) - 1, -1, -1):
                        pr = pivots[k]
                        if pr.isHi == pc.isHi and pr.rk == pc.rk:
                            span = pc.b - pr.b
                            if min_span <= span <= max_span:
                                y_diff = abs(pc.p - pr.p)
                                if (
                                    span <= eq_max_sp
                                    and not wick_pierced
                                    and cfg.show_eq_hl
                                    and not linked_eq
                                    and y_diff <= pc.atrTf * cfg.req_tol_atr
                                    and _clean_wick_line(pc.isHi, pr.b, pr.p, pc.b, pc.p, mt2, True)
                                ):
                                    linked_eq = True
                                    is_ex = y_diff <= pc.atrTf * (cfg.req_tol_atr * 0.40)
                                    c_tg = ("EQH" if is_ex else "REQH") if pc.isHi else ("EQL" if is_ex else "REQL")
                                    tag_eq = f"{pc.tf} {c_tg}" if pc.rk >= 100 else c_tg
                                    eq_pools.append(_EqRec(pr.b, pr.p, pc.b, pc.p, pc.isHi, tag_eq, pc.rk, False))
                                    if pc.isHi:
                                        eq_hi = 0.5 * (pr.p + pc.p)
                                    else:
                                        eq_lo = 0.5 * (pr.p + pc.p)
                                    if len(eq_pools) > 120:
                                        eq_pools.pop(0)
                                is_sweep_smt = (pc.p >= pr.p - mt2) if pc.isHi else (pc.p <= pr.p + mt2)
                                max_smt_y = pc.atrTf * (cfg.smt_max_slope_atr if is_sweep_smt else 0.65)
                                max_smt_sp = max_span if is_sweep_smt else (600 if pc.rk >= 200 else (140 if pc.rk >= 100 else 50))
                                spk_cap = 2 if (is_sweep_smt and pc.rk >= 100) else 1
                                spk_sep_ok = last_spk_b < 0 or (last_spk_b - pr.b) >= max(18, int(span * 0.35))
                                if (
                                    cfg.enable_quad_smt
                                    and ok_p1_any
                                    and ltf_prom_ok
                                    and span <= max_smt_sp
                                    and spk_sep_ok
                                    and smt_spokes < spk_cap
                                    and y_diff <= max_smt_y
                                    and _clean_wick_line(pc.isHi, pr.b, pr.p, pc.b, pc.p, mt2, True)
                                ):
                                    dv = _peers_div(pc.isHi, pr.p, pc.p, pr.p1, pc.p1, pr.p2, pc.p2, pr.p3, pc.p3)
                                    if dv:
                                        smt_spokes += 1
                                        last_spk_b = pr.b
                                        if pc.isHi:
                                            smt_bear_b = i
                                        else:
                                            smt_bull_b = i
                                        smts.append(_SmtRec(pr.b, pr.p, pc.b, pc.p, pc.isHi, dv, pc.tf, pc.rk, True))
                                        if len(smts) > 120:
                                            smts.pop(0)
                            if linked_eq and smt_spokes >= 2:
                                break
                pivots.append(_PivRec(pc.b, pc.p, pc.isHi, pc.rk, pc.tf, wick_pierced, pc.p1, pc.p2, pc.p3))
                if len(pivots) > 340:
                    pivots.pop(0)

            if maj_hi_now:
                maj_hi_b = i
            if maj_lo_now:
                maj_lo_b = i
            if any_hi_now:
                real_sw_hi_b = i
            if any_lo_now:
                real_sw_lo_b = i
            if any_hi_now or (i - smt_bear_b) <= 3 or (i - any_hi_b <= 12 and sw_peak is not None):
                sw_peak = max(sw_peak, h) if (i - any_hi_b <= 12 and sw_peak is not None) else h
                if any_hi_now or (i - smt_bear_b) <= 3:
                    any_hi_b = i
            if any_lo_now or (i - smt_bull_b) <= 3 or (i - any_lo_b <= 12 and sw_trgh is not None):
                sw_trgh = min(sw_trgh, l) if (i - any_lo_b <= 12 and sw_trgh is not None) else l
                if any_lo_now or (i - smt_bull_b) <= 3:
                    any_lo_b = i

            # ---- 8. Progressive LTF -> HTF CISD Engine ----
            same_peak_tol = max(mt * 8.0, safe_atr * 0.42)
            wave_trig_d = 0
            best_trig_rk = -1
            for w_idx, w in enumerate(c_waves):
                act_w = cfg.enable_cisd and (
                    True if w_idx == 0 else
                    (tf_min == 1 if w_idx == 1 else
                     (tf_min < 5 if w_idx <= 3 else
                      (tf_min < 15 if w_idx == 4 else
                       (tf_min < 60 if w_idx == 5 else (5 <= tf_min < 240)))))
                )
                if not act_w:
                    continue
                bnd_w = (
                    True if w_idx == 0 else
                    (chg2 if w_idx == 1 else
                     (chg3 if w_idx == 2 else
                      (chg5 if w_idx == 3 else
                       (chg15 if w_idx == 4 else
                        (chg60 if w_idx == 5 else chg240)))))
                )
                if w.curO is None:
                    w.curO, w.curH, w.curL, w.opB, w.hiB, w.loB = o, h, l, i, i, i
                    w.bullO, w.bullOB, w.bullPk, w.bullPkB = o, i, h, i
                    w.bearO, w.bearOB, w.bearTr, w.bearTrB = o, i, l, i
                if bnd_w:
                    use_prev = (not w.isLtf) and w.opB < i
                    c_o = w.curO if use_prev else o
                    c_h = w.curH if use_prev else h
                    c_l = w.curL if use_prev else l
                    c_c = closes[i - 1] if use_prev else c
                    b_op = w.opB if use_prev else i
                    b_hi = w.hiB if use_prev else i
                    b_lo = w.loB if use_prev else i
                    brk_now = (i - 1) if use_prev else i
                    base_sw = (
                        safe_atr * (1.15 + 0.20 * float(w_idx)) if w_idx <= 2 else
                        (safe_atr5 * 0.85 if w_idx == 3 else
                         (safe_atr15 * 0.78 if w_idx == 4 else
                          (safe_atr60 * 0.72 if w_idx == 5 else safe_atr240 * 0.68)))
                    )
                    rng = max(c_h - c_l, mt)
                    body = abs(c_c - c_o)
                    min_sw = base_sw * cfg.cisd_min_swing_r
                    f_dir = 0
                    f_orig_b = 0
                    f_price = 0.0
                    f_ext_b = 0
                    f_ext_p = 0.0

                    if w.cBO is not None:
                        if c_h >= w.cBPk:
                            w.cBPk, w.cBPkB = c_h, b_hi
                        if (not w.bullArm) or w.cBPk >= w.bullPk or (w.cBPk - w.cBO) >= min_sw:
                            w.bullO, w.bullOB, w.bullPk, w.bullPkB, w.bullArm, w.cBO = w.cBO, w.cBOB, w.cBPk, w.cBPkB, True, None
                    if w.cSO is not None:
                        if c_l <= w.cSTr:
                            w.cSTr, w.cSTrB = c_l, b_lo
                        if (not w.bearArm) or w.cSTr <= w.bearTr or (w.cSO - w.cSTr) >= min_sw:
                            w.bearO, w.bearOB, w.bearTr, w.bearTrB, w.bearArm, w.cSO = w.cSO, w.cSOB, w.cSTr, w.cSTrB, True, None

                    if w.bullArm and c_c < w.bullO and c_c < c_o and brk_now > w.bullOB and (w.bullPk - w.bullO) >= min_sw:
                        f_dir, f_orig_b, f_price, f_ext_b, f_ext_p = -1, w.bullOB, w.bullO, w.bullPkB, w.bullPk
                        w.bullArm, w.cBO, w.sDir = False, None, -1
                    if w.bearArm and c_c > w.bearO and c_c > c_o and brk_now > w.bearOB and (w.bearO - w.bearTr) >= min_sw:
                        f_dir, f_orig_b, f_price, f_ext_b, f_ext_p = 1, w.bearOB, w.bearO, w.bearTrB, w.bearTr
                        w.bearArm, w.cSO, w.sDir = False, None, 1

                    d_cur = w.sDir if ((body / rng) * 100.0 <= cfg.cisd_neutral_pct) else (1 if c_c > c_o else -1)
                    if d_cur == 1:
                        w.cSO = None
                        if w.sDir != 1 or not w.bullArm:
                            if w.bullArm and (w.bullPk - w.bullO) >= min_sw and c_h < w.bullPk and (c_h - c_o) < min_sw:
                                w.cBO, w.cBOB, w.cBPk, w.cBPkB = c_o, b_op, c_h, b_hi
                            else:
                                w.bullO, w.bullOB, w.bullPk, w.bullPkB, w.bullArm, w.cBO = c_o, b_op, c_h, b_hi, True, None
                        elif w.cBO is None:
                            if c_h >= w.bullPk:
                                w.bullPk, w.bullPkB = c_h, b_hi
                            if (c_h - w.bullO) >= min_sw * 2.8 and (c_h - c_o) >= min_sw * 1.10 and c_c > c_o:
                                w.bullO, w.bullOB = c_o, b_op
                    elif d_cur == -1:
                        w.cBO = None
                        if w.sDir != -1 or not w.bearArm:
                            if w.bearArm and (w.bearO - w.bearTr) >= min_sw and c_l > w.bearTr and (c_o - c_l) < min_sw:
                                w.cSO, w.cSOB, w.cSTr, w.cSTrB = c_o, b_op, c_l, b_lo
                            else:
                                w.bearO, w.bearOB, w.bearTr, w.bearTrB, w.bearArm, w.cSO = c_o, b_op, c_l, b_lo, True, None
                        elif w.cSO is None:
                            if c_l <= w.bearTr:
                                w.bearTr, w.bearTrB = c_l, b_lo
                            if (w.bearO - c_l) >= min_sw * 2.8 and (c_o - c_l) >= min_sw * 1.10 and c_c < c_o:
                                w.bearO, w.bearOB = c_o, b_op
                    if d_cur != 0:
                        w.sDir = d_cur

                    if not w.isLtf:
                        if w.opB < i:
                            w.curO, w.curH, w.curL, w.opB, w.hiB, w.loB = o, h, l, i, i, i
                        else:
                            w.opB = i + 1

                    if f_dir != 0:
                        _upsert_cisd(f_orig_b, brk_now, f_price, f_ext_b, f_ext_p, f_dir, w.rk, w.tag, same_peak_tol)
                        if w.rk >= 3:
                            if f_dir == 1:
                                last_htf_bull_cisd_b = i
                            else:
                                last_htf_bear_cisd_b = i
                        if w_idx <= 3 and w.rk >= best_trig_rk:
                            wave_trig_d, best_trig_rk = f_dir, w.rk
                else:
                    if w.opB > i:
                        w.curO, w.curH, w.curL, w.opB, w.hiB, w.loB = o, h, l, i, i, i
                    else:
                        if h >= w.curH:
                            w.curH, w.hiB = h, i
                        if l <= w.curL:
                            w.curL, w.loB = l, i
                    if h >= w.bullPk:
                        w.bullPk, w.bullPkB = h, i
                    if l <= w.bearTr:
                        w.bearTr, w.bearTrB = l, i
                    if w.cBO is not None and h >= w.cBPk:
                        w.cBPk, w.cBPkB = h, i
                    if w.cSO is not None and l <= w.cSTr:
                        w.cSTr, w.cSTrB = l, i

            for cr in cisds:
                if cr.alive and i > cr.bB:
                    deep_tol = max(safe_atr * 0.85, abs(cr.p - cr.exP) * 0.55)
                    violated = (l < cr.exP - mt2 or c < cr.p - deep_tol) if cr.dir == 1 else (h > cr.exP + mt2 or c > cr.p + deep_tol)
                    if violated:
                        cr.inv, cr.term, cr.eB = True, True, max(cr.bB + 2, i)
                        if not cfg.show_invalid_cisd:
                            cr.alive = False
                    elif not cr.term:
                        retested = i > cr.bB + 1 and ((l <= cr.p) if cr.dir == 1 else (h >= cr.p))
                        if retested or (i - cr.bB) >= cfg.cisd_max_ext:
                            cr.eB, cr.term = max(cr.bB + 2, i), True
                        else:
                            cr.eB = max(cr.bB + 2, i)

            # ---- 9. HTF Bias & Confluence Badges ----
            open_pos = (1 if c > o93 else -1) if o93 is not None else 0
            htf_bias_score = s15_struct + 2 * s60_struct + 2 * of15 + 2 * of60 + open_pos
            htf_bias = 1 if htf_bias_score >= 2 else (-1 if htf_bias_score <= -2 else 0)

            if cfg.show_conf_badges and i > 20:
                lo5_now = min(lows[max(0, i - 4) : i + 1])
                hi5_now = max(highs[max(0, i - 4) : i + 1])
                for d_eval in (-1, 1):
                    maj_sw = (i - (maj_lo_b if d_eval == 1 else maj_hi_b)) <= 6
                    c_smt = (i - (smt_bull_b if d_eval == 1 else smt_bear_b)) <= 8
                    c_ssmt = cfg.enable_qt_ssmt and (i - (qt_bull_b if d_eval == 1 else qt_bear_b)) <= 8
                    c_sync = live_open_tier == 2 or (570 <= ny_hm <= 610)
                    c_zone = (i - (bull_ce_b if d_eval == 1 else bear_ce_b)) <= 6 or f931_d == d_eval
                    htf_cisd_ok = (i - (last_htf_bull_cisd_b if d_eval == 1 else last_htf_bear_cisd_b)) <= 3 or f931_d == d_eval
                    score = sum(1 for flag in (maj_sw, c_smt, c_ssmt, c_sync, c_zone, htf_cisd_ok) if flag)
                    if score >= cfg.min_conf_score and maj_sw and (c_smt or c_ssmt or c_zone) and htf_cisd_ok:
                        anchor_p = lo5_now if d_eval == 1 else hi5_now
                        anchor_b = i
                        for lb in range(min(5, i + 1)):
                            if (d_eval == 1 and lows[i - lb] == anchor_p) or (d_eval == -1 and highs[i - lb] == anchor_p):
                                anchor_b = i - lb
                                break
                        glyph = "★" if score >= 4 else "◆"
                        tip = f"{'★ 多头共振' if d_eval == 1 else '★ 空头共振'} ({score}维)"
                        if confs and confs[-1].alive and confs[-1].dir == d_eval and (anchor_b - confs[-1].b) <= 40:
                            if score >= confs[-1].cnt:
                                confs[-1].b, confs[-1].p, confs[-1].cnt, confs[-1].txt, confs[-1].tip = anchor_b, anchor_p, score, glyph, tip
                        else:
                            confs.append(_ConfRec(anchor_b, anchor_p, d_eval, score, glyph, tip, True))
                            if len(confs) > 20:
                                confs.pop(0)
            for cf in confs:
                if cf.alive and i > cf.b + 1:
                    if (cf.dir == 1 and l < cf.p - mt2) or (cf.dir == -1 and h > cf.p + mt2):
                        cf.alive = False

            # ---- 10. Auto RR (Single Active Setup, Zero Residue) ----
            in_ny_core = 510 <= ny_hm <= 945
            in_ny_lunch = 705 < ny_hm < 795
            if rr_act and rr_sl is not None and rr_tp is not None:
                hit_sl = (rr_dir == 1 and l <= rr_sl) or (rr_dir == -1 and h >= rr_sl)
                hit_tp = (rr_dir == 1 and h >= rr_tp) or (rr_dir == -1 and l <= rr_tp)
                if hit_sl or hit_tp or (i - rr_start_b) >= cfg.rr_max_hold_bars:
                    rr_act = False

            trig_d = wave_trig_d if wave_trig_d != 0 else (f931_d if f931_d != 0 else (mtf_range_sig_dir if mtf_range_sig_dir != 0 else f_ifvg_d))
            q2_max_b = max(2, _sec_bars(1500.0))
            rr_q2_setup = (
                q1_dir != 0
                and not q1_brk
                and q1_open is not None
                and 2 <= (i - q1_end_b) <= q2_max_b
                and (q1_tier == 2 or q1_str)
                and ((q1_dir == 1 and lo12_now <= q1_open and c > q1_open) or (q1_dir == -1 and hi12_now >= q1_open and c < q1_open))
            )
            min_cd = 18 if tf_min <= 1 else 4
            if (
                cfg.enable_auto_rr
                and in_ny_core
                and trig_d != 0
                and not rr_act
                and (i - rr_last_fire_b) >= min_cd
                and not (cfg.climax_lock_on and q4_lock and q4_dir == trig_d)
            ):
                c_rng = max(h - l, mt)
                c_body = abs(c - o)
                htf_al = htf_bias == trig_d
                has_htf_cisd = (i - (last_htf_bull_cisd_b if trig_d == 1 else last_htf_bear_cisd_b)) <= 5
                has_smt = (i - (smt_bull_b if trig_d == 1 else smt_bear_b)) <= 16
                is_q2 = (not in_ny_lunch or q1_tier == 2) and rr_q2_setup and q1_dir == trig_d and htf_al and c_body >= 0.40 * c_rng
                is_consol_brk = not in_ny_lunch and mtf_range_sig_dir == trig_d and htf_al
                is_first_930 = f931_d == trig_d and (htf_al or has_smt)
                has_deep_poi = (i - (bull_ce_b if trig_d == 1 else bear_ce_b)) <= 10 or (i - (real_sw_lo_b if trig_d == 1 else real_sw_hi_b)) <= 8
                mean_ok = cur_ema15 is None or abs(c - cur_ema15) <= 1.28 * safe_atr15
                is_trend_fvg = not in_ny_lunch and htf_al and mean_ok and has_deep_poi and has_htf_cisd and c_body >= 0.40 * c_rng
                is_maj_rev = ((i - (maj_lo_b if trig_d == 1 else maj_hi_b)) <= 16) and has_smt and has_htf_cisd and c_body >= 0.38 * c_rng
                if (not cfg.strict_htf_gate) or is_q2 or is_consol_brk or is_first_930 or is_trend_fvg or is_maj_rev:
                    if is_q2 and q1_pin is not None:
                        raw_ext = q1_pin
                    elif is_consol_brk and last_consol_mid is not None:
                        raw_ext = last_consol_mid
                    else:
                        raw_ext = min(lo12_now, sw_trgh if sw_trgh is not None else l) if trig_d == 1 else max(hi12_now, sw_peak if sw_peak is not None else h)
                    stop_a = (raw_ext - safe_atr * 0.40) if trig_d == 1 else (raw_ext + safe_atr * 0.40)
                    rk_pts = abs(c - stop_a)
                    if safe_atr * 0.75 <= rk_pts <= safe_atr15 * 1.45:
                        max_d = min(cfg.max_rr_target * rk_pts, 2.80 * safe_atr15)
                        min_d = cfg.min_rr_target * rk_pts
                        cands: list[tuple[float | None, str]] = [
                            (q1_tgt if is_q2 else None, "Q1极值"),
                            (active_rng_liq_top if trig_d == 1 else active_rng_liq_bot, "箱体BSL" if trig_d == 1 else "箱体SSL"),
                            (eq_hi if trig_d == 1 else eq_lo, "R/EQH" if trig_d == 1 else "R/EQL"),
                            (rel15_h if trig_d == 1 else rel15_l, "15mH" if trig_d == 1 else "15mL"),
                            (pdh if trig_d == 1 else pdl, "PDH" if trig_d == 1 else "PDL"),
                        ]
                        best_d: float | None = None
                        best_t = "2.2R扩张"
                        for cp, c_nm in cands:
                            if cp is not None:
                                dist = (cp - c) * float(trig_d)
                                if min_d <= dist <= max_d and (best_d is None or dist < best_d):
                                    best_d, best_t = dist, c_nm
                        if best_d is None:
                            fb_d = min(2.20 * rk_pts, max_d)
                            if fb_d >= (cfg.min_rr_target - 0.05) * rk_pts:
                                best_d = fb_d
                        if best_d is not None:
                            rr_act, rr_dir, rr_start_b, rr_last_fire_b = True, trig_d, i, i
                            rr_ent, rr_sl, rr_tp = c, stop_a, c + float(trig_d) * best_d
                            rr_mod = (
                                ("4H同开回踩O" if q1_tier == 2 else "1H同开回踩O") if is_q2 else
                                ("09:30·1st·iFVG" if is_first_930 else
                                 ("AMT箱体突破/诱反" if is_consol_brk else
                                  ("Sweep+SMT反转" if is_maj_rev else "HTF顺势回踩")))
                            )
                            rr_dol = best_t

            # ---- 11. ICT Macro Time Windows (All 11 ET windows, tf_min <= 15) ----
            if cfg.show_macro_boxes and tf_min <= 15:
                m_code = _macro_code(ny_hm)
                cur_mac_lbl = f"Macro {m_code}" if m_code else ""
                if cur_mac_lbl and cur_mac_lbl != prev_mac_lbl:
                    macros.append(_MacroRec(i, i, h, l, cur_mac_lbl))
                    if len(macros) > 20:
                        macros.pop(0)
                elif cur_mac_lbl and macros:
                    lm = macros[-1]
                    lm.b2 = i
                    lm.hi = max(lm.hi, h)
                    lm.lo = min(lm.lo, l)
                prev_mac_lbl = cur_mac_lbl

        # -------------------------------------------------------------------
        # Final Serialization & Fusion / Deduplication Pass (at last bar)
        # -------------------------------------------------------------------
        last_i = n - 1
        last_close = closes[last_i]
        last_high = highs[last_i]
        last_low = lows[last_i]
        last_body_hi = max(opens[last_i], last_close)
        last_body_lo = min(opens[last_i], last_close)
        last_atr = max(atr14[last_i], mt * 4.0)
        last_slow_atr = max(atr120[last_i], last_atr * 0.5)
        last_vis_start = max(0, n - vis_target)
        last_vis_span = max(max(highs[last_vis_start:]) - min(lows[last_vis_start:]), last_atr * 12.0)
        max_dist = max(max(highs) - min(lows), last_atr * 12.0) * 1.25

        def _near(y: float | None, band: float) -> bool:
            return y is not None and abs(y - last_close) <= band

        # 1) Fused Unfilled Zones (1D -> H4 -> H1 -> 09:30 1st -> M15 -> M5 -> LTF)
        fz_pool: list[_FusedZone] = []
        for t_rk in (500, 400, 300, 250, 200, 100, 60):
            for idx in range(len(zones) - 1, -1, -1):
                z = zones[idx]
                rk_z = 250 if z.kind == 1 else tf_rank(z.tf)
                if z.st >= 2 or rk_z != t_rk:
                    continue
                eff_dir = z.dir if z.st == 0 else -z.dir
                if (z.kind == 1 or z.st == 1) and z.dayId != day_idx:
                    continue
                valid_side = (last_close >= z.oB - mt2) if eff_dir == 1 else (last_close <= z.oT + mt2)
                is_filled = z.kind == 0 and z.st == 0 and z.filled
                if is_filled and not cfg.keep_filled_stop:
                    continue
                disp_t = z.oT if is_filled else z.uT
                disp_b = z.oB if is_filled else z.uB
                rem_span = disp_t - disp_b
                if not valid_side or rem_span <= mt2 or not _near(0.5 * (disp_t + disp_b), max_dist):
                    continue
                x1_z = z.iB if z.st == 1 else z.lB
                x2_z = z.fillB if is_filled else last_i
                sfx = " Filled" if is_filled else ((" iFVG+" if eff_dir == 1 else " iFVG-") if z.st == 1 else (" Imbalance" if rk_z == 500 else " FVG"))
                c_tag = ("★1st·iFVG✓" if z.st == 1 else "★09:30·1st") if z.kind == 1 else f"{z.tf}{' OB' if z.kind == 2 else (' BPR' if z.kind == 3 else sfx)}"

                merged = False
                if z.kind == 0 and z.st == 0 and not is_filled:
                    for fz in fz_pool:
                        if fz.kind == 0 and fz.st == 0 and not fz.filled and fz.dir == eff_dir:
                            inter = min(disp_t, fz.uT) - max(disp_b, fz.uB)
                            v_bridge = max(0.0, -inter)
                            comb_h = max(fz.uT, disp_t) - min(fz.uB, disp_b)
                            dt_edge = max(0, max(fz.x1F - x1_z, x1_z - fz.xMaxF))
                            win_lim = (14 if tf_min <= 1 else 8) if rk_z < 100 else (_sec_bars(1800.0) if rk_z == 100 else _sec_bars(5400.0))
                            raw_br = (last_slow_atr * 1.48) if rk_z < 100 else ((cur_atr5 * 1.45) if rk_z == 100 else (cur_atr15 * 0.85))
                            br_lim = min(raw_br, (rem_span + (fz.uT - fz.uB)) * 1.35)
                            ch_lim = (cur_atr15 * 1.35) if rk_z < 100 else (cur_atr60 * 1.15)
                            ov_hit = inter > 0 and (inter / rem_span) >= 0.16
                            leg_hit = cfg.fuse_ltf_fvg and dt_edge <= win_lim and v_bridge <= br_lim and comb_h <= ch_lim
                            if (fz.rk >= rk_z and rk_z <= 200 and (ov_hit or leg_hit)) or (fz.rk > rk_z and ov_hit):
                                if leg_hit or fz.rk == rk_z:
                                    fz.uT = max(fz.uT, disp_t)
                                    fz.uB = min(fz.uB, disp_b)
                                    fz.x1F = min(fz.x1F, x1_z)
                                    fz.xMaxF = max(fz.xMaxF, x1_z)
                                fz.fCnt += 1
                                if fz.rk <= 200 and fz.fCnt >= 2 and (fz.rk == rk_z or "·融" in fz.tag):
                                    span_now = fz.uT - fz.uB
                                    if rk_z < 100:
                                        fz.rk = max(fz.rk, 200 if (fz.fCnt >= 3 or span_now >= cur_atr5 * 0.85) else 100)
                                        fz.tag = "M15 FVG·融" if (fz.fCnt >= 3 or span_now >= cur_atr5 * 0.85) else "M5 FVG·融"
                                    elif rk_z == 100:
                                        fz.rk = max(fz.rk, 200)
                                        fz.tag = "H1 FVG·融" if fz.fCnt >= 3 else "M15 FVG·融"
                                    else:
                                        fz.rk = max(fz.rk, 300)
                                        fz.tag = "H1 FVG·融"
                                merged = True
                                break
                elif z.kind != 1:
                    for fz in fz_pool:
                        inter2 = min(disp_t, fz.uT) - max(disp_b, fz.uB)
                        if fz.dir == eff_dir and fz.st == z.st and fz.filled == is_filled and inter2 > 0 and (inter2 / rem_span) >= 0.55:
                            merged = True
                            break
                if not merged:
                    fz_pool.append(_FusedZone(disp_t, disp_b, eff_dir, z.st, x1_z, x1_z, x2_z, rk_z, z.kind, is_filled, 1, c_tag))

        zones_out = [
            {
                "t1": times[max(0, min(last_i, fz.x1F))],
                "t2": times[max(0, min(last_i, fz.x2F))],
                "extend_right": not fz.filled,
                "top": round(fz.uT, 4),
                "bottom": round(fz.uB, 4),
                "mid": round(0.5 * (fz.uT + fz.uB), 4),
                "dir": fz.dir,
                "state": fz.st,
                "kind": fz.kind,
                "rank": fz.rk,
                "filled": fz.filled,
                "fused_count": fz.fCnt,
                "tag": fz.tag,
            }
            for fz in fz_pool[:54]
        ]

        # 2) Progressive CISDs
        cisds_out: list[dict[str, Any]] = []
        drawn_cs: list[tuple[int, int, float]] = []
        for pass_htf in (True, False):
            for cr in reversed(cisds):
                if not cr.alive:
                    continue
                is_htf = cr.rk >= (5 if tf_min >= 5 else 4)
                if is_htf != pass_htf:
                    continue
                valid_ext = cfg.show_invalid_cisd or (
                    not cr.inv and ((last_low >= cr.exP - mt2) if cr.dir == 1 else (last_high <= cr.exP + mt2))
                )
                if not valid_ext or not _near(cr.p, max_dist):
                    continue
                dup_bars = 3 if is_htf else (7 if tf_min <= 1 else 3)
                if cfg.clean_mode and not cfg.show_invalid_cisd:
                    if any(d == cr.dir and abs(b - cr.bB) <= dup_bars and abs(p - cr.p) <= cur_atr5 * 0.65 for b, d, p in drawn_cs):
                        continue
                drawn_cs.append((cr.bB, cr.dir, cr.p))
                d_arr = "▲" if cr.dir == 1 else "▼"
                lbl = f"{cr.tag} CISD{' ✓' if cr.prom else ' ' + d_arr}" if is_htf else (f"{cr.tag} CISD {d_arr}" if cr.rk >= 2 else f"CISD {d_arr}")
                cisds_out.append(
                    {
                        "t1": times[max(0, min(last_i, cr.oB))],
                        "t2": times[max(0, min(last_i, cr.eB))],
                        "price": round(cr.p, 4),
                        "dir": cr.dir,
                        "rank": cr.rk,
                        "is_htf": is_htf,
                        "promoted": cr.prom,
                        "invalidated": cr.inv,
                        "tag": cr.tag,
                        "label": lbl,
                        "chain": cr.chain,
                    }
                )
                if len(cisds_out) >= 40:
                    break

        # 3) AMT Balance Boxes
        consols_out: list[dict[str, Any]] = []
        for cr in reversed(consols):
            if len(consols_out) >= 10:
                break
            same_day_done = cfg.keep_day_maj_rng and cr.dayId == day_idx
            keep_rg = (cr.st == 0) or same_day_done or (not cfg.clean_mode)
            if not keep_rg or (cr.eB - cr.sB) < 6 or not _near(cr.poc, max_dist):
                continue
            st_lbl = "横盘箱体" if cr.st == 0 else ("突破▲" if cr.st > 0 else "破位▼")
            trap_t: int | None = None
            trap_p: float | None = None
            trap_lbl = ""
            if cr.swHP is not None and (cr.st == -2 or (cr.st == 0 and cr.trapD == -1)) and cr.swHB >= cr.sB:
                trap_t, trap_p, trap_lbl = times[min(last_i, cr.swHB)], round(cr.swHP, 4), "诱多▼"
            elif cr.swLP is not None and (cr.st == 2 or (cr.st == 0 and cr.trapD == 1)) and cr.swLB >= cr.sB:
                trap_t, trap_p, trap_lbl = times[min(last_i, cr.swLB)], round(cr.swLP, 4), "诱空▲"
            consols_out.append(
                {
                    "t1": times[max(0, min(last_i, cr.sB))],
                    "t2": times[max(0, min(last_i, cr.eB))],
                    "extend_right": cr.st == 0,
                    "top": round(cr.wT, 4),
                    "bottom": round(cr.wB, 4),
                    "poc": round(cr.poc, 4),
                    "state": cr.st,
                    "label": st_lbl,
                    "trap_dir": cr.trapD if cr.trapD != 0 else (1 if cr.st == 2 else (-1 if cr.st == -2 else 0)),
                    "trap_t": trap_t,
                    "trap_price": trap_p,
                    "trap_label": trap_lbl,
                }
            )

        # 4) Skyline External Liquidity & Key Opens (with minSkyGap vertical dedup)
        liq_cands: list[_LiqCand] = []
        merge_tol = max(mt * 10.0, last_vis_span * 0.005)
        min_sky_gap = max(last_slow_atr * 2.50, last_vis_span * 0.048)

        def _push_liq(p_val: float | None, b_orig: int, tag: str, tip: str, is_hi: bool, is_maj: bool, is_bench: bool) -> None:
            if p_val is None or b_orig < 0 or not _near(p_val, max_dist):
                return
            for ec in liq_cands:
                dy = abs(ec.p - p_val)
                if dy <= merge_tol:
                    if tag not in ec.tip:
                        ec.tip += f" · {tag}"
                    ec.b = min(ec.b, b_orig)
                    ec.bench = ec.bench or is_bench
                    if is_maj and not ec.maj:
                        ec.maj = True
                        ec.tag = tag
                        ec.label = f"{tag} {_fmt_px(ec.p)}"
                    return
                if (not is_bench) and dy < min_sky_gap and ((p_val >= last_close) == (ec.p >= last_close)):
                    more_ext = (p_val > ec.p) if p_val >= last_close else (p_val < ec.p)
                    if (not ec.bench) and more_ext and (is_maj or not ec.maj):
                        ec.p, ec.b, ec.tag, ec.label, ec.tip, ec.maj = p_val, b_orig, tag, f"{tag} {_fmt_px(p_val)}", tip, is_maj
                    return
            liq_cands.append(_LiqCand(p_val, b_orig, tag, f"{tag} {_fmt_px(p_val)}", tip, is_hi, is_maj, is_bench))

        min_hod_sep = 10 if tf_min <= 1 else 3
        if cfg.show_pdr_sess and tf_min <= 15:
            if cur_cme_h is not None and cur_cme_h > last_high and (cur_cme_h - last_close) >= last_atr * 1.5 and (last_i - cur_cme_hb) >= min_hod_sep:
                _push_liq(cur_cme_h, cur_cme_hb, "HOD", "当日最高买方流动性 (HOD BSL)", True, True, True)
            if cur_cme_l is not None and cur_cme_l < last_low and (last_close - cur_cme_l) >= last_atr * 1.5 and (last_i - cur_cme_lb) >= min_hod_sep:
                _push_liq(cur_cme_l, cur_cme_lb, "LOD", "当日最低卖方流动性 (LOD SSL)", False, True, True)

        for tier_pass in (0, 1, 2):
            for pl in reversed(pools):
                if pl.sw or not ((pl.p > last_high) if pl.isHi else (pl.p < last_low)):
                    continue
                if tier_pass == 0 and pl.kind == 0 and cfg.show_pdr_sess:
                    _push_liq(pl.p, pl.b, pl.tag, "跨日未扫高低流动性", pl.isHi, True, True)
                elif tier_pass == 1 and pl.kind == 2 and pl.rk >= 300 and cfg.show_swing_liq:
                    _push_liq(pl.p, pl.b, pl.shortTag, pl.tag, pl.isHi, pl.rk >= 400, False)
                elif tier_pass == 2 and pl.kind == 2 and 200 <= pl.rk < 300 and cfg.show_swing_liq:
                    _push_liq(pl.p, pl.b, pl.shortTag, pl.tag, pl.isHi, False, False)

        if cfg.show_key_opens and tf_min <= 15:
            if o93 is not None and o93_b >= 0:
                _push_liq(o93, o93_b, "09:30", "当日 09:30 RTH 开盘价", o93 >= last_close, False, True)
            if d00 is not None and d00_b >= 0:
                _push_liq(d00, d00_b, "00:00", "当日 00:00 ET 开盘价", d00 >= last_close, False, True)

        liquidity_out = [
            {
                "t1": times[max(0, min(last_i, lc.b))],
                "price": round(lc.p, 4),
                "is_high": lc.isHi,
                "major": lc.maj,
                "bench": lc.bench,
                "tag": lc.tag,
                "label": lc.label,
                "tip": lc.tip,
            }
            for lc in liq_cands[:40]
        ]

        # 5) Sweep Lines
        sweeps_out = [
            {
                "t1": times[max(0, min(last_i, sr.b1))],
                "t2": times[max(0, min(last_i, sr.b2))],
                "price": round(sr.p, 4),
                "extreme": round(sr.extr, 4),
                "is_high": sr.isHi,
                "prio": sr.prio,
                "label": sr.txt,
                "tip": sr.tip,
            }
            for sr in reversed(sweeps)
            if sr.alive and sr.b2 >= sr.b1 + 3 and _near(sr.p, max_dist)
        ][:22]

        # 6) R/EQH·L
        eq_out: list[dict[str, Any]] = []
        seen_eq: list[tuple[int, int, bool]] = []
        same_pair_tol = max(4, _sec_bars(360.0))
        for eq in reversed(eq_pools):
            if eq.sw or eq.b2 < eq.b1 + 3 or not _near(eq.p2, max_dist):
                continue
            side_ok = (max(eq.p1, eq.p2) >= last_body_hi) if eq.isHi else (min(eq.p1, eq.p2) <= last_body_lo)
            if not side_ok:
                continue
            if any(h_ == eq.isHi and abs(eq.b1 - b1_) <= same_pair_tol and abs(eq.b2 - b2_) <= same_pair_tol for b1_, b2_, h_ in seen_eq):
                continue
            seen_eq.append((eq.b1, eq.b2, eq.isHi))
            eq_out.append(
                {
                    "t1": times[max(0, min(last_i, eq.b1))],
                    "p1": round(eq.p1, 4),
                    "t2": times[max(0, min(last_i, eq.b2))],
                    "p2": round(eq.p2, 4),
                    "is_high": eq.isHi,
                    "rank": eq.rk,
                    "tag": eq.tag,
                }
            )
            if len(eq_out) >= 28:
                break

        # 7) Cross-Market SMT & Quarter SSMT
        smts_out: list[dict[str, Any]] = []
        seen_sm: list[tuple[int, int, bool, int]] = []
        smt_tol_b = max(3, _sec_bars(960.0))
        for t_rk in (400, 300, 200, 100, 50):
            if cfg.clean_mode and tf_min >= 5 and t_rk < 100:
                continue
            for sm in reversed(smts):
                if len(smts_out) >= (12 if cfg.clean_mode else 22):
                    break
                if not sm.alive or sm.rk != t_rk or sm.b2 < sm.b1 + 4 or not _near(sm.p2, max_dist):
                    continue
                if any(
                    h_ == sm.isHi and (abs(sm.b1 - b1_) <= same_pair_tol or (abs(sm.b2 - b2_) <= smt_tol_b and rk_ > t_rk))
                    for b1_, b2_, h_, rk_ in seen_sm
                ):
                    continue
                seen_sm.append((sm.b1, sm.b2, sm.isHi, t_rk))
                smts_out.append(
                    {
                        "t1": times[max(0, min(last_i, sm.b1))],
                        "p1": round(sm.p1, 4),
                        "t2": times[max(0, min(last_i, sm.b2))],
                        "p2": round(sm.p2, 4),
                        "is_high": sm.isHi,
                        "rank": sm.rk,
                        "label": f"{sm.nm}·{sm.tf}",
                        "tip": f"SMT {sm.nm}·{sm.tf}",
                    }
                )

        qt_ssmts_out = [
            {
                "t1": times[max(0, min(last_i, qr.b1))],
                "p1": round(qr.p1, 4),
                "t2": times[max(0, min(last_i, qr.b2))],
                "p2": round(qr.p2, 4),
                "is_high": qr.isHi,
                "label": qr.txt,
                "tip": qr.tip,
            }
            for qr in reversed(qt_ssmts)
            if qr.alive and qr.b2 >= qr.b1 + 4 and _near(qr.p2, max_dist)
        ][: (3 if cfg.clean_mode else 8)]

        # 8) Macros
        macros_out = [
            {
                "t1": times[max(0, min(last_i, mc.b1))],
                "t2": times[max(0, min(last_i, mc.b2))],
                "top": round(mc.hi, 4),
                "bottom": round(mc.lo, 4),
                "label": mc.nm,
            }
            for mc in macros
            if mc.b2 >= mc.b1
        ][-12:]

        # 9) Confluence Badges
        confs_out = [
            {
                "t": times[max(0, min(last_i, cf.b))],
                "price": round(cf.p, 4),
                "dir": cf.dir,
                "score": cf.cnt,
                "label": cf.txt,
                "tip": cf.tip,
            }
            for cf in reversed(confs)
            if cf.alive and _near(cf.p, max_dist)
        ][: (4 if cfg.clean_mode else 12)]

        # 10) Right-Margin PO3 Mini-Candles (only TFs strictly higher than chart tf_min)
        po3_out: list[dict[str, Any]] = []
        if cfg.show_po3_gauge:
            for tr_item, lbl_p in ((tr15, "15m"), (tr60, "1H"), (tr240, "4H")):
                if tf_min < tr_item.tf_min and tr_item.initialized:
                    po3_out.append(
                        {
                            "tf": lbl_p,
                            "open": round(tr_item.curO, 4),
                            "high": round(tr_item.curH, 4),
                            "low": round(tr_item.curL, 4),
                            "close": round(last_close, 4),
                        }
                    )

        # 11) Auto RR
        auto_rr_out: dict[str, Any] | None = None
        if rr_act and rr_ent is not None and rr_sl is not None and rr_tp is not None:
            rk_now = abs(rr_ent - rr_sl)
            rr_val = abs(rr_tp - rr_ent) / rk_now if rk_now > mt else 0.0
            auto_rr_out = {
                "active": True,
                "dir": rr_dir,
                "t1": times[max(0, min(last_i, rr_start_b))],
                "entry": round(rr_ent, 4),
                "sl": round(rr_sl, 4),
                "tp": round(rr_tp, 4),
                "be": round(rr_ent + float(rr_dir) * 0.85 * rk_now, 4),
                "rr": round(rr_val, 2),
                "model": rr_mod,
                "dol": rr_dol,
            }

        last_hm = et_info[last_i][2]
        in_core_end = 510 <= last_hm <= 945
        in_lunch_end = 705 < last_hm < 795
        exec_win_txt = (
            "⚠️ Q4禁追锁" if q4_lock else
            ("★ Q2回踩O" if rr_q2_setup else
             ("○ 午间" if in_lunch_end else ("★ 核心窗" if in_core_end else "○ 观望")))
        )
        bias_txt = (
            f"▲ 多头 (+{htf_bias_score})" if htf_bias == 1 else
            (f"▼ 空头 ({htf_bias_score})" if htf_bias == -1 else f"◆ 震荡 ({htf_bias_score})")
        )

        return {
            "meta": {
                "ticker": ticker,
                "tf_min": tf_min,
                "tf_label": chart_tag,
                "bar_count": n,
                "last_bar_ts": times[last_i],
                "peers_used": peer_tags,
            },
            "hud": {
                "htf_bias": htf_bias,
                "htf_bias_score": htf_bias_score,
                "htf_bias_text": bias_txt,
                "exec_win": exec_win_txt,
                "q4_lock": q4_lock,
                "q2_setup": rr_q2_setup,
                "qt_seq": qt_seq_code,
                "open_tier": live_open_tier,
                "auto_rr_text": f"{'🟢 ' if rr_dir == 1 else '🔴 '}{rr_mod}" if auto_rr_out else "待命 · 净图运行",
            },
            "zones": zones_out,
            "cisds": cisds_out,
            "consols": consols_out,
            "liquidity": liquidity_out,
            "sweeps": sweeps_out,
            "eq_hl": eq_out,
            "smts": smts_out,
            "qt_ssmts": qt_ssmts_out,
            "macros": macros_out,
            "confs": confs_out,
            "po3": po3_out,
            "auto_rr": auto_rr_out,
        }
