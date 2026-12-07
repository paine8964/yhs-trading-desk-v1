"""Unit-safe Dealer/Standard GEX fusion, Wall Anti-Collapse Guard, and STRUCTURAL_SHIFT detector."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime
from zoneinfo import ZoneInfo

from core.engine.schemas import (
    ChainGeneration,
    DealerGexNode,
    DealerGexSnapshot,
    DealerHeatmapSnapshot,
    GexStructureState,
    OptionContract,
    SignalEvent,
    parse_utc_ts,
)
from core.options_math.bsm import MAX_IV, bsm_greeks, solve_forward_iv

ET_ZONE = ZoneInfo("America/New_York")
STRUCTURAL_SHIFT_MIN_PTS = 5.0


def _finite_float(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _norm_ticker(ticker: str) -> str:
    return ticker.strip().upper() if isinstance(ticker, str) else ""


def _norm_strike(strike: float) -> float:
    return round(float(strike), 4)


def _fmt_strike(strike: float | None) -> str:
    if strike is None:
        return "--"
    if abs(strike - round(strike)) < 1e-6:
        return str(int(round(strike)))
    return f"{strike:.2f}"


def _clone_state(state: GexStructureState | None) -> GexStructureState | None:
    if state is None:
        return None
    return GexStructureState(
        ticker=state.ticker,
        as_of_utc=state.as_of_utc,
        spot_usd=state.spot_usd,
        total_gex_usd=state.total_gex_usd,
        call_wall=state.call_wall,
        put_wall=state.put_wall,
        king_strike=state.king_strike,
        gamma_flip=state.gamma_flip,
        walls_repaired=state.walls_repaired,
        dealer_profile=dict(state.dealer_profile),
        standard_oi_profile=dict(state.standard_oi_profile),
        divergent_strikes=list(state.divergent_strikes),
        top_nodes=list(state.top_nodes),
    )


def _select_walls_from_profile(
    profile: dict[float, float], spot: float
) -> tuple[float | None, float | None]:
    call_candidates = [(k, v) for k, v in profile.items() if k >= spot and v > 0.0]
    call_wall = (
        max(call_candidates, key=lambda kv: (kv[1], -abs(kv[0] - spot), kv[0]))[0]
        if call_candidates
        else None
    )

    put_neg = [(k, v) for k, v in profile.items() if k <= spot and v < 0.0]
    if put_neg:
        put_wall = max(put_neg, key=lambda kv: (abs(kv[1]), -abs(kv[0] - spot), -kv[0]))[0]
    else:
        put_pos = [(k, v) for k, v in profile.items() if k <= spot and v > 0.0]
        put_wall = (
            max(put_pos, key=lambda kv: (kv[1], -abs(kv[0] - spot), -kv[0]))[0]
            if put_pos
            else None
        )

    return call_wall, put_wall


def _nearest_zero_crossing(profile: dict[float, float], spot: float) -> float | None:
    if len(profile) < 2:
        return None
    items = sorted(profile.items())
    crossings: list[float] = []
    for idx in range(len(items) - 1):
        k0, v0 = items[idx]
        k1, v1 = items[idx + 1]
        if v0 == 0.0:
            crossings.append(k0)
        elif (v0 < 0.0 < v1) or (v0 > 0.0 > v1):
            crossings.append(k0 + (k1 - k0) * (abs(v0) / (abs(v0) + abs(v1))))
    if items[-1][1] == 0.0:
        crossings.append(items[-1][0])
    if not crossings:
        return None
    return min(crossings, key=lambda x: abs(x - spot))


def _resolve_contract_gamma(
    contract: OptionContract, spot: float, tau_years: float, norm_right: str
) -> float | None:
    gamma = _finite_float(contract.gamma)
    if gamma is not None and gamma >= 0.0:
        return gamma

    sigma: float | None = None
    bid = _finite_float(contract.bid_usd)
    ask = _finite_float(contract.ask_usd)
    if bid is not None and ask is not None and bid > 0.0 and ask >= bid and (ask - bid) <= 25.0:
        mid = 0.5 * (bid + ask)
        if mid >= 0.10:
            sigma = solve_forward_iv(spot, contract.strike_usd, tau_years, mid, norm_right)

    if sigma is None:
        up_iv = _finite_float(contract.implied_vol)
        if up_iv is not None and 0.0 < up_iv <= MAX_IV:
            sigma = up_iv

    if sigma is None:
        return None

    return bsm_greeks(spot, contract.strike_usd, tau_years, sigma, norm_right)["gamma"]


@dataclass
class _TickerGexBucket:
    last_gex_snap: DealerGexSnapshot | None = None
    heatmap_profile: dict[float, float] = field(default_factory=dict)
    heatmap_as_of: datetime | None = None
    heatmap_spot: float | None = None
    standard_oi_profile: dict[float, float] = field(default_factory=dict)
    chain_as_of: datetime | None = None
    chain_spot: float | None = None
    prev_authority_state: GexStructureState | None = None
    latest_state: GexStructureState | None = None


class GexFusionEngine:
    """Fuses 5m Dealer GEX, 0DTE Heatmap, and 60s Standard OI GEX with Wall Anti-Collapse."""

    def __init__(self) -> None:
        self._tickers: dict[str, _TickerGexBucket] = {}
        self._event_seq: int = 0

    def reset(self) -> None:
        """Reset all per-ticker GEX state and event sequence counters."""
        self._tickers.clear()
        self._event_seq = 0

    def latest(self, ticker: str) -> GexStructureState | None:
        """Return the latest fused GexStructureState for ticker, or None if unavailable."""
        norm = _norm_ticker(ticker)
        bucket = self._tickers.get(norm)
        if bucket is None:
            return None
        return _clone_state(bucket.latest_state)

    def on_dealer_heatmap(self, snap: DealerHeatmapSnapshot) -> GexStructureState | None:
        """Ingest 5m multi-expiration heatmap and extract the nearest/0DTE dealer profile."""
        norm = _norm_ticker(snap.ticker)
        spot = _finite_float(snap.spot_usd)
        if not norm or spot is None or spot <= 0.0:
            return None

        as_of = parse_utc_ts(snap.generated_at_utc)
        session_date_et = as_of.astimezone(ET_ZONE).date()

        valid_cells: list[tuple[date, float, float]] = []
        for cell in snap.cells:
            k_val = _finite_float(cell.strike_usd)
            gex_val = _finite_float(cell.net_dealer_gex_usd)
            if k_val is None or k_val <= 0.0 or gex_val is None:
                continue
            valid_cells.append((cell.expiration, _norm_strike(k_val), gex_val))

        if not valid_cells:
            return self.latest(norm)

        cell_exps = {exp for exp, _, _ in valid_cells}
        upcoming = [exp for exp in cell_exps if exp >= session_date_et]
        target_exp = min(upcoming) if upcoming else max(cell_exps)

        profile: dict[float, float] = {}
        for exp, k_val, gex_val in valid_cells:
            if exp == target_exp:
                profile[k_val] = profile.get(k_val, 0.0) + gex_val

        if not profile:
            return self.latest(norm)

        bucket = self._tickers.setdefault(norm, _TickerGexBucket())
        bucket.heatmap_profile = profile
        bucket.heatmap_as_of = as_of
        bucket.heatmap_spot = spot
        self._rebuild_latest_state(norm, bucket)
        return _clone_state(bucket.latest_state)

    def on_chain(self, chain: ChainGeneration, tau_years: float) -> GexStructureState | None:
        """Compute local Standard OI GEX profile when open_interest is present."""
        norm = _norm_ticker(chain.ticker)
        spot = _finite_float(chain.spot_usd)
        tau = _finite_float(tau_years)
        if not norm or spot is None or spot <= 0.0 or tau is None or tau <= 0.0:
            return self.latest(norm) if norm else None

        has_oi = False
        profile: dict[float, float] = {}
        scale = 100.0 * (spot ** 2) * 0.01

        for contract in chain.contracts:
            oi = contract.open_interest
            if oi is None or isinstance(oi, bool) or oi < 0:
                continue
            k_val = _finite_float(contract.strike_usd)
            if k_val is None or k_val <= 0.0:
                continue
            right_raw = contract.right.strip().upper() if isinstance(contract.right, str) else ""
            if right_raw in ("C", "CALL"):
                norm_right = "C"
                sign = 1.0
            elif right_raw in ("P", "PUT"):
                norm_right = "P"
                sign = -1.0
            else:
                continue

            has_oi = True
            gamma = _resolve_contract_gamma(contract, spot, tau, norm_right)
            if gamma is None:
                continue

            k_key = _norm_strike(k_val)
            profile[k_key] = profile.get(k_key, 0.0) + sign * float(oi) * gamma * scale

        if not has_oi:
            return self.latest(norm)

        bucket = self._tickers.setdefault(norm, _TickerGexBucket())
        bucket.standard_oi_profile = profile
        bucket.chain_as_of = parse_utc_ts(chain.as_of_utc)
        bucket.chain_spot = spot
        self._rebuild_latest_state(norm, bucket)
        return _clone_state(bucket.latest_state)

    def on_dealer_gex(self, snap: DealerGexSnapshot) -> tuple[GexStructureState, list[SignalEvent]]:
        """Ingest 5m Dealer GEX authority snapshot, repair collapsed walls, and detect shifts."""
        norm = _norm_ticker(snap.ticker)
        spot = _finite_float(snap.spot_usd)
        if not norm or spot is None or spot <= 0.0:
            raise ValueError(f"Invalid DealerGexSnapshot ticker/spot: {snap.ticker!r}, {snap.spot_usd!r}")

        bucket = self._tickers.setdefault(norm, _TickerGexBucket())
        bucket.last_gex_snap = snap
        self._rebuild_latest_state(norm, bucket)
        assert bucket.latest_state is not None

        curr = bucket.latest_state
        events: list[SignalEvent] = []
        if bucket.prev_authority_state is not None:
            ev = self._detect_structural_shift(bucket.prev_authority_state, curr)
            if ev is not None:
                events.append(ev)

        bucket.prev_authority_state = _clone_state(curr)
        return _clone_state(curr), events  # type: ignore[return-value]

    def _rebuild_latest_state(self, norm_ticker: str, bucket: _TickerGexBucket) -> None:
        std_profile = dict(bucket.standard_oi_profile)

        if bucket.last_gex_snap is not None:
            snap = bucket.last_gex_snap
            as_of = parse_utc_ts(snap.snapshot_at_utc)
            spot = float(snap.spot_usd)
            total_gex = _finite_float(snap.total_gex_usd) or 0.0
            top_nodes = list(snap.strikes)

            has_full_dealer_surface = bool(bucket.heatmap_profile)
            if has_full_dealer_surface:
                dealer_profile = dict(bucket.heatmap_profile)
            else:
                dealer_profile = {
                    _norm_strike(n.strike_usd): float(n.net_gex_usd)
                    for n in snap.strikes
                    if _finite_float(n.strike_usd) is not None and _finite_float(n.net_gex_usd) is not None
                }

            king_strike = _finite_float(snap.king_strike_usd)
            if king_strike is None:
                for node in snap.strikes:
                    if node.node_type == "king" and _finite_float(node.strike_usd) is not None:
                        king_strike = _norm_strike(node.strike_usd)
                        break
            if king_strike is None and dealer_profile:
                king_strike = max(dealer_profile.items(), key=lambda kv: abs(kv[1]))[0]

            call_wall, put_wall, gamma_flip, walls_repaired = self._apply_wall_and_flip_guard(
                snap=snap,
                spot=spot,
                dealer_profile=dealer_profile,
                std_profile=std_profile,
                has_full_dealer_surface=has_full_dealer_surface,
            )
        elif bucket.heatmap_profile:
            assert bucket.heatmap_as_of is not None and bucket.heatmap_spot is not None
            as_of = bucket.heatmap_as_of
            spot = bucket.heatmap_spot
            dealer_profile = dict(bucket.heatmap_profile)
            total_gex = sum(dealer_profile.values())
            top_nodes = []
            king_strike = max(dealer_profile.items(), key=lambda kv: abs(kv[1]))[0]
            call_wall, put_wall = _select_walls_from_profile(dealer_profile, spot)
            gamma_flip = _nearest_zero_crossing(dealer_profile, spot)
            walls_repaired = False
        elif std_profile:
            assert bucket.chain_as_of is not None and bucket.chain_spot is not None
            as_of = bucket.chain_as_of
            spot = bucket.chain_spot
            dealer_profile = {}
            total_gex = sum(std_profile.values())
            top_nodes = []
            king_strike = max(std_profile.items(), key=lambda kv: abs(kv[1]))[0]
            call_wall, put_wall = _select_walls_from_profile(std_profile, spot)
            gamma_flip = _nearest_zero_crossing(std_profile, spot)
            walls_repaired = False
        else:
            return

        divergent = sorted(
            strike
            for strike in dealer_profile
            if strike in std_profile and (dealer_profile[strike] * std_profile[strike]) < 0.0
        )

        bucket.latest_state = GexStructureState(
            ticker=norm_ticker,
            as_of_utc=as_of,
            spot_usd=spot,
            total_gex_usd=total_gex,
            call_wall=call_wall,
            put_wall=put_wall,
            king_strike=king_strike,
            gamma_flip=gamma_flip,
            walls_repaired=walls_repaired,
            dealer_profile=dealer_profile,
            standard_oi_profile=std_profile,
            divergent_strikes=divergent,
            top_nodes=top_nodes,
        )

    def _apply_wall_and_flip_guard(
        self,
        snap: DealerGexSnapshot,
        spot: float,
        dealer_profile: dict[float, float],
        std_profile: dict[float, float],
        has_full_dealer_surface: bool = False,
    ) -> tuple[float | None, float | None, float | None, bool]:
        raw_cw = _finite_float(snap.call_wall_strike_usd)
        raw_pw = _finite_float(snap.put_wall_strike_usd)
        raw_flip = _finite_float(snap.gamma_flip_usd)

        repair_order = (
            (dealer_profile, std_profile)
            if has_full_dealer_surface
            else (std_profile, dealer_profile)
        )
        profiles = [p for p in repair_order if p]
        walls_collapsed = (
            raw_cw is None
            or raw_pw is None
            or raw_pw > spot * 1.002
            or raw_cw < spot * 0.998
            or (raw_cw - raw_pw) < spot * 0.001
        )

        walls_repaired = False
        if walls_collapsed:
            rep_cw: float | None = None
            rep_pw: float | None = None
            for prof in profiles:
                cw_p, pw_p = _select_walls_from_profile(prof, spot)
                if rep_cw is None:
                    rep_cw = cw_p
                if rep_pw is None:
                    rep_pw = pw_p
                if rep_cw is not None and rep_pw is not None:
                    break

            call_wall = rep_cw if rep_cw is not None else raw_cw
            put_wall = rep_pw if rep_pw is not None else raw_pw
            if (rep_cw is not None or rep_pw is not None) and (
                call_wall != raw_cw or put_wall != raw_pw
            ):
                walls_repaired = True
        else:
            call_wall = raw_cw
            put_wall = raw_pw

        bound_prof = (
            dealer_profile
            if (has_full_dealer_surface and len(dealer_profile) >= 2)
            else (std_profile if len(std_profile) >= 2 else None)
        )
        out_of_bounds = False
        if bound_prof is not None and raw_flip is not None:
            min_k = min(bound_prof)
            max_k = max(bound_prof)
            out_of_bounds = raw_flip < min_k or raw_flip > max_k

        flip_collapsed_to_wall = (
            walls_collapsed
            and raw_flip is not None
            and raw_cw is not None
            and raw_pw is not None
            and raw_cw == raw_pw
            and abs(raw_flip - raw_cw) < 1e-6
        )

        needs_flip_repair = (
            raw_flip is None
            or raw_flip <= 0.0
            or out_of_bounds
            or flip_collapsed_to_wall
        )

        if needs_flip_repair:
            rep_flip: float | None = None
            for prof in profiles:
                rep_flip = _nearest_zero_crossing(prof, spot)
                if rep_flip is not None:
                    break
            if rep_flip is not None:
                gamma_flip: float | None = rep_flip
                walls_repaired = True
            else:
                gamma_flip = raw_flip if (raw_flip is not None and raw_flip > 0.0) else None
        else:
            gamma_flip = raw_flip

        return call_wall, put_wall, gamma_flip, walls_repaired

    def _detect_structural_shift(
        self, prev: GexStructureState, curr: GexStructureState
    ) -> SignalEvent | None:
        parts: list[str] = []
        changes: list[str] = []

        if (
            prev.call_wall is not None
            and curr.call_wall is not None
            and abs(curr.call_wall - prev.call_wall) >= STRUCTURAL_SHIFT_MIN_PTS
        ):
            parts.append(f"天花板 {_fmt_strike(prev.call_wall)}→{_fmt_strike(curr.call_wall)}")
            changes.append("call_wall")

        if (
            prev.put_wall is not None
            and curr.put_wall is not None
            and abs(curr.put_wall - prev.put_wall) >= STRUCTURAL_SHIFT_MIN_PTS
        ):
            parts.append(f"地板 {_fmt_strike(prev.put_wall)}→{_fmt_strike(curr.put_wall)}")
            changes.append("put_wall")

        if (
            prev.king_strike is not None
            and curr.king_strike is not None
            and abs(curr.king_strike - prev.king_strike) >= STRUCTURAL_SHIFT_MIN_PTS
        ):
            parts.append(f"King {_fmt_strike(prev.king_strike)}→{_fmt_strike(curr.king_strike)}")
            changes.append("king_strike")

        flip_crossed = False
        if prev.gamma_flip is not None and curr.gamma_flip is not None:
            prev_diff = prev.spot_usd - prev.gamma_flip
            curr_diff = curr.spot_usd - curr.gamma_flip
            if prev_diff != 0.0 and curr_diff != 0.0 and (prev_diff * curr_diff) < 0.0:
                flip_crossed = True
                changes.append("gamma_flip_cross")
                parts.append("转负γ加速" if curr_diff < 0.0 else "重回正γ区")

        if not parts:
            return None

        self._event_seq += 1
        title = " · ".join(parts)
        detail = (
            f"{curr.ticker} 现价 {curr.spot_usd:.2f} | "
            f"天花板 {_fmt_strike(curr.call_wall)} / 地板 {_fmt_strike(curr.put_wall)} / "
            f"King {_fmt_strike(curr.king_strike)} / Flip {_fmt_strike(curr.gamma_flip)}"
        )
        severity = "high" if (flip_crossed or len(changes) >= 2) else "warning"

        return SignalEvent(
            event_id=f"structural_shift:{curr.ticker}:{int(curr.as_of_utc.timestamp())}:{self._event_seq}",
            event_type="STRUCTURAL_SHIFT",
            ticker=curr.ticker,
            ts_utc=curr.as_of_utc,
            severity=severity,
            title=title,
            detail=detail,
            metadata={
                "prev_call_wall": prev.call_wall,
                "curr_call_wall": curr.call_wall,
                "prev_put_wall": prev.put_wall,
                "curr_put_wall": curr.put_wall,
                "prev_king_strike": prev.king_strike,
                "curr_king_strike": curr.king_strike,
                "prev_gamma_flip": prev.gamma_flip,
                "curr_gamma_flip": curr.gamma_flip,
                "spot_usd": curr.spot_usd,
                "flip_crossed": flip_crossed,
                "changes": changes,
            },
        )
