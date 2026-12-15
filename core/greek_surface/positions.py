"""Dual-slot ('0dte' vs 'next') isolated dealer position inversion and flow adjustment."""

from __future__ import annotations

from bisect import bisect_left
from collections import deque
from datetime import date, datetime, time, timezone
import math
from zoneinfo import ZoneInfo

from core.engine.schemas import DealerHeatmapSnapshot
from core.greek_surface.black76 import (
    ACT365_SECONDS,
    b76_gamma_vanna_charm,
    effective_tau_years,
    gamma_tau_years,
)
from core.greek_surface.contracts import (
    ExpirySlotBook,
    StrikePosition,
    VolSurfaceInput,
)

_ET_TZ = ZoneInfo("America/New_York")
_MIN_IV = 0.03
_MAX_IV = 3.0


def expiry_tau_years(expiration: date, now_utc: datetime) -> float:
    """Compute ACT/365 calendar years remaining to 16:00:00 ET of ``expiration``."""
    close_et = datetime.combine(expiration, time(16, 0, 0), tzinfo=_ET_TZ)
    close_utc = close_et.astimezone(timezone.utc)
    sec = (close_utc - now_utc).total_seconds()
    return max(0.0, sec) / ACT365_SECONDS


def resolve_strike_iv(
    strike_usd: float,
    vol: VolSurfaceInput,
    *,
    anchor_atm_iv: float | None = None,
    use_moneyness: bool = False,
    ref_forward_usd: float | None = None,
    sorted_keys: list[float] | None = None,
) -> float:
    """Resolve strike IV via sticky-strike or log-moneyness skew offset shifted by current ATM IV."""
    atm = vol.atm_iv if math.isfinite(vol.atm_iv) and vol.atm_iv > 0 else 0.16
    if not vol.strike_ivs:
        return min(_MAX_IV, max(_MIN_IV, atm))

    direct: float | None = None
    if use_moneyness:
        vol_fwd = vol.forward_usd if vol.forward_usd > 0 else vol.spot_usd
        tgt_fwd = ref_forward_usd if (ref_forward_usd and ref_forward_usd > 0) else vol_fwd
        if vol_fwd > 0 and tgt_fwd > 0 and strike_usd > 0:
            target_k = strike_usd * (vol_fwd / tgt_fwd)
            keys = sorted_keys if sorted_keys is not None else sorted(vol.strike_ivs.keys())
            idx = bisect_left(keys, target_k)
            if idx <= 0:
                nearest_k = keys[0]
            elif idx >= len(keys):
                nearest_k = keys[-1]
            else:
                k_lo, k_hi = keys[idx - 1], keys[idx]
                if k_lo > 0 and abs(math.log(k_lo / target_k)) <= abs(math.log(k_hi / target_k)):
                    nearest_k = k_lo
                else:
                    nearest_k = k_hi
            direct = vol.strike_ivs[nearest_k]

    if direct is None:
        k_round = round(strike_usd, 4)
        direct = vol.strike_ivs.get(k_round) or vol.strike_ivs.get(strike_usd)
        if direct is None:
            keys = sorted_keys if sorted_keys is not None else sorted(vol.strike_ivs.keys())
            idx = bisect_left(keys, strike_usd)
            if idx <= 0:
                nearest_k = keys[0]
            elif idx >= len(keys):
                nearest_k = keys[-1]
            else:
                k_lo, k_hi = keys[idx - 1], keys[idx]
                nearest_k = k_lo if abs(k_lo - strike_usd) <= abs(k_hi - strike_usd) else k_hi
            direct = vol.strike_ivs[nearest_k]

    base_atm = anchor_atm_iv if (anchor_atm_iv and anchor_atm_iv > 0) else atm
    shifted = atm + (direct - base_atm)
    return min(_MAX_IV, max(_MIN_IV, shifted))


def _invert_strike_position(
    strike_usd: float,
    gex_1pct_usd: float,
    forward_usd: float,
    tau_eff: float,
    sigma: float,
) -> StrikePosition:
    gamma, _, _ = b76_gamma_vanna_charm(forward_usd, strike_usd, tau_eff, sigma)
    denom = gamma * forward_usd * forward_usd
    if denom < 1e-7 * forward_usd or not math.isfinite(denom):
        net_contracts: float | None = None
    else:
        net_contracts = gex_1pct_usd / denom
    return StrikePosition(
        strike_usd=strike_usd,
        gex_1pct_usd=gex_1pct_usd,
        sigma=sigma,
        net_contracts=net_contracts,
    )


class DualSlotPositionStore:
    """Strictly isolated '0dte' and 'next' expiry position books with interim 0DTE flow buckets."""

    def __init__(self) -> None:
        self._session_date: date | None = None
        self.slots: dict[str, ExpirySlotBook] = {}
        self._flow_deltas_0dte: dict[float, float] = {}
        self._has_pro_plus_anchor: bool = False

        self._last_pro_plus_source_ts: datetime | None = None
        self._last_any_source_ts: datetime | None = None

    def reset(self) -> None:
        self._session_date = None
        self.slots.clear()
        self._flow_deltas_0dte.clear()
        self._has_pro_plus_anchor = False
        self._last_pro_plus_source_ts = None
        self._last_any_source_ts = None

    def _maybe_rollover(self, session_date_et: date) -> None:
        if self._session_date != session_date_et:
            self.reset()
            self._session_date = session_date_et

    def ingest_heatmap(
        self,
        snap: DealerHeatmapSnapshot,
        session_date_et: date,
        vol_0dte: VolSurfaceInput,
        *,
        is_pro_plus: bool,
    ) -> bool:
        self._maybe_rollover(session_date_et)
        if not is_pro_plus and self._has_pro_plus_anchor:
            # When Pro+ full matrix is active, do not overwrite 286-strike book with Top-20 Pro snapshot
            return False

        source_ts = snap.source_at_utc or snap.generated_at_utc
        if is_pro_plus:
            if (
                self._last_pro_plus_source_ts is not None
                and source_ts <= self._last_pro_plus_source_ts
            ):
                return False
            self._has_pro_plus_anchor = True
            self._last_pro_plus_source_ts = source_ts
        else:
            if (
                self._last_any_source_ts is not None
                and source_ts <= self._last_any_source_ts
            ):
                return False
        self._last_any_source_ts = (
            source_ts
            if self._last_any_source_ts is None
            else max(self._last_any_source_ts, source_ts)
        )
        spot = snap.spot_usd if snap.spot_usd > 0 else vol_0dte.spot_usd
        basis = vol_0dte.forward_usd - vol_0dte.spot_usd
        forward = max(1e-6, spot + basis)

        by_exp: dict[date, dict[float, float]] = {}
        for cell in snap.cells:
            if not math.isfinite(cell.strike_usd) or cell.strike_usd <= 0:
                continue
            if not math.isfinite(cell.net_dealer_gex_usd):
                continue
            k_key = round(float(cell.strike_usd), 4)
            exp_map = by_exp.setdefault(cell.expiration, {})
            exp_map[k_key] = exp_map.get(k_key, 0.0) + float(cell.net_dealer_gex_usd)

        all_exps = set(by_exp.keys()) | set(snap.expirations)
        has_0dte = session_date_et in by_exp and bool(by_exp[session_date_et])
        future_exps = sorted(e for e in by_exp.keys() if e > session_date_et and by_exp[e])
        next_exp = future_exps[0] if future_exps else None

        source_tier = "pro_plus_full" if (is_pro_plus or snap.is_full_matrix) else "pro_top20"
        anchor_atm = (
            vol_0dte.atm_iv
            if (math.isfinite(vol_0dte.atm_iv) and vol_0dte.atm_iv > 0.0)
            else 0.16
        )
        sorted_iv_keys = sorted(vol_0dte.strike_ivs.keys()) if vol_0dte.strike_ivs else None

        # 1. 0DTE slot: NEVER substitute next_exp when upstream drops 0DTE row before 16:00 ET
        if has_0dte:
            tau_0 = expiry_tau_years(session_date_et, source_ts)
            tau_eff_0 = gamma_tau_years(tau_0)
            strikes_0: dict[float, StrikePosition] = {}
            for k_val, gex_val in sorted(by_exp[session_date_et].items()):
                sig = resolve_strike_iv(
                    k_val, vol_0dte, anchor_atm_iv=anchor_atm, sorted_keys=sorted_iv_keys
                )
                strikes_0[k_val] = _invert_strike_position(
                    k_val, gex_val, forward, tau_eff_0, sig
                )
            self.slots["0dte"] = ExpirySlotBook(
                slot="0dte",
                expiration=session_date_et,
                source_at_utc=source_ts,
                anchor_spot=spot,
                tau_years=tau_0,
                source_tier=source_tier,
                strikes=strikes_0,
                source_dropped=False,
                anchor_atm_iv=anchor_atm,
            )
            self._flow_deltas_0dte.clear()
        elif "0dte" in self.slots and all_exps and all(e > session_date_et for e in all_exps):
            self.slots["0dte"].source_dropped = True

        # 2. Next expiry slot (strictly > session_date_et)
        if next_exp is not None:
            tau_n = expiry_tau_years(next_exp, source_ts)
            tau_eff_n = effective_tau_years(tau_n)
            strikes_n: dict[float, StrikePosition] = {}
            for k_val, gex_val in sorted(by_exp[next_exp].items()):
                sig = resolve_strike_iv(
                    k_val,
                    vol_0dte,
                    anchor_atm_iv=anchor_atm,
                    use_moneyness=True,
                    ref_forward_usd=forward,
                    sorted_keys=sorted_iv_keys,
                )
                strikes_n[k_val] = _invert_strike_position(
                    k_val, gex_val, forward, tau_eff_n, sig
                )
            self.slots["next"] = ExpirySlotBook(
                slot="next",
                expiration=next_exp,
                source_at_utc=source_ts,
                anchor_spot=spot,
                tau_years=tau_n,
                source_tier=source_tier,
                strikes=strikes_n,
                source_dropped=False,
                anchor_atm_iv=anchor_atm,
            )
        return True

    def ingest_0dte_flow_gex_delta(
        self, ts_utc: datetime, strike_usd: float, delta_gex_1pct_usd: float
    ) -> None:
        if (
            not math.isfinite(strike_usd)
            or strike_usd <= 0.0
            or not math.isfinite(delta_gex_1pct_usd)
            or delta_gex_1pct_usd == 0.0
        ):
            return
        b0 = self.slots.get("0dte")
        if b0 is not None and b0.source_at_utc is not None and ts_utc <= b0.source_at_utc:
            return
        k_key = round(float(strike_usd), 4)
        self._flow_deltas_0dte[k_key] = (
            self._flow_deltas_0dte.get(k_key, 0.0) + float(delta_gex_1pct_usd)
        )

    def effective_strikes(
        self, slot: str, vol: VolSurfaceInput, now_utc: datetime
    ) -> tuple[ExpirySlotBook | None, dict[float, StrikePosition]]:
        book = self.slots.get(slot)
        if book is None or book.expiration is None:
            return (None, {})

        fwd = max(1e-6, vol.forward_usd if vol.forward_usd > 0 else vol.spot_usd)
        has_flow = slot == "0dte" and bool(self._flow_deltas_0dte)
        same_ts = (
            book.source_at_utc is not None
            and abs((now_utc - book.source_at_utc).total_seconds()) < 1.0
        )
        same_spot = abs(fwd - book.anchor_spot) < 1e-4
        if not has_flow and same_ts and same_spot:
            return (book, dict(book.strikes))

        tau_now = gamma_tau_years(expiry_tau_years(book.expiration, now_utc))
        all_keys: set[float] = set(book.strikes.keys())
        if has_flow:
            all_keys.update(self._flow_deltas_0dte.keys())

        sqrt_tau = math.sqrt(tau_now)
        inv_sqrt_2pi = 0.3989422804014327
        sorted_iv_keys = sorted(vol.strike_ivs.keys()) if vol.strike_ivs else None
        use_mny = slot == "next"
        atm_unchanged = abs(vol.atm_iv - book.anchor_atm_iv) < 1e-4
        out: dict[float, StrikePosition] = {}
        for k_val in sorted(all_keys):
            base_pos = book.strikes.get(k_val)
            dgex = self._flow_deltas_0dte.get(k_val, 0.0) if has_flow else 0.0
            if base_pos is not None and not use_mny and atm_unchanged:
                sig = base_pos.sigma
            else:
                sig = resolve_strike_iv(
                    k_val,
                    vol,
                    anchor_atm_iv=book.anchor_atm_iv,
                    use_moneyness=use_mny,
                    ref_forward_usd=fwd,
                    sorted_keys=sorted_iv_keys,
                )
            if base_pos is not None and base_pos.net_contracts is not None:
                sig_sqrt_t = sig * sqrt_tau
                if sig_sqrt_t > 1e-9 and k_val > 0.0:
                    d1 = (math.log(fwd / k_val) + 0.5 * sig * sig * tau_now) / sig_sqrt_t
                    gamma_now = (inv_sqrt_2pi * math.exp(-0.5 * d1 * d1)) / (fwd * sig_sqrt_t)
                    revalued_base = base_pos.net_contracts * gamma_now * fwd * fwd
                    if not math.isfinite(revalued_base):
                        revalued_base = base_pos.gex_1pct_usd
                else:
                    revalued_base = 0.0
            else:
                revalued_base = base_pos.gex_1pct_usd if base_pos is not None else 0.0

            total_gex = revalued_base + dgex
            if dgex == 0.0 and base_pos is not None:
                out[k_val] = StrikePosition(
                    strike_usd=k_val,
                    gex_1pct_usd=total_gex,
                    sigma=sig,
                    net_contracts=base_pos.net_contracts,
                )
            else:
                out[k_val] = _invert_strike_position(k_val, total_gex, fwd, tau_now, sig)
        return (book, out)
