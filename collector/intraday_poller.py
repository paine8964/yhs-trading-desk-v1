"""Intraday REST snapshot poller (09:30-16:00 ET) for SPX 0DTE and custom equity tickers."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time, timedelta, timezone
import logging
from typing import TYPE_CHECKING, Any, Callable

import httpx

from collector.config import (
    CollectorConfig,
    is_rth_et,
    is_weekday_et,
    now_et,
    today_et_str,
)
from collector.storage import JsonlAppender, serialize_jsonl_record
from collector.yhs_rest import YhsRestClient

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def filter_preferred_spx_root(
    contracts: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    """Filter 3rd-Friday dual-root SPX chains exclusively to PM-settled SPXW when present."""
    spxw = [
        c
        for c in contracts
        if isinstance(c, dict)
        and str(c.get("contract_symbol") or "")
        .strip()
        .upper()
        .removeprefix("O:")
        .startswith("SPXW")
    ]
    if spxw:
        return spxw, "PM_CLOSE"
    return [c for c in contracts if isinstance(c, dict)], "AM_OPEN"


def slice_nearest_atm_contracts(
    chain_payload: dict[str, Any], limit: int = 200
) -> dict[str, Any]:
    """Select the `limit` contracts closest to underlying spot and restore ascending strike sort."""
    raw_contracts = chain_payload.get("contracts")
    if not isinstance(raw_contracts, list) or not raw_contracts:
        return dict(chain_payload)

    ticker = str(chain_payload.get("ticker") or "").strip().upper()
    candidates = [c for c in raw_contracts if isinstance(c, dict)]
    if ticker == "SPX" or any(
        str(c.get("contract_symbol") or "").upper().startswith("SPXW")
        for c in candidates
    ):
        candidates, _ = filter_preferred_spx_root(candidates)

    raw_spot = chain_payload.get("underlying_price_usd") or chain_payload.get("spot_usd")
    spot = float(raw_spot) if isinstance(raw_spot, (int, float)) and raw_spot > 0 else 0.0

    def _strike_f(c: dict[str, Any]) -> float:
        val = c.get("strike_usd")
        return float(val) if isinstance(val, (int, float)) else 0.0

    if spot > 0.0:
        ranked = sorted(
            candidates,
            key=lambda c: (
                abs(_strike_f(c) - spot),
                _strike_f(c),
                str(c.get("right") or ""),
                str(c.get("contract_symbol") or ""),
            ),
        )
    else:
        ranked = candidates

    selected = ranked[: max(1, limit)]
    selected.sort(
        key=lambda c: (
            _strike_f(c),
            str(c.get("right") or ""),
            str(c.get("contract_symbol") or ""),
        )
    )
    out = dict(chain_payload)
    out["contracts"] = selected
    out["returned_contracts"] = len(selected)
    return out


def select_bracket_expirations(
    session_date: str,
    expirations: list[str],
    *,
    bracket_7d: tuple[int, int] = (4, 11),
    bracket_30d: tuple[int, int] = (21, 45),
) -> dict[str, tuple[str, int]]:
    """Resolve nearest 7D in [4,11]d and 30D in [21,45]d calendar DTE slots."""
    sess_d = date.fromisoformat(session_date)
    parsed: list[tuple[str, int]] = []
    seen: set[str] = set()
    for raw in expirations:
        exp_s = str(raw or "").strip()
        if not exp_s or exp_s in seen:
            continue
        try:
            exp_d = date.fromisoformat(exp_s)
        except ValueError:
            continue
        dte = (exp_d - sess_d).days
        if dte >= 0:
            seen.add(exp_s)
            parsed.append((exp_s, dte))

    out: dict[str, tuple[str, int]] = {}
    cand_7 = [item for item in parsed if bracket_7d[0] <= item[1] <= bracket_7d[1]]
    if cand_7:
        out["7d"] = min(cand_7, key=lambda item: (abs(item[1] - 7), item[1]))
    cand_30 = [item for item in parsed if bracket_30d[0] <= item[1] <= bracket_30d[1]]
    if cand_30:
        out["30d"] = min(cand_30, key=lambda item: (abs(item[1] - 30), item[1]))
    return out


class IntradayPoller:
    """Polls GEX, dealer heatmap, and 2nd-order chain Greeks during US regular hours."""

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        relay: ThinRelayHub | None = None,
        *,
        notifier: DiscordNotifier | None = None,
        multiplane_chain_callback: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._relay = relay
        self._notifier = notifier
        self._multiplane_chain_callback = multiplane_chain_callback
        self._gex_writer = JsonlAppender(
            config.data_dir, "rest_dealer_gex", flush_every=1
        )
        self._heatmap_writer = JsonlAppender(
            config.data_dir, "rest_dealer_heatmap", flush_every=1
        )
        self._greeks_writer = JsonlAppender(
            config.data_dir, "rest_chain_greeks", flush_every=1
        )
        self._spx_greeks_sidecar_writer = JsonlAppender(
            config.data_dir, "rest_spx_chain_greeks", flush_every=1
        )
        self._snapshot_writer = JsonlAppender(
            config.data_dir, "rest_chain_snapshot", flush_every=1
        )
        self._darkpool_writer = JsonlAppender(
            config.data_dir, "rest_darkpool_levels", flush_every=1
        )
        self._multiplane_writer = JsonlAppender(
            config.data_dir, "rest_chain_snapshot_multiplane", flush_every=1
        )
        self._macro_ref_writer = JsonlAppender(
            config.data_dir, "rest_macro_reference", flush_every=1
        )
        # Cache nearest expirations per (session_date, ticker) to avoid redundant calls
        self._expiry_cache: dict[tuple[str, str], list[str]] = {}
        self.multiplane_status: str = (
            "active" if config.multiplane_sidecar_enabled else "disabled"
        )
        self._latest_spx_0dte_full: tuple[str, str, dict[str, Any]] | None = None
        self._last_emitted_0dte_polled_at: str | None = None
        self._macro_fetched_date: str | None = None

    def set_multiplane_chain_callback(
        self, callback: Callable[[str, str, dict[str, Any]], None] | None
    ) -> None:
        self._multiplane_chain_callback = callback

    def close(self) -> None:
        for writer in (
            self._gex_writer,
            self._heatmap_writer,
            self._greeks_writer,
            self._spx_greeks_sidecar_writer,
            self._snapshot_writer,
            self._darkpool_writer,
            self._multiplane_writer,
            self._macro_ref_writer,
        ):
            try:
                writer.close()
            except Exception:
                logger.exception("Error closing poller writer")

    def resolve_multiplane_intervals(self) -> tuple[int, int] | None:
        """Determine (spx_interval_sec, equity_interval_sec) or None if paused by quota."""
        cfg = self._config
        if not cfg.multiplane_sidecar_enabled:
            self.multiplane_status = "disabled"
            return None
        if self._rest.is_unlimited_quota():
            self.multiplane_status = "active"
            return (cfg.spx_multiplane_high_quota_sec, cfg.equity_multiplane_high_quota_sec)

        rem = getattr(self._rest, "last_quota_remaining", None)
        if not isinstance(rem, int) or isinstance(rem, bool):
            self.multiplane_status = "active"
            return (cfg.spx_multiplane_cruise_sec, cfg.equity_multiplane_cruise_sec)

        if rem < cfg.multiplane_min_quota_reserve:
            if self.multiplane_status != "paused_quota":
                self.multiplane_status = "paused_quota"
                logger.warning(
                    "Multiplane sidecar paused: quota %d < reserve %d",
                    rem,
                    cfg.multiplane_min_quota_reserve,
                )
                if self._notifier is not None:
                    self._notifier.alert(
                        "multiplane_quota_paused",
                        "多平面期权链旁路配额熔断暂停",
                        f"剩余月配额 `{rem}` 低于保护线 `{cfg.multiplane_min_quota_reserve}`，已暂停 7D/30D REST 旁路轮询（200合约 WS L1 继续零配额运行）。",
                        level="warning",
                        fields={"剩余配额": str(rem)},
                    )
            return None

        if rem < cfg.multiplane_eco_quota_threshold:
            if self.multiplane_status != "eco":
                self.multiplane_status = "eco"
                if self._notifier is not None:
                    self._notifier.alert(
                        "multiplane_quota_eco",
                        "多平面期权链旁路进入省流档",
                        f"剩余月配额 `{rem}` 低于省流线 `{cfg.multiplane_eco_quota_threshold}`，轮询间隔自动放宽至 900s。",
                        level="warning",
                        fields={"剩余配额": str(rem)},
                    )
            return (cfg.spx_multiplane_eco_sec, cfg.equity_multiplane_eco_sec)

        if self.multiplane_status in ("paused_quota", "eco") and self._notifier is not None:
            self._notifier.resolve(
                "multiplane_quota_paused",
                "多平面期权链旁路已恢复正常档",
                f"剩余月配额恢复至 `{rem}`。",
            )
        self.multiplane_status = "active"
        if rem >= cfg.multiplane_high_quota_threshold:
            return (cfg.spx_multiplane_high_quota_sec, cfg.equity_multiplane_high_quota_sec)
        return (cfg.spx_multiplane_cruise_sec, cfg.equity_multiplane_cruise_sec)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run SPX GEX/DarkPool (5m), SPX chain (60s), and equity (15m) loops during RTH."""
        tasks = [
            asyncio.create_task(
                self._run_rth_loop(
                    stop_event,
                    self._config.spx_poll_interval_sec,
                    self.poll_spx_gex_once,
                    "SPX GEX/darkpool",
                ),
                name="poll-spx-gex",
            ),
            asyncio.create_task(
                self._run_rth_loop(
                    stop_event,
                    self._config.spx_chain_poll_interval_sec,
                    self.poll_spx_chain_once,
                    "SPX chain",
                ),
                name="poll-spx-chain",
            ),
            asyncio.create_task(
                self._run_rth_loop(
                    stop_event,
                    self._config.equity_poll_interval_sec,
                    self.poll_equities_once,
                    "equity",
                ),
                name="poll-equity",
            ),
        ]
        if self._config.spx_chain_greeks_sidecar_enabled:
            tasks.append(
                asyncio.create_task(
                    self._run_rth_loop(
                        stop_event,
                        self._config.spx_chain_greeks_interval_sec,
                        self.poll_spx_chain_greeks_sidecar_once,
                        "SPX chain greeks sidecar",
                    ),
                    name="poll-spx-chain-greeks-sidecar",
                )
            )
        if self._config.multiplane_sidecar_enabled:
            tasks.extend(
                [
                    asyncio.create_task(
                        self._run_multiplane_spx_loop(stop_event),
                        name="poll-spx-multiplane",
                    ),
                    asyncio.create_task(
                        self._run_multiplane_equity_loop(stop_event),
                        name="poll-equity-multiplane",
                    ),
                    asyncio.create_task(
                        self._run_macro_reference_loop(stop_event),
                        name="poll-macro-reference",
                    ),
                ]
            )
        try:
            await asyncio.gather(*tasks)
        finally:
            self.close()

    async def _sleep_or_stop(self, seconds: float, stop_event: asyncio.Event) -> bool:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False

    async def _run_rth_loop(
        self,
        stop_event: asyncio.Event,
        interval_sec: int,
        poll_fn: Any,
        label: str,
    ) -> None:
        while not stop_event.is_set():
            if is_rth_et():
                try:
                    await poll_fn()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in %s poll cycle", label)
                if await self._sleep_or_stop(interval_sec, stop_event):
                    break
            else:
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def poll_spx_gex_once(self) -> None:
        """Poll SPX 0DTE dealer-heatmap, dealer-gex, and SPY darkpool volume-price levels."""
        if "SPX" not in self._config.index_tickers:
            return

        session_date = today_et_str()
        polled_at = _utc_now_iso()

        await self._poll_dealer_heatmap("SPX", session_date, polled_at)
        await self._poll_dealer_gex("SPX", session_date, polled_at)
        await self._poll_darkpool_levels("SPY", session_date, polled_at)
        logger.info(
            "SPX GEX/darkpool poll complete (quota_remaining=%s, rl_remaining=%s)",
            self._rest.last_quota_remaining,
            self._rest.last_ratelimit_remaining,
        )

    async def poll_spx_chain_once(self) -> None:
        """Poll SPX 0DTE option chain via ATM-first chain_snapshot Page 1 or legacy chain_greeks."""
        if "SPX" not in self._config.index_tickers:
            return

        session_date = today_et_str()
        polled_at = _utc_now_iso()

        if self._config.spx_chain_source == "chain_snapshot":
            req_limit = (
                max(
                    self._config.spx_chain_page_limit,
                    self._config.spx_multiplane_page_limit,
                )
                if self._config.multiplane_sidecar_enabled
                else self._config.spx_chain_page_limit
            )
            await self._poll_chain_snapshot(
                "SPX",
                session_date,
                limit=req_limit,
                legacy_slice_limit=self._config.spx_chain_page_limit,
                session_date=session_date,
                polled_at=polled_at,
            )
        else:
            await self._poll_chain_greeks(
                "SPX",
                session_date,
                model="bs",
                order=2,
                session_date=session_date,
                polled_at=polled_at,
            )
        logger.info(
            "SPX chain poll complete (source=%s, quota_remaining=%s, rl_remaining=%s)",
            self._config.spx_chain_source,
            self._rest.last_quota_remaining,
            self._rest.last_ratelimit_remaining,
        )

    async def poll_spx_chain_greeks_sidecar_once(self) -> None:
        """Isolated sidecar poll of SPX chain-greeks (0DTE + nearest expiries) for offline comparison.

        Writes strictly to ``rest_spx_chain_greeks.jsonl`` and never publishes to Relay so
        existing War Room live runtime and historical replay feeds remain untouched.
        """
        if (
            not self._config.spx_chain_greeks_sidecar_enabled
            or "SPX" not in self._config.index_tickers
        ):
            return

        session_date = today_et_str()
        polled_at = _utc_now_iso()
        expirations = await self._resolve_nearest_expirations(
            "SPX",
            session_date,
            [session_date],
            count=self._config.spx_chain_greeks_expiries,
        )
        if not expirations:
            expirations = [session_date]

        order = self._config.spx_chain_greeks_order
        limit = self._config.spx_chain_greeks_page_limit
        for exp in expirations:
            try:
                chain = await self._rest.get_chain_greeks(
                    "SPX",
                    exp,
                    model="bs",
                    order=order,
                    limit=limit,
                    max_restarts=0,
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    logger.debug(
                        "No SPX sidecar chain-greeks for exp=%s (404)", exp
                    )
                    continue
                logger.warning(
                    "SPX sidecar chain-greeks failed for exp=%s: %s", exp, exc
                )
                continue
            except Exception as exc:
                logger.warning(
                    "SPX sidecar chain-greeks error for exp=%s: %s", exp, exc
                )
                continue

            record = {
                "_polled_at": polled_at,
                "ticker": "SPX",
                "expiration": exp,
                "model": "bs",
                "order": order,
                "data": chain,
            }
            self._spx_greeks_sidecar_writer.append(record, session_date=session_date)

        logger.info(
            "SPX chain-greeks sidecar poll complete (expirations=%s, order=%s, quota_remaining=%s)",
            expirations,
            order,
            self._rest.last_quota_remaining,
        )

    async def poll_spx_once(self) -> None:
        """Convenience wrapper polling both SPX GEX/darkpool and SPX chain."""
        await self.poll_spx_gex_once()
        await self.poll_spx_chain_once()

    async def poll_equities_once(self) -> None:
        """Poll custom equity tickers: dealer-gex, heatmap, darkpool levels, and nearest-2-expiry binomial greeks."""
        session_date = today_et_str()
        polled_at = _utc_now_iso()

        for ticker in self._config.poll_equity_tickers:
            await self._poll_dealer_gex(ticker, session_date, polled_at)
            heatmap_expirations = await self._poll_dealer_heatmap(
                ticker, session_date, polled_at
            )
            await self._poll_darkpool_levels(ticker, session_date, polled_at)
            expirations = await self._resolve_nearest_expirations(
                ticker, session_date, heatmap_expirations, count=2
            )
            for exp in expirations:
                await self._poll_chain_greeks(
                    ticker,
                    exp,
                    model="binomial",
                    order=2,
                    session_date=session_date,
                    polled_at=polled_at,
                )

        logger.info(
            "Equity poll complete for %s (quota_remaining=%s, rl_remaining=%s)",
            list(self._config.poll_equity_tickers),
            self._rest.last_quota_remaining,
            self._rest.last_ratelimit_remaining,
        )

    async def _poll_dealer_gex(
        self, ticker: str, session_date: str, polled_at: str
    ) -> None:
        try:
            res = await self._rest.get_dealer_gex_snapshot(ticker)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                logger.debug("No 0DTE dealer-gex snapshot for %s (404)", ticker)
                return
            logger.warning("dealer-gex snapshot failed for %s: %s", ticker, exc)
            return

        if res.not_modified or not res.data:
            logger.debug("dealer-gex snapshot unchanged (304) for %s", ticker)
            return

        payload = res.data.get("data", {})
        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "data": payload,
        }
        self._gex_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("dealer_gex", record, ticker=ticker)

    async def _poll_dealer_heatmap(
        self, ticker: str, session_date: str, polled_at: str
    ) -> list[str]:
        try:
            res = await self._rest.get_dealer_heatmap_snapshot(ticker)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                logger.debug("No dealer-heatmap snapshot for %s (404)", ticker)
                return []
            logger.warning("dealer-heatmap snapshot failed for %s: %s", ticker, exc)
            return []

        if res.not_modified or not res.data:
            logger.debug("dealer-heatmap snapshot unchanged (304) for %s", ticker)
            return []

        payload = res.data.get("data", {})
        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "data": payload,
        }
        self._heatmap_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("dealer_heatmap", record, ticker=ticker)
        exps = payload.get("expirations")
        if isinstance(exps, list):
            return [str(e) for e in exps if e]
        return []

    async def _resolve_nearest_expirations(
        self,
        ticker: str,
        session_date: str,
        hint_expirations: list[str],
        count: int = 2,
    ) -> list[str]:
        cache_key = (session_date, ticker)
        if cache_key in self._expiry_cache:
            return self._expiry_cache[cache_key][:count]

        candidates = [e for e in hint_expirations if e >= session_date]
        if len(candidates) < count:
            try:
                breakdown = await self._rest.get_expiry_breakdown(ticker)
                raw_expiries = breakdown.get("expiries") or []
                for item in raw_expiries:
                    if isinstance(item, dict):
                        exp = str(item.get("expiry") or item.get("expiration") or "")
                    else:
                        exp = str(item)
                    if exp >= session_date:
                        candidates.append(exp)
            except Exception as exc:
                logger.warning(
                    "Failed to resolve expirations for %s: %s", ticker, exc
                )

        unique_sorted = sorted(set(candidates))
        if unique_sorted:
            self._expiry_cache[cache_key] = unique_sorted
        return unique_sorted[:count]

    async def _poll_chain_greeks(
        self,
        ticker: str,
        expiration: str,
        *,
        model: str,
        order: int,
        session_date: str,
        polled_at: str,
    ) -> None:
        try:
            chain = await self._rest.get_chain_greeks(
                ticker, expiration, model=model, order=order
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                logger.debug(
                    "No chain-greeks for %s exp=%s (404)", ticker, expiration
                )
                return
            logger.warning(
                "chain-greeks failed for %s exp=%s: %s", ticker, expiration, exc
            )
            return

        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "expiration": expiration,
            "model": model,
            "order": order,
            "data": chain,
        }
        self._greeks_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("chain_greeks", record, ticker=ticker)

    async def _poll_chain_snapshot(
        self,
        ticker: str,
        expiration: str,
        *,
        limit: int,
        session_date: str,
        polled_at: str,
        legacy_slice_limit: int | None = None,
    ) -> None:
        try:
            snap = await self._rest.get_chain_snapshot(
                ticker, expiration, limit=limit, max_pages=1
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                logger.debug(
                    "No chain-snapshot for %s exp=%s (404)", ticker, expiration
                )
                return
            logger.warning(
                "chain-snapshot failed for %s exp=%s: %s", ticker, expiration, exc
            )
            return

        if (
            self._config.multiplane_sidecar_enabled
            and ticker.upper() == "SPX"
            and expiration == session_date
        ):
            self._latest_spx_0dte_full = (session_date, polled_at, snap)
            if self._multiplane_chain_callback is not None:
                try:
                    self._multiplane_chain_callback("0dte", expiration, snap)
                except Exception:
                    logger.debug("multiplane_chain_callback error", exc_info=True)

        legacy_data = snap
        raw_contracts = snap.get("contracts")
        slice_cap = legacy_slice_limit or limit
        if isinstance(raw_contracts, list) and (
            len(raw_contracts) > slice_cap
            or any(
                isinstance(c, dict)
                and str(c.get("contract_symbol") or "").upper().startswith("SPXW")
                for c in raw_contracts
            )
        ):
            legacy_data = slice_nearest_atm_contracts(snap, limit=slice_cap)

        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "expiration": expiration,
            "source": "chain_snapshot",
            "data": legacy_data,
        }
        self._snapshot_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("chain_snapshot", record, ticker=ticker)

    def _emit_multiplane_record(
        self,
        *,
        ticker: str,
        plane_slot: str,
        expiration: str,
        dte_calendar: int,
        polled_at: str,
        session_date: str,
        snap: dict[str, Any],
    ) -> None:
        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "plane_slot": plane_slot,
            "expiration": expiration,
            "dte_calendar": dte_calendar,
            "source": "chain_snapshot",
            "data": snap,
        }
        self._multiplane_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("chain_snapshot_multiplane", record, ticker=ticker)
        if ticker.upper() == "SPX" and self._multiplane_chain_callback is not None:
            try:
                self._multiplane_chain_callback(plane_slot, expiration, snap)
            except Exception:
                logger.debug("multiplane_chain_callback error", exc_info=True)

    async def _resolve_all_expirations(
        self, ticker: str, session_date: str
    ) -> list[str]:
        cache_key = (session_date, ticker)
        cached = self._expiry_cache.get(cache_key)
        if cached and len(cached) >= 4:
            return cached
        await self._resolve_nearest_expirations(ticker, session_date, [], count=30)
        return self._expiry_cache.get(cache_key, [])

    async def poll_spx_multiplane_once(self) -> None:
        """Emit wide-wing SPX 0DTE (reusing cached single request) + poll 7D & 30D anchors."""
        if (
            not self._config.multiplane_sidecar_enabled
            or "SPX" not in self._config.index_tickers
        ):
            return
        if self.resolve_multiplane_intervals() is None:
            return

        session_date = today_et_str()
        polled_at = _utc_now_iso()

        if (
            self._latest_spx_0dte_full is not None
            and self._latest_spx_0dte_full[0] == session_date
        ):
            _, cached_at, full_0dte = self._latest_spx_0dte_full
            if self._last_emitted_0dte_polled_at != cached_at:
                self._emit_multiplane_record(
                    ticker="SPX",
                    plane_slot="0dte",
                    expiration=session_date,
                    dte_calendar=0,
                    polled_at=cached_at,
                    session_date=session_date,
                    snap=full_0dte,
                )
                self._last_emitted_0dte_polled_at = cached_at
        else:
            try:
                snap_0 = await self._rest.get_chain_snapshot(
                    "SPX",
                    session_date,
                    limit=self._config.spx_multiplane_page_limit,
                    max_pages=1,
                )
                self._latest_spx_0dte_full = (session_date, polled_at, snap_0)
                self._last_emitted_0dte_polled_at = polled_at
                self._emit_multiplane_record(
                    ticker="SPX",
                    plane_slot="0dte",
                    expiration=session_date,
                    dte_calendar=0,
                    polled_at=polled_at,
                    session_date=session_date,
                    snap=snap_0,
                )
            except Exception as exc:
                logger.warning("SPX 0DTE multiplane snapshot failed: %s", exc)

        exps = await self._resolve_all_expirations("SPX", session_date)
        brackets = select_bracket_expirations(session_date, exps)
        for slot, (exp_str, dte_cal) in brackets.items():
            try:
                snap = await self._rest.get_chain_snapshot(
                    "SPX",
                    exp_str,
                    limit=self._config.spx_multiplane_page_limit,
                    max_pages=1,
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    continue
                logger.warning(
                    "SPX %s multiplane chain-snapshot failed (%s): %s",
                    slot,
                    exp_str,
                    exc,
                )
                continue
            except Exception as exc:
                logger.warning(
                    "SPX %s multiplane chain-snapshot error (%s): %s",
                    slot,
                    exp_str,
                    exc,
                )
                continue
            self._emit_multiplane_record(
                ticker="SPX",
                plane_slot=slot,
                expiration=exp_str,
                dte_calendar=dte_cal,
                polled_at=_utc_now_iso(),
                session_date=session_date,
                snap=snap,
            )

    async def poll_equity_multiplane_once(self) -> None:
        """Poll bracketed (7D, 30D) chain_snapshot for MULTIPLANE_EQUITY_TICKERS only."""
        if not self._config.multiplane_sidecar_enabled:
            return
        if self.resolve_multiplane_intervals() is None:
            return

        session_date = today_et_str()
        for ticker in self._config.multiplane_equity_tickers:
            if ticker in self._config.index_tickers:
                continue
            exps = await self._resolve_all_expirations(ticker, session_date)
            brackets = select_bracket_expirations(session_date, exps)
            for slot, (exp_str, dte_cal) in brackets.items():
                try:
                    snap = await self._rest.get_chain_snapshot(
                        ticker,
                        exp_str,
                        limit=self._config.equity_multiplane_page_limit,
                        max_pages=1,
                    )
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code == 404:
                        continue
                    logger.warning(
                        "Equity %s %s multiplane chain-snapshot failed: %s",
                        ticker,
                        exp_str,
                        exc,
                    )
                    continue
                except Exception as exc:
                    logger.warning(
                        "Equity %s %s multiplane chain-snapshot error: %s",
                        ticker,
                        exp_str,
                        exc,
                    )
                    continue
                self._emit_multiplane_record(
                    ticker=ticker,
                    plane_slot=slot,
                    expiration=exp_str,
                    dte_calendar=dte_cal,
                    polled_at=_utc_now_iso(),
                    session_date=session_date,
                    snap=snap,
                )

    async def poll_macro_reference_once(
        self, session_date: str | None = None
    ) -> None:
        """Fetch daily SOFR, economic_calendar, and equity-only dividends/earnings (~10 units/day)."""
        target_date = session_date or today_et_str()
        if self._macro_fetched_date == target_date:
            return
        polled_at = _utc_now_iso()
        sess_d = date.fromisoformat(target_date)
        from_date = (sess_d - timedelta(days=14)).isoformat()

        def _write_ref(kind: str, tk: str, payload: dict[str, Any]) -> None:
            rec = {
                "_polled_at": polled_at,
                "session_date": target_date,
                "kind": kind,
                "ticker": tk,
                "as_of_utc": polled_at,
                "payload_json": serialize_jsonl_record(payload),
            }
            self._macro_ref_writer.append(rec, session_date=target_date)
            if self._relay is not None:
                self._relay.publish("macro_ref", rec, ticker=tk)

        try:
            sofr_raw = await self._rest.get_risk_free_rates(
                from_date, target_date, symbol="SOFR"
            )
            rates = sofr_raw.get("rates") if isinstance(sofr_raw, dict) else None
            chosen: dict[str, Any] = {}
            if isinstance(rates, list):
                valid_rows = [
                    r
                    for r in rates
                    if isinstance(r, dict)
                    and str(r.get("date") or "") <= target_date
                    and r.get("rate_pct") is not None
                ]
                if valid_rows:
                    chosen = max(valid_rows, key=lambda r: str(r.get("date") or ""))
            _write_ref("sofr", "", chosen or (sofr_raw if isinstance(sofr_raw, dict) else {}))
        except Exception as exc:
            logger.warning("Pre-open SOFR reference fetch failed: %s", exc)

        try:
            cal = await self._rest.get_economic_calendar()
            if isinstance(cal, dict):
                _write_ref("economic_calendar", "", cal)
        except Exception as exc:
            logger.warning("Pre-open economic_calendar fetch failed: %s", exc)

        index_set = {t.upper() for t in self._config.index_tickers}
        for tk in self._config.multiplane_equity_tickers:
            tk_u = tk.strip().upper()
            if not tk_u or tk_u in index_set or tk_u in ("SPX", "VIX"):
                continue
            try:
                div = await self._rest.get_dividends(tk_u)
                if isinstance(div, dict):
                    _write_ref("dividends", tk_u, div)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    logger.warning("Dividends fetch failed for %s: %s", tk_u, exc)
            except Exception as exc:
                logger.warning("Dividends fetch error for %s: %s", tk_u, exc)

            try:
                earn = await self._rest.get_stock_earnings(tk_u)
                if isinstance(earn, dict):
                    _write_ref("stock_earnings", tk_u, earn)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    logger.warning("Stock earnings fetch failed for %s: %s", tk_u, exc)
            except Exception as exc:
                logger.warning("Stock earnings fetch error for %s: %s", tk_u, exc)

        self._macro_fetched_date = target_date

    async def _run_multiplane_spx_loop(self, stop_event: asyncio.Event) -> None:
        # Stagger +45s on initial RTH entry to avoid colliding with 0DTE poll burst
        staggered = False
        while not stop_event.is_set():
            if is_rth_et():
                if not staggered:
                    staggered = True
                    if await self._sleep_or_stop(5.0, stop_event):
                        break
                intervals = self.resolve_multiplane_intervals()
                if intervals is None:
                    if await self._sleep_or_stop(60.0, stop_event):
                        break
                    continue
                try:
                    await self.poll_spx_multiplane_once()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in SPX multiplane poll cycle")
                if await self._sleep_or_stop(intervals[0], stop_event):
                    break
            else:
                staggered = False
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def _run_multiplane_equity_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            if is_rth_et():
                intervals = self.resolve_multiplane_intervals()
                if intervals is None:
                    if await self._sleep_or_stop(60.0, stop_event):
                        break
                    continue
                try:
                    await self.poll_equity_multiplane_once()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in equity multiplane poll cycle")
                if await self._sleep_or_stop(intervals[1], stop_event):
                    break
            else:
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def _run_macro_reference_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            cur_et = now_et()
            session_date = cur_et.strftime("%Y-%m-%d")
            raw_ref_file = (
                self._config.data_dir / "raw" / session_date / "rest_macro_reference.jsonl"
            )
            if (
                is_weekday_et(cur_et)
                and cur_et.time() >= time(9, 20)
                and self._macro_fetched_date != session_date
            ):
                if raw_ref_file.is_file() and raw_ref_file.stat().st_size > 0:
                    self._macro_fetched_date = session_date
                else:
                    try:
                        await self.poll_macro_reference_once(session_date)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("Unhandled error in macro reference fetch")
            if await self._sleep_or_stop(60.0, stop_event):
                break

    async def _poll_darkpool_levels(
        self, ticker: str, session_date: str, polled_at: str
    ) -> None:
        try:
            levels = await self._rest.get_darkpool_levels(ticker)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                logger.debug("No darkpool levels for %s (404)", ticker)
                return
            logger.warning("darkpool levels failed for %s: %s", ticker, exc)
            return

        if not levels:
            return

        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "data": levels,
        }
        self._darkpool_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("darkpool_levels", record, ticker=ticker)
