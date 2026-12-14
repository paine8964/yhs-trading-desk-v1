"""Intraday REST snapshot poller (09:30-16:00 ET) for SPX 0DTE and custom equity tickers."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import httpx

from collector.config import CollectorConfig, is_rth_et, today_et_str
from collector.storage import JsonlAppender
from collector.yhs_rest import YhsRestClient

if TYPE_CHECKING:
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class IntradayPoller:
    """Polls GEX, dealer heatmap, and 2nd-order chain Greeks during US regular hours."""

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        relay: ThinRelayHub | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._relay = relay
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
        # Cache nearest expirations per (session_date, ticker) to avoid redundant calls
        self._expiry_cache: dict[tuple[str, str], list[str]] = {}

    def close(self) -> None:
        for writer in (
            self._gex_writer,
            self._heatmap_writer,
            self._greeks_writer,
            self._spx_greeks_sidecar_writer,
            self._snapshot_writer,
            self._darkpool_writer,
        ):
            try:
                writer.close()
            except Exception:
                logger.exception("Error closing poller writer")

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
            await self._poll_chain_snapshot(
                "SPX",
                session_date,
                limit=self._config.spx_chain_page_limit,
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

        record = {
            "_polled_at": polled_at,
            "ticker": ticker,
            "expiration": expiration,
            "source": "chain_snapshot",
            "data": snap,
        }
        self._snapshot_writer.append(record, session_date=session_date)
        if self._relay is not None:
            self._relay.publish("chain_snapshot", record, ticker=ticker)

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
