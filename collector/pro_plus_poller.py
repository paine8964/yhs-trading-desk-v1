"""Standalone Pro+ intraday REST poller with smart 0DTE gating and circuit breakers."""

from __future__ import annotations

import asyncio
import logging
import math
from datetime import datetime, time, timezone
from typing import TYPE_CHECKING, Any, Callable, Coroutine

import httpx

from collector.config import ET_TZ, CollectorConfig, is_rth_et, today_et_str
from collector.storage import JsonlAppender
from collector.yhs_rest import RestResult, YhsRestClient

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)

PRO_PLUS_CHANNELS: tuple[str, ...] = (
    "dealer_gex_live",
    "dealer_heatmap_live_gex",
    "dealer_heatmap_live_vex",
)

CHANNEL_DISCOVER_COMMANDS: dict[str, str] = {
    "dealer_gex_live": "derived.dealer_gex_live",
    "dealer_heatmap_live_gex": "derived.dealer_heatmap_live",
    "dealer_heatmap_live_vex": "derived.dealer_heatmap_live",
}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat(timespec="milliseconds")


def _extract_payload(raw: dict[str, Any]) -> dict[str, Any]:
    inner = raw.get("data")
    if isinstance(inner, dict):
        return inner
    return raw


class ProPlusPoller:
    """Isolated RTH poller for Nightwatch Pro+ live endpoints.

    Maintains dedicated JSONL appenders, per-channel capability/status tracking
    (closed enum: ``disabled`` | ``active`` | ``paused_quota`` | ``tier_unavailable``),
    ET-day smart 0DTE gating, quota headroom pausing/resuming, and independent
    HTTP 402/403 self-shutdown per channel.
    """

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        relay: ThinRelayHub | None = None,
        *,
        notifier: DiscordNotifier | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._relay = relay
        self._notifier = notifier

        self._gex_live_writer = JsonlAppender(
            config.data_dir, "rest_dealer_gex_live", flush_every=1
        )
        self._heatmap_gex_writer = JsonlAppender(
            config.data_dir, "rest_dealer_heatmap_live_gex", flush_every=1
        )
        self._heatmap_vex_writer = JsonlAppender(
            config.data_dir, "rest_dealer_heatmap_live_vex", flush_every=1
        )

        self._channel_status: dict[str, str] = self._init_channel_status()
        self._last_success_utc: dict[str, str | None] = {
            ch: None for ch in PRO_PLUS_CHANNELS
        }

        self._session_date: str | None = None
        self._expirations_by_ticker: dict[str, set[str]] = {}
        self._gex_live_404_skip: set[str] = set()
        self._gex_live_confirmed_0dte: set[str] = set()
        self._expiry_breakdown_probed: set[str] = set()
        self._initial_probe_done: asyncio.Event = asyncio.Event()

        # Adaptive SPX GEX heatmap cadence state (reset on ET session rollover)
        self._burst_wakeup_event: asyncio.Event = asyncio.Event()
        self._gex_poll_in_flight: bool = False
        self._last_gex_poll_utc: datetime | None = None
        self._last_gex_poll_spot: float | None = None
        self._burst_cycles_remaining: int = 0
        self._daily_bursts_used: int = 0

    def _init_channel_status(self) -> dict[str, str]:
        mode = self._config.pro_plus_mode
        if mode == "false":
            return {ch: "disabled" for ch in PRO_PLUS_CHANNELS}
        if mode == "true":
            status = {ch: "active" for ch in PRO_PLUS_CHANNELS}
        else:
            # mode == "auto": evaluate each channel independently against /v1/discover
            status = {
                ch: (
                    "active"
                    if self._rest.is_capability_available(cmd)
                    else "tier_unavailable"
                )
                for ch, cmd in CHANNEL_DISCOVER_COMMANDS.items()
            }
        if not self._config.pro_plus_heatmap_vex_enabled:
            status["dealer_heatmap_live_vex"] = "disabled"
        return status

    def close(self) -> None:
        for writer in (
            self._gex_live_writer,
            self._heatmap_gex_writer,
            self._heatmap_vex_writer,
        ):
            try:
                writer.close()
            except Exception:
                logger.exception("Error closing Pro+ poller writer")

    def _maybe_rollover_session(self, session_date: str) -> None:
        if self._session_date != session_date:
            old_event = self._initial_probe_done
            self._session_date = session_date
            self._expirations_by_ticker.clear()
            self._gex_live_404_skip.clear()
            self._gex_live_confirmed_0dte.clear()
            self._expiry_breakdown_probed.clear()
            self._initial_probe_done = asyncio.Event()
            self._burst_wakeup_event.clear()
            self._last_gex_poll_utc = None
            self._last_gex_poll_spot = None
            self._burst_cycles_remaining = 0
            self._daily_bursts_used = 0
            old_event.set()

    def _active_heatmap_gex_interval_sec(self, now_utc: datetime | None = None) -> int:
        if self._burst_cycles_remaining > 0:
            return self._config.pro_plus_heatmap_gex_burst_interval_sec
        ts = now_utc or _utc_now()
        et_t = ts.astimezone(ET_TZ).time()
        if time(15, 0) <= et_t <= time(16, 0):
            return min(
                self._config.pro_plus_heatmap_gex_interval_sec,
                self._config.pro_plus_heatmap_gex_tail_interval_sec,
            )
        return self._config.pro_plus_heatmap_gex_interval_sec

    def on_spot_tick(
        self, ticker: str, spot: float, now_utc: datetime | None = None
    ) -> None:
        """O(1) non-blocking spot observer waking GEX heatmap loop on >= trigger move."""
        if ticker.strip().upper() != "SPX":
            return
        if not math.isfinite(spot) or spot <= 0.0:
            return
        if self._channel_status.get("dealer_heatmap_live_gex") != "active":
            return
        if self._gex_poll_in_flight:
            return
        if self._last_gex_poll_spot is None or self._last_gex_poll_utc is None:
            return
        if self._burst_cycles_remaining > 0 or self._burst_wakeup_event.is_set():
            return
        if self._daily_bursts_used >= self._config.pro_plus_heatmap_gex_daily_burst_cap:
            return

        ts = now_utc or _utc_now()
        elapsed = (ts - self._last_gex_poll_utc).total_seconds()
        if elapsed < self._config.pro_plus_heatmap_gex_burst_interval_sec:
            return
        if abs(spot - self._last_gex_poll_spot) < self._config.pro_plus_heatmap_gex_spot_trigger_pts:
            return

        self._daily_bursts_used += 1
        self._burst_cycles_remaining = 2
        self._burst_wakeup_event.set()
        logger.info(
            "Adaptive SPX GEX burst triggered (|%.2f - %.2f| >= %.1f, daily_bursts=%d/%d)",
            spot,
            self._last_gex_poll_spot,
            self._config.pro_plus_heatmap_gex_spot_trigger_pts,
            self._daily_bursts_used,
            self._config.pro_plus_heatmap_gex_daily_burst_cap,
        )

    def is_0dte_eligible_today(self, ticker: str, session_date: str) -> bool | None:
        """Pure lookup of whether ``ticker`` is eligible for 0DTE on ``session_date``."""
        if session_date != self._session_date:
            return None
        tk = ticker.upper()
        if tk in self._gex_live_404_skip:
            return False
        if tk in self._expirations_by_ticker:
            return session_date in self._expirations_by_ticker[tk]
        if tk in self._gex_live_confirmed_0dte:
            return True
        return None

    def get_session_expirations(self, session_date: str) -> dict[str, set[str]]:
        """Return defensive copy of cached expirations for ``session_date``."""
        if session_date != self._session_date:
            return {}
        return {tk: set(exps) for tk, exps in self._expirations_by_ticker.items()}

    def get_status(self) -> dict[str, Any]:
        """Return closed-enum Pro+ poller status snapshot for Relay /capabilities."""
        session_date = today_et_str()
        return {
            "mode": self._config.pro_plus_mode,
            "tickers": list(self._config.pro_plus_tickers),
            "channels": dict(self._channel_status),
            "today_0dte_eligible": {
                tk: self.is_0dte_eligible_today(tk, session_date)
                for tk in self._config.pro_plus_tickers
            },
            "last_success_utc": dict(self._last_success_utc),
            "active_heatmap_gex_interval_sec": self._active_heatmap_gex_interval_sec(),
            "daily_bursts_used": self._daily_bursts_used,
        }

    def _check_quota_headroom(self, channel: str) -> bool:
        status = self._channel_status[channel]
        if status in ("disabled", "tier_unavailable"):
            return False
        if not self._rest.has_quota_headroom(self._config.pro_plus_min_quota_reserve):
            if status == "active":
                self._channel_status[channel] = "paused_quota"
                rem = getattr(self._rest, "last_quota_remaining", None)
                logger.warning(
                    "Pro+ channel %s paused: remaining quota below reserve %d (remaining=%s)",
                    channel,
                    self._config.pro_plus_min_quota_reserve,
                    rem,
                )
                if self._notifier is not None:
                    self._notifier.alert(
                        f"pro_plus_quota:{channel}",
                        f"Pro+ 通道 {channel} 配额熔断暂停",
                        f"月度剩余配额 `{rem}` 低于保留线 `{self._config.pro_plus_min_quota_reserve}`，已自动暂停该 Pro+ 轮询。",
                        level="warning",
                        fields={"通道": f"`{channel}`", "剩余配额": str(rem)},
                    )
            return False
        if status == "paused_quota":
            self._channel_status[channel] = "active"
            rem = getattr(self._rest, "last_quota_remaining", None)
            logger.info(
                "Pro+ channel %s resumed: quota headroom restored (remaining=%s)",
                channel,
                rem,
            )
            if self._notifier is not None:
                self._notifier.resolve(
                    f"pro_plus_quota:{channel}",
                    f"Pro+ 通道 {channel} 已恢复",
                    f"月度配额恢复至 `{rem}`，Pro+ 通道重新激活。",
                )
        return True

    def _mark_tier_unavailable(
        self, channel: str, status_code: int, ticker: str
    ) -> None:
        if self._channel_status[channel] != "tier_unavailable":
            self._channel_status[channel] = "tier_unavailable"
            logger.warning(
                "Pro+ channel %s received HTTP %d for %s; shutting down channel",
                channel,
                status_code,
                ticker,
            )
            if self._notifier is not None:
                self._notifier.alert(
                    f"pro_plus_tier:{channel}",
                    f"Pro+ 通道 {channel} 权限不可用 (HTTP {status_code})",
                    f"请求 `{ticker}` 返回 HTTP `{status_code}`，已独立关闭 `{channel}` 轮询，不影响主链。",
                    level="warning",
                    fields={"通道": f"`{channel}`", "标的": ticker},
                )

    def _record_expirations_from_payload(
        self, ticker: str, payload: dict[str, Any]
    ) -> None:
        raw_exps = payload.get("expirations")
        if isinstance(raw_exps, list):
            parsed = {str(e).strip() for e in raw_exps if e}
            if parsed:
                self._expirations_by_ticker[ticker] = parsed

    async def _probe_expiry_breakdown(self, ticker: str) -> None:
        getter = getattr(self._rest, "get_expiry_breakdown", None)
        if not callable(getter):
            return
        try:
            breakdown = await getter(ticker)
        except Exception as exc:
            logger.debug(
                "Pro+ expiry-breakdown fallback skipped for %s: %s", ticker, exc
            )
            return

        if isinstance(breakdown, RestResult):
            breakdown = _extract_payload(breakdown.data) if breakdown.data else None
        if not isinstance(breakdown, dict):
            return

        raw_expiries = breakdown.get("expiries") or breakdown.get("expirations") or []
        if not isinstance(raw_expiries, list):
            return

        parsed: set[str] = set()
        for item in raw_expiries:
            if isinstance(item, dict):
                exp = str(item.get("expiry") or item.get("expiration") or "").strip()
            else:
                exp = str(item).strip()
            if exp:
                parsed.add(exp)
        if parsed:
            self._expirations_by_ticker[ticker] = parsed

    async def poll_heatmap_live_once(self, metric: str) -> None:
        """Poll ``/v1/derived/heatmap/{ticker}/live?metric=<metric>`` for all Pro+ tickers."""
        if metric not in ("gex", "vex"):
            raise ValueError(f"Unsupported heatmap metric: {metric!r}")

        channel = f"dealer_heatmap_live_{metric}"
        if self._channel_status[channel] in ("disabled", "tier_unavailable"):
            if metric == "gex":
                self._initial_probe_done.set()
            return

        session_date = today_et_str()
        self._maybe_rollover_session(session_date)
        now_dt = _utc_now()
        polled_at = now_dt.isoformat(timespec="milliseconds")
        writer = (
            self._heatmap_gex_writer if metric == "gex" else self._heatmap_vex_writer
        )

        if metric == "gex":
            self._gex_poll_in_flight = True
            self._burst_wakeup_event.clear()
            if self._burst_cycles_remaining > 0:
                self._burst_cycles_remaining -= 1

        try:
            if not self._check_quota_headroom(channel):
                return

            for idx, ticker in enumerate(self._config.pro_plus_tickers):
                tk = ticker.upper()
                eligible = self.is_0dte_eligible_today(tk, session_date)
                if eligible is False:
                    continue

                if idx > 0 and not self._check_quota_headroom(channel):
                    return

                if eligible is None and tk != "SPX":
                    if tk not in self._expiry_breakdown_probed:
                        self._expiry_breakdown_probed.add(tk)
                        await self._probe_expiry_breakdown(tk)
                        eligible = self.is_0dte_eligible_today(tk, session_date)
                        if eligible is False:
                            continue
                        if not self._check_quota_headroom(channel):
                            return

                try:
                    res = await self._rest.get_dealer_heatmap_live(tk, metric=metric)
                except httpx.HTTPStatusError as exc:
                    status_code = exc.response.status_code
                    if status_code in (402, 403):
                        self._mark_tier_unavailable(channel, status_code, tk)
                        return
                    if status_code == 404:
                        logger.debug("No %s data for %s (404)", channel, tk)
                        continue
                    logger.warning("%s failed for %s: %s", channel, tk, exc)
                    continue

                if metric == "gex" and tk == "SPX" and res.status_code in (200, 304):
                    self._last_gex_poll_utc = now_dt

                if res.not_modified or not res.data:
                    if res.not_modified:
                        self._last_success_utc[channel] = polled_at
                        logger.debug("%s unchanged (304) for %s", channel, tk)
                    continue

                payload = _extract_payload(res.data)
                self._record_expirations_from_payload(tk, payload)
                if metric == "gex" and tk == "SPX":
                    raw_spot = payload.get("spot_usd")
                    if (
                        isinstance(raw_spot, (int, float))
                        and math.isfinite(raw_spot)
                        and raw_spot > 0
                    ):
                        self._last_gex_poll_spot = float(raw_spot)

                record = {
                    "_polled_at": polled_at,
                    "ticker": tk,
                    "metric": metric,
                    "data": payload,
                }
                writer.append(record, session_date=session_date)
                if self._relay is not None:
                    self._relay.publish(channel, record, ticker=tk)
                self._last_success_utc[channel] = polled_at
        finally:
            if metric == "gex":
                self._gex_poll_in_flight = False
                self._initial_probe_done.set()

    async def poll_gex_live_once(self) -> None:
        """Poll ``/v1/derived/dealer-gex/{ticker}/live`` for 0DTE-eligible Pro+ tickers."""
        channel = "dealer_gex_live"
        if self._channel_status[channel] in ("disabled", "tier_unavailable"):
            return

        session_date = today_et_str()
        self._maybe_rollover_session(session_date)
        polled_at = _utc_now_iso()

        if not self._check_quota_headroom(channel):
            return

        for idx, ticker in enumerate(self._config.pro_plus_tickers):
            tk = ticker.upper()
            eligible = self.is_0dte_eligible_today(tk, session_date)
            if eligible is False:
                continue

            if idx > 0 and not self._check_quota_headroom(channel):
                return

            if eligible is None and tk != "SPX":
                if tk not in self._expiry_breakdown_probed:
                    self._expiry_breakdown_probed.add(tk)
                    await self._probe_expiry_breakdown(tk)
                    eligible = self.is_0dte_eligible_today(tk, session_date)
                    if eligible is False:
                        continue
                    if not self._check_quota_headroom(channel):
                        return

            try:
                res = await self._rest.get_dealer_gex_live(tk)
            except httpx.HTTPStatusError as exc:
                status_code = exc.response.status_code
                if status_code in (402, 403):
                    self._mark_tier_unavailable(channel, status_code, tk)
                    return
                if status_code == 404:
                    self._gex_live_404_skip.add(tk)
                    self._gex_live_confirmed_0dte.discard(tk)
                    logger.info(
                        "dealer_gex_live returned 404 for %s on %s; skipping for rest of session",
                        tk,
                        session_date,
                    )
                    continue
                logger.warning("dealer_gex_live failed for %s: %s", tk, exc)
                continue

            if res.status_code in (200, 304) and (res.not_modified or res.data):
                self._gex_live_confirmed_0dte.add(tk)

            if res.not_modified or not res.data:
                if res.not_modified:
                    self._last_success_utc[channel] = polled_at
                    logger.debug("dealer_gex_live unchanged (304) for %s", tk)
                continue

            payload = _extract_payload(res.data)
            record = {
                "_polled_at": polled_at,
                "ticker": tk,
                "metric": "gex",
                "data": payload,
            }
            self._gex_live_writer.append(record, session_date=session_date)
            if self._relay is not None:
                self._relay.publish(channel, record, ticker=tk)
            self._last_success_utc[channel] = polled_at

    async def _sleep_or_stop(self, seconds: float, stop_event: asyncio.Event) -> bool:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False

    async def _wait_for_initial_probe(
        self, stop_event: asyncio.Event, timeout: float = 35.0
    ) -> None:
        if self._initial_probe_done.is_set() or stop_event.is_set():
            return
        probe_task = asyncio.create_task(self._initial_probe_done.wait())
        stop_task = asyncio.create_task(stop_event.wait())
        try:
            await asyncio.wait(
                {probe_task, stop_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for t in (probe_task, stop_task):
                if not t.done():
                    t.cancel()
            await asyncio.gather(probe_task, stop_task, return_exceptions=True)

    async def _sleep_or_wake(
        self,
        seconds: float,
        stop_event: asyncio.Event,
        wake_event: asyncio.Event | None = None,
    ) -> bool:
        if stop_event.is_set():
            return True
        if wake_event is None:
            return await self._sleep_or_stop(seconds, stop_event)
        if wake_event.is_set():
            return False
        stop_task = asyncio.create_task(stop_event.wait())
        wake_task = asyncio.create_task(wake_event.wait())
        try:
            await asyncio.wait(
                {stop_task, wake_task},
                timeout=seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            return stop_event.is_set()
        finally:
            for t in (stop_task, wake_task):
                if not t.done():
                    t.cancel()
            await asyncio.gather(stop_task, wake_task, return_exceptions=True)

    async def _run_heatmap_gex_loop(self, stop_event: asyncio.Event) -> None:
        channel = "dealer_heatmap_live_gex"
        while not stop_event.is_set():
            if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                break
            if is_rth_et():
                try:
                    await self.poll_heatmap_live_once("gex")
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in Pro+ %s poll cycle", channel)
                if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                    break
                sleep_sec = float(self._active_heatmap_gex_interval_sec())
                if await self._sleep_or_wake(
                    sleep_sec, stop_event, self._burst_wakeup_event
                ):
                    break
            else:
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def _run_rth_loop(
        self,
        stop_event: asyncio.Event,
        channel: str,
        interval_sec: int,
        poll_fn: Callable[[], Coroutine[Any, Any, None]],
    ) -> None:
        while not stop_event.is_set():
            if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                break
            if is_rth_et():
                try:
                    await poll_fn()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in Pro+ %s poll cycle", channel)
                if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                    break
                if await self._sleep_or_stop(interval_sec, stop_event):
                    break
            else:
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def _run_gex_live_loop(self, stop_event: asyncio.Event) -> None:
        channel = "dealer_gex_live"
        probed_session_date: str | None = None
        while not stop_event.is_set():
            if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                break
            if is_rth_et():
                current_date = today_et_str()
                self._maybe_rollover_session(current_date)
                if (
                    self._channel_status["dealer_heatmap_live_gex"] == "active"
                    and probed_session_date != current_date
                ):
                    await self._wait_for_initial_probe(stop_event)
                    probed_session_date = current_date
                    if stop_event.is_set():
                        break
                try:
                    await self.poll_gex_live_once()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled error in Pro+ %s poll cycle", channel)
                if self._channel_status[channel] in ("disabled", "tier_unavailable"):
                    break
                if await self._sleep_or_stop(
                    self._config.pro_plus_gex_live_interval_sec, stop_event
                ):
                    break
            else:
                if await self._sleep_or_stop(30.0, stop_event):
                    break

    async def run(self, stop_event: asyncio.Event) -> None:
        """Spawn RTH polling loops only for channels whose initial status is ``active``."""
        tasks: list[asyncio.Task[None]] = []
        if self._channel_status["dealer_heatmap_live_gex"] == "active":
            tasks.append(
                asyncio.create_task(
                    self._run_heatmap_gex_loop(stop_event),
                    name="poll-pro-plus-heatmap-gex",
                )
            )
        if self._channel_status["dealer_heatmap_live_vex"] == "active":
            tasks.append(
                asyncio.create_task(
                    self._run_rth_loop(
                        stop_event,
                        "dealer_heatmap_live_vex",
                        self._config.pro_plus_heatmap_vex_interval_sec,
                        lambda: self.poll_heatmap_live_once("vex"),
                    ),
                    name="poll-pro-plus-heatmap-vex",
                )
            )
        if self._channel_status["dealer_gex_live"] == "active":
            tasks.append(
                asyncio.create_task(
                    self._run_gex_live_loop(stop_event),
                    name="poll-pro-plus-gex-live",
                )
            )

        if not tasks:
            logger.info(
                "ProPlusPoller has no active channels (mode=%s); skipping background loops",
                self._config.pro_plus_mode,
            )
            self.close()
            return

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        except Exception:
            logger.exception("ProPlusPoller unexpected error; isolating from Pro hub")
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            return
        finally:
            self.close()
