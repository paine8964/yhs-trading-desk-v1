"""Async dual WebSocket recorder for Nightwatch streams (index-price, stock-trades, option-quotes, flow)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, time as dt_time, timedelta, timezone
import json
import logging
import re
import ssl
import time
from typing import TYPE_CHECKING, Any, Callable

import certifi
import websockets
from websockets.exceptions import ConnectionClosed

from collector.config import (
    CollectorConfig,
    is_rth_et,
    is_weekday_et,
    now_et,
    today_et_str,
)
from collector.intraday_poller import filter_preferred_spx_root
from collector.storage import JsonlAppender
from collector.yhs_rest import YhsRestClient

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


OCC_SYMBOL_RE = re.compile(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$")


def _norm_occ_symbol(raw: Any) -> str:
    sym = str(raw or "").strip().upper()
    if sym.startswith("O:"):
        sym = sym[2:].strip()
    return sym


def _extract_quote_price_pair(rec: dict[str, Any]) -> tuple[float | None, float | None]:
    raw_b = rec.get("bid_usd") if rec.get("bid_usd") is not None else rec.get("bid_price")
    raw_a = rec.get("ask_usd") if rec.get("ask_usd") is not None else rec.get("ask_price")
    b = float(raw_b) if isinstance(raw_b, (int, float)) and not isinstance(raw_b, bool) else None
    a = float(raw_a) if isinstance(raw_a, (int, float)) and not isinstance(raw_a, bool) else None
    return b, a


def _extract_quote_size_pair(rec: dict[str, Any]) -> tuple[int, int]:
    raw_bs = rec.get("bid_size")
    raw_as = rec.get("ask_size")
    bs = int(raw_bs) if isinstance(raw_bs, (int, float)) and not isinstance(raw_bs, bool) else 0
    as_ = int(raw_as) if isinstance(raw_as, (int, float)) and not isinstance(raw_as, bool) else 0
    return max(0, bs), max(0, as_)


@dataclass
class _CoalescedQuoteState:
    latest_record: dict[str, Any]
    relay_dirty: bool = True
    disk_urgent: bool = True
    disk_minor_dirty: bool = False
    last_disk_mono: float = -1e9
    last_disk_prices: tuple[float | None, float | None] | None = None
    last_disk_sizes: tuple[int, int] = (0, 0)


def _select_plane_ws_contracts(
    chain_payload: dict[str, Any],
    spot: float,
    quota: int,
    paired_atm_strikes: int,
) -> list[str]:
    if quota <= 0:
        return []
    raw_contracts = chain_payload.get("contracts")
    if not isinstance(raw_contracts, list) or not raw_contracts:
        return []

    filtered, _ = filter_preferred_spx_root(
        [c for c in raw_contracts if isinstance(c, dict)]
    )
    raw_spot = chain_payload.get("underlying_price_usd") or chain_payload.get("spot_usd")
    eff_spot = (
        float(raw_spot)
        if isinstance(raw_spot, (int, float)) and raw_spot > 0
        else spot
    )

    by_strike: dict[float, dict[str, str]] = {}
    for c in filtered:
        sym = _norm_occ_symbol(c.get("contract_symbol") or c.get("symbol"))
        if not OCC_SYMBOL_RE.fullmatch(sym):
            continue
        k_raw = c.get("strike_usd")
        if not isinstance(k_raw, (int, float)) or k_raw <= 0:
            continue
        right_raw = str(c.get("right") or "").strip().upper()
        right = "C" if right_raw.startswith("C") else ("P" if right_raw.startswith("P") else "")
        if not right:
            right = sym[-9]
        by_strike.setdefault(round(float(k_raw), 4), {})[right] = sym

    if not by_strike:
        return []

    chosen: list[str] = []
    chosen_set: set[str] = set()

    def _add(sym: str) -> None:
        if sym not in chosen_set and len(chosen) < quota:
            chosen_set.add(sym)
            chosen.append(sym)

    paired_strikes = sorted(
        (k for k, rights in by_strike.items() if "C" in rights and "P" in rights),
        key=lambda k: (abs(k - eff_spot), k),
    )[: max(0, paired_atm_strikes)]

    for k in paired_strikes:
        _add(by_strike[k]["C"])
        _add(by_strike[k]["P"])

    rem = quota - len(chosen)
    if rem > 0:
        put_budget = int(round(rem * 0.70))
        call_budget = rem - put_budget

        otm_puts = [
            by_strike[k]["P"]
            for k in sorted(by_strike.keys(), key=lambda x: (abs(x - eff_spot), -x))
            if k <= eff_spot and "P" in by_strike[k] and by_strike[k]["P"] not in chosen_set
        ]
        otm_calls = [
            by_strike[k]["C"]
            for k in sorted(by_strike.keys(), key=lambda x: (abs(x - eff_spot), x))
            if k >= eff_spot and "C" in by_strike[k] and by_strike[k]["C"] not in chosen_set
        ]

        for sym in otm_puts[:put_budget]:
            _add(sym)
        for sym in otm_calls[:call_budget]:
            _add(sym)

    if len(chosen) < quota:
        for k in sorted(by_strike.keys(), key=lambda x: (abs(x - eff_spot), x)):
            for r in ("P", "C"):
                sym = by_strike[k].get(r)
                if sym:
                    _add(sym)
                if len(chosen) >= quota:
                    break
            if len(chosen) >= quota:
                break

    return chosen


def allocate_3plane_ws_contracts(
    planes: dict[str, dict[str, Any]],
    spot: float,
    session_date: str,
    counts: tuple[int, int, int] = (110, 50, 40),
) -> list[str]:
    """Allocate up to 200 authentic listed SPXW contracts across (0DTE, 7D, 30D) planes."""
    c0, c7, c30 = counts
    total_cap = min(200, max(0, c0) + max(0, c7) + max(0, c30))
    if total_cap <= 0:
        return []

    def _unwrap(slot: str) -> dict[str, Any] | None:
        entry = planes.get(slot)
        if not isinstance(entry, dict):
            return None
        inner = entry.get("payload")
        if isinstance(inner, dict):
            return inner
        return entry

    selected: list[str] = []
    seen: set[str] = set()

    def _extend(items: list[str]) -> None:
        for sym in items:
            if sym not in seen and len(selected) < total_cap:
                seen.add(sym)
                selected.append(sym)

    p0 = _unwrap("0dte")
    if p0 is not None:
        _extend(_select_plane_ws_contracts(p0, spot, c0, paired_atm_strikes=30))
    elif spot > 0.0:
        _extend(build_atm_spxw_symbols(spot, session_date, count=min(c0, total_cap)))

    p7 = _unwrap("7d")
    if p7 is not None:
        _extend(_select_plane_ws_contracts(p7, spot, c7, paired_atm_strikes=10))

    p30 = _unwrap("30d")
    if p30 is not None:
        _extend(_select_plane_ws_contracts(p30, spot, c30, paired_atm_strikes=8))

    return selected[:200]


def build_atm_spxw_symbols(
    spot: float,
    session_date: str,
    count: int = 60,
    step: float = 5.0,
) -> list[str]:
    """Build `count` nearest-ATM SPXW 0DTE OCC contract symbols (without `O:` prefix)."""
    if count <= 0 or spot <= 0.0 or step <= 0.0:
        return []
    parts = session_date.strip().split("-")
    if len(parts) != 3:
        raise ValueError(f"Expected YYYY-MM-DD session_date, got {session_date!r}")
    yymmdd = f"{parts[0][-2:]}{parts[1]}{parts[2]}"
    atm = round(spot / step) * step

    symbols: list[str] = []
    ring = 0
    while len(symbols) < count:
        offsets = [0.0] if ring == 0 else [ring * step, -ring * step]
        for offset in offsets:
            strike = atm + offset
            if strike <= 0:
                continue
            strike_code = f"{int(round(strike * 1000)):08d}"
            for right in ("C", "P"):
                symbols.append(f"SPXW{yymmdd}{right}{strike_code}")
                if len(symbols) >= count:
                    return symbols
        ring += 1
    return symbols


class DualWsRecorder:
    """Manages both Nightwatch WS connections using dedicated YHS_WS_API_KEY."""

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        relay: ThinRelayHub | None = None,
        spot_callback: Callable[[str, float], None] | None = None,
        notifier: DiscordNotifier | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._relay = relay
        self._spot_callback = spot_callback
        self._notifier = notifier
        self._index_writer = JsonlAppender(config.data_dir, "ws_index_price")
        self._trades_writer = JsonlAppender(config.data_dir, "ws_stock_trades")
        self._option_quotes_writer = JsonlAppender(config.data_dir, "ws_option_quotes")
        self._flow_writer = JsonlAppender(config.data_dir, "ws_flow")
        self._flow_gapfill_writer = JsonlAppender(
            config.data_dir, "rest_flow_gapfill", flush_every=1
        )
        self._token_lock = asyncio.Lock()
        self._latest_spx_spot: float | None = None
        self._active_option_contracts: list[str] = []
        self._option_quotes_anchor_spot: float | None = None
        self._option_quotes_session_date: str | None = None
        self._option_quotes_last_emit_mono: dict[str, float] = {}
        self._option_quotes_throttled_count: int = 0
        self._option_quotes_rejected_invalid_count: int = 0
        self._coalescer_active: bool = False
        self._coalesced_bbo: dict[str, _CoalescedQuoteState] = {}
        self._multiplane_chains: dict[str, dict[str, Any]] = {}
        self._multiplane_dirty: bool = False
        self._option_quotes_sync_wakeup: asyncio.Event = asyncio.Event()
        self._last_index_price_mono: float = time.monotonic()
        self._last_option_quotes_mono: float = time.monotonic()
        self._last_stock_trades_mono: float = time.monotonic()
        self._subchannel_resub_mono: dict[str, float] = {}
        self._last_flow_mono: float = time.monotonic()
        self._last_flow_occurred_at_utc: datetime | None = None
        self._flow_gapfill_runs_by_date: dict[str, int] = {}
        self._gapfill_tasks: set[asyncio.Task[Any]] = set()
        self._silence_streak: dict[str, int] = {"market": 0, "flow": 0}
        self._disconnect_times: dict[str, list[float]] = {"market": [], "flow": []}

    def enable_coalescer_mode(self, enabled: bool) -> None:
        """Explicitly toggle 200ms trailing-edge coalescer mode."""
        self._coalescer_active = bool(enabled)

    def on_multiplane_chain_snapshot(
        self, plane_slot: str, expiration: str, chain_payload: dict[str, Any]
    ) -> None:
        """Receive authentic listed multiplane contracts from IntradayPoller."""
        slot = plane_slot.strip().lower()
        if slot not in ("0dte", "7d", "30d") or not isinstance(chain_payload, dict):
            return
        self._multiplane_chains[slot] = {
            "expiration": expiration,
            "session_date": today_et_str(),
            "payload": chain_payload,
        }
        raw_spot = chain_payload.get("underlying_price_usd") or chain_payload.get("spot_usd")
        if isinstance(raw_spot, (int, float)) and raw_spot > 0 and self._latest_spx_spot is None:
            self._latest_spx_spot = float(raw_spot)
        self._multiplane_dirty = True
        self._option_quotes_sync_wakeup.set()

    async def _get_fresh_stream_credentials(self) -> tuple[str, str, str]:
        """Fetch a fresh 10-min stream token using YHS_WS_API_KEY (0 quota units)."""
        async with self._token_lock:
            token_data = await self._rest.fetch_stream_token()
            token = token_data["token"]
            market_url = token_data.get("url") or self._config.default_ws_url
            flow_url = token_data.get("flow_url") or self._config.default_flow_ws_url
            logger.info(
                "Obtained WS stream token (expires_at=%s)",
                token_data.get("expires_at"),
            )
            return token, market_url, flow_url

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run both market and flow WebSocket loops until stop_event is set."""
        tasks = [
            asyncio.create_task(
                self._run_stream_loop("market", stop_event), name="ws-market"
            ),
            asyncio.create_task(
                self._run_stream_loop("flow", stop_event), name="ws-flow"
            ),
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            self._close_writers()

    def _close_writers(self) -> None:
        if self._coalesced_bbo:
            try:
                self.flush_option_quotes_coalescer(time.monotonic(), force=True)
            except Exception:
                logger.exception("Error draining option_quotes coalescer")
        for writer in (
            self._index_writer,
            self._trades_writer,
            self._option_quotes_writer,
            self._flow_writer,
            self._flow_gapfill_writer,
        ):
            try:
                writer.close()
            except Exception:
                logger.exception("Error closing JSONL writer")

    async def _run_stream_loop(
        self, stream_kind: str, stop_event: asyncio.Event
    ) -> None:
        backoff_sec = 2.0
        while not stop_event.is_set():
            try:
                token, market_url, flow_url = await self._get_fresh_stream_credentials()
                url = market_url if stream_kind == "market" else flow_url
                await self._connect_and_consume(stream_kind, url, token, stop_event)
                backoff_sec = 2.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if stop_event.is_set():
                    break
                logger.warning(
                    "WS[%s] disconnected/error: %s; reconnecting in %.1fs",
                    stream_kind,
                    exc,
                    backoff_sec,
                )
                if self._notifier is not None:
                    now_m = time.monotonic()
                    hist = [
                        t
                        for t in self._disconnect_times.get(stream_kind, [])
                        if (now_m - t) <= 300.0
                    ]
                    hist.append(now_m)
                    self._disconnect_times[stream_kind] = hist
                    exc_str = f"{type(exc).__name__}: {exc}"
                    is_auth = "401" in exc_str or "403" in exc_str
                    if is_auth or len(hist) >= 3:
                        self._notifier.alert(
                            f"ws_disconnect:{stream_kind}",
                            f"WS[{stream_kind}] 连接频繁断开/鉴权失败",
                            f"原因：{exc_str}",
                            level="error",
                            fields={
                                "通道": f"`WS[{stream_kind}]`",
                                "5分钟断开次数": str(len(hist)),
                                "自动动作": f"{backoff_sec:.0f}s 后自动重连",
                            },
                        )
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=backoff_sec)
                except asyncio.TimeoutError:
                    pass
                backoff_sec = min(backoff_sec * 2.0, 60.0)

    async def _connect_and_consume(
        self,
        stream_kind: str,
        url: str,
        token: str,
        stop_event: asyncio.Event,
    ) -> None:
        logger.info("WS[%s] connecting to %s", stream_kind, url)
        ssl_context = (
            ssl.create_default_context(cafile=certifi.where())
            if url.startswith("wss://")
            else None
        )
        async with websockets.connect(
            url,
            ssl=ssl_context,
            subprotocols=["dataplus-v1", token],
            compression="deflate",
            ping_interval=None,
            open_timeout=20,
            close_timeout=5,
            max_size=4 * 1024 * 1024,
        ) as ws:
            logger.info(
                "WS[%s] connected (subprotocol=%s)", stream_kind, ws.subprotocol
            )
            subscribed = False
            coalescer_task: asyncio.Task[None] | None = None
            now_init = time.monotonic()
            if stream_kind == "market":
                self._active_option_contracts = []
                self._option_quotes_anchor_spot = None
                self._option_quotes_session_date = None
                self._option_quotes_last_emit_mono.clear()
                self._subchannel_resub_mono.clear()
                self._last_index_price_mono = now_init
                self._last_option_quotes_mono = now_init
                self._last_stock_trades_mono = now_init
                if (
                    self._config.option_quotes_enabled
                    and self._config.multiplane_sidecar_enabled
                    and self._config.option_quotes_coalesce_ms > 0
                ):
                    self._coalescer_active = True
                    interval_s = max(0.05, self._config.option_quotes_coalesce_ms / 1000.0)

                    async def _coalescer_loop() -> None:
                        while not stop_event.is_set():
                            await asyncio.sleep(interval_s)
                            self.flush_option_quotes_coalescer(time.monotonic())

                    coalescer_task = asyncio.create_task(
                        _coalescer_loop(), name="option-quotes-coalescer"
                    )
            else:
                self._last_flow_mono = now_init

            try:
                await self._consume_ws_frames(ws, stream_kind, subscribed, stop_event)
            finally:
                if coalescer_task is not None:
                    coalescer_task.cancel()
                    await asyncio.gather(coalescer_task, return_exceptions=True)
                    self.flush_option_quotes_coalescer(time.monotonic(), force=True)
                    self._coalescer_active = False

    async def _consume_ws_frames(
        self,
        ws: Any,
        stream_kind: str,
        subscribed: bool,
        stop_event: asyncio.Event,
    ) -> None:
        while not stop_event.is_set():
            if stream_kind == "market" and subscribed:
                cur_et = now_et()
                if is_weekday_et(cur_et) and cur_et.time() >= dt_time(9, 25):
                    await self._maybe_preopen_rollover(
                        ws, session_date=cur_et.strftime("%Y-%m-%d")
                    )
                if self._option_quotes_sync_wakeup.is_set():
                    self._option_quotes_sync_wakeup.clear()
                    if self._latest_spx_spot is not None and self._config.option_quotes_enabled:
                        await self._maybe_sync_option_quotes(ws, self._latest_spx_spot)

            if (
                stream_kind == "market"
                and subscribed
                and is_rth_et()
            ):
                if (
                    self._config.index_tickers
                    and self._config.index_price_silence_timeout_sec > 0.0
                ):
                    silent_sec = time.monotonic() - self._last_index_price_mono
                    if silent_sec >= self._config.index_price_silence_timeout_sec:
                        logger.warning(
                            "WS[market] index-price silent for %.1fs during RTH "
                            "(>= %.1fs); forcing reconnect to recover upstream subscription",
                            silent_sec,
                            self._config.index_price_silence_timeout_sec,
                        )
                        self._silence_streak["market"] = self._silence_streak.get("market", 0) + 1
                        streak = self._silence_streak["market"]
                        if self._notifier is not None:
                            self._notifier.alert(
                                "ws_silence:market",
                                "WS[market] index-price 上游静默断流",
                                (
                                    f"美东盘中已连续 **{silent_sec:.0f} 秒** 未收到 `index-price` 数据帧"
                                    "（上游静默停推或连接假死），正在自动换 token 重连。"
                                ),
                                level="error" if streak >= 2 else "warning",
                                fields={
                                    "通道": "`WS[market] / index-price`",
                                    "连续触发次数": str(streak),
                                    "阈值": f"{self._config.index_price_silence_timeout_sec:.0f}s",
                                },
                                force=(streak == 2),
                            )
                        return
                if await self._check_market_subchannel_watchdogs(ws):
                    return
            elif (
                stream_kind == "flow"
                and subscribed
                and self._config.flow_silence_timeout_sec > 0.0
                and is_rth_et()
            ):
                silent_sec = time.monotonic() - self._last_flow_mono
                if silent_sec >= self._config.flow_silence_timeout_sec:
                    logger.warning(
                        "WS[flow] silent for %.1fs during RTH "
                        "(>= %.1fs); forcing reconnect to recover upstream subscription",
                        silent_sec,
                        self._config.flow_silence_timeout_sec,
                    )
                    self._silence_streak["flow"] = self._silence_streak.get("flow", 0) + 1
                    streak = self._silence_streak["flow"]
                    if self._notifier is not None:
                        self._notifier.alert(
                            "ws_silence:flow",
                            "WS[flow] 期权流上游静默断流",
                            (
                                f"美东盘中已连续 **{silent_sec:.0f} 秒** 未收到任何有效 `flow` 数据帧"
                                "（上游静默停推或连接假死），正在自动换 token 重连。"
                            ),
                            level="error" if streak >= 2 else "warning",
                            fields={
                                "通道": "`WS[flow]`",
                                "连续触发次数": str(streak),
                                "阈值": f"{self._config.flow_silence_timeout_sec:.0f}s",
                            },
                            force=(streak == 2),
                        )
                    return

            try:
                raw_msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
            except asyncio.TimeoutError:
                continue
            except ConnectionClosed as exc:
                logger.warning(
                    "WS[%s] closed by server (code=%s reason=%s)",
                    stream_kind,
                    exc.code,
                    exc.reason,
                )
                return

            if isinstance(raw_msg, bytes):
                raw_msg = raw_msg.decode("utf-8", errors="replace")

            try:
                msg = json.loads(raw_msg)
            except json.JSONDecodeError:
                logger.warning(
                    "WS[%s] received non-JSON frame: %s", stream_kind, raw_msg[:200]
                )
                continue

            if not isinstance(msg, dict):
                continue

            msg_type = str(msg.get("type", "")).lower()

            if msg_type == "ping":
                await ws.send(json.dumps({"type": "pong"}))
                continue

            if msg_type == "hello":
                logger.info("WS[%s] hello: %s", stream_kind, msg)
                if not subscribed:
                    await self._send_subscriptions(ws, stream_kind)
                    subscribed = True
                    if stream_kind == "flow":
                        self._maybe_schedule_flow_gapfill()
                continue

            if msg_type in ("subscribed", "ack", "error", "warning"):
                log_fn = logger.error if msg_type == "error" else logger.info
                log_fn("WS[%s] control frame: %s", stream_kind, msg)
                if msg_type == "error" and self._notifier is not None:
                    self._notifier.alert(
                        f"ws_ctrl_error:{stream_kind}",
                        f"WS[{stream_kind}] 收到上游错误帧",
                        f"服务端返回 error 控制帧：`{json.dumps(msg, ensure_ascii=False)[:500]}`",
                        level="error",
                        fields={"通道": f"`WS[{stream_kind}]`"},
                    )
                continue

            spx_spot = self._handle_data_frame(stream_kind, msg)
            if (
                stream_kind == "market"
                and subscribed
                and spx_spot is not None
                and self._config.option_quotes_enabled
            ):
                await self._maybe_sync_option_quotes(ws, spx_spot)

    async def _check_market_subchannel_watchdogs(
        self, ws: Any, now_mono: float | None = None
    ) -> bool:
        """Two-step RTH silence recovery (Step 1 in-band resubscribe, Step 2 full reconnect)."""
        now_m = time.monotonic() if now_mono is None else float(now_mono)

        if (
            self._config.option_quotes_enabled
            and self._active_option_contracts
            and self._config.option_quotes_silence_timeout_sec > 0.0
        ):
            silent_oq = now_m - self._last_option_quotes_mono
            if silent_oq >= self._config.option_quotes_silence_timeout_sec:
                resub_at = self._subchannel_resub_mono.get("option_quotes")
                if resub_at is None:
                    logger.warning(
                        "WS[market] option-quotes silent for %.1fs; sending in-band resubscribe (%d contracts)",
                        silent_oq,
                        len(self._active_option_contracts),
                    )
                    self._subchannel_resub_mono["option_quotes"] = now_m
                    await ws.send(
                        json.dumps(
                            {
                                "type": "subscribe",
                                "channel": "option-quotes",
                                "contracts": list(self._active_option_contracts),
                            }
                        )
                    )
                elif (now_m - resub_at) >= 30.0:
                    logger.warning(
                        "WS[market] option-quotes still silent %.1fs after in-band resubscribe; forcing reconnect",
                        now_m - resub_at,
                    )
                    if self._notifier is not None:
                        self._notifier.alert(
                            "ws_silence:option_quotes",
                            "WS[market] option-quotes 静默重订无效，强制重连",
                            f"带内重发订阅后仍静默 **{silent_oq:.0f}s**，正在切换新 Token 重连。",
                            level="warning",
                        )
                    return True

        if (
            self._config.stock_tickers
            and self._config.stock_trades_silence_timeout_sec > 0.0
        ):
            silent_st = now_m - self._last_stock_trades_mono
            if silent_st >= self._config.stock_trades_silence_timeout_sec:
                resub_at = self._subchannel_resub_mono.get("stock_trades")
                if resub_at is None:
                    logger.warning(
                        "WS[market] stock-trades silent for %.1fs; sending in-band resubscribe",
                        silent_st,
                    )
                    self._subchannel_resub_mono["stock_trades"] = now_m
                    await ws.send(
                        json.dumps(
                            {
                                "type": "subscribe",
                                "channel": "stock-trades",
                                "tickers": list(self._config.stock_tickers),
                            }
                        )
                    )
                elif (now_m - resub_at) >= 30.0:
                    if self._notifier is not None:
                        self._notifier.alert(
                            "ws_silence:stock_trades",
                            "WS[market] stock-trades 静默重订无效，强制重连",
                            f"带内重发订阅后仍静默 **{silent_st:.0f}s**，正在切换新 Token 重连。",
                            level="warning",
                        )
                    return True

        return False

    async def _maybe_preopen_rollover(
        self, ws: Any, session_date: str | None = None
    ) -> None:
        """At >=09:25 ET, unconditionally drop yesterday's expired contracts even if spot is None."""
        if not self._config.option_quotes_enabled:
            return
        target_date = session_date or today_et_str()
        if (
            self._option_quotes_session_date is None
            or self._option_quotes_session_date == target_date
        ):
            return

        if self._active_option_contracts:
            stale = list(self._active_option_contracts)
            for sym in stale:
                self._option_quotes_last_emit_mono.pop(sym.upper(), None)
                self._coalesced_bbo.pop(sym.upper(), None)
            await ws.send(
                json.dumps(
                    {
                        "type": "unsubscribe",
                        "channel": "option-quotes",
                        "contracts": stale,
                    }
                )
            )
            logger.info(
                "WS[market] pre-open rollover unsubscribed %d stale contracts from %s",
                len(stale),
                self._option_quotes_session_date,
            )
            self._active_option_contracts = []

        self._multiplane_chains.clear()
        self._option_quotes_anchor_spot = None
        self._option_quotes_session_date = target_date
        if self._latest_spx_spot is not None and self._latest_spx_spot > 0.0:
            await self._maybe_sync_option_quotes(ws, self._latest_spx_spot)

    def _maybe_schedule_flow_gapfill(self) -> None:
        if not self._config.flow_gapfill_enabled or not is_rth_et():
            return
        last_ts = self._last_flow_occurred_at_utc
        if last_ts is None:
            return
        now_u = datetime.now(timezone.utc)
        gap_sec = (now_u - last_ts).total_seconds()
        if gap_sec < 5.0:
            return
        session_date = today_et_str()
        used = self._flow_gapfill_runs_by_date.get(session_date, 0)
        if used >= self._config.flow_gapfill_max_daily_runs:
            return
        self._flow_gapfill_runs_by_date[session_date] = used + 1
        start_u = last_ts - timedelta(seconds=2.0)
        task = asyncio.create_task(
            self._run_flow_gapfill(session_date, start_u, now_u),
            name="ws-flow-gapfill",
        )
        self._gapfill_tasks.add(task)
        task.add_done_callback(self._gapfill_tasks.discard)

    async def _run_flow_gapfill(
        self, session_date: str, start_utc: datetime, end_utc: datetime
    ) -> int:
        """Fetch missing core-ticker flow rows during a WS[flow] RTH reconnect gap."""
        tickers = ("SPX", *self._config.multiplane_equity_tickers)
        try:
            rows = await self._rest.get_flow_trades_window(
                session_date,
                tickers,
                start_utc,
                end_utc,
                max_pages=self._config.flow_gapfill_max_pages,
            )
        except Exception as exc:
            logger.warning("WS[flow] REST auto gap-fill failed: %s", exc)
            return 0

        if not rows:
            return 0

        win_start_iso = start_utc.isoformat().replace("+00:00", "Z")
        win_end_iso = end_utc.isoformat().replace("+00:00", "Z")
        received_iso = _utc_now_iso()
        written = 0
        for row in rows:
            rec = self._normalize_flow_record(row, received_iso)
            if rec is None:
                continue
            rec["_gap_window_start"] = win_start_iso
            rec["_gap_window_end"] = win_end_iso
            self._flow_gapfill_writer.append(rec, session_date=session_date)
            written += 1
            if self._relay is not None:
                tk = str(
                    rec.get("ticker")
                    or rec.get("underlying_symbol")
                    or rec.get("underlying")
                    or ""
                )
                self._relay.publish("flow_gapfill", rec, ticker=tk)

        logger.info(
            "WS[flow] REST auto gap-fill recovered %d rows over [%s, %s]",
            written,
            win_start_iso,
            win_end_iso,
        )
        return written

    async def _send_subscriptions(self, ws: Any, stream_kind: str) -> None:
        if stream_kind == "market":
            if self._config.index_tickers:
                payload = {
                    "type": "subscribe",
                    "channel": "index-price",
                    "tickers": list(self._config.index_tickers),
                }
                await ws.send(json.dumps(payload))
                logger.info(
                    "WS[market] subscribed index-price: %s",
                    list(self._config.index_tickers),
                )
            if self._config.stock_tickers:
                payload = {
                    "type": "subscribe",
                    "channel": "stock-trades",
                    "tickers": list(self._config.stock_tickers),
                }
                await ws.send(json.dumps(payload))
                logger.info(
                    "WS[market] subscribed stock-trades: %s",
                    list(self._config.stock_tickers),
                )
            if self._config.option_quotes_enabled and self._latest_spx_spot is not None:
                await self._maybe_sync_option_quotes(ws, self._latest_spx_spot)
        else:
            payload: dict[str, Any] = {"type": "subscribe", "channel": "flow"}
            if self._config.flow_filter_tickers:
                payload["tickers"] = sorted(self._config.flow_filter_tickers)
            await ws.send(json.dumps(payload))
            logger.info(
                "WS[flow] subscribed flow (filter=%s)",
                sorted(self._config.flow_filter_tickers) or "ALL",
            )

    async def _maybe_sync_option_quotes(self, ws: Any, spx_spot: float) -> None:
        """Subscribe or recenter SPXW option-quotes (3-plane 200-cap when multiplane active)."""
        if not self._config.option_quotes_enabled or spx_spot <= 0.0:
            return
        session_date = today_et_str()
        use_3plane = bool(
            self._config.multiplane_sidecar_enabled and self._multiplane_chains
        )
        recenter_pts = (
            self._config.option_quotes_3plane_recenter_pts
            if use_3plane
            else self._config.option_quotes_recenter_pts
        )
        needs_sync = (
            not self._active_option_contracts
            or self._option_quotes_session_date != session_date
            or self._option_quotes_anchor_spot is None
            or self._multiplane_dirty
            or abs(spx_spot - self._option_quotes_anchor_spot) >= recenter_pts
        )
        if not needs_sync:
            return

        if use_3plane:
            desired = allocate_3plane_ws_contracts(
                self._multiplane_chains,
                spx_spot,
                session_date,
                counts=self._config.option_quotes_3plane_counts,
            )
        else:
            desired = build_atm_spxw_symbols(
                spx_spot,
                session_date,
                count=self._config.option_quotes_atm_count,
                step=self._config.option_quotes_strike_step,
            )
        if not desired:
            return
        desired = desired[:200]
        self._multiplane_dirty = False

        current_set = set(self._active_option_contracts)
        desired_set = set(desired)
        to_unsub = [sym for sym in self._active_option_contracts if sym not in desired_set]
        to_sub = [sym for sym in desired if sym not in current_set]

        if to_unsub:
            for sym in to_unsub:
                self._option_quotes_last_emit_mono.pop(sym.upper(), None)
                self._coalesced_bbo.pop(sym.upper(), None)
            await ws.send(
                json.dumps(
                    {
                        "type": "unsubscribe",
                        "channel": "option-quotes",
                        "contracts": to_unsub,
                    }
                )
            )
        if to_sub:
            await ws.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "channel": "option-quotes",
                        "contracts": to_sub,
                    }
                )
            )

        self._active_option_contracts = desired
        self._option_quotes_anchor_spot = spx_spot
        self._option_quotes_session_date = session_date
        logger.info(
            "WS[market] option-quotes synced (date=%s spot=%.2f active=%d +sub=%d -unsub=%d sample=%s)",
            session_date,
            spx_spot,
            len(desired),
            len(to_sub),
            len(to_unsub),
            desired[:2],
        )

    def flush_option_quotes_coalescer(
        self, now_mono: float | None = None, *, force: bool = False
    ) -> None:
        """Emit 1 compact 5Hz option_quotes_batch to Relay and price/size-deadbanded flat rows to disk."""
        if not self._coalesced_bbo:
            return
        now_m = time.monotonic() if now_mono is None else float(now_mono)
        min_disk_interval = max(1.0, self._config.option_quotes_min_interval_sec)

        relay_rows: list[dict[str, Any]] = []
        for _sym, st in self._coalesced_bbo.items():
            if st.relay_dirty:
                relay_rows.append(dict(st.latest_record))
                st.relay_dirty = False

            should_write_disk = (
                (force and (st.disk_urgent or st.disk_minor_dirty))
                or st.disk_urgent
                or (
                    st.disk_minor_dirty
                    and (now_m - st.last_disk_mono) + 1e-9 >= min_disk_interval
                )
            )
            if should_write_disk:
                disk_row = dict(st.latest_record)
                disk_row.pop("ticker", None)
                self._option_quotes_writer.append(disk_row)
                st.last_disk_mono = now_m
                st.last_disk_prices = _extract_quote_price_pair(disk_row)
                st.last_disk_sizes = _extract_quote_size_pair(disk_row)
                st.disk_urgent = False
                st.disk_minor_dirty = False

        if relay_rows and self._relay is not None:
            self._relay.publish(
                "option_quotes_batch",
                {
                    "as_of_utc": _utc_now_iso(),
                    "count": len(relay_rows),
                    "rows": relay_rows,
                },
                ticker="SPX",
            )

    def _handle_data_frame(self, stream_kind: str, msg: dict[str, Any]) -> float | None:
        received_at = _utc_now_iso()
        channel = str(msg.get("channel", "")).lower()

        raw_rows = msg.get("rows")
        if isinstance(raw_rows, list):
            items = [r for r in raw_rows if isinstance(r, dict)]
        elif isinstance(msg.get("data"), dict):
            items = [msg["data"]]
        else:
            items = [msg]

        if stream_kind == "flow" or channel == "flow":
            for item in items:
                record = self._normalize_flow_record(item, received_at)
                if record is not None:
                    self._last_flow_mono = time.monotonic()
                    occ_dt = YhsRestClient._parse_flow_utc(
                        record.get("occurred_at")
                        or record.get("bucket_end_at")
                        or record.get("bucket_start_at")
                    )
                    if occ_dt is not None:
                        if (
                            self._last_flow_occurred_at_utc is None
                            or occ_dt > self._last_flow_occurred_at_utc
                        ):
                            self._last_flow_occurred_at_utc = occ_dt
                    if self._silence_streak.get("flow", 0) > 0:
                        self._silence_streak["flow"] = 0
                        if self._notifier is not None:
                            self._notifier.resolve(
                                "ws_silence:flow",
                                "WS[flow] 期权流已恢复",
                                "重连后已重新收到有效 `flow` 数据帧，采集恢复正常。",
                                fields={"通道": "`WS[flow]`"},
                            )
                    self._flow_writer.append(record)
                    if self._relay is not None:
                        tk = str(
                            record.get("ticker")
                            or record.get("underlying_symbol")
                            or record.get("underlying")
                            or ""
                        )
                        self._relay.publish("flow", record, ticker=tk)
            return None

        latest_spx_spot: float | None = None
        for item in items:
            record = dict(item)
            record["_received_at"] = received_at
            tk = str(record.get("ticker") or record.get("symbol") or "")
            if channel in ("option-quotes", "option_quotes") or (
                not channel
                and (
                    "contract_symbol" in record
                    or (
                        ("bid_price" in record or "ask_price" in record)
                        and str(record.get("symbol") or record.get("contract") or "").startswith("SPXW")
                    )
                )
            ):
                sym = _norm_occ_symbol(
                    record.get("contract_symbol")
                    or record.get("symbol")
                    or record.get("contract")
                )
                if not sym or not OCC_SYMBOL_RE.fullmatch(sym):
                    self._option_quotes_rejected_invalid_count += 1
                    continue

                record["contract_symbol"] = sym
                record.pop("ticker", None)
                self._last_option_quotes_mono = time.monotonic()
                self._subchannel_resub_mono.pop("option_quotes", None)

                if self._coalescer_active:
                    cur_prices = _extract_quote_price_pair(record)
                    cur_sizes = _extract_quote_size_pair(record)
                    existing = self._coalesced_bbo.get(sym)
                    if existing is None:
                        self._coalesced_bbo[sym] = _CoalescedQuoteState(
                            latest_record=record,
                            relay_dirty=True,
                            disk_urgent=True,
                        )
                    else:
                        existing.latest_record = record
                        existing.relay_dirty = True
                        if existing.last_disk_prices is None or cur_prices != existing.last_disk_prices:
                            existing.disk_urgent = True
                        else:
                            prev_bs, prev_as = existing.last_disk_sizes
                            cur_bs, cur_as = cur_sizes
                            d_bs = abs(cur_bs - prev_bs)
                            d_as = abs(cur_as - prev_as)
                            large_b = d_bs >= 10 and (d_bs / max(prev_bs, 1)) >= 0.25
                            large_a = d_as >= 10 and (d_as / max(prev_as, 1)) >= 0.25
                            if large_b or large_a:
                                existing.disk_urgent = True
                            elif (cur_bs, cur_as) != (prev_bs, prev_as):
                                existing.disk_minor_dirty = True
                    continue

                min_interval = self._config.option_quotes_min_interval_sec
                if min_interval > 0.0 and sym:
                    now_mono = time.monotonic()
                    last_mono = self._option_quotes_last_emit_mono.get(sym)
                    if last_mono is not None and (now_mono - last_mono) < min_interval:
                        self._option_quotes_throttled_count += 1
                        continue
                    self._option_quotes_last_emit_mono[sym] = now_mono

                self._option_quotes_writer.append(record)
                if self._relay is not None:
                    opt_tk = str(
                        item.get("ticker")
                        or record.get("underlying_symbol")
                        or record.get("underlying")
                        or ("SPX" if sym.startswith("SPXW") else "")
                    )
                    self._relay.publish("option_quotes", record, ticker=opt_tk)
            elif channel == "index-price" or (
                not channel and record.get("ticker") in self._config.index_tickers
            ):
                self._last_index_price_mono = time.monotonic()
                if self._silence_streak.get("market", 0) > 0:
                    self._silence_streak["market"] = 0
                    if self._notifier is not None:
                        self._notifier.resolve(
                            "ws_silence:market",
                            "WS[market] index-price 已恢复",
                            "重连后已重新收到 `index-price` 数据帧，采集恢复正常。",
                            fields={"通道": "`WS[market] / index-price`"},
                        )
                self._index_writer.append(record)
                if self._relay is not None:
                    self._relay.publish("index_price", record, ticker=tk)
                raw_px = None
                for key in (
                    "index_points",
                    "price_usd",
                    "price",
                    "spot_usd",
                    "value",
                    "close",
                ):
                    cand = record.get(key)
                    if cand is not None and not isinstance(cand, bool):
                        raw_px = cand
                        break
                if isinstance(raw_px, (int, float)):
                    px_f = float(raw_px)
                    if tk.upper() == "SPX" and px_f > 0.0:
                        self._latest_spx_spot = px_f
                        latest_spx_spot = px_f
                    if self._spot_callback is not None and tk:
                        try:
                            self._spot_callback(tk, px_f)
                        except Exception:
                            logger.debug("spot_callback error ignored", exc_info=True)
            else:
                self._last_stock_trades_mono = time.monotonic()
                self._subchannel_resub_mono.pop("stock_trades", None)
                self._trades_writer.append(record)
                if self._relay is not None:
                    self._relay.publish("stock_trades", record, ticker=tk)
        return latest_spx_spot

    def _normalize_flow_record(
        self, payload: dict[str, Any], received_at: str
    ) -> dict[str, Any] | None:
        # Keep single-leg orders and multi-leg packages; drop noise/heartbeat records
        record_kind = str(
            payload.get("kind")
            or payload.get("record_type")
            or payload.get("flow_type")
            or ""
        ).lower()
        if record_kind and record_kind not in ("order", "package"):
            return None

        if self._config.flow_filter_tickers:
            ticker = str(
                payload.get("ticker")
                or payload.get("underlying_symbol")
                or payload.get("underlying")
                or ""
            ).upper()
            if ticker and ticker not in self._config.flow_filter_tickers:
                return None

        record = dict(payload)
        record["_received_at"] = received_at
        return record

    def summary_counts(self) -> dict[str, int]:
        return {
            "ws_index_price": self._index_writer.records_written,
            "ws_stock_trades": self._trades_writer.records_written,
            "ws_option_quotes": self._option_quotes_writer.records_written,
            "ws_flow": self._flow_writer.records_written,
        }
