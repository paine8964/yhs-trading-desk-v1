"""Async dual WebSocket recorder for Nightwatch streams (index-price, stock-trades, option-quotes, flow)."""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable

import certifi
import websockets
from websockets.exceptions import ConnectionClosed

from collector.config import CollectorConfig, is_rth_et, today_et_str
from collector.storage import JsonlAppender
from collector.yhs_rest import YhsRestClient

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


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
        self._token_lock = asyncio.Lock()
        self._latest_spx_spot: float | None = None
        self._active_option_contracts: list[str] = []
        self._option_quotes_anchor_spot: float | None = None
        self._option_quotes_session_date: str | None = None
        # [Change 2026-12-17 | Per-contract option-quotes leading-edge throttle]
        # Maps normalized contract_symbol -> monotonic timestamp of last persisted/relayed quote.
        # Bounded by active subscribed contracts; pruned on unsubscribe/reconnect.
        self._option_quotes_last_emit_mono: dict[str, float] = {}
        self._option_quotes_throttled_count: int = 0
        # [Change 2026-12-17 | RTH index-price silence watchdog]
        # Tracks monotonic time of last index-price frame on the current WS[market] connection.
        self._last_index_price_mono: float = time.monotonic()
        # [Change 2026-12-19 | RTH flow silence watchdog]
        # Tracks monotonic time of last accepted flow record on the current WS[flow] connection.
        self._last_flow_mono: float = time.monotonic()
        # Consecutive silence watchdog triggers & recent disconnect timestamps (5-min window)
        self._silence_streak: dict[str, int] = {"market": 0, "flow": 0}
        self._disconnect_times: dict[str, list[float]] = {"market": [], "flow": []}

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
        for writer in (
            self._index_writer,
            self._trades_writer,
            self._option_quotes_writer,
            self._flow_writer,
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
            if stream_kind == "market":
                self._active_option_contracts = []
                self._option_quotes_anchor_spot = None
                self._option_quotes_session_date = None
                self._option_quotes_last_emit_mono.clear()
                self._last_index_price_mono = time.monotonic()
            else:
                self._last_flow_mono = time.monotonic()

            while not stop_event.is_set():
                # [Change 2026-12-17 | RTH index-price silence watchdog]
                # Reason: On 2026-12-17 11:30:04 ET, upstream Nightwatch stopped delivering index-price
                # (and option-quotes) while stock-trades kept flowing on the same WS[market] socket,
                # so ws.recv() never timed out and SPX candles froze indefinitely.
                # Method: Track monotonic time since last index-price frame; if silent >= configured
                # timeout (default 60s) during US RTH, return from _connect_and_consume() so
                # _run_stream_loop() fetches a fresh token and reconnects WS[market].
                # Future alternatives: send in-band re-subscribe before full reconnect, or track
                # per-ticker silence separately for SPX vs VIX.
                if (
                    stream_kind == "market"
                    and subscribed
                    and self._config.index_tickers
                    and self._config.index_price_silence_timeout_sec > 0.0
                    and is_rth_et()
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
                # [Change 2026-12-19 | RTH flow silence watchdog]
                # Reason: On 2026-12-18 07:38 ET, upstream WS[flow] stopped pushing flow frames
                # without closing the socket (or while keeping ping/pong alive), causing the entire
                # RTH session (including all SPX flow) to be missed.
                # Method: Track monotonic time since last accepted flow record; if silent >= configured
                # timeout (default 60s) during US RTH, return from _connect_and_consume() so
                # _run_stream_loop() fetches a fresh token and reconnects WS[flow].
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
        """Subscribe or recenter nearest-ATM 0DTE SPXW option-quotes on the market WS."""
        if not self._config.option_quotes_enabled or spx_spot <= 0.0:
            return
        session_date = today_et_str()
        needs_sync = (
            not self._active_option_contracts
            or self._option_quotes_session_date != session_date
            or self._option_quotes_anchor_spot is None
            or abs(spx_spot - self._option_quotes_anchor_spot)
            >= self._config.option_quotes_recenter_pts
        )
        if not needs_sync:
            return

        desired = build_atm_spxw_symbols(
            spx_spot,
            session_date,
            count=self._config.option_quotes_atm_count,
            step=self._config.option_quotes_strike_step,
        )
        if not desired:
            return

        current_set = set(self._active_option_contracts)
        desired_set = set(desired)
        to_unsub = [sym for sym in self._active_option_contracts if sym not in desired_set]
        to_sub = [sym for sym in desired if sym not in current_set]

        if to_unsub:
            for sym in to_unsub:
                self._option_quotes_last_emit_mono.pop(sym.upper(), None)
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
                sym = str(
                    record.get("contract_symbol")
                    or record.get("symbol")
                    or record.get("contract")
                    or ""
                ).upper()
                # [Change 2026-12-17 | Per-contract leading-edge option-quotes throttle]
                # Reason: Raw 60-contract 0DTE SPXW option-quotes burst to ~15,000 frames/s (~80M rows /
                # 25+ GB raw JSONL in 2 hours) due to NBBO size-only micro-jitter, risking Dell disk
                # exhaustion, EOD DuckDB max_temp_size failure, and ThinRelayHub queue overflow.
                # Method: Allow at most 1 record per contract_symbol every option_quotes_min_interval_sec
                # (default 1.0s -> <=60 rows/s, ~350 MB JSONL / ~30-50 MB ZSTD Parquet per day).
                # Set OPTION_QUOTES_MIN_INTERVAL_SEC=0 in .env to disable throttling and record full ticks.
                # Future alternatives: (1) trailing-edge 1s coalescing buffer (emit latest quote per second
                # instead of first), (2) price-change-only filter (emit only when bid_price or ask_price
                # changes, ignoring size jitter), or (3) direct Parquet/chunked writer bypassing JSONL.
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
                        record.get("ticker")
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
