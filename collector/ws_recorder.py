"""Async dual WebSocket recorder for Nightwatch streams (index-price, stock-trades, flow)."""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable

import certifi
import websockets
from websockets.exceptions import ConnectionClosed

from collector.config import CollectorConfig
from collector.storage import JsonlAppender
from collector.yhs_rest import YhsRestClient

if TYPE_CHECKING:
    from collector.relay import ThinRelayHub

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class DualWsRecorder:
    """Manages both Nightwatch WS connections using dedicated YHS_WS_API_KEY."""

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        relay: ThinRelayHub | None = None,
        spot_callback: Callable[[str, float], None] | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._relay = relay
        self._spot_callback = spot_callback
        self._index_writer = JsonlAppender(config.data_dir, "ws_index_price")
        self._trades_writer = JsonlAppender(config.data_dir, "ws_stock_trades")
        self._flow_writer = JsonlAppender(config.data_dir, "ws_flow")
        self._token_lock = asyncio.Lock()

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
        for writer in (self._index_writer, self._trades_writer, self._flow_writer):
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

            while not stop_event.is_set():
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
                    continue

                self._handle_data_frame(stream_kind, msg)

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
        else:
            payload: dict[str, Any] = {"type": "subscribe", "channel": "flow"}
            if self._config.flow_filter_tickers:
                payload["tickers"] = sorted(self._config.flow_filter_tickers)
            await ws.send(json.dumps(payload))
            logger.info(
                "WS[flow] subscribed flow (filter=%s)",
                sorted(self._config.flow_filter_tickers) or "ALL",
            )

    def _handle_data_frame(self, stream_kind: str, msg: dict[str, Any]) -> None:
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
                    self._flow_writer.append(record)
                    if self._relay is not None:
                        tk = str(
                            record.get("ticker")
                            or record.get("underlying_symbol")
                            or record.get("underlying")
                            or ""
                        )
                        self._relay.publish("flow", record, ticker=tk)
            return

        for item in items:
            record = dict(item)
            record["_received_at"] = received_at
            tk = str(record.get("ticker") or record.get("symbol") or "")
            if channel == "index-price" or (
                not channel and record.get("ticker") in self._config.index_tickers
            ):
                self._index_writer.append(record)
                if self._relay is not None:
                    self._relay.publish("index_price", record, ticker=tk)
                if self._spot_callback is not None and tk:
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
                        try:
                            self._spot_callback(tk, float(raw_px))
                        except Exception:
                            logger.debug("spot_callback error ignored", exc_info=True)
            else:
                self._trades_writer.append(record)
                if self._relay is not None:
                    self._relay.publish("stock_trades", record, ticker=tk)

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
            "ws_flow": self._flow_writer.records_written,
        }
