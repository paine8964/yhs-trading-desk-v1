"""Lightweight, non-blocking Thin Relay Data Hub (WS + HTTP on a single port).

Runs alongside the Dell collector with minimal memory (<20 MB overhead):
  - WS  /relay        : Real-time fan-out of Nightwatch WS & REST snapshot envelopes
  - GET /health       : Hub health, client count, published/dropped counters
  - GET /capabilities : Pro/Pro+ account quota and channel capability contract
  - GET /snapshots    : Latest in-memory GEX / Heatmap / Chain Greeks snapshots (0 quota)
  - GET /today/{s}    : Catch-up lines from today's local JSONL (optional ?tail=N)

Fault-isolation guarantee:
  publish() is synchronous, O(1), and never awaits network I/O. Slow or crashed
  downstream clients drop their own oldest queued frames and can never stall
  upstream Nightwatch recording.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http import HTTPStatus
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from collector.bootstrap_cache import RelayBootstrapCache
from collector.config import CollectorConfig, is_rth_et, today_et_str
from collector.storage import AsyncDiskFlusher

logger = logging.getLogger(__name__)

SNAPSHOT_CHANNELS = frozenset(
    {
        "dealer_gex",
        "dealer_heatmap",
        "chain_greeks",
        "chain_snapshot",
        "chain_snapshot_multiplane",
        "darkpool_levels",
        "dealer_gex_live",
        "dealer_heatmap_live_gex",
        "dealer_heatmap_live_vex",
        "macro_ref",
    }
)
ALLOWED_TODAY_STREAMS = frozenset(
    {
        "ws_index_price",
        "ws_stock_trades",
        "ws_option_quotes",
        "ws_flow",
        "rest_dealer_gex",
        "rest_dealer_heatmap",
        "rest_chain_greeks",
        "rest_chain_snapshot",
        "rest_chain_snapshot_multiplane",
        "rest_darkpool_levels",
        "rest_dealer_gex_live",
        "rest_dealer_heatmap_live_gex",
        "rest_dealer_heatmap_live_vex",
        "rest_dealer_gex_history_1m",
        "rest_flow_gapfill",
        "rest_macro_reference",
    }
)
_TODAY_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$", re.ASCII)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _read_today_tail(jsonl_path: Path, tail_n: int, ticker_filter: str = "") -> str:
    """Read tail_n lines from a daily JSONL file with optional case-insensitive ticker filter."""
    AsyncDiskFlusher.flush_all()
    if not jsonl_path.exists():
        return ""
    if not ticker_filter:
        with jsonl_path.open("r", encoding="utf-8", errors="replace") as fh:
            return "".join(deque(fh, maxlen=tail_n))

    tk_upper = ticker_filter.upper()
    matched: deque[str] = deque(maxlen=tail_n)
    with jsonl_path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if tk_upper not in line.upper():
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                matched.append(line)
                continue
            if isinstance(obj, dict):
                tk_val = (
                    obj.get("ticker")
                    or obj.get("underlying_symbol")
                    or obj.get("underlying")
                )
                if tk_val is not None and str(tk_val).upper() != tk_upper:
                    continue
            matched.append(line)
    return "".join(matched)


def _snapshot_subkey(channel: str, data: dict[str, Any]) -> str:
    if channel == "chain_snapshot_multiplane":
        return str(data.get("plane_slot") or data.get("expiration") or "").strip()
    if channel == "macro_ref":
        return str(data.get("kind") or "default").strip().lower() or "default"
    return ""


@dataclass
class _ClientSub:
    queue: asyncio.Queue[str]
    channels: frozenset[str]  # empty = all channels
    tickers: frozenset[str]  # empty = all tickers
    snapshot_lane: dict[tuple[str, str, str], str] = field(default_factory=dict)
    batch_mode: bool = False
    client_seq: int = 0
    client_dropped_frames: int = 0
    wakeup: asyncio.Event = field(default_factory=asyncio.Event)


def _pop_next_single(sub: _ClientSub) -> str | None:
    if sub.snapshot_lane:
        first_key = next(iter(sub.snapshot_lane))
        return sub.snapshot_lane.pop(first_key)
    try:
        return sub.queue.get_nowait()
    except asyncio.QueueEmpty:
        return None


def _pop_next_batch(sub: _ClientSub, max_items: int = 64) -> list[str]:
    items: list[str] = []
    while sub.snapshot_lane and len(items) < max_items:
        first_key = next(iter(sub.snapshot_lane))
        items.append(sub.snapshot_lane.pop(first_key))
    while len(items) < max_items:
        try:
            items.append(sub.queue.get_nowait())
        except asyncio.QueueEmpty:
            break
    return items


class ThinRelayHub:
    """In-memory bounded pub/sub + single-port WS/HTTP relay for downstream compute."""

    def __init__(
        self,
        config: CollectorConfig,
        *,
        capabilities_provider: Callable[[], dict[str, Any]] | None = None,
        notifier: Any = None,
    ) -> None:
        self._config = config
        self._capabilities_provider = capabilities_provider
        self._notifier = notifier
        self._clients: dict[int, _ClientSub] = {}
        self._next_client_id: int = 1
        self._seq: int = 0
        self._latest_snapshots: dict[tuple[str, ...], dict[str, Any]] = {}
        self._published_counts: dict[str, int] = {}
        self._dropped_frames: int = 0
        self._bootstrap: RelayBootstrapCache | None = (
            RelayBootstrapCache() if config.relay_bootstrap_enabled else None
        )

    @property
    def client_count(self) -> int:
        return len(self._clients)

    @property
    def dropped_frames(self) -> int:
        return self._dropped_frames

    def publish(
        self, channel: str, data: dict[str, Any], *, ticker: str = ""
    ) -> None:
        """Non-blocking fan-out of a standard snake_case envelope to matching clients."""
        self._seq += 1
        seq = self._seq
        ts_utc = _utc_now_iso()
        norm_ticker = ticker.upper() if ticker else ""
        envelope = {
            "seq": seq,
            "channel": channel,
            "ticker": norm_ticker,
            "ts_utc": ts_utc,
            "data": data,
        }
        self._published_counts[channel] = self._published_counts.get(channel, 0) + 1

        is_snapshot = channel in SNAPSHOT_CHANNELS
        subkey = _snapshot_subkey(channel, data) if is_snapshot else ""
        if is_snapshot:
            if subkey:
                self._latest_snapshots[(channel, norm_ticker, subkey)] = envelope
            elif norm_ticker:
                self._latest_snapshots[(channel, norm_ticker)] = envelope

        if self._bootstrap is not None:
            try:
                self._bootstrap.ingest(channel, norm_ticker, data, ts_utc, seq)
            except Exception:
                logger.exception(
                    "Relay bootstrap ingest failed for channel=%s ticker=%s",
                    channel,
                    norm_ticker,
                )

        if not self._clients:
            return

        matching_subs = [
            sub
            for sub in list(self._clients.values())
            if (not sub.channels or channel in sub.channels)
            and (not sub.tickers or not norm_ticker or norm_ticker in sub.tickers)
        ]
        if not matching_subs:
            return

        try:
            encoded = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            logger.exception("Relay failed to serialize frame for channel=%s", channel)
            return

        for sub in matching_subs:
            if is_snapshot and (norm_ticker or subkey):
                sub.snapshot_lane[(channel, norm_ticker, subkey)] = encoded
                sub.wakeup.set()
                continue
            if sub.queue.full():
                try:
                    sub.queue.get_nowait()
                    self._dropped_frames += 1
                    sub.client_dropped_frames += 1
                except asyncio.QueueEmpty:
                    pass
            try:
                sub.queue.put_nowait(encoded)
                sub.wakeup.set()
            except asyncio.QueueFull:
                self._dropped_frames += 1
                sub.client_dropped_frames += 1
            if (
                self._notifier is not None
                and sub.client_dropped_frames in (1, 500)
                and hasattr(self._notifier, "alert")
            ):
                self._notifier.alert(
                    "relay_dropped_frames",
                    "ThinRelay 下游高频队列发生满溢淘汰",
                    f"客户端累计淘汰高频流帧 **{self._dropped_frames}** 条（高优 `snapshot_lane` 未受影响）。",
                    level="warning",
                )

    def _is_authorized(self, request: Request) -> bool:
        expected = self._config.relay_token
        if not expected:
            return True
        auth = request.headers.get("Authorization", "")
        if auth == f"Bearer {expected}":
            return True
        query = parse_qs(urlsplit(request.path).query)
        return query.get("token", [""])[0] == expected

    def _json_response(self, status: HTTPStatus, body: Any) -> Response:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = Headers(
            [
                ("Content-Type", "application/json; charset=utf-8"),
                ("Content-Length", str(len(raw))),
                ("Access-Control-Allow-Origin", "*"),
            ]
        )
        return Response(status.value, status.phrase, headers, raw)

    def _text_response(self, status: HTTPStatus, text: str) -> Response:
        raw = text.encode("utf-8")
        headers = Headers(
            [
                ("Content-Type", "application/x-ndjson; charset=utf-8"),
                ("Content-Length", str(len(raw))),
                ("Access-Control-Allow-Origin", "*"),
            ]
        )
        return Response(status.value, status.phrase, headers, raw)

    def _default_capabilities(self) -> dict[str, Any]:
        return {
            "session_date": today_et_str(),
            "is_rth": is_rth_et(),
            "account": {
                "monthly_limit": None,
                "monthly_remaining": None,
                "is_unlimited": False,
                "pro_plus_min_reserve": self._config.pro_plus_min_quota_reserve,
            },
            "pro_plus": {
                "mode": self._config.pro_plus_mode,
                "tickers": list(self._config.pro_plus_tickers),
                "channels": {
                    "dealer_gex_live": "disabled",
                    "dealer_heatmap_live_gex": "disabled",
                    "dealer_heatmap_live_vex": "disabled",
                    "dealer_gex_history_1m": "disabled",
                },
                "today_0dte_eligible": {
                    tk: None for tk in self._config.pro_plus_tickers
                },
            },
            "ts_utc": _utc_now_iso().replace("+00:00", "Z"),
        }

    def _get_capabilities(self) -> dict[str, Any]:
        if self._capabilities_provider is not None:
            try:
                payload = self._capabilities_provider()
                if isinstance(payload, dict):
                    return payload
            except Exception:
                logger.exception(
                    "Relay capabilities_provider failed; falling back to default"
                )
        return self._default_capabilities()

    async def _process_request(
        self, _connection: ServerConnection, request: Request
    ) -> Response | None:
        if not self._is_authorized(request):
            return self._json_response(
                HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"}
            )

        parsed = urlsplit(request.path)
        path = parsed.path.rstrip("/") or "/"

        if path in ("/relay", "/"):
            # Return None to proceed with WebSocket handshake
            return None

        if path == "/health":
            caps = self._get_capabilities()
            pro_plus = caps.get("pro_plus") if isinstance(caps, dict) else None
            pro_plus_channels = (
                dict(pro_plus["channels"])
                if isinstance(pro_plus, dict)
                and isinstance(pro_plus.get("channels"), dict)
                else {}
            )
            return self._json_response(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "session_date": today_et_str(),
                    "seq": self._seq,
                    "clients": len(self._clients),
                    "published_counts": dict(self._published_counts),
                    "dropped_frames": self._dropped_frames,
                    "snapshots_cached": len(self._latest_snapshots),
                    "bootstrap_enabled": self._bootstrap is not None,
                    "pro_plus_channels": pro_plus_channels,
                    "ts_utc": _utc_now_iso(),
                },
            )

        if path == "/capabilities":
            return self._json_response(HTTPStatus.OK, self._get_capabilities())

        if path == "/snapshots":
            items = list(self._latest_snapshots.values())
            return self._json_response(
                HTTPStatus.OK,
                {
                    "session_date": today_et_str(),
                    "count": len(items),
                    "snapshots": items,
                },
            )

        if path == "/bootstrap" or path.startswith("/bootstrap/"):
            ticker = (
                "SPX"
                if path == "/bootstrap"
                else path.removeprefix("/bootstrap/").strip().upper()
            )
            if "/" in ticker:
                return self._json_response(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            if not ticker:
                ticker = "SPX"
            if self._bootstrap is None:
                return self._json_response(
                    HTTPStatus.OK, {"enabled": False, "ticker": ticker}
                )
            payload = self._bootstrap.export_bootstrap(ticker)
            payload["enabled"] = True
            return self._json_response(HTTPStatus.OK, payload)

        if path.startswith("/today/"):
            stream_name = path.removeprefix("/today/")
            if stream_name not in ALLOWED_TODAY_STREAMS:
                return self._json_response(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": f"invalid stream '{stream_name}'",
                        "allowed": sorted(ALLOWED_TODAY_STREAMS),
                    },
                )
            query = parse_qs(parsed.query)
            session_date = query.get("date", [today_et_str()])[0]
            if not _TODAY_DATE_RE.fullmatch(session_date):
                return self._json_response(
                    HTTPStatus.BAD_REQUEST,
                    {"error": f"invalid date '{session_date}', expected YYYY-MM-DD"},
                )
            ticker_filter = query.get("ticker", [""])[0].strip().upper()
            tail_raw = query.get("tail", ["2000"])[0]
            try:
                tail_n = max(1, min(int(tail_raw), 20000))
            except ValueError:
                tail_n = 2000

            jsonl_path = self._config.data_dir / "raw" / session_date / f"{stream_name}.jsonl"
            try:
                content = await asyncio.to_thread(
                    _read_today_tail, jsonl_path, tail_n, ticker_filter
                )
                return self._text_response(HTTPStatus.OK, content)
            except OSError as exc:
                return self._json_response(
                    HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)}
                )

        return self._json_response(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    async def _handle_ws_client(self, ws: ServerConnection) -> None:
        raw_path = ws.request.path if ws.request is not None else "/relay"
        query = parse_qs(urlsplit(raw_path).query)
        ch_filter = frozenset(
            c.strip()
            for item in query.get("channels", [])
            for c in item.split(",")
            if c.strip()
        )
        tk_filter = frozenset(
            t.strip().upper()
            for item in query.get("tickers", [])
            for t in item.split(",")
            if t.strip()
        )
        batch_raw = query.get("batch", ["0"])[0].strip().lower()
        batch_mode = batch_raw in ("1", "true", "yes")

        client_id = self._next_client_id
        self._next_client_id += 1
        sub = _ClientSub(
            queue=asyncio.Queue(maxsize=self._config.relay_queue_size),
            channels=ch_filter,
            tickers=tk_filter,
            batch_mode=batch_mode,
        )
        self._clients[client_id] = sub
        peer = ws.remote_address
        logger.info(
            "Relay client #%d connected from %s (channels=%s, tickers=%s, batch=%s, total=%d)",
            client_id,
            peer,
            sorted(ch_filter) or "ALL",
            sorted(tk_filter) or "ALL",
            batch_mode,
            len(self._clients),
        )

        try:
            hello = json.dumps(
                {
                    "channel": "hello",
                    "ticker": "",
                    "ts_utc": _utc_now_iso(),
                    "data": {
                        "client_id": client_id,
                        "session_date": today_et_str(),
                        "snapshots_cached": len(self._latest_snapshots),
                        "batch_mode": batch_mode,
                    },
                },
                ensure_ascii=False,
            )
            await ws.send(hello)

            while True:
                if sub.batch_mode:
                    batch = _pop_next_batch(sub, max_items=64)
                    if batch:
                        sub.client_seq += len(batch)
                        wire = (
                            '{"channel":"relay_batch","client_seq":'
                            + str(sub.client_seq)
                            + ',"client_dropped_frames":'
                            + str(sub.client_dropped_frames)
                            + ',"frames":['
                            + ",".join(batch)
                            + "]}"
                        )
                        await ws.send(wire)
                        continue
                else:
                    msg = _pop_next_single(sub)
                    if msg is not None:
                        sub.client_seq += 1
                        if msg.endswith("}"):
                            wire = (
                                f'{msg[:-1]},"client_seq":{sub.client_seq},'
                                f'"client_dropped_frames":{sub.client_dropped_frames}}}'
                            )
                        else:
                            wire = msg
                        await ws.send(wire)
                        continue

                sub.wakeup.clear()
                try:
                    await asyncio.wait_for(sub.wakeup.wait(), timeout=20.0)
                except asyncio.TimeoutError:
                    hb = json.dumps(
                        {
                            "channel": "heartbeat",
                            "ticker": "",
                            "ts_utc": _utc_now_iso(),
                            "data": {"clients": len(self._clients)},
                        },
                        ensure_ascii=False,
                    )
                    await ws.send(hb)
        except ConnectionClosed:
            pass
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Relay client #%d ended with error: %s", client_id, exc)
        finally:
            self._clients.pop(client_id, None)
            logger.info(
                "Relay client #%d disconnected (total=%d)",
                client_id,
                len(self._clients),
            )

    async def run(self, stop_event: asyncio.Event) -> None:
        """Start the single-port WS/HTTP Thin Relay server until stop_event is set."""
        host = self._config.relay_host
        port = self._config.relay_port
        async with serve(
            self._handle_ws_client,
            host,
            port,
            process_request=self._process_request,
            ping_interval=20,
            ping_timeout=20,
            max_size=4 * 1024 * 1024,
        ):
            logger.info(
                "Thin Relay Data Hub listening on ws://%s:%d/relay (HTTP: /health, /capabilities, /snapshots, /bootstrap/{ticker}, /today/{stream})",
                host,
                port,
            )
            await stop_event.wait()
        logger.info("Thin Relay Data Hub stopped.")
