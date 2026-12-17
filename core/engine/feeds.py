"""Unified Live Relay and Historical Parquet Replay feeds driving CoreEngine."""

from __future__ import annotations

import asyncio
import heapq
import inspect
import json
import logging
import threading
from datetime import datetime, timedelta, timezone
from operator import itemgetter
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

import duckdb
import httpx
import websockets
from websockets.exceptions import ConnectionClosed

from core.engine.clock import ET_ZONE
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope, OhlcBar, SignalEvent, parse_utc_ts

logger = logging.getLogger(__name__)

DEFAULT_CORE_TICKERS: tuple[str, ...] = (
    "SPX",
    "VIX",
    "SPY",
    "QQQ",
    "DIA",
    "IWM",
    "TSLA",
    "MU",
    "BE",
)

# Explicit channel whitelist for RelayLiveFeed so ThinRelayHub filters out
# high-frequency unused channels (e.g. option_quotes ~15k frames/s) before
# JSON serialization and queueing, preventing queue overflow & candle lag.
DEFAULT_LIVE_CHANNELS: tuple[str, ...] = (
    "index_price",
    "stock_trades",
    "flow",
    "dealer_gex",
    "dealer_heatmap",
    "dealer_gex_live",
    "dealer_heatmap_live_gex",
    "chain_snapshot",
    "chain_greeks",
    "darkpool_levels",
    "capabilities",
)

_IGNORE_WS_CHANNELS = frozenset({"hello", "heartbeat", "ping", "pong", "subscribed", "ack"})
_PRO_PLUS_WARMUP_CHANNELS = frozenset({"dealer_gex_live", "dealer_heatmap_live_gex"})
_MERGE_KEY = itemgetter(0, 1)


async def _invoke_callback(
    cb: Callable[[list[SignalEvent]], Any] | None, signals: list[SignalEvent]
) -> None:
    if cb is None:
        return
    res = cb(signals)
    if inspect.isawaitable(res):
        await res


def _to_naive_utc(dt: datetime) -> datetime:
    norm = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return norm.replace(tzinfo=None)


def _duck_ts_to_utc(val: Any) -> datetime:
    if type(val) is datetime:
        if val.tzinfo is None:
            return val.replace(tzinfo=timezone.utc)
        if val.tzinfo is timezone.utc:
            return val
        return val.astimezone(timezone.utc)
    return parse_utc_ts(val)


def _derive_relay_urls(
    hub_url: str,
    tickers: tuple[str, ...],
    channels: tuple[str, ...] = DEFAULT_LIVE_CHANNELS,
) -> tuple[str, str]:
    parsed = urlsplit(hub_url.strip())
    scheme = parsed.scheme.lower()
    if scheme in ("http", "https"):
        ws_scheme = "wss" if scheme == "https" else "ws"
        http_scheme = scheme
    elif scheme in ("ws", "wss"):
        ws_scheme = scheme
        http_scheme = "https" if scheme == "wss" else "http"
    else:
        raise ValueError(f"Unsupported hub_url scheme in {hub_url!r}")

    ws_path = parsed.path or "/relay"
    if ws_path == "/":
        ws_path = "/relay"

    query_dict = parse_qs(parsed.query, keep_blank_values=False)
    if tickers and "tickers" not in query_dict:
        query_dict["tickers"] = [",".join(tickers)]
    if channels and "channels" not in query_dict:
        query_dict["channels"] = [",".join(channels)]
    ws_query = urlencode(query_dict, doseq=True)

    ws_url = urlunsplit((ws_scheme, parsed.netloc, ws_path, ws_query, ""))
    http_base = urlunsplit((http_scheme, parsed.netloc, "", "", ""))
    return ws_url, http_base


def _safe_seq(val: Any) -> int:
    try:
        return max(0, int(val))
    except (TypeError, ValueError):
        return 0


def _parse_ws_envelope(raw_msg: str | bytes) -> EventEnvelope | None:
    if isinstance(raw_msg, bytes):
        raw_msg = raw_msg.decode("utf-8", errors="replace")
    try:
        msg = json.loads(raw_msg)
    except json.JSONDecodeError:
        return None
    if not isinstance(msg, dict):
        return None

    channel = str(msg.get("channel") or msg.get("type") or "").strip().lower()
    if not channel or channel in _IGNORE_WS_CHANNELS:
        return None

    raw_ts = msg.get("ts_utc")
    try:
        ts_utc = parse_utc_ts(raw_ts) if raw_ts is not None else datetime.now(timezone.utc)
    except ValueError:
        ts_utc = datetime.now(timezone.utc)

    seq = _safe_seq(msg.get("seq", 0))

    data = msg.get("data")
    if not isinstance(data, dict):
        data = {}

    return EventEnvelope(
        seq=seq,
        channel=channel,
        ticker=str(msg.get("ticker") or "").strip().upper(),
        ts_utc=ts_utc,
        data=data,
    )


class RelayLiveFeed:
    """Connects to Dell ThinRelayHub with exact-once `/bootstrap/{ticker}` seq cutover."""

    def __init__(
        self,
        hub_url: str,
        engine: CoreEngine,
        tickers: tuple[str, ...] = DEFAULT_CORE_TICKERS,
        relay_token: str = "",
        primary_ticker: str = "SPX",
        channels: tuple[str, ...] = DEFAULT_LIVE_CHANNELS,
        capabilities_refresh_sec: float = 60.0,
    ) -> None:
        self.hub_url = hub_url
        self.engine = engine
        self.tickers = tuple(t.strip().upper() for t in tickers if t.strip())
        self.channels = tuple(c.strip().lower() for c in channels if c.strip())
        self.relay_token = relay_token.strip()
        self.primary_ticker = primary_ticker.strip().upper() or "SPX"
        self.capabilities_refresh_sec = float(capabilities_refresh_sec)
        self.ws_url, self.http_base_url = _derive_relay_urls(
            hub_url, self.tickers, self.channels
        )

    async def _fetch_bootstrap_and_snapshots(
        self, client: httpx.AsyncClient
    ) -> tuple[str, Any]:
        try:
            resp = await client.get(f"/bootstrap/{self.primary_ticker}")
            if resp.status_code == 200:
                payload = resp.json()
                if isinstance(payload, dict):
                    if payload.get("enabled", True):
                        return "bootstrap", payload
                else:
                    logger.warning(
                        "Bootstrap returned non-dict JSON payload (%s), falling back to /snapshots",
                        type(payload).__name__,
                    )
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("Bootstrap fetch failed, falling back to /snapshots: %s", exc)

        try:
            snap_resp = await client.get("/snapshots")
            if snap_resp.status_code == 200:
                snap_body = snap_resp.json()
                if not isinstance(snap_body, dict):
                    logger.warning(
                        "Snapshots returned non-dict JSON payload (%s), skipping snapshot hydration",
                        type(snap_body).__name__,
                    )
                    return "none", None
                snaps = snap_body.get("snapshots")
                return "snapshots", snaps if isinstance(snaps, list) else []
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("Snapshots fallback fetch failed: %s", exc)

        return "none", None

    async def _fetch_capabilities(
        self, client: httpx.AsyncClient
    ) -> dict[str, Any] | None:
        try:
            resp = await client.get("/capabilities")
            if resp.status_code == 200:
                payload = resp.json()
                if isinstance(payload, dict):
                    return payload
        except (httpx.HTTPError, ValueError):
            pass
        return None

    async def _fetch_pro_plus_snapshots(
        self, client: httpx.AsyncClient
    ) -> list[dict[str, Any]]:
        try:
            resp = await client.get("/snapshots")
            if resp.status_code == 200:
                body = resp.json()
                if isinstance(body, dict) and isinstance(body.get("snapshots"), list):
                    return [
                        item
                        for item in body["snapshots"]
                        if isinstance(item, dict)
                        and str(item.get("channel") or "")
                        .strip()
                        .lower()
                        .replace("-", "_")
                        in _PRO_PLUS_WARMUP_CHANNELS
                    ]
        except (httpx.HTTPError, ValueError):
            pass
        return []

    async def _consume_once(
        self,
        stop_event: asyncio.Event,
        on_update: Callable[[list[SignalEvent]], Any] | None,
    ) -> None:
        headers: dict[str, str] = {}
        if self.relay_token:
            headers["Authorization"] = f"Bearer {self.relay_token}"

        async with httpx.AsyncClient(
            base_url=self.http_base_url,
            headers=headers,
            timeout=httpx.Timeout(10.0),
        ) as http_client:
            async with websockets.connect(
                self.ws_url,
                additional_headers=headers or None,
                ping_interval=20,
                ping_timeout=20,
                max_size=4 * 1024 * 1024,
            ) as ws:
                buffered: list[EventEnvelope] = []
                boot_task = asyncio.create_task(
                    self._fetch_bootstrap_and_snapshots(http_client)
                )
                recv_task: asyncio.Task[str | bytes] | None = None

                try:
                    try:
                        while not boot_task.done() and not stop_event.is_set():
                            if recv_task is None:
                                recv_task = asyncio.create_task(ws.recv())
                            done, _ = await asyncio.wait(
                                {boot_task, recv_task},
                                timeout=0.5,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if recv_task in done:
                                raw = recv_task.result()
                                recv_task = None
                                env = _parse_ws_envelope(raw)
                                if env is not None:
                                    buffered.append(env)
                    finally:
                        if recv_task is not None and not recv_task.done():
                            recv_task.cancel()
                            await asyncio.gather(recv_task, return_exceptions=True)

                    if stop_event.is_set():
                        return

                    mode, payload = await boot_task
                finally:
                    if not boot_task.done():
                        boot_task.cancel()
                    await asyncio.gather(boot_task, return_exceptions=True)
                cutover_signals: list[SignalEvent] = []
                if mode == "bootstrap" and isinstance(payload, dict):
                    self.engine.hydrate_from_bootstrap(
                        payload, defer_greek_surface=True
                    )
                    await self._catchup_today_greek_surface(
                        http_client,
                        str(payload.get("session_date") or "").strip() or None,
                    )
                elif mode == "snapshots" and isinstance(payload, list):
                    ordered_snapshots = sorted(
                        (item for item in payload if isinstance(item, dict)),
                        key=lambda item: _safe_seq(item.get("seq")),
                    )
                    for item in ordered_snapshots:
                        raw_ts = item.get("ts_utc")
                        try:
                            ts_utc = (
                                parse_utc_ts(raw_ts)
                                if raw_ts is not None
                                else datetime.now(timezone.utc)
                            )
                        except ValueError:
                            ts_utc = datetime.now(timezone.utc)
                        env = EventEnvelope(
                            seq=_safe_seq(item.get("seq")),
                            channel=str(item.get("channel") or ""),
                            ticker=str(item.get("ticker") or ""),
                            ts_utc=ts_utc,
                            data=item.get("data") if isinstance(item.get("data"), dict) else {},
                        )
                        cutover_signals.extend(self.engine.on_event(env))

                caps = await self._fetch_capabilities(http_client)
                if caps is not None:
                    self.engine.on_event(
                        EventEnvelope(
                            seq=0,
                            channel="capabilities",
                            ticker="",
                            ts_utc=self.engine.clock.now_utc()
                            or datetime.now(timezone.utc),
                            data=caps,
                        )
                    )

                pro_plus_snaps = (
                    await self._fetch_pro_plus_snapshots(http_client)
                    if mode == "bootstrap"
                    else []
                )
                if pro_plus_snaps:
                    ordered_pp = sorted(
                        pro_plus_snaps,
                        key=lambda item: (
                            0
                            if str(item.get("channel") or "")
                            .strip()
                            .lower()
                            .replace("-", "_")
                            == "dealer_heatmap_live_gex"
                            else 1,
                            _safe_seq(item.get("seq")),
                        ),
                    )
                    for item in ordered_pp:
                        raw_ts = item.get("ts_utc")
                        try:
                            ts_utc = (
                                parse_utc_ts(raw_ts)
                                if raw_ts is not None
                                else (
                                    self.engine.clock.now_utc()
                                    or datetime.now(timezone.utc)
                                )
                            )
                        except ValueError:
                            ts_utc = (
                                self.engine.clock.now_utc()
                                or datetime.now(timezone.utc)
                            )
                        env = EventEnvelope(
                            seq=0,
                            channel=str(item.get("channel") or ""),
                            ticker=str(item.get("ticker") or ""),
                            ts_utc=ts_utc,
                            data=item.get("data")
                            if isinstance(item.get("data"), dict)
                            else {},
                        )
                        cutover_signals.extend(self.engine.on_event(env))

                for env in buffered:
                    cutover_signals.extend(self.engine.on_event(env))

                if mode != "none" or caps is not None or pro_plus_snaps or buffered:
                    await _invoke_callback(on_update, cutover_signals)

                stop_wait_task = asyncio.create_task(stop_event.wait())
                msg_task: asyncio.Task[str | bytes] | None = None
                caps_task: asyncio.Task[None] | None = None

                if self.capabilities_refresh_sec > 0.0:
                    last_caps_fp = (
                        {k: v for k, v in caps.items() if k != "ts_utc"}
                        if isinstance(caps, dict)
                        else None
                    )

                    async def _refresh_capabilities_loop() -> None:
                        nonlocal last_caps_fp
                        while not stop_event.is_set():
                            try:
                                await asyncio.wait_for(
                                    stop_event.wait(),
                                    timeout=self.capabilities_refresh_sec,
                                )
                                break
                            except asyncio.TimeoutError:
                                pass
                            next_caps = await self._fetch_capabilities(http_client)
                            if not isinstance(next_caps, dict):
                                continue
                            next_fp = {
                                k: v for k, v in next_caps.items() if k != "ts_utc"
                            }
                            if next_fp == last_caps_fp:
                                continue
                            last_caps_fp = next_fp
                            self.engine.on_event(
                                EventEnvelope(
                                    seq=0,
                                    channel="capabilities",
                                    ticker="",
                                    ts_utc=self.engine.clock.now_utc()
                                    or datetime.now(timezone.utc),
                                    data=next_caps,
                                )
                            )
                            await _invoke_callback(on_update, [])

                    caps_task = asyncio.create_task(_refresh_capabilities_loop())

                try:
                    while not stop_event.is_set():
                        if msg_task is None:
                            msg_task = asyncio.create_task(ws.recv())
                        done, _ = await asyncio.wait(
                            {msg_task, stop_wait_task},
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        if stop_wait_task in done:
                            break
                        raw_msg = msg_task.result()
                        msg_task = None
                        env = _parse_ws_envelope(raw_msg)
                        if env is None:
                            continue
                        signals = self.engine.on_event(env)
                        await _invoke_callback(on_update, signals)
                finally:
                    if caps_task is not None:
                        if not caps_task.done():
                            caps_task.cancel()
                        await asyncio.gather(caps_task, return_exceptions=True)
                    if msg_task is not None:
                        if not msg_task.done():
                            msg_task.cancel()
                        await asyncio.gather(msg_task, return_exceptions=True)
                    if not stop_wait_task.done():
                        stop_wait_task.cancel()
                        await asyncio.gather(stop_wait_task, return_exceptions=True)

    async def _catchup_today_greek_surface(
        self, http_client: httpx.AsyncClient, session_date: str | None = None
    ) -> None:
        """Best-effort LAN JSONL catchup reconstructing full intraday SPX Gamma Surface (0 upstream quota)."""
        date_q = f"?date={session_date}" if session_date else ""
        records: list[tuple[datetime, str, dict[str, Any]]] = []

        async def _pull(stream: str, channel: str) -> int:
            try:
                resp = await http_client.get(f"/today/{stream}{date_q}", timeout=5.0)
            except Exception:
                return 0
            if resp.status_code != 200 or not resp.text:
                return 0
            added = 0
            for line in resp.text.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(obj, dict):
                    continue
                tk = (
                    str(obj.get("ticker") or (obj.get("data") or {}).get("ticker") or "")
                    .strip()
                    .upper()
                )
                if tk != "SPX":
                    continue
                inner = obj.get("data") if isinstance(obj.get("data"), dict) else obj
                raw_ts = (
                    inner.get("generated_at")
                    or inner.get("snapshot_at")
                    or obj.get("_polled_at")
                )
                try:
                    ts_utc = parse_utc_ts(raw_ts) if raw_ts is not None else None
                except ValueError:
                    ts_utc = None
                if ts_utc is None:
                    continue
                records.append((ts_utc, channel, obj))
                added += 1
            return added

        await _pull("rest_chain_snapshot", "chain_snapshot")
        hm_count = await _pull(
            "rest_dealer_heatmap_live_gex", "dealer_heatmap_live_gex"
        )
        if hm_count == 0:
            await _pull("rest_dealer_heatmap", "dealer_heatmap")

        if records:
            self.engine.replay_greek_surface_catchup(records)

    async def run(
        self,
        stop_event: asyncio.Event,
        on_update: Callable[[list[SignalEvent]], Any] | None = None,
    ) -> None:
        """Stream live frames from ThinRelayHub with reconnect backoff until stop_event is set."""
        backoff_sec = 1.0
        while not stop_event.is_set():
            try:
                await self._consume_once(stop_event, on_update)
                backoff_sec = 1.0
            except asyncio.CancelledError:
                raise
            except (ConnectionClosed, OSError, httpx.HTTPError, websockets.WebSocketException) as exc:
                if stop_event.is_set():
                    break
                logger.warning(
                    "RelayLiveFeed disconnected (%s); reconnecting in %.1fs",
                    exc,
                    backoff_sec,
                )
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=backoff_sec)
                except asyncio.TimeoutError:
                    pass
                backoff_sec = min(backoff_sec * 2.0, 60.0)


def _read_speed(speed_ref: Any) -> float:
    val: Any = 1.0
    if callable(speed_ref):
        val = speed_ref()
    elif isinstance(speed_ref, dict):
        val = speed_ref.get("speed", 1.0)
    elif isinstance(speed_ref, (list, tuple)):
        val = speed_ref[0] if speed_ref else 1.0
    elif speed_ref is not None:
        val = speed_ref
    try:
        num = float(val)
    except (TypeError, ValueError):
        return 1.0
    return max(0.1, num)


class ParquetReplayFeed:
    """Single-connection DuckDB chunked Parquet replay engine aligned to CoreEngine."""

    def __init__(
        self,
        archive_root: Path | str,
        engine: CoreEngine,
        session_date: str,
        tickers: tuple[str, ...] = DEFAULT_CORE_TICKERS,
        chunk_minutes: int = 15,
        *,
        con: duckdb.DuckDBPyConnection | None = None,
        duck_lock: threading.RLock | None = None,
        include_pro_plus: bool = True,
    ) -> None:
        self.archive_root = Path(archive_root)
        self.engine = engine
        self.session_date = session_date.strip()
        self.tickers = tuple(dict.fromkeys(t.strip().upper() for t in tickers if t.strip()))
        self._chunk_minutes = max(1, int(chunk_minutes))
        self.include_pro_plus = bool(include_pro_plus)

        self._owns_con = con is None
        if con is None:
            opened = duckdb.connect(database=":memory:")
            try:
                opened.execute("SET memory_limit='8GB'")
                opened.execute("SET preserve_insertion_order=false")
            except Exception:
                opened.close()
                raise
            self._con: duckdb.DuckDBPyConnection | None = opened
        else:
            self._con = con
        self._duck_lock = duck_lock if duck_lock is not None else threading.RLock()

        self._loaded = False
        self._globs: dict[str, str | None] = {}
        self.first_ws_ts: datetime | None = None
        self._first_price_ws_by_ticker: dict[str, datetime] = {}
        self.last_event_ts: datetime | None = None
        self.cursor_ts: datetime | None = None
        self.events_processed: int = 0
        self._seek_gen: int = 0

        self._warmup_bars: dict[str, list[OhlcBar]] = {}
        self._warmup_idx: dict[str, int] = {}
        self._rest_events: list[tuple[datetime, int, str, str, dict[str, Any]]] = []
        self._rest_idx: int = 0

    def __enter__(self) -> ParquetReplayFeed:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying DuckDB connection cleanly when owned by this instance."""
        with self._duck_lock:
            if self._con is not None:
                if self._owns_con:
                    self._con.close()
                self._con = None

    def _require_con(self) -> duckdb.DuckDBPyConnection:
        if self._con is None:
            raise RuntimeError("ParquetReplayFeed connection is closed")
        return self._con

    def _stream_glob(self, stream: str) -> str | None:
        session_dir = self.archive_root / stream / f"session_date={self.session_date}"
        if not session_dir.is_dir() or not any(session_dir.glob("*.parquet")):
            return None
        return (session_dir / "*.parquet").as_posix()

    def _ticker_placeholders(self) -> str:
        return ", ".join("?" for _ in self.tickers)

    def load(self) -> None:
        """Discover session bounds, pre-WS rest_bars_1m warmup, and small REST snapshots."""
        with self._duck_lock:
            con = self._require_con()
            streams: tuple[str, ...] = (
                "rest_bars_1m",
                "ws_index_price",
                "ws_stock_trades",
                "ws_flow",
                "rest_dealer_gex",
                "rest_dealer_heatmap",
                "rest_chain_snapshot",
                "rest_chain_greeks",
                "rest_darkpool_levels",
            )
            if self.include_pro_plus:
                streams = streams + (
                    "rest_dealer_heatmap_live_gex",
                    "rest_dealer_gex_live",
                )
            self._globs = {s: self._stream_glob(s) for s in streams}

            self._discover_time_bounds(con)
            self._load_warmup_bars(con)
            self._load_rest_events(con)
            self._reset_cursors()
            self._loaded = True

    def _reset_cursors(self) -> None:
        self.cursor_ts = None
        self.events_processed = 0
        self._rest_idx = 0
        self._warmup_idx = {tk: 0 for tk in self._warmup_bars}

    def _discover_time_bounds(self, con: duckdb.DuckDBPyConnection) -> None:
        ws_mins: list[datetime] = []
        all_maxs: list[datetime] = []
        self._first_price_ws_by_ticker.clear()
        tk_list = list(self.tickers)
        ph = self._ticker_placeholders()

        def _record_ticker_min(raw_tk: Any, raw_min: Any) -> None:
            if raw_tk is None or raw_min is None:
                return
            norm_tk = str(raw_tk).strip().upper()
            ts_min = parse_utc_ts(raw_min)
            prev = self._first_price_ws_by_ticker.get(norm_tk)
            if prev is None or ts_min < prev:
                self._first_price_ws_by_ticker[norm_tk] = ts_min

        idx_g = self._globs.get("ws_index_price")
        if idx_g and tk_list:
            rows = con.execute(
                f"SELECT ticker, MIN(as_of), MAX(as_of) FROM read_parquet(?) WHERE ticker IN ({ph}) GROUP BY ticker",
                [idx_g, *tk_list],
            ).fetchall()
            for raw_tk, mn, mx in rows:
                if mn is not None:
                    ws_mins.append(parse_utc_ts(mn))
                    _record_ticker_min(raw_tk, mn)
                if mx is not None:
                    all_maxs.append(parse_utc_ts(mx))

        tr_g = self._globs.get("ws_stock_trades")
        if tr_g and tk_list:
            rows = con.execute(
                f"SELECT ticker, MIN(reported_at), MAX(reported_at) FROM read_parquet(?) WHERE ticker IN ({ph}) GROUP BY ticker",
                [tr_g, *tk_list],
            ).fetchall()
            for raw_tk, mn, mx in rows:
                if mn is not None:
                    ws_mins.append(parse_utc_ts(mn))
                    _record_ticker_min(raw_tk, mn)
                if mx is not None:
                    all_maxs.append(parse_utc_ts(mx))

        fl_g = self._globs.get("ws_flow")
        if fl_g:
            row = con.execute(
                """
                SELECT
                    MIN(COALESCE(occurred_at, bucket_end_at, bucket_start_at, _received_at)),
                    MAX(COALESCE(occurred_at, bucket_end_at, bucket_start_at, _received_at))
                FROM read_parquet(?)
                WHERE ticker = 'SPX'
                """,
                [fl_g],
            ).fetchone()
            if row and row[0] is not None:
                ws_mins.append(parse_utc_ts(row[0]))
                all_maxs.append(parse_utc_ts(row[1]))

        self.first_ws_ts = min(ws_mins) if ws_mins else None
        self.last_event_ts = max(all_maxs) if all_maxs else None

    def _load_warmup_bars(self, con: duckdb.DuckDBPyConnection) -> None:
        self._warmup_bars.clear()
        bars_g = self._globs.get("rest_bars_1m")
        if not bars_g or not self.tickers:
            return

        ph = self._ticker_placeholders()
        params: list[Any] = [bars_g, *self.tickers]
        where_ws = ""
        if all(tk in self._first_price_ws_by_ticker for tk in self.tickers):
            max_tk_ws = max(self._first_price_ws_by_ticker[tk] for tk in self.tickers)
            where_ws = " AND bar_at < ?"
            params.append(_to_naive_utc(max_tk_ws))

        rows = con.execute(
            f"""
            SELECT ticker, bar_at, open_usd, high_usd, low_usd, close_usd, volume_shares
            FROM read_parquet(?)
            WHERE ticker IN ({ph}){where_ws}
            ORDER BY ticker ASC, bar_at ASC
            """,
            params,
        ).fetchall()

        seen: set[tuple[str, datetime]] = set()
        for tk, bar_at, o, h, l_px, c, vol in rows:
            if bar_at is None or o is None or h is None or l_px is None or c is None:
                continue
            b_start = parse_utc_ts(bar_at)
            norm_tk = str(tk).strip().upper()
            tk_first_ws = self._first_price_ws_by_ticker.get(norm_tk)
            if tk_first_ws is not None and b_start >= tk_first_ws:
                continue
            dedup_key = (norm_tk, b_start)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            self._warmup_bars.setdefault(norm_tk, []).append(
                OhlcBar(
                    bar_start_utc=b_start,
                    bar_end_utc=b_start + timedelta(minutes=1),
                    open=float(o),
                    high=float(h),
                    low=float(l_px),
                    close=float(c),
                    volume=int(vol or 0),
                )
            )

    def _load_rest_events(self, con: duckdb.DuckDBPyConnection) -> None:
        self._rest_events.clear()
        if not self.tickers:
            return
        ph = self._ticker_placeholders()
        tk_list = list(self.tickers)

        hm_g = self._globs.get("rest_dealer_heatmap")
        if hm_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [hm_g, *tk_list],
            ).fetchall()
            for tk, polled_at, data in rows:
                if not isinstance(data, dict):
                    continue
                # Skip stale previous-session heatmaps (e.g. yesterday 15:55 ET polled at 09:30:25 ET)
                # so they cannot trigger a backward session rollover in GreekSurfaceEngine during replay.
                gen_raw = data.get("generated_at") or data.get("source_at")
                if gen_raw is not None:
                    try:
                        if parse_utc_ts(gen_raw).astimezone(ET_ZONE).date().isoformat() < self.session_date:
                            continue
                    except ValueError:
                        pass
                raw_ts = polled_at or data.get("generated_at")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                self._rest_events.append(
                    (
                        ts_utc,
                        10,
                        "dealer_heatmap",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "data": data},
                    )
                )

        gex_g = self._globs.get("rest_dealer_gex")
        if gex_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [gex_g, *tk_list],
            ).fetchall()
            for tk, polled_at, data in rows:
                if not isinstance(data, dict):
                    continue
                raw_ts = polled_at or data.get("snapshot_at")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                # Priority 11 ensures heatmap at identical _polled_at hydrates surface before gex guard.
                self._rest_events.append(
                    (
                        ts_utc,
                        11,
                        "dealer_gex",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "data": data},
                    )
                )

        hm_live_g = self._globs.get("rest_dealer_heatmap_live_gex")
        if hm_live_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [hm_live_g, *tk_list],
            ).fetchall()
            for tk, polled_at, data in rows:
                if not isinstance(data, dict):
                    continue
                # Skip stale previous-session heatmaps (e.g. yesterday 15:55 ET polled at 09:30:25 ET)
                # so they cannot trigger a backward session rollover in GreekSurfaceEngine during replay.
                gen_raw = data.get("generated_at") or data.get("source_at")
                if gen_raw is not None:
                    try:
                        if parse_utc_ts(gen_raw).astimezone(ET_ZONE).date().isoformat() < self.session_date:
                            continue
                    except ValueError:
                        pass
                raw_ts = polled_at or data.get("generated_at")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                self._rest_events.append(
                    (
                        ts_utc,
                        10,
                        "dealer_heatmap_live_gex",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "data": data},
                    )
                )

        gex_live_g = self._globs.get("rest_dealer_gex_live")
        if gex_live_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [gex_live_g, *tk_list],
            ).fetchall()
            for tk, polled_at, data in rows:
                if not isinstance(data, dict):
                    continue
                raw_ts = polled_at or data.get("snapshot_at")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                # Priority 11 ensures live heatmap at identical _polled_at hydrates surface before live gex orb.
                self._rest_events.append(
                    (
                        ts_utc,
                        11,
                        "dealer_gex_live",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "data": data},
                    )
                )

        cs_g = self._globs.get("rest_chain_snapshot")
        if cs_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, expiration, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [cs_g, *tk_list],
            ).fetchall()
            for tk, polled_at, exp, data in rows:
                if not isinstance(data, dict):
                    continue
                raw_ts = (
                    polled_at
                    or data.get("quote_as_of")
                    or data.get("snapshot_at")
                    or data.get("as_of")
                )
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                self._rest_events.append(
                    (
                        ts_utc,
                        9,
                        "chain_snapshot",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "expiration": exp, "data": data},
                    )
                )

        cg_g = self._globs.get("rest_chain_greeks")
        if cg_g:
            rows = con.execute(
                f'SELECT ticker, _polled_at, expiration, model, "order", data FROM read_parquet(?) WHERE ticker IN ({ph})',
                [cg_g, *tk_list],
            ).fetchall()
            for tk, polled_at, exp, model, order, data in rows:
                if not isinstance(data, dict):
                    continue
                raw_ts = polled_at or data.get("as_of")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                self._rest_events.append(
                    (
                        ts_utc,
                        9,
                        "chain_greeks",
                        str(tk).strip().upper(),
                        {
                            "_polled_at": polled_at,
                            "ticker": tk,
                            "expiration": exp,
                            "model": model,
                            "order": order,
                            "data": data,
                        },
                    )
                )

        dp_g = self._globs.get("rest_darkpool_levels")
        if dp_g:
            rows = con.execute(
                f"SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE ticker IN ({ph})",
                [dp_g, *tk_list],
            ).fetchall()
            for tk, polled_at, data in rows:
                if not isinstance(data, dict):
                    continue
                raw_ts = polled_at or data.get("as_of")
                if raw_ts is None:
                    continue
                ts_utc = parse_utc_ts(raw_ts)
                self._rest_events.append(
                    (
                        ts_utc,
                        12,
                        "darkpool_levels",
                        str(tk).strip().upper(),
                        {"_polled_at": polled_at, "ticker": tk, "data": data},
                    )
                )

        self._rest_events.sort(key=lambda item: (item[0], item[1]))
        if self._rest_events:
            max_rest = self._rest_events[-1][0]
            if self.last_event_ts is None or max_rest > self.last_event_ts:
                self.last_event_ts = max_rest

    def _seed_pending_warmup(self, target_utc: datetime) -> None:
        for tk, bars in self._warmup_bars.items():
            idx = self._warmup_idx.get(tk, 0)
            if idx >= len(bars):
                continue
            end = idx
            while end < len(bars) and bars[end].bar_start_utc <= target_utc:
                end += 1
            if end > idx:
                self.engine.seed_bars_1m(tk, bars[idx:end])
                self._warmup_idx[tk] = end

    def _iter_chunk_rest(self, chunk_end: datetime) -> Any:
        while self._rest_idx < len(self._rest_events) and self._rest_events[self._rest_idx][0] <= chunk_end:
            ts_utc, prio, channel, ticker, payload = self._rest_events[self._rest_idx]
            self._rest_idx += 1
            yield (ts_utc, prio, ticker, channel, payload)

    def _iter_chunk_index(
        self, con: duckdb.DuckDBPyConnection, lo_utc: datetime | None, hi_utc: datetime
    ) -> Any:
        idx_g = self._globs.get("ws_index_price")
        if not idx_g or not self.tickers:
            return
        ph = self._ticker_placeholders()
        hi_naive = _to_naive_utc(hi_utc)
        if lo_utc is None:
            sql = f"SELECT ticker, as_of, index_points FROM read_parquet(?) WHERE ticker IN ({ph}) AND as_of <= ? ORDER BY as_of ASC"
            params: list[Any] = [idx_g, *self.tickers, hi_naive]
        else:
            sql = f"SELECT ticker, as_of, index_points FROM read_parquet(?) WHERE ticker IN ({ph}) AND as_of > ? AND as_of <= ? ORDER BY as_of ASC"
            params = [idx_g, *self.tickers, _to_naive_utc(lo_utc), hi_naive]

        utc = timezone.utc
        for tk, as_of, px in con.execute(sql, params).fetchall():
            if as_of is None or px is None:
                continue
            ts_utc = (
                as_of.replace(tzinfo=utc)
                if (type(as_of) is datetime and as_of.tzinfo is None)
                else _duck_ts_to_utc(as_of)
            )
            norm_tk = tk if tk.isupper() else tk.strip().upper()
            yield (ts_utc, 1, norm_tk, float(px))

    def _iter_chunk_trades(
        self, con: duckdb.DuckDBPyConnection, lo_utc: datetime | None, hi_utc: datetime
    ) -> Any:
        tr_g = self._globs.get("ws_stock_trades")
        if not tr_g or not self.tickers:
            return
        ph = self._ticker_placeholders()
        hi_naive = _to_naive_utc(hi_utc)
        if lo_utc is None:
            sql = f"SELECT ticker, reported_at, price_usd, size FROM read_parquet(?) WHERE ticker IN ({ph}) AND reported_at <= ? ORDER BY reported_at ASC"
            params: list[Any] = [tr_g, *self.tickers, hi_naive]
        else:
            sql = f"SELECT ticker, reported_at, price_usd, size FROM read_parquet(?) WHERE ticker IN ({ph}) AND reported_at > ? AND reported_at <= ? ORDER BY reported_at ASC"
            params = [tr_g, *self.tickers, _to_naive_utc(lo_utc), hi_naive]

        utc = timezone.utc
        for tk, rep_at, px, sz in con.execute(sql, params).fetchall():
            if rep_at is None or px is None:
                continue
            ts_utc = (
                rep_at.replace(tzinfo=utc)
                if (type(rep_at) is datetime and rep_at.tzinfo is None)
                else _duck_ts_to_utc(rep_at)
            )
            norm_tk = tk if tk.isupper() else tk.strip().upper()
            yield (ts_utc, 2, norm_tk, float(px), int(sz or 0))

    def _iter_chunk_flow(
        self, con: duckdb.DuckDBPyConnection, lo_utc: datetime | None, hi_utc: datetime
    ) -> Any:
        fl_g = self._globs.get("ws_flow")
        if not fl_g:
            return
        hi_naive = _to_naive_utc(hi_utc)
        ts_expr = "COALESCE(occurred_at, bucket_end_at, bucket_start_at, _received_at)"
        cols = (
            'aggregate_id, kind, occurred_at, bucket_end_at, bucket_start_at, ticker, '
            'contract_symbol, expiration, "right", side, premium_usd, contracts, '
            'avg_fill_usd, underlying_price_usd, min_strike_usd, max_strike_usd, '
            'min_dte, has_sweep, volume_greater_than_oi, leg_count'
        )
        rel_filter = (
            "(COALESCE(min_dte = 0, FALSE) OR COALESCE(kind, 'order') = 'package' "
            "OR COALESCE(premium_usd, 0) >= 25000 "
            "OR (COALESCE(has_sweep, FALSE) AND COALESCE(premium_usd, 0) >= 10000))"
        )
        if lo_utc is None:
            sql = (
                f"SELECT {cols}, {ts_expr} AS _ev_ts FROM read_parquet(?) "
                f"WHERE ticker = 'SPX' AND {rel_filter} AND {ts_expr} <= ? ORDER BY _ev_ts ASC"
            )
            params: list[Any] = [fl_g, hi_naive]
        else:
            sql = (
                f"SELECT {cols}, {ts_expr} AS _ev_ts FROM read_parquet(?) "
                f"WHERE ticker = 'SPX' AND {rel_filter} AND {ts_expr} > ? AND {ts_expr} <= ? ORDER BY _ev_ts ASC"
            )
            params = [fl_g, _to_naive_utc(lo_utc), hi_naive]

        utc = timezone.utc
        for row in con.execute(sql, params).fetchall():
            ev_raw = row[20]
            if ev_raw is None:
                continue
            ts_utc = (
                ev_raw.replace(tzinfo=utc)
                if (type(ev_raw) is datetime and ev_raw.tzinfo is None)
                else _duck_ts_to_utc(ev_raw)
            )
            r2 = row[2]
            if r2 is None:
                occ_ts = ts_utc
            elif type(r2) is datetime and r2.tzinfo is None:
                occ_ts = r2.replace(tzinfo=utc)
            else:
                occ_ts = _duck_ts_to_utc(r2)
            payload = {
                "aggregate_id": row[0],
                "kind": row[1],
                "occurred_at": occ_ts,
                "bucket_end_at": row[3],
                "bucket_start_at": row[4],
                "ticker": row[5] or "SPX",
                "contract_symbol": row[6],
                "expiration": row[7],
                "right": row[8],
                "side": row[9],
                "premium_usd": row[10],
                "contracts": row[11],
                "avg_fill_usd": row[12],
                "underlying_price_usd": row[13],
                "min_strike_usd": row[14],
                "max_strike_usd": row[15],
                "min_dte": row[16],
                "has_sweep": row[17],
                "volume_greater_than_oi": row[18],
                "leg_count": row[19],
            }
            yield (ts_utc, 3, "SPX", "flow", payload)

    def _step_until_unlocked(
        self, target_utc: datetime
    ) -> tuple[int, list[SignalEvent]]:
        if not self._loaded:
            self.load()
        con = self._require_con()

        self._seed_pending_warmup(target_utc)
        if self.cursor_ts is not None and target_utc <= self.cursor_ts:
            return 0, []

        count = 0
        signals: list[SignalEvent] = []
        lo_utc = self.cursor_ts
        chunk_delta = timedelta(minutes=self._chunk_minutes)

        # Anchor initial chunk start near first available REST/WS timestamp when starting fresh
        if lo_utc is None:
            starts: list[datetime] = []
            if self.first_ws_ts is not None:
                starts.append(self.first_ws_ts)
            if self._rest_events:
                starts.append(self._rest_events[0][0])
            anchor = min(starts) if starts else target_utc
            win_end = min(target_utc, anchor + chunk_delta)
        else:
            win_end = min(target_utc, lo_utc + chunk_delta)

        while True:
            merged = heapq.merge(
                self._iter_chunk_rest(win_end),
                self._iter_chunk_index(con, lo_utc, win_end),
                self._iter_chunk_trades(con, lo_utc, win_end),
                self._iter_chunk_flow(con, lo_utc, win_end),
                key=_MERGE_KEY,
            )
            batch = list(merged)
            if batch:
                count += len(batch)
                sigs = self.engine.apply_replay_batch(batch)
                if sigs:
                    signals.extend(sigs)

            lo_utc = win_end
            self.cursor_ts = win_end
            if win_end >= target_utc:
                break
            win_end = min(target_utc, win_end + chunk_delta)

        self.events_processed += count
        return count, signals

    def replay_slices(
        self,
        slice_timestamps: list[datetime],
        on_slice: Callable[[datetime], None],
    ) -> int:
        """Single-pass causal replay invoking `on_slice(ts)` at each ordered UTC timestamp.

        Reads DuckDB in `chunk_minutes` windows instead of re-scanning Parquet at every slice
        boundary while delivering identical causal event batches to `CoreEngine`.
        """
        if not slice_timestamps:
            return 0
        with self._duck_lock:
            if not self._loaded:
                self.load()
            con = self._require_con()

            targets = sorted(parse_utc_ts(ts) for ts in slice_timestamps)
            final_target = targets[-1]
            if self.cursor_ts is not None and final_target <= self.cursor_ts:
                for ts in targets:
                    on_slice(ts)
                return 0

            slice_idx = 0
            n_targets = len(targets)
            while slice_idx < n_targets and self.cursor_ts is not None and targets[slice_idx] <= self.cursor_ts:
                self._seed_pending_warmup(targets[slice_idx])
                on_slice(targets[slice_idx])
                slice_idx += 1

            count = 0
            lo_utc = self.cursor_ts
            chunk_delta = timedelta(minutes=self._chunk_minutes)

            if lo_utc is None:
                starts: list[datetime] = []
                if self.first_ws_ts is not None:
                    starts.append(self.first_ws_ts)
                if self._rest_events:
                    starts.append(self._rest_events[0][0])
                anchor = min(starts) if starts else final_target
                win_end = min(final_target, anchor + chunk_delta)
            else:
                win_end = min(final_target, lo_utc + chunk_delta)

            while slice_idx < n_targets:
                merged = heapq.merge(
                    self._iter_chunk_rest(win_end),
                    self._iter_chunk_index(con, lo_utc, win_end),
                    self._iter_chunk_trades(con, lo_utc, win_end),
                    self._iter_chunk_flow(con, lo_utc, win_end),
                    key=_MERGE_KEY,
                )
                pending: list[tuple[Any, ...]] = []
                for ev in merged:
                    ev_ts = ev[0]
                    while slice_idx < n_targets and ev_ts > targets[slice_idx]:
                        sl_ts = targets[slice_idx]
                        self._seed_pending_warmup(sl_ts)
                        if pending:
                            count += len(pending)
                            self.engine.apply_replay_batch(pending)
                            pending.clear()
                        self.cursor_ts = sl_ts
                        on_slice(sl_ts)
                        slice_idx += 1
                    pending.append(ev)

                if pending:
                    self._seed_pending_warmup(win_end)
                    count += len(pending)
                    self.engine.apply_replay_batch(pending)
                    pending.clear()

                while slice_idx < n_targets and targets[slice_idx] <= win_end:
                    sl_ts = targets[slice_idx]
                    self._seed_pending_warmup(sl_ts)
                    self.cursor_ts = sl_ts
                    on_slice(sl_ts)
                    slice_idx += 1

                lo_utc = win_end
                self.cursor_ts = win_end
                if win_end >= final_target:
                    break
                win_end = min(final_target, win_end + chunk_delta)

            self.events_processed += count
            return count

    def _step_until_collect_signals(
        self, target_ts_utc: datetime
    ) -> tuple[int, list[SignalEvent]]:
        with self._duck_lock:
            target_utc = parse_utc_ts(target_ts_utc)
            return self._step_until_unlocked(target_utc)

    def _snapshot_run_state(self) -> tuple[int, datetime | None, datetime | None]:
        with self._duck_lock:
            return self._seek_gen, self.cursor_ts, self.last_event_ts

    def _default_start_ts_unlocked(self) -> datetime | None:
        starts: list[datetime] = []
        if self.first_ws_ts is not None:
            starts.append(self.first_ws_ts - timedelta(microseconds=1))
        if self._rest_events:
            starts.append(self._rest_events[0][0] - timedelta(microseconds=1))
        if not starts:
            return None
        earliest = min(starts)
        try:
            rth_open_utc = (
                datetime.strptime(f"{self.session_date} 09:30:00", "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=ET_ZONE)
                .astimezone(timezone.utc)
            )
        except ValueError:
            return earliest
        if earliest < rth_open_utc - timedelta(seconds=1) and (
            self.last_event_ts is None or self.last_event_ts >= rth_open_utc
        ):
            return rth_open_utc
        return earliest

    def _init_run_cursor(self, expected_seek_gen: int) -> bool:
        with self._duck_lock:
            if not self._loaded:
                self.load()
            if expected_seek_gen != self._seek_gen or self.cursor_ts is not None:
                return False
            start_ts = self._default_start_ts_unlocked()
            if start_ts is None:
                return False
            self._step_until_unlocked(start_ts)
            return True

    def _step_delta_collect_signals(
        self, delta_sec: float, expected_seek_gen: int
    ) -> tuple[int, list[SignalEvent], bool]:
        with self._duck_lock:
            if not self._loaded:
                self.load()
            if expected_seek_gen != self._seek_gen:
                return 0, [], True
            if (
                self.last_event_ts is not None
                and self.cursor_ts is not None
                and self.cursor_ts >= self.last_event_ts
            ):
                return 0, [], False
            base_ts = self.cursor_ts or self.first_ws_ts or datetime.now(timezone.utc)
            next_ts = base_ts + timedelta(seconds=delta_sec)
            if self.last_event_ts is not None and next_ts > self.last_event_ts:
                next_ts = self.last_event_ts
            count, sigs = self._step_until_unlocked(next_ts)
            return count, sigs, False

    def step_until(self, target_ts_utc: datetime) -> int:
        """Advance replay deterministically up to `target_ts_utc` and return processed event count."""
        count, _ = self._step_until_collect_signals(target_ts_utc)
        return count

    def seek_et(self, hhmm: str) -> int:
        """Reset CoreEngine and fast-forward replay cleanly to `HH:MM` (or `HH:MM:SS`) ET."""
        with self._duck_lock:
            if not self._loaded:
                self.load()
            raw = hhmm.strip()
            fmt = "%Y-%m-%d %H:%M:%S" if len(raw.split(":")) == 3 else "%Y-%m-%d %H:%M"
            dt_et = datetime.strptime(f"{self.session_date} {raw}", fmt).replace(tzinfo=ET_ZONE)
            target_utc = dt_et.astimezone(timezone.utc)

            self._seek_gen += 1
            self.engine.reset()
            self._reset_cursors()
            count, _ = self._step_until_unlocked(target_utc)
            return count

    async def run(
        self,
        stop_event: asyncio.Event,
        speed_ref: Any = 10.0,
        paused_event: asyncio.Event | None = None,
        on_update: Callable[[list[SignalEvent]], Any] | None = None,
    ) -> None:
        """Run asynchronous speed-controlled replay until stop_event is set."""
        if not self._loaded:
            await asyncio.to_thread(self.load)

        seek_gen, cursor_ts, _ = self._snapshot_run_state()
        if cursor_ts is None:
            did_init = await asyncio.to_thread(self._init_run_cursor, seek_gen)
            if did_init:
                await _invoke_callback(on_update, [])

        tick_sec = 0.25
        while not stop_event.is_set():
            if paused_event is not None and paused_event.is_set():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.1)
                except asyncio.TimeoutError:
                    pass
                continue

            seek_gen, cursor_ts, last_event_ts = self._snapshot_run_state()
            if last_event_ts is not None and cursor_ts is not None and cursor_ts >= last_event_ts:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.25)
                except asyncio.TimeoutError:
                    pass
                continue

            speed = _read_speed(speed_ref)
            t0 = asyncio.get_running_loop().time()
            count, sigs, aborted = await asyncio.to_thread(
                self._step_delta_collect_signals, tick_sec * speed, seek_gen
            )
            if aborted:
                continue
            if count > 0 or sigs:
                cur_gen, _, _ = self._snapshot_run_state()
                if cur_gen == seek_gen:
                    await _invoke_callback(on_update, sigs)

            elapsed = asyncio.get_running_loop().time() - t0
            sleep_for = max(0.01, tick_sec - elapsed)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                pass
