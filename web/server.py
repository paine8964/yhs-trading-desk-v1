"""FastAPI backend, <= 4 Hz coalesced WebSocket broadcaster, and /dev-map mount."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect, WebSocketException, status
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from collector.config import load_config
from core.engine.feeds import DEFAULT_CORE_TICKERS, ParquetReplayFeed, RelayLiveFeed
from core.engine.quality import SessionQualityChecker
from core.engine.runtime import CoreEngine
from core.engine.schemas import SignalEvent, to_dict
from core.ict import IctSuiteEngine, resolve_smt_peers

logger = logging.getLogger(__name__)

DEFAULT_BROADCAST_INTERVAL_SEC = 0.25  # <= 4 Hz
DEFAULT_STATIC_DIR = Path(__file__).resolve().parent / "static"

_SESSION_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SEEK_ET_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?$")
_REPLAY_STREAMS = (
    "ws_index_price",
    "ws_stock_trades",
    "ws_flow",
    "rest_bars_1m",
    "rest_dealer_gex",
    "rest_dealer_heatmap",
    "rest_chain_snapshot",
    "rest_chain_greeks",
    "rest_darkpool_levels",
)


def _iso_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    norm = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return norm.isoformat().replace("+00:00", "Z")


def _normalize_ticker(val: str | None) -> str:
    return (val or "").strip().upper() or "SPX"


def _parse_int_range(val: Any, name: str, lo: int, hi: int) -> int:
    if isinstance(val, bool):
        raise ValueError(f"{name} must be an integer in [{lo}, {hi}], got {val!r}")
    try:
        num = int(val) if isinstance(val, int) else int(str(val).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be an integer in [{lo}, {hi}], got {val!r}") from exc
    if num < lo or num > hi:
        raise ValueError(f"{name} must be in [{lo}, {hi}], got {num}")
    return num


def _parse_tf_min(val: Any) -> int:
    return _parse_int_range(val, "tf_min", 1, 60)


def _parse_flow_win(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, str) and val.strip().lower() == "all":
        return None
    return _parse_int_range(val, "flow_win", 1, 390)


def _parse_delta_win(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, str) and val.strip().lower() == "session":
        return None
    return _parse_int_range(val, "delta_win", 1, 390)


def _session_has_data(archive_root: Path, session_date: str) -> bool:
    for stream in _REPLAY_STREAMS:
        session_dir = archive_root / stream / f"session_date={session_date}"
        if session_dir.is_dir() and any(session_dir.glob("*.parquet")):
            return True
    return False


def _validate_seek_et(seek_et: str, session_date: str = "2000-01-01") -> str:
    raw = seek_et.strip()
    if not _SEEK_ET_RE.match(raw):
        raise ValueError(f"seek_et must be HH:MM or HH:MM:SS ET, got {seek_et!r}")
    fmt = "%Y-%m-%d %H:%M:%S" if len(raw.split(":")) == 3 else "%Y-%m-%d %H:%M"
    datetime.strptime(f"{session_date} {raw}", fmt)
    return raw


class PlaybackRequest(BaseModel):
    """Control payload for POST /api/playback."""

    mode: Literal["live", "replay"] | None = None
    session_date: str | None = None
    speed: float | None = Field(default=None, ge=0.1, le=200.0)
    paused: bool | None = None
    seek_et: str | None = None


def _parse_bool_flag(raw: Any) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return bool(raw)
    text = str(raw or "").strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off", ""):
        return False
    raise ValueError(f"Invalid boolean flag: {raw!r}")


def _parse_greek_slot(raw: Any) -> str:
    val = str(raw or "0dte").strip().lower()
    if val in ("0dte", "next"):
        return val
    raise ValueError(f"greek_slot must be '0dte' or 'next', got {raw!r}")


@dataclass(eq=False)
class _WsClient:
    websocket: WebSocket
    ticker: str
    tf_min: int
    flow_win_min: int | None
    delta_win_min: int | None
    include_ict: bool = False
    include_greek_surface: bool = False
    greek_slot: str = "0dte"
    last_greek_col_seq: int | None = None
    last_greek_slot: str | None = None
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class WarRoomController:
    """Coordinates CoreEngine, Live/Replay feed lifecycle, and <= 4 Hz WS fan-out."""

    def __init__(
        self,
        *,
        archive_root: Path,
        dev_map_path: Path,
        static_dir: Path,
        hub_url: str,
        relay_token: str = "",
        tickers: tuple[str, ...] = DEFAULT_CORE_TICKERS,
        initial_mode: str = "replay",
        initial_date: str | None = None,
        initial_speed: float = 10.0,
        auto_start: bool = True,
        broadcast_interval_sec: float = DEFAULT_BROADCAST_INTERVAL_SEC,
    ) -> None:
        if initial_mode not in ("live", "replay"):
            raise ValueError(f"initial_mode must be 'live' or 'replay', got {initial_mode!r}")
        if initial_date is not None and not _SESSION_DATE_RE.match(initial_date.strip()):
            raise ValueError(f"initial_date must be YYYY-MM-DD, got {initial_date!r}")

        self.archive_root = Path(archive_root)
        self.dev_map_path = Path(dev_map_path)
        self.static_dir = Path(static_dir)
        self.hub_url = hub_url
        self.relay_token = relay_token
        self.tickers = tuple(dict.fromkeys(t.strip().upper() for t in tickers if t.strip())) or DEFAULT_CORE_TICKERS

        self.engine = CoreEngine()
        self.ict_engine = IctSuiteEngine()
        self.mode: str = initial_mode
        self.session_date: str | None = initial_date.strip() if initial_date else None
        self.speed_ref: dict[str, float] = {"speed": max(0.1, float(initial_speed))}
        self.paused: bool = False
        self.auto_start: bool = auto_start
        self.broadcast_interval_sec: float = max(0.05, float(broadcast_interval_sec))

        self._quality_cache: dict[str, dict[str, Any]] = {}
        self._duck_lock = threading.RLock()
        self._duck_con: duckdb.DuckDBPyConnection | None = None
        self._replay_feed: ParquetReplayFeed | None = None
        self._live_feed: RelayLiveFeed | None = None
        self._feed_task: asyncio.Task[None] | None = None
        self._feed_stop: asyncio.Event | None = None

        self._clients: set[_WsClient] = set()
        self._lifecycle_lock: asyncio.Lock | None = None
        self._paused_event: asyncio.Event | None = None
        self._dirty_event: asyncio.Event | None = None
        self._stop_broadcaster: asyncio.Event | None = None
        self._broadcaster_task: asyncio.Task[None] | None = None
        self._last_broadcast_mono: float = -1e9

    def _get_or_create_duckdb(self) -> duckdb.DuckDBPyConnection:
        with self._duck_lock:
            if self._duck_con is None:
                opened = duckdb.connect(database=":memory:")
                try:
                    opened.execute("SET memory_limit='8GB'")
                    opened.execute("SET preserve_insertion_order=false")
                except Exception:
                    opened.close()
                    raise
                self._duck_con = opened
            return self._duck_con

    def _close_duckdb(self) -> None:
        with self._duck_lock:
            if self._duck_con is not None:
                self._duck_con.close()
                self._duck_con = None

    async def start(self) -> None:
        """Initialize async primitives, start the <= 4 Hz broadcaster, and optionally start the feed."""
        self._lifecycle_lock = asyncio.Lock()
        self._paused_event = asyncio.Event()
        if self.paused:
            self._paused_event.set()
        self._dirty_event = asyncio.Event()
        self._stop_broadcaster = asyncio.Event()
        self._broadcaster_task = asyncio.create_task(
            self._broadcaster_loop(), name="war-room-ws-broadcaster"
        )

        if not self.auto_start:
            return

        async with self._lifecycle_lock:
            if self.mode == "replay":
                target_date = self.session_date
                if target_date is None:
                    sessions = await self.list_sessions("SPX")
                    if sessions:
                        target_date = str(sessions[-1]["session_date"])
                if target_date is not None:
                    if not _session_has_data(self.archive_root, target_date):
                        raise FileNotFoundError(
                            f"Archived session {target_date!r} not found under {self.archive_root}"
                        )
                    self.session_date = target_date
                    await self.get_session_quality(target_date, "SPX")
                    con = await asyncio.to_thread(self._get_or_create_duckdb)
                    feed = ParquetReplayFeed(
                        self.archive_root,
                        self.engine,
                        session_date=target_date,
                        tickers=self.tickers,
                        con=con,
                        duck_lock=self._duck_lock,
                    )
                    try:
                        await asyncio.to_thread(feed.load)
                    except BaseException:
                        await asyncio.to_thread(feed.close)
                        raise
                    self._replay_feed = feed
                    self._start_replay_task_unlocked(feed)
            else:
                feed = RelayLiveFeed(
                    hub_url=self.hub_url,
                    engine=self.engine,
                    tickers=self.tickers,
                    relay_token=self.relay_token,
                )
                self._live_feed = feed
                self._start_live_task_unlocked(feed)

    async def stop(self) -> None:
        """Stop feed tasks, broadcaster loop, and close active resources cleanly."""
        if self._lifecycle_lock is not None:
            async with self._lifecycle_lock:
                await self._stop_feed_unlocked()
        else:
            await self._stop_feed_unlocked()

        if self._stop_broadcaster is not None:
            self._stop_broadcaster.set()
        if self._dirty_event is not None:
            self._dirty_event.set()
        if self._broadcaster_task is not None:
            try:
                await asyncio.wait_for(self._broadcaster_task, timeout=2.0)
            except asyncio.TimeoutError:
                self._broadcaster_task.cancel()
                await asyncio.gather(self._broadcaster_task, return_exceptions=True)
            self._broadcaster_task = None

        for client in list(self._clients):
            try:
                await client.websocket.close()
            except Exception:
                pass
        self._clients.clear()
        await asyncio.to_thread(self._close_duckdb)

    async def _stop_feed_unlocked(self) -> None:
        if self._feed_stop is not None:
            self._feed_stop.set()
        if self._feed_task is not None:
            try:
                await asyncio.wait_for(self._feed_task, timeout=3.0)
            except asyncio.TimeoutError:
                self._feed_task.cancel()
                await asyncio.gather(self._feed_task, return_exceptions=True)
            self._feed_task = None
        self._feed_stop = None

        if self._replay_feed is not None:
            feed = self._replay_feed
            self._replay_feed = None
            await asyncio.to_thread(feed.close)
        self._live_feed = None

    def _start_replay_task_unlocked(self, feed: ParquetReplayFeed) -> None:
        self._feed_stop = asyncio.Event()
        if self._paused_event is None:
            self._paused_event = asyncio.Event()
        if self.paused:
            self._paused_event.set()
        else:
            self._paused_event.clear()
        self._feed_task = asyncio.create_task(
            feed.run(
                self._feed_stop,
                speed_ref=self.speed_ref,
                paused_event=self._paused_event,
                on_update=self._on_feed_update,
            ),
            name=f"war-room-replay-{feed.session_date}",
        )

    def _start_live_task_unlocked(self, feed: RelayLiveFeed) -> None:
        self._feed_stop = asyncio.Event()
        self._feed_task = asyncio.create_task(
            feed.run(self._feed_stop, on_update=self._on_feed_update),
            name="war-room-live-relay",
        )

    def mark_dirty(self) -> None:
        if self._dirty_event is not None:
            self._dirty_event.set()

    async def _on_feed_update(self, signals: list[SignalEvent]) -> None:
        if signals:
            for sig in signals:
                if sig.event_type == "STRUCTURAL_SHIFT":
                    await self._broadcast_json({"type": "signal", "payload": to_dict(sig)})
        self.mark_dirty()

    async def list_sessions(self, ticker: str = "SPX") -> list[dict[str, Any]]:
        norm_ticker = _normalize_ticker(ticker)

        def _scan() -> list[dict[str, Any]]:
            with self._duck_lock:
                con = self._get_or_create_duckdb()
                with SessionQualityChecker(self.archive_root, con=con) as checker:
                    return [to_dict(r) for r in checker.list_sessions(ticker=norm_ticker)]

        reports = await asyncio.to_thread(_scan)
        if norm_ticker == "SPX":
            for rep in reports:
                sd = rep.get("session_date")
                if isinstance(sd, str):
                    self._quality_cache[sd] = rep
        return reports

    async def get_session_quality(
        self, session_date: str | None, ticker: str = "SPX"
    ) -> dict[str, Any] | None:
        if not session_date:
            return None
        norm_ticker = _normalize_ticker(ticker)
        if norm_ticker == "SPX" and session_date in self._quality_cache:
            return self._quality_cache[session_date]

        def _inspect() -> dict[str, Any]:
            with self._duck_lock:
                con = self._get_or_create_duckdb()
                with SessionQualityChecker(self.archive_root, con=con) as checker:
                    return to_dict(checker.inspect_session(session_date, ticker=norm_ticker))

        report = await asyncio.to_thread(_inspect)
        if norm_ticker == "SPX":
            self._quality_cache[session_date] = report
        return report

    def playback_status(self) -> dict[str, Any]:
        cursor_utc: str | None = None
        last_event_utc: str | None = None
        events_processed = 0
        if self.mode == "replay" and self._replay_feed is not None:
            cursor_utc = _iso_utc(self._replay_feed.cursor_ts)
            last_event_utc = _iso_utc(self._replay_feed.last_event_ts)
            events_processed = self._replay_feed.events_processed
        return {
            "mode": self.mode,
            "session_date": self.session_date if self.mode == "replay" else None,
            "speed": self.speed_ref["speed"],
            "paused": self.paused,
            "cursor_utc": cursor_utc,
            "last_event_utc": last_event_utc,
            "events_processed": events_processed,
            "last_applied_seq": self.engine.last_applied_seq,
        }

    def build_state(
        self,
        ticker: str = "SPX",
        tf_min: int = 1,
        flow_win_min: int | None = 10,
        delta_win_min: int | None = None,
        include_ict: bool = False,
        include_greek_surface: bool = False,
        greek_slot: str = "0dte",
    ) -> dict[str, Any]:
        state = self.engine.get_state(
            ticker=ticker,
            tf_min=tf_min,
            flow_win_min=flow_win_min,
            delta_win_min=delta_win_min,
        )
        norm_ticker = _normalize_ticker(ticker)
        if include_ict:
            peer_syms = resolve_smt_peers(norm_ticker)
            with self.engine._lock:
                bars_1m = self.engine.bars.get_bars(norm_ticker, 1)
                peer_bars: dict[str, list[Any]] = {}
                for p_sym in peer_syms:
                    p_list = self.engine.bars.get_bars(p_sym, 1)
                    if p_list:
                        peer_bars[p_sym] = p_list
            state["overlays"]["ict_suite"] = self.ict_engine.compute(
                bars_1m,
                tf_min=tf_min,
                ticker=norm_ticker,
                peer_bars_1m=peer_bars or None,
            )
        if include_greek_surface:
            with self.engine._lock:
                if norm_ticker == "SPX":
                    state["overlays"]["greek_surface"] = self.engine.greek_surface.get_realtime_overlay(
                        "SPX", slot=greek_slot
                    )
                else:
                    state["overlays"]["greek_surface"] = {
                        "active": False,
                        "ticker": norm_ticker,
                        "slot": greek_slot,
                    }
        state["playback"] = self.playback_status()
        state["quality"] = (
            self._quality_cache.get(self.session_date)
            if (self.mode == "replay" and self.session_date)
            else None
        )
        return state

    async def update_playback(self, req: PlaybackRequest) -> dict[str, Any]:
        if req.session_date is not None and not _SESSION_DATE_RE.match(req.session_date.strip()):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"session_date must be YYYY-MM-DD, got {req.session_date!r}",
            )
        seek_et_clean: str | None = None
        if req.seek_et is not None:
            try:
                seek_et_clean = _validate_seek_et(req.seek_et)
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=str(exc),
                ) from exc

        assert self._lifecycle_lock is not None
        async with self._lifecycle_lock:
            target_mode = req.mode or self.mode
            if target_mode == "live" and seek_et_clean is not None:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="seek_et is only supported in replay mode",
                )

            req_date = req.session_date.strip() if req.session_date else None
            need_reinit = (
                target_mode != self.mode
                or (target_mode == "replay" and req_date is not None and req_date != self.session_date)
                or (target_mode == "replay" and self._replay_feed is None)
                or (target_mode == "live" and self._live_feed is None)
            )

            next_speed = max(0.1, float(req.speed)) if req.speed is not None else self.speed_ref["speed"]
            next_paused = bool(req.paused) if req.paused is not None else self.paused

            if need_reinit:
                if target_mode == "replay":
                    target_date = req_date or self.session_date
                    if target_date is None:
                        sessions = await self.list_sessions("SPX")
                        if not sessions:
                            raise HTTPException(
                                status_code=status.HTTP_404_NOT_FOUND,
                                detail="No archived sessions available",
                            )
                        target_date = str(sessions[-1]["session_date"])
                    if not _session_has_data(self.archive_root, target_date):
                        raise HTTPException(
                            status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"Session archive not found: {target_date}",
                        )
                    if seek_et_clean is not None:
                        try:
                            _validate_seek_et(seek_et_clean, target_date)
                        except ValueError as exc:
                            raise HTTPException(
                                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=str(exc),
                            ) from exc

                    await self._stop_feed_unlocked()
                    self.engine.reset()
                    self.mode = "replay"
                    self.session_date = target_date
                    self.speed_ref["speed"] = next_speed
                    self.paused = next_paused
                    if self._paused_event is not None:
                        if self.paused:
                            self._paused_event.set()
                        else:
                            self._paused_event.clear()

                    await self.get_session_quality(target_date, "SPX")
                    con = await asyncio.to_thread(self._get_or_create_duckdb)
                    feed = ParquetReplayFeed(
                        self.archive_root,
                        self.engine,
                        session_date=target_date,
                        tickers=self.tickers,
                        con=con,
                        duck_lock=self._duck_lock,
                    )
                    try:
                        await asyncio.to_thread(feed.load)
                        if seek_et_clean is not None:
                            await asyncio.to_thread(feed.seek_et, seek_et_clean)
                    except ValueError as exc:
                        await asyncio.to_thread(feed.close)
                        raise HTTPException(
                            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=str(exc),
                        ) from exc
                    except BaseException:
                        await asyncio.to_thread(feed.close)
                        raise

                    self._replay_feed = feed
                    if self.auto_start or not self.paused:
                        self._start_replay_task_unlocked(feed)
                else:
                    await self._stop_feed_unlocked()
                    self.engine.reset()
                    self.mode = "live"
                    self.session_date = req_date
                    self.speed_ref["speed"] = next_speed
                    self.paused = next_paused
                    if self._paused_event is not None:
                        if self.paused:
                            self._paused_event.set()
                        else:
                            self._paused_event.clear()

                    feed = RelayLiveFeed(
                        hub_url=self.hub_url,
                        engine=self.engine,
                        tickers=self.tickers,
                        relay_token=self.relay_token,
                    )
                    self._live_feed = feed
                    self._start_live_task_unlocked(feed)
            else:
                if target_mode == "replay" and self._replay_feed is not None:
                    if seek_et_clean is not None:
                        try:
                            _validate_seek_et(seek_et_clean, self._replay_feed.session_date)
                            await asyncio.to_thread(
                                self._replay_feed.seek_et, seek_et_clean
                            )
                        except ValueError as exc:
                            raise HTTPException(
                                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=str(exc),
                            ) from exc
                    self.speed_ref["speed"] = next_speed
                    self.paused = next_paused
                    if self._paused_event is not None:
                        if self.paused:
                            self._paused_event.set()
                        else:
                            self._paused_event.clear()
                    if self._feed_task is None and not self.paused:
                        self._start_replay_task_unlocked(self._replay_feed)
                elif target_mode == "live" and self._live_feed is not None:
                    self.speed_ref["speed"] = next_speed
                    self.paused = next_paused
                    if self._paused_event is not None:
                        if self.paused:
                            self._paused_event.set()
                        else:
                            self._paused_event.clear()
                    if self._feed_task is None:
                        self._start_live_task_unlocked(self._live_feed)

            self.mark_dirty()
            return {"status": "ok", **self.playback_status()}

    def add_client(self, client: _WsClient) -> None:
        self._clients.add(client)

    def remove_client(self, client: _WsClient) -> None:
        self._clients.discard(client)

    async def send_json_to_client(self, client: _WsClient, payload: dict[str, Any]) -> bool:
        try:
            async with client.send_lock:
                await asyncio.wait_for(client.websocket.send_json(payload), timeout=2.0)
            return True
        except Exception:
            self._clients.discard(client)
            return False

    def _prepare_client_state(
        self, client: _WsClient, state: dict[str, Any]
    ) -> dict[str, Any]:
        if not client.include_greek_surface:
            client.last_greek_col_seq = None
            client.last_greek_slot = None
            return state
        overlays = state.get("overlays")
        gs = overlays.get("greek_surface") if isinstance(overlays, dict) else None
        if not isinstance(gs, dict) or not gs.get("active"):
            client.last_greek_col_seq = None
            client.last_greek_slot = None
            return state
        slot = gs.get("slot")
        lfc = gs.get("latest_frozen_col")
        col_seq = lfc.get("col_seq") if isinstance(lfc, dict) else None
        if (
            col_seq is not None
            and client.last_greek_slot == slot
            and client.last_greek_col_seq == col_seq
        ):
            new_gs = dict(gs)
            new_gs["latest_frozen_col"] = None
            new_overlays = dict(overlays)
            new_overlays["greek_surface"] = new_gs
            new_state = dict(state)
            new_state["overlays"] = new_overlays
            return new_state
        client.last_greek_slot = slot
        client.last_greek_col_seq = col_seq
        return state

    async def send_state_to_client(self, client: _WsClient) -> bool:
        state = self.build_state(
            ticker=client.ticker,
            tf_min=client.tf_min,
            flow_win_min=client.flow_win_min,
            delta_win_min=client.delta_win_min,
            include_ict=client.include_ict,
            include_greek_surface=client.include_greek_surface,
            greek_slot=client.greek_slot,
        )
        client_state = self._prepare_client_state(client, state)
        return await self.send_json_to_client(client, {"type": "state", "payload": client_state})

    async def _broadcast_json(self, payload: dict[str, Any]) -> None:
        clients = list(self._clients)
        if not clients:
            return
        await asyncio.gather(
            *(self.send_json_to_client(c, payload) for c in clients),
            return_exceptions=True,
        )

    async def _broadcast_state_snapshot(self) -> None:
        clients = list(self._clients)
        if not clients:
            return
        cached_states: dict[tuple[str, int, int | None, int | None, bool, bool, str], dict[str, Any]] = {}
        tasks = []
        for client in clients:
            key = (
                client.ticker,
                client.tf_min,
                client.flow_win_min,
                client.delta_win_min,
                client.include_ict,
                client.include_greek_surface,
                client.greek_slot,
            )
            state = cached_states.get(key)
            if state is None:
                state = self.build_state(*key)
                cached_states[key] = state
            client_state = self._prepare_client_state(client, state)
            tasks.append(self.send_json_to_client(client, {"type": "state", "payload": client_state}))
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _broadcaster_loop(self) -> None:
        assert self._dirty_event is not None
        assert self._stop_broadcaster is not None
        while not self._stop_broadcaster.is_set():
            wait_dirty = asyncio.create_task(self._dirty_event.wait())
            wait_stop = asyncio.create_task(self._stop_broadcaster.wait())
            try:
                _, pending = await asyncio.wait(
                    {wait_dirty, wait_stop},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
            except asyncio.CancelledError:
                wait_dirty.cancel()
                wait_stop.cancel()
                raise

            if self._stop_broadcaster.is_set():
                break

            now = asyncio.get_running_loop().time()
            elapsed = now - self._last_broadcast_mono
            if elapsed < self.broadcast_interval_sec:
                try:
                    await asyncio.wait_for(
                        self._stop_broadcaster.wait(),
                        timeout=self.broadcast_interval_sec - elapsed,
                    )
                    break
                except asyncio.TimeoutError:
                    pass

            self._dirty_event.clear()
            self._last_broadcast_mono = asyncio.get_running_loop().time()
            await self._broadcast_state_snapshot()


class _RevalidatingStaticFiles(StaticFiles):
    """StaticFiles that sends `Cache-Control: no-cache` so ES modules always revalidate via ETag."""

    async def get_response(self, path: str, scope: Any) -> Any:
        resp = await super().get_response(path, scope)
        if resp.status_code in (200, 304):
            resp.headers.setdefault("Cache-Control", "no-cache")
        return resp


def create_app(
    archive_root: Path | None = None,
    hub_url: str | None = None,
    initial_mode: str = "replay",
    initial_date: str | None = None,
    initial_speed: float = 10.0,
    auto_start: bool = True,
    static_dir: Path | None = None,
    dev_map_path: Path | None = None,
) -> FastAPI:
    """Construct the SPX War Room FastAPI application."""
    config = load_config()
    resolved_archive = Path(archive_root) if archive_root is not None else (config.data_dir / "archive")
    resolved_dev_map = (
        Path(dev_map_path)
        if dev_map_path is not None
        else (resolved_archive.parent / "dev_map.html")
    )
    resolved_static = Path(static_dir) if static_dir is not None else DEFAULT_STATIC_DIR
    resolved_hub_url = (
        hub_url
        if hub_url is not None
        else (os.getenv("HUB_URL", "ws://127.0.0.1:8765/relay").strip() or "ws://127.0.0.1:8765/relay")
    )

    controller = WarRoomController(
        archive_root=resolved_archive,
        dev_map_path=resolved_dev_map,
        static_dir=resolved_static,
        hub_url=resolved_hub_url,
        relay_token=config.relay_token,
        tickers=config.all_tickers,
        initial_mode=initial_mode,
        initial_date=initial_date,
        initial_speed=initial_speed,
        auto_start=auto_start,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        try:
            await controller.start()
            yield
        finally:
            await controller.stop()

    app = FastAPI(title="YHS SPX War Room", version="1.0.0", lifespan=lifespan)
    app.state.controller = controller

    # Safe even before web/static/ is created in Task 9
    app.mount(
        "/static",
        _RevalidatingStaticFiles(directory=resolved_static, check_dir=False),
        name="static",
    )

    @app.get("/")
    async def get_root() -> Any:
        index_file = controller.static_dir / "index.html"
        if index_file.is_file():
            return FileResponse(
                index_file,
                media_type="text/html",
                headers={"Cache-Control": "no-cache"},
            )
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"detail": "web/static/index.html not found"},
        )

    @app.get("/dev-map")
    async def get_dev_map() -> Any:
        if controller.dev_map_path.is_file():
            return FileResponse(controller.dev_map_path, media_type="text/html")
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"detail": "dev_map.html not found"},
        )

    @app.get("/api/sessions")
    async def get_sessions(ticker: str = Query("SPX")) -> dict[str, Any]:
        sessions = await controller.list_sessions(ticker=ticker)
        return {"sessions": sessions}

    @app.get("/api/state")
    async def get_state(
        ticker: str = Query("SPX"),
        tf_min: int = Query(1, ge=1, le=60),
        flow_win: str = Query("10"),
        delta_win: str = Query("session"),
        include_ict: bool = Query(False),
        include_greek_surface: bool = Query(False),
        greek_slot: str = Query("0dte"),
    ) -> dict[str, Any]:
        try:
            flow_win_min = _parse_flow_win(flow_win)
            delta_win_min = _parse_delta_win(delta_win)
            valid_slot = _parse_greek_slot(greek_slot)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(exc),
            ) from exc

        return controller.build_state(
            ticker=_normalize_ticker(ticker),
            tf_min=tf_min,
            flow_win_min=flow_win_min,
            delta_win_min=delta_win_min,
            include_ict=include_ict,
            include_greek_surface=include_greek_surface,
            greek_slot=valid_slot,
        )

    @app.get("/api/greek-surface/matrix")
    async def get_greek_surface_matrix(
        ticker: str = Query("SPX"),
        slot: str = Query("0dte"),
    ) -> dict[str, Any]:
        try:
            valid_slot = _parse_greek_slot(slot)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(exc),
            ) from exc
        norm_tk = _normalize_ticker(ticker)
        with controller.engine._lock:
            return controller.engine.greek_surface.get_matrix_payload(norm_tk, slot=valid_slot)

    @app.post("/api/playback")
    async def post_playback(req: PlaybackRequest) -> dict[str, Any]:
        return await controller.update_playback(req)

    @app.websocket("/ws/stream")
    async def ws_stream(
        websocket: WebSocket,
        ticker: str = "SPX",
        tf_min: int = 1,
        flow_win: str = "10",
        delta_win: str = "session",
        include_ict: bool = False,
        include_greek_surface: bool = False,
        greek_slot: str = "0dte",
    ) -> None:
        try:
            valid_tf = _parse_tf_min(tf_min)
            valid_flow = _parse_flow_win(flow_win)
            valid_delta = _parse_delta_win(delta_win)
            valid_slot = _parse_greek_slot(greek_slot)
        except ValueError as exc:
            raise WebSocketException(
                code=status.WS_1008_POLICY_VIOLATION,
                reason=str(exc),
            ) from exc

        await websocket.accept()
        client = _WsClient(
            websocket=websocket,
            ticker=_normalize_ticker(ticker),
            tf_min=valid_tf,
            flow_win_min=valid_flow,
            delta_win_min=valid_delta,
            include_ict=bool(include_ict),
            include_greek_surface=bool(include_greek_surface),
            greek_slot=valid_slot,
        )
        controller.add_client(client)
        try:
            await controller.send_state_to_client(client)
            while True:
                raw_text = await websocket.receive_text()
                try:
                    raw = json.loads(raw_text)
                except json.JSONDecodeError:
                    await controller.send_json_to_client(
                        client, {"type": "error", "detail": "Invalid JSON message"}
                    )
                    continue
                if not isinstance(raw, dict):
                    continue
                msg_type = str(raw.get("type") or "").strip().lower()
                if msg_type == "subscribe":
                    try:
                        next_ticker = (
                            _normalize_ticker(str(raw["ticker"]))
                            if raw.get("ticker") is not None
                            else client.ticker
                        )
                        next_tf = (
                            _parse_tf_min(raw["tf_min"])
                            if raw.get("tf_min") is not None
                            else client.tf_min
                        )
                        if "flow_win" in raw:
                            next_flow = _parse_flow_win(raw["flow_win"])
                        elif "flow_win_min" in raw:
                            next_flow = _parse_flow_win(raw["flow_win_min"])
                        else:
                            next_flow = client.flow_win_min

                        if "delta_win" in raw:
                            next_delta = _parse_delta_win(raw["delta_win"])
                        elif "delta_win_min" in raw:
                            next_delta = _parse_delta_win(raw["delta_win_min"])
                        else:
                            next_delta = client.delta_win_min

                        if "include_ict" in raw and raw["include_ict"] is not None:
                            next_ict = _parse_bool_flag(raw["include_ict"])
                        else:
                            next_ict = client.include_ict

                        if "include_greek_surface" in raw and raw["include_greek_surface"] is not None:
                            next_gs = _parse_bool_flag(raw["include_greek_surface"])
                        else:
                            next_gs = client.include_greek_surface

                        if "greek_slot" in raw and raw["greek_slot"] is not None:
                            next_gs_slot = _parse_greek_slot(raw["greek_slot"])
                        else:
                            next_gs_slot = client.greek_slot
                    except ValueError as exc:
                        await controller.send_json_to_client(
                            client, {"type": "error", "detail": str(exc)}
                        )
                        continue

                    if (
                        next_ticker != client.ticker
                        or next_gs != client.include_greek_surface
                        or next_gs_slot != client.greek_slot
                    ):
                        client.last_greek_col_seq = None
                        client.last_greek_slot = None
                    client.ticker = next_ticker
                    client.tf_min = next_tf
                    client.flow_win_min = next_flow
                    client.delta_win_min = next_delta
                    client.include_ict = next_ict
                    client.include_greek_surface = next_gs
                    client.greek_slot = next_gs_slot
                    await controller.send_state_to_client(client)
                elif msg_type == "ping":
                    await controller.send_json_to_client(client, {"type": "pong"})
        except WebSocketDisconnect:
            pass
        finally:
            controller.remove_client(client)

    return app
