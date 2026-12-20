"""Crash-safe intraday JSONL appender, background disk flusher, and atomic sync utilities."""

from __future__ import annotations

import atexit
from collections import deque
import json
import logging
import os
from pathlib import Path
import shutil
import threading
import time
from typing import Any, TextIO

from collector.config import today_et_str

logger = logging.getLogger(__name__)


def serialize_jsonl_record(record: dict[str, Any]) -> str:
    """Serialize a single JSONL record once into compact UTF-8 string form."""
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"))


class AsyncDiskFlusher:
    """Process-wide background batch writer eliminating event-loop write/flush stalls."""

    _instance: AsyncDiskFlusher | None = None
    _instance_lock = threading.Lock()
    _atexit_registered: bool = False

    def __init__(
        self,
        *,
        flush_interval_sec: float = 0.25,
        batch_bytes: int = 65536,
    ) -> None:
        self._flush_interval_sec = max(0.02, float(flush_interval_sec))
        self._batch_bytes = max(1024, int(batch_bytes))
        self._cond = threading.Condition(threading.Lock())
        self._pending: deque[tuple[JsonlAppender, str, str]] = deque()
        self._pending_bytes: int = 0
        self._enqueue_seq: int = 0
        self._flushed_seq: int = 0
        self._force_target_seq: int = 0
        self._thread: threading.Thread | None = None

    @classmethod
    def instance(cls) -> AsyncDiskFlusher:
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = cls()
            if not cls._atexit_registered:
                atexit.register(cls.flush_all)
                cls._atexit_registered = True
            return cls._instance

    def _ensure_thread_locked(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(
                target=self._run_loop,
                name="yhs-async-disk-flusher",
                daemon=True,
            )
            self._thread.start()

    def enqueue(self, appender: JsonlAppender, session_date: str, line: str) -> None:
        with self._cond:
            self._ensure_thread_locked()
            self._enqueue_seq += 1
            self._pending.append((appender, session_date, line))
            self._pending_bytes += len(line) + 1
            if self._pending_bytes >= self._batch_bytes:
                self._cond.notify_all()

    def _wait_until_seq(self, target_seq: int) -> None:
        with self._cond:
            if self._flushed_seq >= target_seq:
                return
            self._ensure_thread_locked()
            self._force_target_seq = max(self._force_target_seq, target_seq)
            self._cond.notify_all()
            while self._flushed_seq < target_seq:
                self._cond.wait(timeout=0.5)

    def flush_appender(self, _appender: JsonlAppender) -> None:
        with self._cond:
            target = self._enqueue_seq
        if target > 0:
            self._wait_until_seq(target)

    @classmethod
    def flush_all(cls) -> None:
        with cls._instance_lock:
            inst = cls._instance
        if inst is None:
            return
        with inst._cond:
            target = inst._enqueue_seq
        if target > 0:
            inst._wait_until_seq(target)

    def _run_loop(self) -> None:
        while True:
            with self._cond:
                if (
                    not self._pending
                    or (
                        self._pending_bytes < self._batch_bytes
                        and self._force_target_seq <= self._flushed_seq
                    )
                ):
                    self._cond.wait(timeout=self._flush_interval_sec)
                if not self._pending:
                    if self._flushed_seq < self._enqueue_seq:
                        self._flushed_seq = self._enqueue_seq
                        self._cond.notify_all()
                    continue
                batch = list(self._pending)
                self._pending.clear()
                self._pending_bytes = 0
                batch_seq = self._enqueue_seq

            try:
                cur_appender: JsonlAppender | None = None
                cur_date: str = ""
                cur_lines: list[str] = []
                for appender, session_date, line in batch:
                    if appender is cur_appender and session_date == cur_date:
                        cur_lines.append(line)
                    else:
                        if cur_appender is not None and cur_lines:
                            cur_appender._write_chunk_sync(
                                cur_date, "\n".join(cur_lines) + "\n"
                            )
                        cur_appender = appender
                        cur_date = session_date
                        cur_lines = [line]
                if cur_appender is not None and cur_lines:
                    cur_appender._write_chunk_sync(
                        cur_date, "\n".join(cur_lines) + "\n"
                    )
            except Exception:
                logger.exception("AsyncDiskFlusher batch write error")
            finally:
                with self._cond:
                    self._flushed_seq = max(self._flushed_seq, batch_seq)
                    self._cond.notify_all()


class JsonlAppender:
    """Append-only UTF-8 JSONL writer with automatic ET-date rotation and async/sync buffering."""

    def __init__(
        self,
        data_dir: Path,
        stream_name: str,
        flush_every: int = 25,
        flush_interval_sec: float = 2.0,
        *,
        async_flush: bool | None = None,
    ) -> None:
        self._data_dir = data_dir
        self._stream_name = stream_name
        self._flush_every = max(1, flush_every)
        self._flush_interval_sec = max(0.2, flush_interval_sec)
        self._async_flush = (
            (self._flush_every > 1) if async_flush is None else bool(async_flush)
        )
        self._io_lock = threading.Lock()

        self._current_date: str | None = None
        self._fh: TextIO | None = None
        self._buffer: list[str] = []
        self._last_flush = time.monotonic()
        self.records_written: int = 0

    def _ensure_open_locked(self, session_date: str) -> TextIO:
        if self._fh is not None and self._current_date == session_date:
            return self._fh

        self._flush_sync_buffer_locked()
        if self._fh is not None:
            self._fh.close()
            self._fh = None

        raw_dir = self._data_dir / "raw" / session_date
        raw_dir.mkdir(parents=True, exist_ok=True)
        file_path = raw_dir / f"{self._stream_name}.jsonl"
        self._fh = file_path.open("a", encoding="utf-8", newline="\n")
        self._current_date = session_date
        logger.debug("Opened JSONL stream file: %s", file_path)
        return self._fh

    def _write_chunk_sync(self, session_date: str, chunk: str) -> None:
        with self._io_lock:
            fh = self._ensure_open_locked(session_date)
            fh.write(chunk)
            fh.flush()
            self._last_flush = time.monotonic()

    def _flush_sync_buffer_locked(self) -> None:
        if not self._buffer or self._fh is None:
            return
        self._fh.write("\n".join(self._buffer) + "\n")
        self._fh.flush()
        self._buffer.clear()
        self._last_flush = time.monotonic()

    def append_serialized(
        self, line: str, session_date: str | None = None
    ) -> None:
        target_date = session_date or today_et_str()
        self.records_written += 1
        if self._async_flush:
            AsyncDiskFlusher.instance().enqueue(self, target_date, line)
            return

        with self._io_lock:
            if self._current_date is not None and target_date != self._current_date:
                self._ensure_open_locked(target_date)
            elif self._fh is None:
                self._ensure_open_locked(target_date)

            self._buffer.append(line)
            now = time.monotonic()
            if (
                len(self._buffer) >= self._flush_every
                or (now - self._last_flush) >= self._flush_interval_sec
            ):
                self._flush_sync_buffer_locked()

    def append(
        self, record: dict[str, Any], session_date: str | None = None
    ) -> str:
        line = serialize_jsonl_record(record)
        self.append_serialized(line, session_date=session_date)
        return line

    def flush(self) -> None:
        if self._async_flush:
            AsyncDiskFlusher.instance().flush_appender(self)
        with self._io_lock:
            self._flush_sync_buffer_locked()
            if self._fh is not None:
                self._fh.flush()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            with self._io_lock:
                if self._fh is not None:
                    self._fh.close()
                    self._fh = None


def atomic_copy_file(src: Path, dst: Path) -> None:
    """Copy src to dst via a temporary file and atomic rename (safe for Google Drive)."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_dst = dst.with_name(f".{dst.name}.tmp")
    shutil.copy2(src, tmp_dst)
    os.replace(tmp_dst, dst)
