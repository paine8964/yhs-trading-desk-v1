"""Crash-safe intraday JSONL appender and atomic file sync utilities."""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from pathlib import Path
from typing import Any, TextIO

from collector.config import today_et_str

logger = logging.getLogger(__name__)


class JsonlAppender:
    """Append-only UTF-8 JSONL writer with automatic ET-date rotation and buffering."""

    def __init__(
        self,
        data_dir: Path,
        stream_name: str,
        flush_every: int = 25,
        flush_interval_sec: float = 2.0,
    ) -> None:
        self._data_dir = data_dir
        self._stream_name = stream_name
        self._flush_every = max(1, flush_every)
        self._flush_interval_sec = max(0.2, flush_interval_sec)

        self._current_date: str | None = None
        self._fh: TextIO | None = None
        self._buffer: list[str] = []
        self._last_flush = time.monotonic()
        self.records_written: int = 0

    def _ensure_open(self, session_date: str) -> TextIO:
        if self._fh is not None and self._current_date == session_date:
            return self._fh

        self.flush()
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

    def append(self, record: dict[str, Any], session_date: str | None = None) -> None:
        target_date = session_date or today_et_str()
        if self._current_date is not None and target_date != self._current_date:
            self._ensure_open(target_date)
        elif self._fh is None:
            self._ensure_open(target_date)

        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        self._buffer.append(line)
        self.records_written += 1

        now = time.monotonic()
        if (
            len(self._buffer) >= self._flush_every
            or (now - self._last_flush) >= self._flush_interval_sec
        ):
            self.flush()

    def flush(self) -> None:
        if not self._buffer or self._fh is None:
            return
        self._fh.write("\n".join(self._buffer) + "\n")
        self._fh.flush()
        self._buffer.clear()
        self._last_flush = time.monotonic()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            if self._fh is not None:
                self._fh.close()
                self._fh = None


def atomic_copy_file(src: Path, dst: Path) -> None:
    """Copy src to dst via a temporary file and atomic rename (safe for Google Drive)."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_dst = dst.with_name(f".{dst.name}.tmp")
    shutil.copy2(src, tmp_dst)
    os.replace(tmp_dst, dst)
