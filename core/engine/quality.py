"""DuckDB-backed quality checker for Hive-partitioned Parquet archives."""

from __future__ import annotations

import re
from datetime import time
from pathlib import Path
from typing import Any

import duckdb

from core.engine.clock import ET_ZONE
from core.engine.schemas import SessionQualityReport, parse_utc_ts

_SESSION_DIR_RE = re.compile(r"^session_date=(\d{4}-\d{2}-\d{2})$")
_RTH_START_LIMIT = time(9, 35, 0)
_RTH_END_LIMIT = time(15, 55, 0)
_MAX_ALLOWED_GAP_SEC = 120.0
_QUALITY_STREAMS = ("ws_index_price", "rest_bars_1m", "rest_dealer_gex")


class SessionQualityChecker:
    """Inspects Hive-partitioned Parquet streams using a single bounded DuckDB connection."""

    def __init__(
        self,
        archive_root: Path | str,
        *,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> None:
        self.archive_root = Path(archive_root)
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

    def __enter__(self) -> SessionQualityChecker:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying DuckDB connection cleanly when owned by this instance."""
        if self._con is not None:
            if self._owns_con:
                self._con.close()
            self._con = None

    def _require_con(self) -> duckdb.DuckDBPyConnection:
        if self._con is None:
            raise RuntimeError("SessionQualityChecker connection is closed")
        return self._con

    def _parquet_glob(self, stream: str, session_date: str) -> str | None:
        session_dir = self.archive_root / stream / f"session_date={session_date}"
        if not session_dir.is_dir():
            return None
        if not any(session_dir.glob("*.parquet")):
            return None
        return (session_dir / "*.parquet").as_posix()

    def _count_ticker_rows(self, stream: str, session_date: str, ticker: str) -> int:
        glob_path = self._parquet_glob(stream, session_date)
        if glob_path is None:
            return 0
        con = self._require_con()
        row = con.execute(
            "SELECT COUNT(*)::BIGINT FROM read_parquet(?) WHERE ticker = ?",
            [glob_path, ticker],
        ).fetchone()
        return int(row[0]) if row else 0

    def list_sessions(self, ticker: str = "SPX") -> list[SessionQualityReport]:
        """Discover all archived session_dates across core streams and inspect each."""
        session_dates: set[str] = set()
        for stream in _QUALITY_STREAMS:
            stream_dir = self.archive_root / stream
            if not stream_dir.is_dir():
                continue
            for child in stream_dir.iterdir():
                if not child.is_dir():
                    continue
                match = _SESSION_DIR_RE.match(child.name)
                if match and any(child.glob("*.parquet")):
                    session_dates.add(match.group(1))
        return [self.inspect_session(sd, ticker=ticker) for sd in sorted(session_dates)]

    def inspect_session(self, session_date: str, ticker: str = "SPX") -> SessionQualityReport:
        """Compute coverage, tick/bar/GEX counts, max gap, and RTH completeness for one session."""
        con = self._require_con()

        index_tick_count = 0
        coverage_start_et: str | None = None
        coverage_end_et: str | None = None
        max_gap_sec: float | None = None
        is_complete_rth = False

        idx_glob = self._parquet_glob("ws_index_price", session_date)
        if idx_glob is not None:
            row = con.execute(
                """
                WITH ticks AS (
                    SELECT as_of
                    FROM read_parquet(?)
                    WHERE ticker = ?
                ),
                gaps AS (
                    SELECT
                        as_of,
                        EPOCH(as_of - LAG(as_of) OVER (ORDER BY as_of)) AS gap_sec
                    FROM ticks
                )
                SELECT
                    COUNT(*)::BIGINT,
                    MIN(as_of),
                    MAX(as_of),
                    MAX(gap_sec)
                FROM gaps
                """,
                [idx_glob, ticker],
            ).fetchone()
            if row and row[0] > 0:
                index_tick_count = int(row[0])
                start_et = parse_utc_ts(row[1]).astimezone(ET_ZONE)
                end_et = parse_utc_ts(row[2]).astimezone(ET_ZONE)
                coverage_start_et = start_et.strftime("%H:%M:%S")
                coverage_end_et = end_et.strftime("%H:%M:%S")
                max_gap_sec = float(row[3]) if row[3] is not None else 0.0
                is_complete_rth = (
                    start_et.time() <= _RTH_START_LIMIT
                    and end_et.time() >= _RTH_END_LIMIT
                    and max_gap_sec <= _MAX_ALLOWED_GAP_SEC
                )

        bars_1m_count = self._count_ticker_rows("rest_bars_1m", session_date, ticker)
        gex_snapshot_count = self._count_ticker_rows("rest_dealer_gex", session_date, ticker)

        return SessionQualityReport(
            session_date=session_date,
            ticker=ticker,
            coverage_start_et=coverage_start_et,
            coverage_end_et=coverage_end_et,
            max_gap_sec=max_gap_sec,
            gex_snapshot_count=gex_snapshot_count,
            bars_1m_count=bars_1m_count,
            index_tick_count=index_tick_count,
            is_complete_rth=is_complete_rth,
        )
