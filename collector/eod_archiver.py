"""End-of-day backfill (1m bars + volatility) and low-memory DuckDB Parquet archiver."""

from __future__ import annotations

import asyncio
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx

from collector.config import (
    EOD_ARCHIVE_TIME,
    CollectorConfig,
    is_weekday_et,
    now_et,
    today_et_str,
)
from collector.storage import JsonlAppender, atomic_copy_file
from collector.yhs_rest import YhsRestClient

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class EodArchiver:
    """Backfills EOD REST data and converts daily JSONL files to ZSTD Parquet via DuckDB."""

    def __init__(self, config: CollectorConfig, rest_client: YhsRestClient) -> None:
        self._config = config
        self._rest = rest_client
        self._completed_dates: set[str] = set()

    async def run_scheduler(self, stop_event: asyncio.Event) -> None:
        """Wait for 16:20 ET on weekdays and run archival once per session date."""
        while not stop_event.is_set():
            current = now_et()
            session_date = current.strftime("%Y-%m-%d")
            if (
                is_weekday_et(current)
                and current.time() >= EOD_ARCHIVE_TIME
                and session_date not in self._completed_dates
            ):
                logger.info("Triggering EOD archive for session %s", session_date)
                try:
                    await self.archive_session(session_date)
                    self._completed_dates.add(session_date)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("EOD archive failed for %s", session_date)
                    # Wait 5 minutes before retrying on failure
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=300.0)
                    except asyncio.TimeoutError:
                        pass
                    continue

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=60.0)
            except asyncio.TimeoutError:
                pass

    async def archive_session(
        self, session_date: str | None = None, *, skip_backfill: bool = False
    ) -> list[Path]:
        """Backfill 1m bars & volatility, then stream-convert all JSONL to Parquet."""
        target_date = session_date or today_et_str()
        logger.info(
            "Starting EOD archive for %s (skip_backfill=%s)",
            target_date,
            skip_backfill,
        )

        if not skip_backfill:
            await self._backfill_bars_1m(target_date)
            await self._backfill_volatility(target_date)

        # Run DuckDB conversion in a worker thread so the event loop stays responsive
        parquet_files = await asyncio.to_thread(
            self._convert_raw_to_parquet, target_date
        )

        sync_dir = self._config.sync_archive_dir(target_date)
        if sync_dir is not None:
            await asyncio.to_thread(self._sync_to_archive_dir, parquet_files, sync_dir)

        logger.info(
            "EOD archive finished for %s: %d parquet files (quota_remaining=%s)",
            target_date,
            len(parquet_files),
            self._rest.last_quota_remaining,
        )
        return parquet_files

    async def _backfill_bars_1m(self, session_date: str) -> None:
        writer = JsonlAppender(self._config.data_dir, "rest_bars_1m", flush_every=100)
        fetched_at = _utc_now_iso()
        try:
            for ticker in self._config.all_tickers:
                try:
                    bars = await self._rest.get_stock_bars(
                        ticker,
                        from_date=session_date,
                        to_date=session_date,
                        interval="1m",
                    )
                    for bar in bars:
                        row = dict(bar)
                        row["ticker"] = ticker
                        row["session_date"] = session_date
                        row["_fetched_at"] = fetched_at
                        writer.append(row, session_date=session_date)
                    logger.info(
                        "Backfilled %d 1m bars for %s (%s)",
                        len(bars),
                        ticker,
                        session_date,
                    )
                except httpx.HTTPStatusError as exc:
                    logger.warning(
                        "1m bars backfill failed for %s (%s): HTTP %d",
                        ticker,
                        session_date,
                        exc.response.status_code,
                    )
                except Exception as exc:
                    logger.warning(
                        "1m bars backfill error for %s (%s): %s",
                        ticker,
                        session_date,
                        exc,
                    )
        finally:
            writer.close()

    async def _backfill_volatility(self, session_date: str) -> None:
        stats_writer = JsonlAppender(
            self._config.data_dir, "rest_volatility_stats", flush_every=1
        )
        term_writer = JsonlAppender(
            self._config.data_dir, "rest_volatility_term", flush_every=1
        )
        fetched_at = _utc_now_iso()
        try:
            for ticker in self._config.all_tickers:
                try:
                    stats = await self._rest.get_volatility_stats(ticker)
                    stats_writer.append(
                        {
                            "ticker": ticker,
                            "session_date": session_date,
                            "_fetched_at": fetched_at,
                            "data": stats,
                        },
                        session_date=session_date,
                    )
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code != 404:
                        logger.warning(
                            "volatility/stats failed for %s: HTTP %d",
                            ticker,
                            exc.response.status_code,
                        )
                except Exception as exc:
                    logger.warning("volatility/stats error for %s: %s", ticker, exc)

                try:
                    term = await self._rest.get_volatility_term_structure(ticker)
                    term_writer.append(
                        {
                            "ticker": ticker,
                            "session_date": session_date,
                            "_fetched_at": fetched_at,
                            "data": term,
                        },
                        session_date=session_date,
                    )
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code != 404:
                        logger.warning(
                            "volatility/term-structure failed for %s: HTTP %d",
                            ticker,
                            exc.response.status_code,
                        )
                except Exception as exc:
                    logger.warning(
                        "volatility/term-structure error for %s: %s", ticker, exc
                    )
        finally:
            stats_writer.close()
            term_writer.close()

    def _convert_raw_to_parquet(self, session_date: str) -> list[Path]:
        raw_dir = self._config.raw_dir(session_date)
        out_dir = self._config.local_archive_dir(session_date)
        produced: list[Path] = []

        jsonl_files = sorted(raw_dir.glob("*.jsonl"))
        if not jsonl_files:
            logger.info("No raw JSONL files found in %s", raw_dir)
            return produced

        tmp_spill_dir = out_dir / ".duckdb_tmp"
        tmp_spill_dir.mkdir(parents=True, exist_ok=True)
        spill_sql = tmp_spill_dir.as_posix().replace("'", "''")

        con = duckdb.connect(database=":memory:")
        try:
            # Spill-to-disk + single-threaded streaming keeps RAM safe on 8GB Dell
            con.execute("SET memory_limit = '1500MB';")
            con.execute("SET threads = 1;")
            con.execute("SET preserve_insertion_order = false;")
            con.execute(f"SET temp_directory = '{spill_sql}';")

            for src in jsonl_files:
                if src.stat().st_size == 0:
                    continue
                dst = out_dir / f"{src.stem}.parquet"
                tmp_dst = out_dir / f".{src.stem}.parquet.tmp"
                src_sql = src.as_posix().replace("'", "''")
                tmp_sql = tmp_dst.as_posix().replace("'", "''")

                try:
                    if src.stem == "ws_flow":
                        self._convert_flow_chunked(
                            con, src_sql, tmp_sql, tmp_spill_dir
                        )
                    else:
                        base_read = self._base_json_read(src_sql)
                        con.execute(
                            f"COPY (SELECT * FROM {base_read}) TO '{tmp_sql}' "
                            "(FORMAT PARQUET, COMPRESSION ZSTD)"
                        )
                    tmp_dst.replace(dst)
                    produced.append(dst)
                    logger.info(
                        "Archived %s -> %s (%.1f KB)",
                        src.name,
                        dst.name,
                        dst.stat().st_size / 1024.0,
                    )
                except Exception:
                    logger.exception("Failed converting %s to Parquet", src)
                    if tmp_dst.exists():
                        tmp_dst.unlink(missing_ok=True)
        finally:
            con.close()
            shutil.rmtree(tmp_spill_dir, ignore_errors=True)

        return produced

    @staticmethod
    def _base_json_read(src_sql: str) -> str:
        return (
            f"read_json_auto('{src_sql}', format='newline_delimited', "
            "maximum_object_size=33554432, ignore_errors=true)"
        )

    @classmethod
    def _convert_flow_chunked(
        cls,
        con: duckdb.DuckDBPyConnection,
        src_sql: str,
        tmp_sql: str,
        work_dir: Path,
        num_buckets: int = 8,
    ) -> None:
        """Two-stage low-memory dedup for multi-GB ws_flow.jsonl on 8GB RAM machines."""
        base_read = cls._base_json_read(src_sql)
        raw_pq = work_dir / "ws_flow_raw.parquet"
        raw_pq_sql = raw_pq.as_posix().replace("'", "''")

        # Stage 1: pure line-by-line streaming JSONL -> Snappy Parquet (~100MB RAM)
        con.execute(
            f"COPY (SELECT * FROM {base_read}) TO '{raw_pq_sql}' "
            "(FORMAT PARQUET, COMPRESSION SNAPPY)"
        )

        cols = [
            row[0]
            for row in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{raw_pq_sql}') LIMIT 1"
            ).fetchall()
        ]
        if "aggregate_id" not in cols or "_received_at" not in cols:
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{raw_pq_sql}')) TO '{tmp_sql}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            return

        # Stage 2: hash-bucketed dedup (each bucket is 1/num_buckets of total RAM)
        bucket_dir = work_dir / "flow_buckets"
        bucket_dir.mkdir(parents=True, exist_ok=True)
        bucket_files: list[Path] = []
        for b in range(num_buckets):
            bucket_pq = bucket_dir / f"b_{b}.parquet"
            bucket_sql = bucket_pq.as_posix().replace("'", "''")
            con.execute(
                f"COPY ("
                f"SELECT * FROM read_parquet('{raw_pq_sql}') "
                f"WHERE (hash(coalesce(CAST(aggregate_id AS VARCHAR), '')) % {num_buckets}) = {b} "
                f"QUALIFY row_number() OVER ("
                f"PARTITION BY aggregate_id ORDER BY _received_at DESC"
                f") = 1"
                f") TO '{bucket_sql}' (FORMAT PARQUET, COMPRESSION SNAPPY)"
            )
            if bucket_pq.exists() and bucket_pq.stat().st_size > 0:
                bucket_files.append(bucket_pq)

        if not bucket_files:
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{raw_pq_sql}') LIMIT 0) "
                f"TO '{tmp_sql}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            return

        # Stage 3: pure streaming merge of deduped buckets -> final ZSTD Parquet
        glob_sql = (bucket_dir / "b_*.parquet").as_posix().replace("'", "''")
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{glob_sql}')) TO '{tmp_sql}' "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )

    @staticmethod
    def _sync_to_archive_dir(parquet_files: list[Path], sync_dir: Path) -> None:
        for src in parquet_files:
            dst = sync_dir / src.name
            atomic_copy_file(src, dst)
            logger.info("Synced %s -> %s", src.name, dst)
