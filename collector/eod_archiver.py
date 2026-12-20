"""End-of-day backfill (1m bars + volatility) and low-memory DuckDB Parquet archiver."""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

import duckdb
import httpx

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier

from collector.config import (
    EOD_ARCHIVE_TIME,
    CollectorConfig,
    is_weekday_et,
    now_et,
    today_et_str,
)
from collector.storage import AsyncDiskFlusher, JsonlAppender, atomic_copy_file
from collector.yhs_rest import YhsRestClient

logger = logging.getLogger(__name__)

HISTORY_1M_DISCOVER_COMMAND = "derived.dealer_gex_history_1m"
HISTORY_1M_QUOTA_BUFFER = 100


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class EodArchiver:
    """Backfills EOD REST data and converts daily JSONL files to ZSTD Parquet via DuckDB."""

    def __init__(
        self,
        config: CollectorConfig,
        rest_client: YhsRestClient,
        *,
        expirations_provider: Callable[[str], dict[str, set[str]]] | None = None,
        notifier: DiscordNotifier | None = None,
    ) -> None:
        self._config = config
        self._rest = rest_client
        self._expirations_provider = expirations_provider
        self._notifier = notifier
        self._completed_dates: set[str] = set()
        self._history_1m_tier_latched: bool = False
        self._history_1m_quota_paused: bool = False
        self._history_1m_quota_paused_date: str | None = None
        self._history_1m_status: str = self.get_pro_plus_status()

    def get_pro_plus_status(self) -> str:
        """Return closed-enum Pro+ status for EOD 1m Dealer GEX backfill."""
        if (
            not self._config.pro_plus_eod_history_1m_enabled
            or self._config.pro_plus_mode == "false"
        ):
            self._history_1m_status = "disabled"
            return "disabled"
        if self._history_1m_tier_latched:
            self._history_1m_status = "tier_unavailable"
            return "tier_unavailable"
        if (
            self._config.pro_plus_mode == "auto"
            and not self._rest.is_capability_available(HISTORY_1M_DISCOVER_COMMAND)
        ):
            self._history_1m_status = "tier_unavailable"
            return "tier_unavailable"
        required_headroom = (
            self._config.pro_plus_min_quota_reserve + HISTORY_1M_QUOTA_BUFFER
        )
        if self._history_1m_quota_paused:
            if (
                self._history_1m_quota_paused_date != today_et_str()
                and self._rest.has_quota_headroom(required_headroom)
            ):
                self._history_1m_quota_paused = False
                self._history_1m_quota_paused_date = None
            else:
                self._history_1m_status = "paused_quota"
                return "paused_quota"
        if not self._rest.has_quota_headroom(required_headroom):
            self._history_1m_status = "paused_quota"
            return "paused_quota"
        self._history_1m_status = "active"
        return "active"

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
                except Exception as exc:
                    logger.exception("EOD archive failed for %s", session_date)
                    if self._notifier is not None:
                        self._notifier.alert(
                            f"eod_archive_fail:{session_date}",
                            f"盘后 EOD 归档失败 ({session_date})",
                            f"归档过程抛出异常：`{type(exc).__name__}: {exc}`（5 分钟后自动重试）",
                            level="error",
                            fields={"交易日": f"`{session_date}`"},
                        )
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
            try:
                await self._backfill_dealer_gex_history_1m(target_date)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Pro+ 1m Dealer GEX backfill failed for %s; continuing EOD archival",
                    target_date,
                )

        # Run DuckDB conversion in a worker thread so the event loop stays responsive
        archived_items = await asyncio.to_thread(
            self._convert_raw_to_parquet, target_date
        )

        if self._config.archive_dir is not None and archived_items:
            await asyncio.to_thread(
                self._sync_to_archive_dir, archived_items, target_date
            )

        parquet_files = [path for _, path in archived_items]
        logger.info(
            "EOD archive finished for %s: %d parquet files (layout=%s, quota_remaining=%s)",
            target_date,
            len(parquet_files),
            self._config.parquet_layout,
            self._rest.last_quota_remaining,
        )
        if self._notifier is not None and self._notifier.enabled:
            await self._send_eod_quality_summary(target_date, archived_items)
        return parquet_files

    async def _send_eod_quality_summary(
        self, session_date: str, archived_items: list[tuple[str, Path]]
    ) -> None:
        """Inspect archived core Parquet streams and send daily EOD health card to Discord."""
        assert self._notifier is not None
        by_stream = {stream: path for stream, path in archived_items}

        def _count_rows(stream: str, ticker: str | None = None) -> int:
            path = by_stream.get(stream)
            if path is None or not path.is_file():
                return 0
            con = duckdb.connect()
            try:
                if ticker is not None:
                    row = con.execute(
                        "SELECT count(*) FROM read_parquet(?) WHERE ticker = ?",
                        [str(path), ticker],
                    ).fetchone()
                else:
                    row = con.execute(
                        "SELECT count(*) FROM read_parquet(?)",
                        [str(path)],
                    ).fetchone()
                return int(row[0]) if row else 0
            except Exception:
                return -1
            finally:
                con.close()

        spx_flow = await asyncio.to_thread(_count_rows, "ws_flow", "SPX")
        spx_idx = await asyncio.to_thread(_count_rows, "ws_index_price", "SPX")
        opt_quotes = await asyncio.to_thread(_count_rows, "ws_option_quotes", None)
        bars_1m = await asyncio.to_thread(_count_rows, "rest_bars_1m", "SPX")
        gex_live = await asyncio.to_thread(_count_rows, "rest_dealer_gex_live", "SPX")

        issues: list[str] = []
        if spx_flow < 10_000:
            issues.append(f"`ws_flow` SPX 仅 {spx_flow:,} 行（正常应 > 10,000）")
        if spx_idx < 10_000:
            issues.append(f"`ws_index_price` SPX 仅 {spx_idx:,} 行（正常应 > 10,000）")
        if bars_1m < 300:
            issues.append(f"`rest_bars_1m` SPX 仅 {bars_1m} 根（正常应 ~390）")

        level = "error" if issues else "ok"
        title = (
            f"盘后 EOD 归档数据缺失 ({session_date})"
            if issues
            else f"盘后 EOD 归档完成 ({session_date})"
        )
        reason = (
            "检测到以下核心流异常：\n- " + "\n- ".join(issues)
            if issues
            else f"共归档 {len(archived_items)} 个数据流，全部核心流完整达标。"
        )
        await self._notifier.send_now(
            title,
            reason,
            level=level,
            fields={
                "交易日": f"`{session_date}`",
                "SPX flow": f"{spx_flow:,}",
                "SPX index": f"{spx_idx:,}",
                "option_quotes": f"{opt_quotes:,}",
                "SPX 1m bars": str(bars_1m),
                "SPX GEX live": str(gex_live),
                "剩余配额": str(self._rest.last_quota_remaining),
            },
        )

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

    def _load_local_heatmap_expirations_map(
        self, session_date: str
    ) -> dict[str, set[str]]:
        """Single-pass scan of local raw heatmap JSONL files for all tickers' expirations."""
        raw_dir = self._config.data_dir / "raw" / session_date
        result: dict[str, set[str]] = {}
        for filename in (
            "rest_dealer_heatmap_live_gex.jsonl",
            "rest_dealer_heatmap.jsonl",
        ):
            path = raw_dir / filename
            if not path.exists():
                continue
            file_map: dict[str, set[str]] = {}
            try:
                with path.open("r", encoding="utf-8") as fh:
                    for line in fh:
                        stripped = line.strip()
                        if not stripped:
                            continue
                        try:
                            row = json.loads(stripped)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(row, dict):
                            continue
                        data = row.get("data")
                        row_ticker = row.get("ticker")
                        if not isinstance(row_ticker, str) and isinstance(data, dict):
                            row_ticker = data.get("ticker")
                        if not isinstance(row_ticker, str):
                            continue
                        tk = row_ticker.strip().upper()
                        if not tk or tk in result:
                            continue
                        raw_exps = (
                            data.get("expirations")
                            if isinstance(data, dict)
                            else None
                        )
                        if not isinstance(raw_exps, list):
                            raw_exps = row.get("expirations")
                        if isinstance(raw_exps, list):
                            exps = {str(exp).strip() for exp in raw_exps if exp}
                            if exps:
                                file_map.setdefault(tk, set()).update(exps)
            except OSError as exc:
                logger.debug("Failed reading local heatmap %s: %s", path, exc)
                continue
            for tk, exps in file_map.items():
                if tk not in result:
                    result[tk] = exps
        return result

    def _local_heatmap_expirations(
        self, session_date: str, ticker: str
    ) -> set[str] | None:
        """Scan local raw heatmap JSONL files for known expirations of ``ticker``."""
        return self._load_local_heatmap_expirations_map(session_date).get(
            ticker.upper()
        )

    async def _backfill_dealer_gex_history_1m(self, session_date: str) -> None:
        """Backfill Pro+ 1m official Dealer GEX ground truth for 0DTE tickers."""
        if (
            not self._config.pro_plus_eod_history_1m_enabled
            or self._config.pro_plus_mode == "false"
        ):
            self._history_1m_status = "disabled"
            return
        if self._history_1m_tier_latched or (
            self._config.pro_plus_mode == "auto"
            and not self._rest.is_capability_available(HISTORY_1M_DISCOVER_COMMAND)
        ):
            self._history_1m_status = "tier_unavailable"
            return

        reserve = self._config.pro_plus_min_quota_reserve
        required_headroom = reserve + HISTORY_1M_QUOTA_BUFFER
        if not self._rest.has_quota_headroom(required_headroom):
            self._history_1m_quota_paused = True
            self._history_1m_quota_paused_date = today_et_str()
            self._history_1m_status = "paused_quota"
            logger.warning(
                "Skipping Pro+ 1m Dealer GEX backfill for %s: quota headroom below %d (remaining=%s)",
                session_date,
                required_headroom,
                self._rest.last_quota_remaining,
            )
            return

        self._history_1m_quota_paused = False
        self._history_1m_quota_paused_date = None
        self._history_1m_status = "active"

        provider_map: dict[str, set[str]] = {}
        if self._expirations_provider is not None:
            try:
                raw_map = self._expirations_provider(session_date)
                if isinstance(raw_map, dict):
                    for k, v in raw_map.items():
                        if isinstance(v, (set, list, tuple)):
                            parsed = {str(e).strip() for e in v if e}
                            if parsed:
                                provider_map[str(k).upper()] = parsed
            except Exception as exc:
                logger.debug(
                    "expirations_provider failed for %s: %s", session_date, exc
                )

        tickers_upper = [
            t.upper() for t in self._config.pro_plus_eod_history_1m_tickers
        ]
        local_heatmap_map: dict[str, set[str]] = {}
        if any(tk not in provider_map for tk in tickers_upper):
            local_heatmap_map = await asyncio.to_thread(
                self._load_local_heatmap_expirations_map, session_date
            )

        writer = JsonlAppender(
            self._config.data_dir, "rest_dealer_gex_history_1m", flush_every=100
        )
        fetched_at = _utc_now_iso()
        try:
            for tk in tickers_upper:
                # 3-tier 0DTE expiration check (never calls get_expiry_breakdown)
                known_exps: set[str] | None = provider_map.get(tk)
                if known_exps is None:
                    known_exps = local_heatmap_map.get(tk)
                if known_exps is not None and session_date not in known_exps:
                    logger.debug(
                        "Skipping 1m Dealer GEX backfill for %s on %s (not 0DTE)",
                        tk,
                        session_date,
                    )
                    continue

                if not self._rest.has_quota_headroom(required_headroom):
                    self._history_1m_quota_paused = True
                    self._history_1m_quota_paused_date = today_et_str()
                    self._history_1m_status = "paused_quota"
                    logger.warning(
                        "Pausing Pro+ 1m Dealer GEX backfill before %s (%s): quota headroom below %d",
                        tk,
                        session_date,
                        required_headroom,
                    )
                    return

                try:
                    rows = await self._rest.get_dealer_gex_history_1m(
                        tk, session_date, min_quota_reserve=reserve
                    )
                except httpx.HTTPStatusError as exc:
                    status_code = exc.response.status_code
                    if status_code in (402, 403):
                        self._history_1m_tier_latched = True
                        self._history_1m_status = "tier_unavailable"
                        logger.warning(
                            "Pro+ 1m Dealer GEX backfill received HTTP %d for %s; disabling for session",
                            status_code,
                            tk,
                        )
                        return
                    if status_code == 404:
                        logger.debug(
                            "No 1m Dealer GEX history for %s on %s (HTTP 404)",
                            tk,
                            session_date,
                        )
                        continue
                    logger.warning(
                        "1m Dealer GEX backfill failed for %s (%s): HTTP %d",
                        tk,
                        session_date,
                        status_code,
                    )
                    continue
                except Exception as exc:
                    logger.warning(
                        "1m Dealer GEX backfill error for %s (%s): %s",
                        tk,
                        session_date,
                        exc,
                    )
                    continue

                if rows is None:
                    self._history_1m_quota_paused = True
                    self._history_1m_quota_paused_date = today_et_str()
                    self._history_1m_status = "paused_quota"
                    logger.warning(
                        "Pro+ 1m Dealer GEX backfill aborted mid-pagination for %s (%s) due to quota reserve",
                        tk,
                        session_date,
                    )
                    return

                if not rows:
                    continue

                for item in rows:
                    if not isinstance(item, dict):
                        continue
                    row = dict(item)
                    row["ticker"] = tk
                    row["session_date"] = session_date
                    row["_fetched_at"] = fetched_at
                    writer.append(row, session_date=session_date)

                logger.info(
                    "Backfilled %d 1m Dealer GEX rows for %s (%s)",
                    len(rows),
                    tk,
                    session_date,
                )
        finally:
            writer.close()

    def _convert_raw_to_parquet(self, session_date: str) -> list[tuple[str, Path]]:
        AsyncDiskFlusher.flush_all()
        raw_dir = self._config.raw_dir(session_date)
        produced: list[tuple[str, Path]] = []

        jsonl_files = sorted(raw_dir.glob("*.jsonl"))
        if not jsonl_files:
            logger.info("No raw JSONL files found in %s", raw_dir)
            return produced

        spill_base = (
            self._config.duckdb_temp_dir
            if self._config.duckdb_temp_dir is not None
            else (self._config.data_dir / "archive" / ".duckdb_tmp")
        )
        tmp_spill_dir = spill_base / f"eod_{session_date}"
        tmp_spill_dir.mkdir(parents=True, exist_ok=True)
        spill_sql = tmp_spill_dir.as_posix().replace("'", "''")
        mem_sql = self._config.duckdb_memory_limit.replace("'", "''")
        max_tmp_sql = self._config.duckdb_max_temp_size.replace("'", "''")

        con = duckdb.connect(database=":memory:")
        try:
            # Hardware-portable DuckDB limits (Dell 8GB safe defaults, scalable via .env)
            con.execute(f"SET memory_limit = '{mem_sql}';")
            con.execute(f"SET threads = {self._config.duckdb_threads};")
            con.execute("SET preserve_insertion_order = false;")
            con.execute(f"SET temp_directory = '{spill_sql}';")
            con.execute(f"SET max_temp_directory_size = '{max_tmp_sql}';")

            for src in jsonl_files:
                if src.stat().st_size == 0:
                    continue
                stream_name = src.stem
                dst = self._config.local_archive_file(stream_name, session_date)
                tmp_dst = dst.with_name(f".{dst.name}.tmp")
                src_sql = src.as_posix().replace("'", "''")
                tmp_sql = tmp_dst.as_posix().replace("'", "''")

                try:
                    if stream_name in ("ws_flow", "rest_flow_gapfill"):
                        self._convert_flow_chunked(
                            con,
                            src_sql,
                            tmp_sql,
                            tmp_spill_dir,
                            session_date=session_date,
                            stream_name=stream_name,
                        )
                    else:
                        self._convert_standard_stream(
                            con,
                            src_sql,
                            tmp_sql,
                            session_date=session_date,
                        )
                    tmp_dst.replace(dst)
                    produced.append((stream_name, dst))
                    logger.info(
                        "Archived %s -> %s (%.1f KB)",
                        src.name,
                        dst,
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

    @staticmethod
    def _quote_ident(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    def _parquet_copy_options(self) -> str:
        return (
            "FORMAT PARQUET, "
            "PARQUET_VERSION V2, "
            "COMPRESSION ZSTD, "
            f"COMPRESSION_LEVEL {self._config.parquet_compression_level}, "
            f"ROW_GROUP_SIZE {self._config.parquet_row_group_size}, "
            "WRITE_BLOOM_FILTER true, "
            "BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01"
        )

    @classmethod
    def _build_cleaned_sorted_query(
        cls,
        con: duckdb.DuckDBPyConnection,
        relation_sql: str,
        session_date: str,
    ) -> tuple[str, bool]:
        """Build a SELECT with NaN->NULL cleaning, embedded DATE session_date, and composite ORDER BY."""
        schema_rows = con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()
        col_types = [(row[0], str(row[1]).upper()) for row in schema_rows]
        col_names = [name for name, _ in col_types]

        select_exprs: list[str] = []
        has_session_date = False
        for name, dtype in col_types:
            q = cls._quote_ident(name)
            if name == "session_date":
                has_session_date = True
                select_exprs.append(f"TRY_CAST({q} AS DATE) AS {q}")
            elif dtype in ("FLOAT", "DOUBLE", "FLOAT4", "FLOAT8"):
                select_exprs.append(f"CASE WHEN isnan({q}) THEN NULL ELSE {q} END AS {q}")
            else:
                select_exprs.append(q)

        if not has_session_date:
            date_sql = session_date.replace("'", "''")
            select_exprs.append(f"CAST('{date_sql}' AS DATE) AS session_date")

        # Composite lexicographical sort: (ticker, expiration, strike, right, ts)
        sort_tiers = (
            ("ticker", "underlying_symbol", "underlying", "contract_symbol", "symbol"),
            ("expiration", "expiry"),
            ("strike_milli", "strike"),
            ("option_right", "option_type", "contract_type", "put_call", "right"),
            (
                "ts_ns",
                "ts",
                "timestamp",
                "quoted_at",
                "occurred_at",
                "minute_at",
                "snapshot_at",
                "generated_at",
                "t",
                "executed_at",
                "_polled_at",
                "_received_at",
                "_fetched_at",
            ),
        )
        sort_cols: list[str] = []
        col_set = set(col_names)
        for tier in sort_tiers:
            for candidate in tier:
                if candidate in col_set:
                    sort_cols.append(f"{cls._quote_ident(candidate)} ASC")
                    break

        sql = f"SELECT {', '.join(select_exprs)} FROM {relation_sql}"
        if sort_cols:
            sql += f" ORDER BY {', '.join(sort_cols)}"
        return sql, bool(sort_cols)

    def _copy_final_parquet(
        self,
        con: duckdb.DuckDBPyConnection,
        relation_sql: str,
        tmp_sql: str,
        session_date: str,
    ) -> None:
        query_sql, has_sort = self._build_cleaned_sorted_query(
            con, relation_sql, session_date
        )
        # preserve_insertion_order=true is required so DuckDB honors ORDER BY in output Row Groups
        con.execute(
            f"SET preserve_insertion_order = {'true' if has_sort else 'false'};"
        )
        try:
            con.execute(
                f"COPY ({query_sql}) TO '{tmp_sql}' ({self._parquet_copy_options()})"
            )
        finally:
            con.execute("SET preserve_insertion_order = false;")

    def _convert_standard_stream(
        self,
        con: duckdb.DuckDBPyConnection,
        src_sql: str,
        tmp_sql: str,
        *,
        session_date: str,
    ) -> None:
        base_read = self._base_json_read(src_sql)
        self._copy_final_parquet(con, base_read, tmp_sql, session_date)

    def _convert_flow_chunked(
        self,
        con: duckdb.DuckDBPyConnection,
        src_sql: str,
        tmp_sql: str,
        work_dir: Path,
        *,
        session_date: str,
        stream_name: str = "ws_flow",
    ) -> None:
        """Three-stage low-memory dedup + sorted Parquet V2 write for flow JSONL streams."""
        num_buckets = self._config.parquet_flow_buckets
        base_read = self._base_json_read(src_sql)
        raw_pq = work_dir / f"{stream_name}_raw.parquet"
        raw_pq_sql = raw_pq.as_posix().replace("'", "''")

        # Stage 1: pure line-by-line streaming JSONL -> Snappy Parquet (~100MB RAM)
        con.execute("SET preserve_insertion_order = false;")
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
            self._copy_final_parquet(
                con, f"read_parquet('{raw_pq_sql}')", tmp_sql, session_date
            )
            return

        # Stage 2: hash-bucketed dedup (each bucket is 1/num_buckets of total RAM)
        bucket_dir = work_dir / f"{stream_name}_buckets"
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
            self._copy_final_parquet(
                con, f"(SELECT * FROM read_parquet('{raw_pq_sql}') LIMIT 0)", tmp_sql, session_date
            )
            return

        # Stage 3: cleaned + composite-sorted merge of deduped buckets -> Parquet V2 ZSTD + SBBF
        glob_sql = (bucket_dir / "b_*.parquet").as_posix().replace("'", "''")
        self._copy_final_parquet(
            con, f"read_parquet('{glob_sql}')", tmp_sql, session_date
        )

    def _sync_to_archive_dir(
        self, archived_items: list[tuple[str, Path]], session_date: str
    ) -> None:
        for stream_name, src in archived_items:
            dst = self._config.sync_archive_file(stream_name, session_date)
            if dst is None:
                continue
            atomic_copy_file(src, dst)
            logger.info("Synced %s -> %s", src.name, dst)
