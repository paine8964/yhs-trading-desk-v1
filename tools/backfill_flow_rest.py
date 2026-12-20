"""Backfill historical Nightwatch REST flow trades and merge into ws_flow Parquet.

Respects Nightwatch account limits (strictly 1 in-flight, default <= 42 RPM to
leave headroom for interactive MCP queries, 429 Retry-After backoff, and
resumable JSONL checkpointing).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx

logger = logging.getLogger("backfill_flow_rest")

DEFAULT_BASE_URL = "https://api.yehangshe.com"


def _load_dotenv(env_path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not env_path.is_file():
        return values
    for raw_line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            values[key] = val
    return values


def _resolve_api_key(repo_root: Path) -> str:
    dotenv = _load_dotenv(repo_root / ".env")
    for name in ("YHS_BACKFILL_API_KEY", "YHS_REST_API_KEY"):
        val = os.getenv(name) or dotenv.get(name, "")
        if val.strip():
            return val.strip()
    raise RuntimeError("Missing YHS_BACKFILL_API_KEY or YHS_REST_API_KEY in env/.env")


def _extract_next_cursor(payload: dict[str, Any]) -> str | None:
    for container in (payload, payload.get("meta"), payload.get("_meta"), payload.get("pagination")):
        if isinstance(container, dict):
            cur = container.get("next_cursor")
            if isinstance(cur, str) and cur.strip():
                return cur.strip()
    return None


def _extract_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    data = payload.get("data")
    if isinstance(data, list):
        return [r for r in data if isinstance(r, dict)]
    if isinstance(data, dict):
        for key in ("rows", "items", "trades"):
            arr = data.get(key)
            if isinstance(arr, list):
                return [r for r in arr if isinstance(r, dict)]
    return []


def fetch_flow_pages(
    *,
    api_key: str,
    session_date: str,
    tickers: str,
    min_premium_usd: float,
    expirations: str | None,
    rpm: float,
    max_pages: int,
    jsonl_path: Path,
    cursor_path: Path,
    resume: bool,
    base_url: str = DEFAULT_BASE_URL,
) -> tuple[int, int, str | None]:
    """Fetch paginated /v1/flow/trades rows into jsonl_path with checkpointing."""
    min_interval = 60.0 / max(1.0, rpm)
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)

    cursor: str | None = None
    pages_done = 0
    rows_total = 0

    if resume and cursor_path.is_file():
        state = json.loads(cursor_path.read_text(encoding="utf-8"))
        cursor = state.get("next_cursor")
        pages_done = int(state.get("pages_done", 0))
        rows_total = int(state.get("rows_total", 0))
        logger.info(
            "Resuming from checkpoint: pages=%d rows=%d has_cursor=%s",
            pages_done,
            rows_total,
            bool(cursor),
        )
    else:
        if jsonl_path.exists():
            jsonl_path.unlink()
        if cursor_path.exists():
            cursor_path.unlink()

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Accept": "application/json",
    }

    last_quota: str | None = None
    last_req_mono = 0.0
    t_start = time.monotonic()

    with httpx.Client(base_url=base_url, headers=headers, timeout=30.0) as client, jsonl_path.open(
        "a", encoding="utf-8"
    ) as fh:
        while pages_done < max_pages:
            # Pace strictly <= rpm (single in-flight)
            now_mono = time.monotonic()
            wait_s = min_interval - (now_mono - last_req_mono)
            if wait_s > 0:
                time.sleep(wait_s)

            params: dict[str, Any] = {
                "session_date": session_date,
                "kind": "all",
                "tickers": tickers,
                "sort_by": "occurredAt",
                "direction": "asc",
                "limit": 25,
            }
            if min_premium_usd > 0:
                params["min_premium_usd"] = int(min_premium_usd)
            if expirations:
                params["expirations"] = expirations
            if cursor:
                params["cursor"] = cursor

            resp: httpx.Response | None = None
            backoff = 2.0
            for attempt in range(1, 7):
                last_req_mono = time.monotonic()
                try:
                    resp = client.get("/v1/flow/trades", params=params)
                except httpx.HTTPError as exc:
                    logger.warning("Network error on page %d (attempt %d/6): %s", pages_done + 1, attempt, exc)
                    time.sleep(backoff)
                    backoff = min(backoff * 2.0, 30.0)
                    continue

                if resp.status_code == 429:
                    retry_after = resp.headers.get("Retry-After")
                    sleep_s = float(retry_after) if retry_after and retry_after.replace(".", "", 1).isdigit() else backoff
                    logger.warning("HTTP 429 on page %d; sleeping %.1fs", pages_done + 1, sleep_s)
                    time.sleep(sleep_s)
                    backoff = min(backoff * 2.0, 30.0)
                    continue
                if resp.status_code >= 500:
                    logger.warning("HTTP %d on page %d (attempt %d/6)", resp.status_code, pages_done + 1, attempt)
                    time.sleep(backoff)
                    backoff = min(backoff * 2.0, 30.0)
                    continue
                break

            if resp is None:
                raise RuntimeError(f"Failed to fetch page {pages_done + 1} after retries")
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:300]}")

            last_quota = resp.headers.get("X-Quota-Remaining") or last_quota
            payload = resp.json()
            rows = _extract_rows(payload)
            fallback_ts = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

            for row in rows:
                out = dict(row)
                out["_received_at"] = (
                    out.get("occurred_at")
                    or out.get("bucket_end_at")
                    or out.get("bucket_start_at")
                    or fallback_ts
                )
                fh.write(json.dumps(out, ensure_ascii=False) + "\n")
            fh.flush()

            pages_done += 1
            rows_total += len(rows)
            next_cursor = _extract_next_cursor(payload)

            cursor_path.write_text(
                json.dumps(
                    {
                        "next_cursor": next_cursor,
                        "pages_done": pages_done,
                        "rows_total": rows_total,
                    }
                ),
                encoding="utf-8",
            )

            if pages_done % 25 == 0 or not next_cursor or not rows:
                last_occ = rows[-1].get("occurred_at") if rows else None
                elapsed = time.monotonic() - t_start
                logger.info(
                    "Progress: pages=%d rows=%d last_occurred_at=%s quota_rem=%s elapsed=%.0fs",
                    pages_done,
                    rows_total,
                    last_occ,
                    last_quota,
                    elapsed,
                )

            if not next_cursor or not rows:
                break
            cursor = next_cursor
        else:
            logger.warning("Reached --max-pages=%d cap before cursor exhausted!", max_pages)

    return pages_done, rows_total, last_quota


def write_backfill_parquet(
    *,
    jsonl_path: Path,
    archive_root: Path,
    session_date: str,
) -> tuple[Path, int]:
    """Write backfilled rows to part-1-backfill.parquet aligned to part-0.parquet schema.

    Writing to part-1-backfill.parquet (instead of modifying part-0.parquet) ensures
    sync_dell_archive.py will never overwrite the backfilled data on subsequent syncs,
    while ParquetReplayFeed's `*.parquet` glob reads both files seamlessly.
    """
    part_dir = archive_root / "ws_flow" / f"session_date={session_date}"
    part_dir.mkdir(parents=True, exist_ok=True)
    part0_path = part_dir / "part-0.parquet"
    target_path = part_dir / "part-1-backfill.parquet"
    tmp_path = part_dir / "part-1-backfill.parquet.tmp"

    con = duckdb.connect()
    try:
        # Read part-0.parquet schema if present so all column names & types match 100%
        # (DuckDB read_parquet('*.parquet') without union_by_name requires matching types).
        ref_cols: list[tuple[str, str]] = []
        if part0_path.is_file():
            ref_cols = [
                (str(r[0]), str(r[1]))
                for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(part0_path)]).fetchall()
            ]

        con.execute(
            """
            CREATE TEMP TABLE raw_new AS
            SELECT *
            FROM read_json_auto(?, format='newline_delimited', maximum_object_size=16777216)
            """,
            [str(jsonl_path)],
        )
        new_col_names = {
            str(r[0]) for r in con.execute("DESCRIBE raw_new").fetchall()
        }

        if ref_cols:
            select_exprs: list[str] = []
            for col_name, col_type in ref_cols:
                qcol = f'"{col_name}"'
                if col_name not in new_col_names:
                    select_exprs.append(f"CAST(NULL AS {col_type}) AS {qcol}")
                elif col_type.upper() == "JSON":
                    select_exprs.append(f"CASE WHEN {qcol} IS NULL THEN NULL ELSE to_json({qcol}) END AS {qcol}")
                elif col_type.upper() == "BIGINT":
                    select_exprs.append(f"CAST(ROUND(TRY_CAST({qcol} AS DOUBLE)) AS BIGINT) AS {qcol}")
                else:
                    select_exprs.append(f"CAST({qcol} AS {col_type}) AS {qcol}")
            projection = ",\n                ".join(select_exprs)
        else:
            projection = "*"

        con.execute(
            f"""
            COPY (
                SELECT * EXCLUDE (_rn) FROM (
                    SELECT
                        {projection},
                        row_number() OVER (PARTITION BY aggregate_id ORDER BY _received_at ASC) AS _rn
                    FROM raw_new
                )
                WHERE _rn = 1
                ORDER BY COALESCE(occurred_at, bucket_end_at, bucket_start_at, _received_at) ASC
            ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """,
            [str(tmp_path)],
        )

        written_count = con.execute(
            "SELECT count(*) FROM read_parquet(?)", [str(tmp_path)]
        ).fetchone()[0]
        os.replace(tmp_path, target_path)

        # Verify full session glob reads cleanly across part-0 + part-1-backfill
        glob_path = (part_dir / "*.parquet").as_posix()
        total_glob = con.execute("SELECT count(*) FROM read_parquet(?)", [glob_path]).fetchone()[0]
        logger.info(
            "Verified glob %s: total_rows=%d (backfill_rows=%d)",
            glob_path,
            total_glob,
            written_count,
        )
        return target_path, written_count
    finally:
        con.close()
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill historical Nightwatch flow via REST")
    parser.add_argument("--date", required=True, help="ET session date YYYY-MM-DD")
    parser.add_argument("--tickers", default="SPX", help="Comma-separated tickers (default: SPX)")
    parser.add_argument("--min-premium-usd", type=float, default=100000.0, help="Min premium USD filter (default: 100000)")
    parser.add_argument("--expirations", default=None, help="Optional expiration filter YYYY-MM-DD")
    parser.add_argument("--rpm", type=float, default=42.0, help="Max requests per minute (default: 42)")
    parser.add_argument("--max-pages", type=int, default=2000, help="Safety cap on pages fetched (default: 2000)")
    parser.add_argument("--resume", action="store_true", help="Resume from checkpoint if present")
    parser.add_argument("--work-dir", type=Path, default=None, help="Directory for JSONL/cursor checkpoint")
    parser.add_argument("--archive-root", type=Path, default=None, help="Local archive root (default: data_lake/archive)")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    repo_root = Path(__file__).resolve().parent.parent
    api_key = _resolve_api_key(repo_root)
    archive_root = args.archive_root or (repo_root / "data_lake" / "archive")
    work_dir = args.work_dir or (repo_root / "data_lake" / "tmp_backfill")
    jsonl_path = work_dir / f"flow_{args.date}_{args.tickers.replace(',', '_')}.jsonl"
    cursor_path = work_dir / f"flow_{args.date}_{args.tickers.replace(',', '_')}.cursor.json"

    logger.info(
        "Starting REST flow backfill: date=%s tickers=%s min_premium=$%.0f rpm=%.1f max_pages=%d",
        args.date,
        args.tickers,
        args.min_premium_usd,
        args.rpm,
        args.max_pages,
    )
    pages, rows, quota_rem = fetch_flow_pages(
        api_key=api_key,
        session_date=args.date,
        tickers=args.tickers,
        min_premium_usd=args.min_premium_usd,
        expirations=args.expirations,
        rpm=args.rpm,
        max_pages=args.max_pages,
        jsonl_path=jsonl_path,
        cursor_path=cursor_path,
        resume=args.resume,
    )
    logger.info("Fetch complete: pages=%d rows=%d quota_remaining=%s", pages, rows, quota_rem)

    if rows == 0:
        logger.warning("No rows fetched; skipping Parquet write.")
        return 0

    out_path, written = write_backfill_parquet(
        jsonl_path=jsonl_path,
        archive_root=archive_root,
        session_date=args.date,
    )
    logger.info("Wrote %d backfilled rows to %s", written, out_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
