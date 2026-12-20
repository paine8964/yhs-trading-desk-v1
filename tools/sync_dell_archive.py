"""Standalone Mac incremental sync client pulling recent trading days from Dell.

Zero-intrusion plugin module:
- Uses Python stdlib only (no extra dependencies, no modifications to core/web/collector).
- Pulls only the latest N EOD-settled trading days (default: 6) from Dell's read-only server.
- Skips files already present locally with matching byte size (daily incremental = ~300 MB).
- Uses atomic .part -> .parquet rename and optionally prunes local dates outside the N-day window.

Usage (Mac):
    # One-shot incremental sync (auto-reads Dell host from HUB_URL in .env)
    python tools/sync_dell_archive.py --days 6

    # Explicit Dell URL
    python tools/sync_dell_archive.py --dell-url http://192.168.1.50:8766 --days 6

    # Watch mode: check every 15 minutes and pull newly settled EOD archives automatically
    python tools/sync_dell_archive.py --days 6 --watch --interval-min 15
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

logger = logging.getLogger("sync_dell_archive")

SESSION_DIR_RE = re.compile(r"^session_date=(\d{4}-\d{2}-\d{2})$")
CHUNK_BYTES = 1024 * 1024  # 1 MB streaming chunks


@dataclass
class SyncSummary:
    """Result metrics for a single sync pass."""

    target_dates: list[str]
    downloaded_files: int = 0
    skipped_files: int = 0
    downloaded_bytes: int = 0
    pruned_dirs: int = 0
    failed_files: int = 0


def _load_dotenv_simple(env_path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    if not env_path.is_file():
        return result
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key:
                result[key] = val
    except OSError as exc:
        logger.warning("Failed to read %s: %s", env_path, exc)
    return result


def _resolve_env(key: str, dotenv_values: dict[str, str], default: str = "") -> str:
    env_val = os.environ.get(key)
    if env_val is not None and env_val.strip():
        return env_val.strip()
    return dotenv_values.get(key, default).strip()


def derive_dell_archive_url(
    explicit_url: str | None,
    dotenv_values: dict[str, str],
    default_port: int = 8766,
) -> str:
    """Resolve Dell archive HTTP base URL from CLI flag, DELL_ARCHIVE_URL, or HUB_URL."""
    if explicit_url and explicit_url.strip():
        return explicit_url.strip().rstrip("/")

    env_archive_url = _resolve_env("DELL_ARCHIVE_URL", dotenv_values, "")
    if env_archive_url:
        return env_archive_url.rstrip("/")

    hub_url = _resolve_env("HUB_URL", dotenv_values, "")
    if hub_url:
        parsed = urlsplit(hub_url)
        host = parsed.hostname
        if host:
            scheme = "https" if parsed.scheme.lower() in ("wss", "https") else "http"
            return f"{scheme}://{host}:{default_port}"

    return f"http://127.0.0.1:{default_port}"


def _build_headers(token: str) -> dict[str, str]:
    headers: dict[str, str] = {"User-Agent": "yhs-dell-archive-sync/1.0"}
    if token.strip():
        headers["Authorization"] = f"Bearer {token.strip()}"
    return headers


def fetch_ready_sessions(
    base_url: str,
    *,
    days: int = 28,
    settle_min: float = 10.0,
    token: str = "",
    timeout_sec: float = 15.0,
) -> list[dict[str, Any]]:
    """Fetch the newest N EOD-settled sessions from Dell."""
    query = urlencode(
        {
            "ready_only": "true",
            "settle_min": f"{max(0.0, settle_min):g}",
            "limit": str(max(1, days)),
        }
    )
    url = f"{base_url.rstrip('/')}/sessions?{query}"
    req = Request(url, headers=_build_headers(token), method="GET")
    with urlopen(req, timeout=timeout_sec) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    sessions = payload.get("sessions", [])
    return sessions if isinstance(sessions, list) else []


def _download_file_atomic(
    base_url: str,
    rel_path: str,
    dest_path: Path,
    expected_size: int,
    *,
    token: str = "",
    timeout_sec: float = 120.0,
) -> int:
    """Stream one parquet file to a .part temp file and atomically replace dest_path."""
    encoded_rel = quote(rel_path.lstrip("/"), safe="/")
    url = f"{base_url.rstrip('/')}/file/{encoded_rel}"
    req = Request(url, headers=_build_headers(token), method="GET")

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_name(f".{dest_path.name}.part")
    written = 0
    try:
        with urlopen(req, timeout=timeout_sec) as resp, part_path.open("wb") as out_fh:
            while True:
                chunk = resp.read(CHUNK_BYTES)
                if not chunk:
                    break
                out_fh.write(chunk)
                written += len(chunk)
        if expected_size >= 0 and written != expected_size:
            raise IOError(
                f"Incomplete download for {rel_path}: expected {expected_size}B, got {written}B"
            )
        os.replace(part_path, dest_path)
        return written
    except Exception:
        if part_path.exists():
            try:
                part_path.unlink()
            except OSError:
                pass
        raise


def prune_old_sessions(archive_root: Path, keep_dates: set[str], *, dry_run: bool = False) -> int:
    """Remove local session_date=* directories not in keep_dates."""
    if not archive_root.is_dir() or not keep_dates:
        return 0
    pruned = 0
    for stream_dir in sorted(archive_root.iterdir()):
        if not stream_dir.is_dir() or stream_dir.name.startswith((".", "_")):
            continue
        for child in sorted(stream_dir.iterdir()):
            if not child.is_dir():
                continue
            match = SESSION_DIR_RE.match(child.name)
            if not match:
                continue
            if match.group(1) not in keep_dates:
                if dry_run:
                    logger.info("[dry-run] Would prune %s", child)
                else:
                    shutil.rmtree(child)
                    logger.info("Pruned old local partition: %s", child)
                pruned += 1
    return pruned


def sync_once(
    *,
    base_url: str,
    local_archive_root: Path,
    days: int = 28,
    settle_min: float = 10.0,
    token: str = "",
    prune: bool = True,
    force: bool = False,
    dry_run: bool = False,
    timeout_sec: float = 120.0,
) -> SyncSummary:
    """Run one incremental sync pass from Dell to Mac local archive."""
    sessions = fetch_ready_sessions(
        base_url,
        days=days,
        settle_min=settle_min,
        token=token,
        timeout_sec=min(timeout_sec, 30.0),
    )
    target_dates = [str(s["session_date"]) for s in sessions if s.get("session_date")]
    summary = SyncSummary(target_dates=target_dates)

    if not sessions:
        logger.info("No EOD-settled sessions available on Dell (%s)", base_url)
        return summary

    logger.info(
        "Dell ready window (%d days): %s",
        len(target_dates),
        ", ".join(target_dates),
    )

    root_resolved = local_archive_root.resolve()
    for session in sessions:
        for file_meta in session.get("files", []):
            rel_path = str(file_meta.get("rel_path", "")).strip().lstrip("/")
            expected_size = int(file_meta.get("size", -1))
            if not rel_path or not rel_path.endswith(".parquet"):
                continue

            dest_path = (root_resolved / rel_path).resolve()
            try:
                dest_path.relative_to(root_resolved)
            except ValueError:
                logger.warning("Skipping unsafe path from remote: %s", rel_path)
                continue

            if (
                not force
                and dest_path.is_file()
                and expected_size >= 0
                and dest_path.stat().st_size == expected_size
            ):
                summary.skipped_files += 1
                continue

            if dry_run:
                logger.info(
                    "[dry-run] Would download %s (%.2f MB)",
                    rel_path,
                    max(0, expected_size) / (1024 * 1024),
                )
                summary.downloaded_files += 1
                summary.downloaded_bytes += max(0, expected_size)
                continue

            try:
                t0 = time.monotonic()
                nbytes = _download_file_atomic(
                    base_url,
                    rel_path,
                    dest_path,
                    expected_size,
                    token=token,
                    timeout_sec=timeout_sec,
                )
                elapsed = max(0.001, time.monotonic() - t0)
                mb = nbytes / (1024 * 1024)
                logger.info(
                    "Downloaded %s (%.2f MB in %.1fs, %.1f MB/s)",
                    rel_path,
                    mb,
                    elapsed,
                    mb / elapsed,
                )
                summary.downloaded_files += 1
                summary.downloaded_bytes += nbytes
            except (HTTPError, URLError, OSError) as exc:
                logger.error("Failed downloading %s: %s", rel_path, exc)
                summary.failed_files += 1

    # Only prune when the sync pass had zero download failures and at least one remote date
    if prune and target_dates and summary.failed_files == 0:
        summary.pruned_dirs = prune_old_sessions(
            local_archive_root,
            set(target_dates),
            dry_run=dry_run,
        )

    logger.info(
        "Sync complete: downloaded=%d files (%.2f MB), skipped=%d, pruned=%d dirs, failed=%d",
        summary.downloaded_files,
        summary.downloaded_bytes / (1024 * 1024),
        summary.skipped_files,
        summary.pruned_dirs,
        summary.failed_files,
    )
    return summary


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Pull the latest N EOD-settled trading days from Dell archive server to Mac."
    )
    parser.add_argument(
        "--dell-url",
        default=None,
        help="Dell archive server URL (defaults to DELL_ARCHIVE_URL or HUB_URL host :8766)",
    )
    parser.add_argument(
        "--archive-root",
        type=Path,
        default=None,
        help="Local Mac archive directory (defaults to DATA_DIR/archive from .env)",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=28,
        help="Number of most recent trading days to keep locally (default: 28)",
    )
    parser.add_argument(
        "--settle-min",
        type=float,
        default=10.0,
        help="Require Dell session files to be unmodified for >= N minutes (default: 10)",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="Optional Bearer token (defaults to RELAY_TOKEN from .env)",
    )
    parser.add_argument(
        "--no-prune",
        action="store_true",
        help="Do not delete local sessions older than the synced N-day window",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download files even if local byte size already matches",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be downloaded/pruned without modifying local files",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Keep running and poll Dell periodically for newly settled EOD sessions",
    )
    parser.add_argument(
        "--interval-min",
        type=float,
        default=15.0,
        help="Polling interval in minutes when --watch is enabled (default: 15)",
    )
    parser.add_argument(
        "--timeout-sec",
        type=float,
        default=120.0,
        help="Per-file HTTP read timeout in seconds (default: 120)",
    )
    parser.add_argument("--log-level", default="INFO", help="Logging level (default: INFO)")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )

    repo_root = Path(__file__).resolve().parent.parent
    dotenv_values = _load_dotenv_simple(repo_root / ".env")

    base_url = derive_dell_archive_url(args.dell_url, dotenv_values)
    if args.archive_root is not None:
        local_archive_root = args.archive_root
    else:
        data_dir = Path(_resolve_env("DATA_DIR", dotenv_values, "./data_lake"))
        if not data_dir.is_absolute():
            data_dir = (repo_root / data_dir).resolve()
        local_archive_root = data_dir / "archive"

    token = args.token if args.token is not None else _resolve_env("RELAY_TOKEN", dotenv_values, "")
    days = max(1, int(args.days))

    logger.info(
        "Target Dell=%s | local_archive=%s | keep_days=%d | settle=%.1f min | prune=%s",
        base_url,
        local_archive_root,
        days,
        args.settle_min,
        not args.no_prune,
    )

    def _run_pass() -> int:
        try:
            summary = sync_once(
                base_url=base_url,
                local_archive_root=local_archive_root,
                days=days,
                settle_min=args.settle_min,
                token=token,
                prune=not args.no_prune,
                force=args.force,
                dry_run=args.dry_run,
                timeout_sec=args.timeout_sec,
            )
            return 0 if summary.failed_files == 0 else 1
        except (HTTPError, URLError, OSError, json.JSONDecodeError) as exc:
            logger.error("Sync pass failed (Dell unreachable or error): %s", exc)
            return 1

    if not args.watch:
        return _run_pass()

    interval_sec = max(10.0, float(args.interval_min) * 60.0)
    try:
        while True:
            _run_pass()
            logger.info("Sleeping %.1f min before next check...", interval_sec / 60.0)
            time.sleep(interval_sec)
    except KeyboardInterrupt:
        logger.info("Stopped watch mode")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
