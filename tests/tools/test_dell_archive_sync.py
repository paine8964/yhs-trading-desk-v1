"""End-to-end tests for standalone Dell -> Mac Parquet archive sync tools."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from tools.dell_archive_server import ArchiveHTTPServer, resolve_safe_parquet_path
from tools.sync_dell_archive import derive_dell_archive_url, sync_once


def _write_dummy_session(
    archive_root: Path,
    session_date: str,
    *,
    age_sec: float,
    include_bars: bool = True,
    payload_bytes: int = 128,
) -> None:
    streams = ["ws_flow", "ws_index_price"]
    if include_bars:
        streams.append("rest_bars_1m")
    mtime = time.time() - age_sec
    for stream in streams:
        part_dir = archive_root / stream / f"session_date={session_date}"
        part_dir.mkdir(parents=True, exist_ok=True)
        pq = part_dir / "part-0.parquet"
        pq.write_bytes(f"{stream}:{session_date}:".encode("utf-8") + b"x" * payload_bytes)
        os.utime(pq, (mtime, mtime))


@pytest.fixture()
def running_dell_server(tmp_path: Path):
    dell_archive = tmp_path / "dell_archive"
    dell_archive.mkdir()

    # 7 settled sessions + 1 still-writing session (age=30s) + 1 missing rest_bars_1m
    settled_dates = [
        "2026-12-08",
        "2026-12-09",
        "2026-12-10",
        "2026-12-11",
        "2026-12-14",
        "2026-12-15",
        "2026-12-16",
    ]
    for idx, sd in enumerate(settled_dates):
        _write_dummy_session(dell_archive, sd, age_sec=1200.0, payload_bytes=256 + idx * 16)

    # Fresh session (only 30s old -> must NOT be considered ready when settle_min=10)
    _write_dummy_session(dell_archive, "2026-12-17", age_sec=30.0, payload_bytes=256)
    # Incomplete session (no rest_bars_1m -> must NOT be ready)
    _write_dummy_session(dell_archive, "2026-12-07", age_sec=3600.0, include_bars=False)

    server = ArchiveHTTPServer(
        ("127.0.0.1", 0),
        archive_root=dell_archive,
        token="secret-token",
        default_settle_sec=600.0,
        require_stream="rest_bars_1m",
    )
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", dell_archive
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def test_sync_latest_6_days_incremental_and_prune(running_dell_server, tmp_path: Path) -> None:
    base_url, _ = running_dell_server
    mac_archive = tmp_path / "mac_archive"

    # Pre-seed an old local session that should be pruned once 6 newer days are synced
    _write_dummy_session(mac_archive, "2026-12-01", age_sec=7200.0)

    # Pass 1: initial sync of latest 6 settled trading days (2026-12-09 .. 2026-12-16)
    first = sync_once(
        base_url=base_url,
        local_archive_root=mac_archive,
        days=6,
        settle_min=10.0,
        token="secret-token",
        prune=True,
    )
    assert first.target_dates == [
        "2026-12-16",
        "2026-12-15",
        "2026-12-14",
        "2026-12-11",
        "2026-12-10",
        "2026-12-09",
    ]
    assert first.downloaded_files == 6 * 3
    assert first.skipped_files == 0
    assert first.failed_files == 0
    assert first.pruned_dirs == 3  # 2026-12-01 across 3 streams
    assert not (mac_archive / "ws_flow" / "session_date=2026-12-01").exists()
    assert not (mac_archive / "ws_flow" / "session_date=2026-12-17").exists()
    assert (mac_archive / "ws_flow" / "session_date=2026-12-16" / "part-0.parquet").is_file()

    # Pass 2: incremental re-run must skip all 18 files and download 0 bytes
    second = sync_once(
        base_url=base_url,
        local_archive_root=mac_archive,
        days=6,
        settle_min=10.0,
        token="secret-token",
        prune=True,
    )
    assert second.downloaded_files == 0
    assert second.downloaded_bytes == 0
    assert second.skipped_files == 18
    assert second.pruned_dirs == 0


def test_auth_and_path_traversal_guards(running_dell_server, tmp_path: Path) -> None:
    base_url, dell_archive = running_dell_server

    # Missing token -> 401
    with pytest.raises(HTTPError) as exc_info:
        urlopen(Request(f"{base_url}/sessions"), timeout=5.0)
    assert exc_info.value.code == 401

    # Path traversal blocked
    assert resolve_safe_parquet_path(dell_archive, "../secret.parquet") is None
    assert resolve_safe_parquet_path(dell_archive, "ws_flow/session_date=2026-12-16/part-0.txt") is None
    assert resolve_safe_parquet_path(dell_archive, "ws_flow/session_date=2026-12-16/part-0.parquet") is not None


def test_derive_dell_archive_url_from_hub_url() -> None:
    assert (
        derive_dell_archive_url(None, {"HUB_URL": "ws://192.168.1.50:8765/relay"})
        == "http://192.168.1.50:8766"
    )
    assert (
        derive_dell_archive_url("http://10.0.0.8:9000/", {"HUB_URL": "ws://192.168.1.50:8765/relay"})
        == "http://10.0.0.8:9000"
    )
