"""Standalone read-only HTTP server exposing Dell's Parquet archive for Mac replay sync.

Zero-intrusion plugin module:
- Does NOT modify or import collector/core/web runtime modules.
- Uses Python stdlib ThreadingHTTPServer only (<20 MB RAM, 1 MB streaming chunks).
- Automatically loads DATA_DIR and RELAY_TOKEN from .env if present.

Usage (Dell Windows):
    python tools/dell_archive_server.py --port 8766
"""

from __future__ import annotations

import argparse
import hmac
import json
import logging
import os
import re
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

logger = logging.getLogger("dell_archive_server")

SESSION_DIR_RE = re.compile(r"^session_date=(\d{4}-\d{2}-\d{2})$")
CHUNK_BYTES = 1024 * 1024  # 1 MB streaming chunks


def _load_dotenv_simple(env_path: Path) -> dict[str, str]:
    """Read key=value pairs from .env without requiring external packages."""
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


def scan_archive_sessions(
    archive_root: Path,
    *,
    settle_sec: float = 600.0,
    require_stream: str = "rest_bars_1m",
    now_ts: float | None = None,
) -> list[dict[str, Any]]:
    """Scan Hive-partitioned Parquet archive and return sessions sorted newest-first."""
    now = time.time() if now_ts is None else float(now_ts)
    if not archive_root.is_dir():
        return []

    by_date: dict[str, dict[str, Any]] = {}

    for stream_dir in sorted(archive_root.iterdir()):
        if not stream_dir.is_dir() or stream_dir.name.startswith((".", "_")):
            continue
        stream_name = stream_dir.name
        for child in sorted(stream_dir.iterdir()):
            if not child.is_dir():
                continue
            match = SESSION_DIR_RE.match(child.name)
            if not match:
                continue
            session_date = match.group(1)

            pq_files = sorted(child.glob("*.parquet"))
            if not pq_files:
                continue

            entry = by_date.setdefault(
                session_date,
                {
                    "session_date": session_date,
                    "streams": set(),
                    "files": [],
                    "total_bytes": 0,
                    "latest_mtime": 0.0,
                },
            )
            entry["streams"].add(stream_name)

            for pq_path in pq_files:
                try:
                    st = pq_path.stat()
                except OSError:
                    continue
                if not pq_path.is_file():
                    continue
                rel_path = pq_path.relative_to(archive_root).as_posix()
                entry["files"].append(
                    {
                        "rel_path": rel_path,
                        "size": int(st.st_size),
                        "mtime": round(float(st.st_mtime), 3),
                    }
                )
                entry["total_bytes"] += int(st.st_size)
                if st.st_mtime > entry["latest_mtime"]:
                    entry["latest_mtime"] = float(st.st_mtime)

    sessions: list[dict[str, Any]] = []
    req = require_stream.strip()
    for session_date in sorted(by_date.keys(), reverse=True):
        entry = by_date[session_date]
        streams_sorted = sorted(entry["streams"])
        age_sec = max(0.0, now - entry["latest_mtime"]) if entry["latest_mtime"] > 0 else 0.0
        has_required = (not req) or (req in entry["streams"])
        is_ready = bool(entry["files"]) and has_required and (age_sec >= max(0.0, settle_sec))
        sessions.append(
            {
                "session_date": session_date,
                "ready": is_ready,
                "age_sec": round(age_sec, 1),
                "latest_mtime": round(entry["latest_mtime"], 3),
                "total_bytes": entry["total_bytes"],
                "file_count": len(entry["files"]),
                "streams": streams_sorted,
                "files": sorted(entry["files"], key=lambda item: item["rel_path"]),
            }
        )
    return sessions


def resolve_safe_parquet_path(archive_root: Path, rel_path: str) -> Path | None:
    """Resolve a client-supplied relative path safely inside archive_root."""
    cleaned = rel_path.strip().lstrip("/")
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return None
    if not cleaned.endswith(".parquet"):
        return None
    root_resolved = archive_root.resolve()
    candidate = (root_resolved / cleaned).resolve()
    try:
        candidate.relative_to(root_resolved)
    except ValueError:
        return None
    if not candidate.is_file():
        return None
    return candidate


class ArchiveHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying read-only archive configuration."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        *,
        archive_root: Path,
        token: str = "",
        default_settle_sec: float = 600.0,
        require_stream: str = "rest_bars_1m",
    ) -> None:
        self.archive_root = archive_root.resolve()
        self.token = token.strip()
        self.default_settle_sec = max(0.0, float(default_settle_sec))
        self.require_stream = require_stream.strip()
        super().__init__(server_address, ArchiveRequestHandler)


class ArchiveRequestHandler(BaseHTTPRequestHandler):
    """Read-only HTTP handler for /health, /sessions, and /file/<rel_path>."""

    server: ArchiveHTTPServer  # type: ignore[assignment]
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        logger.info("%s - %s", self.client_address[0], fmt % args)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self, query_params: dict[str, list[str]]) -> bool:
        expected = self.server.token
        if not expected:
            return True
        auth_header = self.headers.get("Authorization", "").strip()
        provided = ""
        if auth_header.lower().startswith("bearer "):
            provided = auth_header[7:].strip()
        elif "token" in query_params and query_params["token"]:
            provided = query_params["token"][0].strip()
        if provided and hmac.compare_digest(provided, expected):
            return True
        self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
        return False

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlsplit(self.path)
        path = parsed.path
        query = parse_qs(parsed.query, keep_blank_values=False)

        if path == "/health":
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "archive_exists": self.server.archive_root.is_dir(),
                    "auth_enabled": bool(self.server.token),
                },
            )
            return

        if not self._check_auth(query):
            return

        if path == "/sessions":
            self._handle_sessions(query)
            return

        if path.startswith("/file/"):
            rel_path = unquote(path[len("/file/") :])
            self._handle_file(rel_path)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def _handle_sessions(self, query: dict[str, list[str]]) -> None:
        settle_sec = self.server.default_settle_sec
        if "settle_min" in query:
            try:
                settle_sec = max(0.0, float(query["settle_min"][0]) * 60.0)
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid settle_min"})
                return

        sessions = scan_archive_sessions(
            self.server.archive_root,
            settle_sec=settle_sec,
            require_stream=self.server.require_stream,
        )

        ready_only = query.get("ready_only", ["false"])[0].strip().lower() in ("1", "true", "yes")
        if ready_only:
            sessions = [s for s in sessions if s["ready"]]

        if "limit" in query:
            try:
                limit = max(1, int(query["limit"][0]))
                sessions = sessions[:limit]
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid limit"})
                return

        self._send_json(
            HTTPStatus.OK,
            {
                "generated_at": round(time.time(), 3),
                "settle_sec": settle_sec,
                "require_stream": self.server.require_stream,
                "sessions": sessions,
            },
        )

    def _handle_file(self, rel_path: str) -> None:
        target = resolve_safe_parquet_path(self.server.archive_root, rel_path)
        if target is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "file_not_found"})
            return

        try:
            file_size = target.stat().st_size
            with target.open("rb") as fh:
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(file_size))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                while True:
                    chunk = fh.read(CHUNK_BYTES)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            logger.debug("Client disconnected during transfer of %s", rel_path)
        except OSError as exc:
            logger.warning("Failed streaming %s: %s", rel_path, exc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Standalone read-only Parquet archive HTTP server for Dell -> Mac replay sync."
    )
    parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8766, help="Bind port (default: 8766)")
    parser.add_argument(
        "--archive-root",
        type=Path,
        default=None,
        help="Parquet archive directory (defaults to DATA_DIR/archive from .env)",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="Optional Bearer token (defaults to RELAY_TOKEN from .env)",
    )
    parser.add_argument(
        "--settle-min",
        type=float,
        default=10.0,
        help="Minutes a session's parquet files must be unmodified before marked ready (default: 10)",
    )
    parser.add_argument(
        "--require-stream",
        default="rest_bars_1m",
        help="Stream required to mark a session EOD-ready (default: rest_bars_1m; empty to disable)",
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

    if args.archive_root is not None:
        archive_root = args.archive_root
    else:
        data_dir = Path(_resolve_env("DATA_DIR", dotenv_values, "./data_lake"))
        if not data_dir.is_absolute():
            data_dir = (repo_root / data_dir).resolve()
        archive_root = data_dir / "archive"

    token = args.token if args.token is not None else _resolve_env("RELAY_TOKEN", dotenv_values, "")

    server = ArchiveHTTPServer(
        (args.host, args.port),
        archive_root=archive_root,
        token=token,
        default_settle_sec=args.settle_min * 60.0,
        require_stream=args.require_stream,
    )
    logger.info(
        "Dell archive server listening on http://%s:%d | archive=%s | auth=%s | settle=%.1f min",
        args.host,
        args.port,
        archive_root,
        "enabled" if token else "disabled",
        args.settle_min,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down Dell archive server")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
