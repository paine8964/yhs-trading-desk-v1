"""CLI entrypoint for launching the YHS SPX War Room web server."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import uvicorn

from web.server import create_app


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="YHS SPX War Room Web Server")
    parser.add_argument(
        "--mode",
        choices=("replay", "live"),
        default="replay",
        help="Initial data feed mode (default: replay)",
    )
    parser.add_argument(
        "--date",
        dest="session_date",
        default=None,
        help="Initial replay session date (YYYY-MM-DD); defaults to latest archived session",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=10.0,
        help="Initial replay speed multiplier (default: 10.0)",
    )
    parser.add_argument(
        "--hub-url",
        default=None,
        help="ThinRelayHub WS/HTTP URL (defaults to HUB_URL env or ws://127.0.0.1:8765/relay)",
    )
    parser.add_argument(
        "--archive-root",
        type=Path,
        default=None,
        help="Override Hive Parquet archive directory (defaults to DATA_DIR/archive)",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind host (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="Bind port (default: 8000)",
    )
    parser.add_argument(
        "--log-level",
        default="info",
        help="Uvicorn log level (default: info)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )

    app = create_app(
        archive_root=args.archive_root,
        hub_url=args.hub_url,
        initial_mode=args.mode,
        initial_date=args.session_date,
        initial_speed=args.speed,
        auto_start=True,
    )
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        log_level=args.log_level.lower(),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
