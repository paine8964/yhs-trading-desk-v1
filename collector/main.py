"""Main entry point for YHS Trading Desk Phase 1 collector."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path

from collector.config import CollectorConfig, load_config, setup_logging, today_et_str
from collector.eod_archiver import EodArchiver
from collector.intraday_poller import IntradayPoller
from collector.relay import ThinRelayHub
from collector.ws_recorder import DualWsRecorder
from collector.yhs_rest import YhsRestClient

logger = logging.getLogger(__name__)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m collector.main",
        description="YHS Trading Desk Phase 1 Data Collector",
    )
    parser.add_argument(
        "--test-once",
        action="store_true",
        help="Run a 30-second connectivity & recording test, then exit cleanly.",
    )
    parser.add_argument(
        "--rest-only",
        action="store_true",
        help="Disable WebSocket recorder (safe for intraday Mac testing without kicking Dell WS).",
    )
    parser.add_argument(
        "--archive-date",
        type=str,
        default=None,
        help="Run EOD backfill + Parquet archival immediately for YYYY-MM-DD and exit.",
    )
    parser.add_argument(
        "--convert-only",
        action="store_true",
        help="With --archive-date, skip REST backfill (0 units) and only convert/sync local JSONL to Parquet.",
    )
    parser.add_argument(
        "--no-relay",
        action="store_true",
        help="Disable Thin Relay Data Hub broadcast server.",
    )
    parser.add_argument(
        "--env",
        type=Path,
        default=None,
        help="Optional explicit path to .env file.",
    )
    return parser.parse_args(argv)


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()

    def _trigger_stop(signum: int) -> None:
        logger.info("Received signal %d; initiating graceful shutdown...", signum)
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger_stop, sig)
        except NotImplementedError:
            # Windows event loops do not support add_signal_handler
            signal.signal(sig, lambda s, _f: loop.call_soon_threadsafe(_trigger_stop, s))


async def _run_test_once(
    config: CollectorConfig, *, rest_only: bool
) -> None:
    logger.info(
        "Running --test-once (rest_only=%s) | indices=%s | stocks=%s | poll_equities=%s",
        rest_only,
        list(config.index_tickers),
        list(config.stock_tickers),
        list(config.poll_equity_tickers),
    )
    async with YhsRestClient(config) as rest:
        # 1. Verify REST key via /v1/discover (0 units)
        discover = await rest.discover()
        quota = discover.get("quota", {})
        logger.info(
            "REST /v1/discover OK | monthly_remaining=%s/%s | rpm_limit=%s",
            quota.get("monthly_remaining"),
            quota.get("monthly_limit"),
            quota.get("rpm_limit"),
        )

        # 2. Verify one snapshot read (SPX dealer-gex)
        poller = IntradayPoller(config, rest)
        try:
            await poller._poll_dealer_gex("SPX", today_et_str(), "test-once")
            logger.info("REST SPX dealer-gex snapshot check OK")
        finally:
            poller.close()

        # 3. Verify dedicated WS key + live handshake for 30s unless --rest-only
        if not rest_only:
            stop_event = asyncio.Event()
            recorder = DualWsRecorder(config, rest)
            ws_task = asyncio.create_task(recorder.run(stop_event), name="ws-test")
            logger.info("Recording live WS streams for 30 seconds...")
            await asyncio.sleep(30.0)
            stop_event.set()
            await ws_task
            logger.info("WS --test-once counts: %s", recorder.summary_counts())
        else:
            logger.info("Skipping WS check (--rest-only enabled).")

    logger.info("--test-once completed successfully.")


async def _run_archive_only(
    config: CollectorConfig, target_date: str, *, convert_only: bool = False
) -> None:
    async with YhsRestClient(config) as rest:
        archiver = EodArchiver(config, rest)
        files = await archiver.archive_session(
            target_date, skip_backfill=convert_only
        )
        logger.info("Archived %d files for %s", len(files), target_date)


async def _run_production(
    config: CollectorConfig, *, rest_only: bool, no_relay: bool = False
) -> None:
    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)

    relay_active = config.relay_enabled and not no_relay
    logger.info(
        "Starting YHS Collector | rest_only=%s | relay=%s (%s:%d) | indices=%s | stocks=%s | poll_equities=%s | data_dir=%s | archive_dir=%s",
        rest_only,
        relay_active,
        config.relay_host,
        config.relay_port,
        list(config.index_tickers),
        list(config.stock_tickers),
        list(config.poll_equity_tickers),
        config.data_dir,
        config.archive_dir,
    )

    async with YhsRestClient(config) as rest:
        discover = await rest.discover()
        quota = discover.get("quota", {})
        logger.info(
            "Startup /v1/discover OK | monthly_remaining=%s/%s",
            quota.get("monthly_remaining"),
            quota.get("monthly_limit"),
        )

        relay = ThinRelayHub(config) if relay_active else None
        poller = IntradayPoller(config, rest, relay=relay)
        archiver = EodArchiver(config, rest)
        tasks = [
            asyncio.create_task(poller.run(stop_event), name="intraday-poller"),
            asyncio.create_task(archiver.run_scheduler(stop_event), name="eod-archiver"),
        ]
        if relay is not None:
            tasks.append(asyncio.create_task(relay.run(stop_event), name="thin-relay"))
        if not rest_only:
            recorder = DualWsRecorder(config, rest, relay=relay)
            tasks.append(asyncio.create_task(recorder.run(stop_event), name="ws-recorder"))

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            stop_event.set()
            await asyncio.gather(*tasks, return_exceptions=True)

    logger.info("YHS Collector shut down cleanly.")


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    config = load_config(args.env)
    setup_logging(config.log_level, config.data_dir)

    require_ws = not args.rest_only and args.archive_date is None
    require_rest = not (args.archive_date is not None and args.convert_only)
    try:
        config.validate(require_ws=require_ws, require_rest=require_rest)
    except ValueError as exc:
        logger.error("Configuration error: %s", exc)
        return 2

    try:
        if args.archive_date is not None:
            asyncio.run(
                _run_archive_only(
                    config, args.archive_date, convert_only=args.convert_only
                )
            )
        elif args.test_once:
            asyncio.run(_run_test_once(config, rest_only=args.rest_only))
        else:
            asyncio.run(
                _run_production(
                    config, rest_only=args.rest_only, no_relay=args.no_relay
                )
            )
        return 0
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
        return 0
    except Exception:
        logger.exception("Fatal collector error")
        return 1


if __name__ == "__main__":
    sys.exit(main())
