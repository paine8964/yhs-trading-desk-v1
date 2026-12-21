"""Main entry point for YHS Trading Desk Phase 1 collector."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Coroutine

from collector.config import (
    CollectorConfig,
    is_rth_et,
    load_config,
    setup_logging,
    today_et_str,
)
from collector.eod_archiver import EodArchiver
from collector.intraday_poller import IntradayPoller
from collector.notifier import DiscordNotifier
from collector.pro_plus_poller import ProPlusPoller
from collector.relay import ThinRelayHub
from collector.ws_recorder import DualWsRecorder
from collector.yhs_rest import YhsRestClient

logger = logging.getLogger(__name__)


def build_capabilities_snapshot(
    config: CollectorConfig,
    rest: YhsRestClient,
    pro_plus_poller: ProPlusPoller,
    archiver: EodArchiver,
) -> dict[str, Any]:
    """Assemble the Relay GET /capabilities JSON contract (Spec §5.5)."""
    poller_status = pro_plus_poller.get_status()
    poller_channels = poller_status.get("channels", {})
    raw_0dte = poller_status.get("today_0dte_eligible", {})
    return {
        "session_date": today_et_str(),
        "is_rth": is_rth_et(),
        "account": {
            "monthly_limit": rest.quota_monthly_limit,
            "monthly_remaining": rest.last_quota_remaining,
            "is_unlimited": rest.is_unlimited_quota(),
            "pro_plus_min_reserve": config.pro_plus_min_quota_reserve,
        },
        "pro_plus": {
            "mode": poller_status.get("mode", config.pro_plus_mode),
            "tickers": list(poller_status.get("tickers", config.pro_plus_tickers)),
            "channels": {
                "dealer_gex_live": poller_channels.get("dealer_gex_live", "disabled"),
                "dealer_heatmap_live_gex": poller_channels.get(
                    "dealer_heatmap_live_gex", "disabled"
                ),
                "dealer_heatmap_live_vex": poller_channels.get(
                    "dealer_heatmap_live_vex", "disabled"
                ),
                "dealer_gex_history_1m": archiver.get_pro_plus_status(),
            },
            "today_0dte_eligible": {
                tk: raw_0dte.get(tk) for tk in config.pro_plus_tickers
            },
            "active_heatmap_gex_interval_sec": poller_status.get(
                "active_heatmap_gex_interval_sec",
                config.pro_plus_heatmap_gex_interval_sec,
            ),
            "daily_bursts_used": poller_status.get("daily_bursts_used", 0),
        },
        "ts_utc": datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
    }


async def _supervise_task(
    name: str,
    coro_factory: Callable[[], Coroutine[Any, Any, None]],
    stop_event: asyncio.Event,
    *,
    notifier: DiscordNotifier | None = None,
    initial_backoff_sec: float = 2.0,
) -> None:
    """Restart a long-lived worker coroutine on unexpected crash with Discord alerting."""
    backoff_sec = max(0.01, float(initial_backoff_sec))
    crashes = 0
    first_run = True
    while first_run or not stop_event.is_set():
        first_run = False
        try:
            await coro_factory()
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if stop_event.is_set():
                return
            crashes += 1
            logger.exception(
                "Supervised task '%s' crashed (#%d): %s; restarting in %.1fs",
                name,
                crashes,
                exc,
                backoff_sec,
            )
            if notifier is not None:
                notifier.alert(
                    f"supervisor_crash:{name}",
                    f"采集子协程 `{name}` 异常崩溃（已自动拉起）",
                    f"第 **{crashes}** 次异常退出：`{type(exc).__name__}: {exc}`，将在 `{backoff_sec:.1f}s` 后自动重启。",
                    level="error",
                    fields={"子任务": f"`{name}`", "崩溃次数": str(crashes)},
                )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff_sec)
                return
            except asyncio.TimeoutError:
                pass
            backoff_sec = min(backoff_sec * 2.0, 60.0)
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
        "--test-discord",
        action="store_true",
        help="Send a test alert to DISCORD_WEBHOOK_URL and exit.",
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
        logger.info(
            "Pro+ /v1/discover status | mode=%s | gex_live=%s | heatmap_live=%s | history_1m=%s | is_unlimited=%s",
            config.pro_plus_mode,
            rest.is_capability_available("derived.dealer_gex_live"),
            rest.is_capability_available("derived.dealer_heatmap_live"),
            rest.is_capability_available("derived.dealer_gex_history_1m"),
            rest.is_unlimited_quota(),
        )

        # 2. Verify one snapshot read (SPX dealer-gex)
        poller = IntradayPoller(config, rest)
        try:
            await poller._poll_dealer_gex("SPX", today_et_str(), "test-once")
            logger.info("REST SPX dealer-gex snapshot check OK")
        finally:
            poller.close()

        # 2b. Optional Pro+ 1-unit connectivity check (never 10-unit heatmap)
        if config.pro_plus_mode != "false" and (
            config.pro_plus_mode == "true"
            or rest.is_capability_available("derived.dealer_gex_live")
        ):
            try:
                res = await rest.get_dealer_gex_live("SPX")
                logger.info(
                    "REST Pro+ SPX dealer-gex/live check OK (status=%s, not_modified=%s)",
                    res.status_code,
                    res.not_modified,
                )
            except Exception as exc:
                logger.warning("REST Pro+ SPX dealer-gex/live check failed: %s", exc)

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
        if not convert_only:
            try:
                await rest.discover()
            except Exception as exc:
                logger.warning(
                    "Archive-only /v1/discover failed (%s); continuing with current capability state",
                    exc,
                )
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

    notifier = DiscordNotifier(
        config.discord_webhook_url,
        default_cooldown_sec=config.discord_alert_cooldown_sec,
        error_mention=config.discord_error_mention,
    )
    if notifier.enabled:
        logger.info(
            "Discord Webhook alerting enabled (cooldown=%.0fs, quota_warn<=%d)",
            config.discord_alert_cooldown_sec,
            config.discord_quota_warn_threshold,
        )

    notifier_kw: dict[str, Any] = {"notifier": notifier} if notifier.enabled else {}
    try:
        async with YhsRestClient(config, **notifier_kw) as rest:
            try:
                discover = await rest.discover()
                quota = discover.get("quota", {})
                logger.info(
                    "Startup /v1/discover OK | monthly_remaining=%s/%s | pro_plus_mode=%s | gex_live=%s | heatmap_live=%s | history_1m=%s",
                    quota.get("monthly_remaining"),
                    quota.get("monthly_limit"),
                    config.pro_plus_mode,
                    rest.is_capability_available("derived.dealer_gex_live"),
                    rest.is_capability_available("derived.dealer_heatmap_live"),
                    rest.is_capability_available("derived.dealer_gex_history_1m"),
                )
            except Exception as exc:
                logger.warning(
                    "Startup /v1/discover failed (%s); continuing with current capability state",
                    exc,
                )

            pro_plus_poller: ProPlusPoller | None = None
            archiver: EodArchiver | None = None

            def _capabilities_provider() -> dict[str, Any]:
                assert pro_plus_poller is not None and archiver is not None
                return build_capabilities_snapshot(config, rest, pro_plus_poller, archiver)

            relay = (
                ThinRelayHub(config, capabilities_provider=_capabilities_provider)
                if relay_active
                else None
            )
            poller = IntradayPoller(config, rest, relay=relay, **notifier_kw)
            pro_plus_poller = ProPlusPoller(config, rest, relay=relay, **notifier_kw)
            archiver = EodArchiver(
                config,
                rest,
                expirations_provider=pro_plus_poller.get_session_expirations,
                **notifier_kw,
            )
            tasks = [
                asyncio.create_task(
                    _supervise_task(
                        "intraday-poller",
                        lambda: poller.run(stop_event),
                        stop_event,
                        notifier=notifier if notifier.enabled else None,
                    ),
                    name="intraday-poller",
                ),
                asyncio.create_task(
                    _supervise_task(
                        "pro-plus-poller",
                        lambda: pro_plus_poller.run(stop_event),
                        stop_event,
                        notifier=notifier if notifier.enabled else None,
                    ),
                    name="pro-plus-poller",
                ),
                asyncio.create_task(
                    _supervise_task(
                        "eod-archiver",
                        lambda: archiver.run_scheduler(stop_event),
                        stop_event,
                        notifier=notifier if notifier.enabled else None,
                    ),
                    name="eod-archiver",
                ),
            ]
            if relay is not None:
                tasks.append(
                    asyncio.create_task(
                        _supervise_task(
                            "thin-relay",
                            lambda: relay.run(stop_event),
                            stop_event,
                            notifier=notifier if notifier.enabled else None,
                        ),
                        name="thin-relay",
                    )
                )
            if not rest_only:
                recorder = DualWsRecorder(
                    config,
                    rest,
                    relay=relay,
                    spot_callback=pro_plus_poller.on_spot_tick,
                    **notifier_kw,
                )
                if hasattr(poller, "set_multiplane_chain_callback"):
                    poller.set_multiplane_chain_callback(
                        recorder.on_multiplane_chain_snapshot
                    )
                tasks.append(
                    asyncio.create_task(
                        _supervise_task(
                            "ws-recorder",
                            lambda: recorder.run(stop_event),
                            stop_event,
                            notifier=notifier if notifier.enabled else None,
                        ),
                        name="ws-recorder",
                    )
                )

            try:
                await asyncio.gather(*tasks)
            except asyncio.CancelledError:
                stop_event.set()
                await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await notifier.close()

    logger.info("YHS Collector shut down cleanly.")


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    config = load_config(args.env)
    setup_logging(config.log_level, config.data_dir)

    if args.test_discord:
        async def _send_test() -> int:
            notifier = DiscordNotifier(config.discord_webhook_url)
            if not notifier.enabled:
                logger.error("DISCORD_WEBHOOK_URL is not configured in .env")
                return 2
            try:
                ok = await notifier.send_now(
                    "Discord Webhook 连通性测试",
                    "如果你看到这条消息，说明 Dell 采集器主动告警通道已配置成功！",
                    level="ok",
                    fields={"配置状态": "正常", "交易日": f"`{today_et_str()}`"},
                )
                return 0 if ok else 1
            finally:
                await notifier.close()

        return asyncio.run(_send_test())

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
    except Exception as exc:
        logger.exception("Fatal collector error")
        if config.discord_webhook_url:
            async def _send_fatal() -> None:
                fatal_notifier = DiscordNotifier(
                    config.discord_webhook_url,
                    error_mention=config.discord_error_mention,
                )
                try:
                    await fatal_notifier.send_now(
                        "Dell 采集主进程致命异常退出",
                        f"主进程发生未捕获致命异常：`{type(exc).__name__}: {exc}`",
                        level="error",
                        fields={"交易日": f"`{today_et_str()}`"},
                    )
                finally:
                    await fatal_notifier.close()

            try:
                asyncio.run(_send_fatal())
            except Exception:
                logger.debug("Failed to deliver fatal Discord alert", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
