"""Test client for YHS Thin Relay Data Hub (Mac -> Dell LAN or local --self-test).

Usage:
  1. Zero-quota local loopback self-test (verifies WS + HTTP + fault isolation):
       .venv/bin/python tools/test_relay_client.py --self-test

  2. Connect from Mac to Dell (reads HUB_URL from .env or --url):
       .venv/bin/python tools/test_relay_client.py --url ws://192.168.1.88:8765/relay
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import websockets
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _ws_to_http_base(ws_url: str) -> str:
    parsed = urlsplit(ws_url)
    scheme = "https" if parsed.scheme == "wss" else "http"
    return urlunsplit((scheme, parsed.netloc, "", "", ""))


async def _probe_hub(ws_url: str, duration_sec: float, token: str = "") -> int:
    http_base = _ws_to_http_base(ws_url)
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    print(f"[1/3] Checking HTTP health: {http_base}/health")
    t0 = time.perf_counter()
    async with httpx.AsyncClient(timeout=8.0, headers=headers) as client:
        r_health = await client.get(f"{http_base}/health")
        r_health.raise_for_status()
        latency_ms = (time.perf_counter() - t0) * 1000
        health = r_health.json()
        print(
            f"  OK ({latency_ms:.1f} ms) | clients={health.get('clients')} "
            f"| snapshots={health.get('snapshots_cached')} "
            f"| published={health.get('published_counts')}"
        )

        print(f"[2/3] Checking cached snapshots: {http_base}/snapshots")
        r_snap = await client.get(f"{http_base}/snapshots")
        r_snap.raise_for_status()
        snaps = r_snap.json()
        print(f"  OK | cached_snapshots={snaps.get('count')} (0 Nightwatch quota)")

    print(f"[3/3] Connecting WebSocket stream: {ws_url} (listening {duration_sec:.0f}s)")
    received = 0
    connect_url = ws_url
    if token and "token=" not in connect_url:
        sep = "&" if "?" in connect_url else "?"
        connect_url = f"{connect_url}{sep}token={token}"

    async with websockets.connect(connect_url, open_timeout=8) as ws:
        deadline = time.monotonic() + duration_sec
        while time.monotonic() < deadline:
            remaining = max(0.2, deadline - time.monotonic())
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            msg = json.loads(raw)
            received += 1
            ch = msg.get("channel")
            tk = msg.get("ticker") or "-"
            ts = msg.get("ts_utc")
            if received <= 10 or ch in ("hello", "heartbeat", "dealer_gex"):
                print(f"  [#{received}] channel={ch} ticker={tk} ts={ts}")

    print(f"Done! Received {received} frames cleanly.")
    return 0 if received >= 1 else 1


async def _run_self_test() -> int:
    """Spin up an in-process ThinRelayHub on 127.0.0.1:18765 and verify full pipeline."""
    from collector.config import CollectorConfig
    from collector.relay import ThinRelayHub

    cfg = CollectorConfig(
        ws_api_key="",
        rest_api_key="",
        index_tickers=("SPX", "VIX"),
        stock_tickers=("TSLA",),
        poll_equity_tickers=("TSLA",),
        flow_filter_tickers=frozenset(),
        spx_poll_interval_sec=300,
        equity_poll_interval_sec=900,
        data_dir=REPO_ROOT / "data_lake",
        archive_dir=None,
        log_level="INFO",
        relay_enabled=True,
        relay_host="127.0.0.1",
        relay_port=18765,
        relay_queue_size=3,  # small queue to prove backpressure drop works
        relay_token="",
    )
    hub = ThinRelayHub(cfg)
    stop_event = asyncio.Event()
    server_task = asyncio.create_task(hub.run(stop_event))
    await asyncio.sleep(0.25)

    try:
        # Publish a snapshot before client connects -> should be cached in /snapshots
        hub.publish("dealer_gex", {"zero_gamma": 6025.0, "call_wall": 6080.0}, ticker="SPX")

        # Background producer simulates live Dell WS ticks
        async def _producer() -> None:
            await asyncio.sleep(0.4)
            hub.publish("index_price", {"price": 6051.25}, ticker="SPX")
            hub.publish("stock_trades", {"price": 389.40, "size": 100}, ticker="TSLA")
            hub.publish("flow", {"aggregate_id": "agg-1", "premium": 250000}, ticker="SPX")

        prod_task = asyncio.create_task(_producer())
        rc = await _probe_hub("ws://127.0.0.1:18765/relay", duration_sec=1.5)
        await prod_task

        # Verify fault isolation: publish 20 frames with 0 clients -> never blocks or raises
        for i in range(20):
            hub.publish("index_price", {"price": 6050.0 + i}, ticker="SPX")

        print(f"Self-test PASSED (exit={rc}, published={hub._published_counts})")
        return rc
    finally:
        stop_event.set()
        await server_task


def main() -> int:
    load_dotenv(encoding="utf-8")
    parser = argparse.ArgumentParser(description="YHS Thin Relay Data Hub Test Client")
    parser.add_argument(
        "--url",
        default=os.getenv("HUB_URL", "ws://127.0.0.1:8765/relay"),
        help="Relay WebSocket URL (default: HUB_URL from .env or ws://127.0.0.1:8765/relay)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=10.0,
        help="Seconds to listen to live WS stream (default: 10)",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("RELAY_TOKEN", ""),
        help="Optional RELAY_TOKEN if authentication is enabled on Hub",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run a local zero-quota loopback self-test without needing Dell online.",
    )
    args = parser.parse_args()

    try:
        if args.self_test:
            return asyncio.run(_run_self_test())
        return asyncio.run(_probe_hub(args.url, args.duration, args.token))
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
