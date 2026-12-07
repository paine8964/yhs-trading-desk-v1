"""Standalone read-only WebSocket probe for Nightwatch `option-quotes` capacity.

WARNING:
  Do NOT run this script while the Dell WS collector (`collector.main`) is active!
  Nightwatch accounts allow only a single active WebSocket session per stream;
  running this probe concurrently will disconnect or contend with live recording.

Usage:
  .venv/bin/python tools/spike_option_quotes.py --count 60 --duration 30
  .venv/bin/python tools/spike_option_quotes.py --count 100 --duration 20 --spot 7300
"""

from __future__ import annotations

import argparse
import asyncio
import json
import ssl
import sys
import time
from pathlib import Path
from typing import Any

import certifi
import websockets
from websockets.exceptions import ConnectionClosed

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from collector.config import load_config, today_et_str
from collector.yhs_rest import YhsRestClient


def build_atm_spxw_symbols(
    spot: float,
    session_date: str,
    count: int = 60,
    step: float = 5.0,
) -> list[str]:
    """Build `count` nearest-ATM SPXW 0DTE OCC symbols (without `O:` prefix)."""
    if count <= 0:
        return []
    parts = session_date.strip().split("-")
    if len(parts) != 3:
        raise ValueError(f"Expected YYYY-MM-DD session_date, got {session_date!r}")
    yymmdd = f"{parts[0][-2:]}{parts[1]}{parts[2]}"
    atm = round(spot / step) * step

    symbols: list[str] = []
    ring = 0
    while len(symbols) < count:
        offsets = [0.0] if ring == 0 else [ring * step, -ring * step]
        for offset in offsets:
            strike = atm + offset
            if strike <= 0:
                continue
            strike_code = f"{int(round(strike * 1000)):08d}"
            for right in ("C", "P"):
                symbols.append(f"SPXW{yymmdd}{right}{strike_code}")
                if len(symbols) >= count:
                    return symbols
        ring += 1
    return symbols


async def _resolve_spx_spot(rest: YhsRestClient, session_date: str) -> float:
    try:
        res = await rest.get_dealer_gex_snapshot("SPX")
        if res.data and isinstance(res.data.get("data"), dict):
            inner = res.data["data"]
            summary = inner.get("summary") if isinstance(inner.get("summary"), dict) else {}
            spot = inner.get("spot_usd") or summary.get("spot_usd") or summary.get("underlying_price_usd")
            if spot:
                return float(spot)
    except Exception as exc:
        print(f"  [warn] dealer-gex spot lookup failed ({exc}); falling back to chain-snapshot")

    snap = await rest.get_chain_snapshot("SPX", session_date, limit=20, max_pages=1)
    spot = snap.get("underlying_price_usd")
    if spot:
        return float(spot)
    contracts = snap.get("contracts") or []
    if contracts:
        strikes = [float(c["strike_usd"]) for c in contracts if c.get("strike_usd")]
        if strikes:
            return sum(strikes) / len(strikes)
    raise RuntimeError("Could not resolve SPX spot automatically; pass --spot <price>.")


async def run_probe(
    count: int,
    duration_sec: float,
    spot_override: float | None = None,
    session_date: str | None = None,
    sub_field: str = "contracts",
) -> int:
    print("=" * 72)
    print("WARNING: Do NOT run while Dell WS collector is active (1 WS limit/account)!")
    print("=" * 72)

    cfg = load_config()
    cfg.validate(require_ws=True, require_rest=spot_override is None)
    target_date = session_date or today_et_str()

    async with YhsRestClient(cfg) as rest:
        spot = spot_override if spot_override is not None else await _resolve_spx_spot(rest, target_date)
        symbols = build_atm_spxw_symbols(spot, target_date, count=count)
        token_data = await rest.fetch_stream_token()

    token = token_data["token"]
    ws_url = token_data.get("url") or cfg.default_ws_url
    print(f"SPX spot={spot:.2f} | date={target_date} | generated {len(symbols)} SPXW symbols")
    print(f"Sample symbols: {symbols[:4]} ... {symbols[-2:] if len(symbols) >= 2 else []}")
    print(f"Connecting to {ws_url} for {duration_sec:.1f}s ...")

    ssl_context = (
        ssl.create_default_context(cafile=certifi.where())
        if ws_url.startswith("wss://")
        else None
    )

    data_frames = 0
    active_contracts: set[str] = set()
    samples: list[dict[str, Any]] = []
    start_ts: float | None = None

    async with websockets.connect(
        ws_url,
        ssl=ssl_context,
        subprotocols=["dataplus-v1", token],
        compression="deflate",
        ping_interval=None,
        open_timeout=20,
        close_timeout=5,
        max_size=4 * 1024 * 1024,
    ) as ws:
        subscribed = False
        deadline = time.monotonic() + duration_sec + 10.0

        while time.monotonic() < deadline:
            if start_ts is not None and (time.monotonic() - start_ts) >= duration_sec:
                break
            timeout = 2.0
            if start_ts is not None:
                timeout = max(0.1, min(2.0, duration_sec - (time.monotonic() - start_ts)))
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
            except asyncio.TimeoutError:
                continue
            except ConnectionClosed as exc:
                print(f"[closed] code={exc.code} reason={exc.reason}")
                break

            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", errors="replace")
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(msg, dict):
                continue

            msg_type = str(msg.get("type", "")).lower()
            if msg_type == "ping":
                await ws.send(json.dumps({"type": "pong"}))
                continue

            if msg_type == "hello":
                print(f"[hello] {msg}")
                if not subscribed:
                    sub_payload = {
                        "type": "subscribe",
                        "channel": "option-quotes",
                        sub_field: symbols,
                    }
                    await ws.send(json.dumps(sub_payload))
                    subscribed = True
                    start_ts = time.monotonic()
                    deadline = start_ts + duration_sec
                    print(f"[subscribe] sent {len(symbols)} contracts via field={sub_field!r}")
                continue

            if msg_type in ("subscribed", "ack", "error", "warning"):
                print(f"[{msg_type}] {json.dumps(msg, ensure_ascii=False)}")
                if msg_type == "error":
                    return 1
                continue

            rows = msg.get("rows")
            if isinstance(rows, list):
                items = [r for r in rows if isinstance(r, dict)]
            elif isinstance(msg.get("data"), dict):
                items = [msg["data"]]
            else:
                items = [msg]

            for item in items:
                data_frames += 1
                sym = str(
                    item.get("contract_symbol")
                    or item.get("symbol")
                    or item.get("contract")
                    or ""
                )
                if sym:
                    active_contracts.add(sym)
                if len(samples) < 2:
                    samples.append(item)

    elapsed = max(0.001, (time.monotonic() - start_ts) if start_ts else duration_sec)
    rate = data_frames / elapsed
    print("-" * 72)
    print(
        f"Probe summary: requested={len(symbols)} | active_contracts={len(active_contracts)} "
        f"| frames={data_frames} | elapsed={elapsed:.2f}s | rate={rate:.2f} msg/s"
    )
    for idx, sample in enumerate(samples, start=1):
        print(f"Sample payload #{idx}:")
        print(json.dumps(sample, indent=2, ensure_ascii=False))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read-only Nightwatch option-quotes WebSocket capacity spike."
    )
    parser.add_argument("--count", type=int, default=60, help="Number of ATM SPXW 0DTE contracts (default: 60)")
    parser.add_argument("--duration", type=float, default=30.0, help="Probe duration in seconds (default: 30)")
    parser.add_argument("--spot", type=float, default=None, help="Optional SPX spot override")
    parser.add_argument("--date", default=None, help="Optional YYYY-MM-DD expiration override")
    parser.add_argument(
        "--field",
        default="contracts",
        choices=("contracts", "symbols", "tickers"),
        help="Subscription list field name (default: contracts)",
    )
    args = parser.parse_args()
    return asyncio.run(
        run_probe(
            count=args.count,
            duration_sec=args.duration,
            spot_override=args.spot,
            session_date=args.date,
            sub_field=args.field,
        )
    )


if __name__ == "__main__":
    sys.exit(main())
