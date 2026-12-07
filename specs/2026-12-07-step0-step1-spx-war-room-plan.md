# Step 0 & Step 1 SPX War Room Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Upgrade Dell's collector (`v0.5`) with non-blocking `<2MB` intraday bootstrap and 60s ATM-first SPX `chain_snapshot` polling, then build Mac's strictly modular Live/Replay `core/` engine and `web/` 3-column dark SPX War Room with `lightweight-charts v5` Canvas2D primitives, parameterized multi-timeframe/window selectors, and per-indicator On/Off switches.

**Architecture:** Enforce a strict one-way dependency DAG: Layer 0 (`core/engine/schemas.py`) -> Layer 1 independent domain engines (`core/market_bars/`, `core/options_math/`, `core/flow_pulse/`, zero cross-imports between siblings) -> Layer 2 orchestrator (`core/engine/runtime.py` with namespaced `IndicatorPlugin` registry and unified `RelayLiveFeed` / `ParquetReplayFeed`) -> Layer 3 thin presentation (`web/server.py` FastAPI + throttled WS + 1-file-per-layer `web/static/js/primitives/` managed by `LayerRegistry`). Dell stays free of heavy math and maintains only O(1) `<2MB` bootstrap accumulators exposed via `GET /bootstrap/{ticker}`.

**Tech Stack:** Python 3.13, `httpx`, `websockets>=13`, `duckdb>=1.1`, `pyarrow`, `tzdata`, `python-dotenv`, `fastapi`, `uvicorn[standard]`, `pytest`, `pytest-asyncio`, vanilla ES Modules + vendored `lightweight-charts v5` (`ISeriesPrimitive` Canvas2D).

**Spec:** `specs/2026-12-07-step0-step1-spx-war-room-design.md`

## Global Constraints

- **Cross-platform iron laws**: No Docker; all filesystem paths via `pathlib.Path`; all text file I/O explicitly `encoding="utf-8"`; all US Eastern timestamps via `zoneinfo.ZoneInfo("America/New_York")` (`tzdata` required).
- **Dell 8G safety**: Keep `requirements.txt` lean for Dell (`collector` only); put Mac-only dependencies (`fastapi`, `uvicorn`, `pytest`, `pytest-asyncio`) in `requirements-mac.txt`. Dell `publish()` stays synchronous O(1), never blocks on disk/network I/O, and caps `RelayBootstrapCache` under `<2 MB` RAM.
- **Mac 16G DuckDB hygiene**: Single DuckDB connection per process, `memory_limit = '8GB'`, `preserve_insertion_order = false`.
- **Nightwatch API & schema rules**: All field names `snake_case`; `<= 45 RPM` / `<= 3` concurrency; never poll `dealer_heatmap_live` (`weight=10`); SPX `chain_snapshot` strictly `max_pages=1, limit=200` (`1 unit`); read-only observation only (zero trading/order APIs).
- **Time convention**: All BSM, IV, and `±1σ` calculations strictly use **ACT/365** (`tau_years = max(15.0, seconds_to_1600_et) / (365.0 * 86400.0)`); all causal engines compute strictly from **Exchange Event Time (`as_of` / `reported_at` / `occurred_at` / `snapshot_at` in UTC -> `America/New_York`)**, never Dell/Mac wall clocks (`_received_at` is diagnostic-only). `CausalClock.advance(ts)` is strictly monotonic (`max(self._now, ts)`) so delayed 5m GEX snapshots never turn the system clock backward; frontend candle countdown uses server `event_ts_utc` + local `performance.now()` delta so Mac clock skew never yields negative latency or skewed countdowns.
- **Strict modularity**: Zero sibling imports between `core/market_bars`, `core/options_math`, `core/flow_pulse`, and `core/darkpool` (enforced by an automated AST import test in Task 7).
- **Git commit trailers**: Every commit MUST append `Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3`, `YHS-Module: <collector|relay|core|web>`, and `YHS-Intent: <one-line intent>`.

## Review Focus

1. **Legacy Call-only archive frame (`2026-12-04` `rest_chain_greeks`: 0 Puts, no `open_interest`, no `delta`)**: Engine must fall back to `F = spot`, solve ATM IV from nearest Calls, repair/populate GEX from `dealer_heatmap` 0DTE, and compute BSM `option_delta` for Net Delta Thrust without `NaN` or crash. *(Pinned in Tasks 5 & 7)*
2. **Off-market / post-market `SPY` spike trades (`condition=1/124`, `739.297` vs RTH high `732.79`)**: Must be rejected by RTH window + `±0.5%` rolling-median sanity band so `SPX 合成 VWAP` stays clean. *(Pinned in Task 4)*
3. **Collapsed upstream GEX walls (`2026-12-04` SPX `put_wall == call_wall == 7350` above `spot = 7322.05`)**: Wall Anti-Collapse Guard must separate `call_wall >= spot` and `put_wall <= spot` with `walls_repaired=True` while preserving `king_strike`. *(Pinned in Task 5)*
4. **Live mid-session cutover (`seq <= last_seq` overlap + follow-up fill on an active `aggregate_id` 2s after `/bootstrap/SPX`)**: Cutover must drop `seq <= last_seq` AND hydrate the 30s active `aggregate_id` LRU so neither premiums nor contracts double-count. *(Pinned in Tasks 2 & 7)*
5. **High-speed `60x` Replay & rapid timeframe/window switching (`1m->3m->10m`, `flow_win 10m->3m->all`)**: Output bar/line timestamps must remain strictly ascending and deduplicated (preventing `lightweight-charts v5` assertion crashes), and LayerRegistry toggling must leave zero orphan primitives. *(Pinned in Tasks 4, 6, 8 & 9)*

---

## File Structure Map

| Layer | Path | Single Responsibility |
| :--- | :--- | :--- |
| Config / Deps | `requirements-mac.txt`, `.env.example` | Mac-only runtime/test deps; documented v0.5 env vars (`SPX_CHAIN_*`, `RELAY_BOOTSTRAP_ENABLED`, `DIA,IWM`) |
| Step 0 Collector | `collector/config.py` | Parse/validate v0.5 config fields with backward-compatible defaults |
| Step 0 Collector | `collector/yhs_rest.py` | Fix `_meta.next_cursor` pagination; add `get_chain_snapshot(..., limit=200, max_pages=1)` |
| Step 0 Collector | `collector/intraday_poller.py` | Split 300s SPX GEX/Heatmap loop from 60s SPX `chain_snapshot` Page-1 loop |
| Step 0 Relay | `collector/bootstrap_cache.py` | Isolated `<2MB` O(1) intraday bootstrap accumulator + 10k `aggregate_id` LRU (zero BSM) |
| Step 0 Relay | `collector/relay.py` | Pre-filter before `json.dumps()`, monotonic `seq`, async `/today`, `GET /bootstrap/{ticker}` |
| Step 0 Spike | `tools/spike_option_quotes.py` | Standalone 30s read-only WS probe for `option-quotes` contract cap (for Step 5) |
| Layer 0 Schemas | `core/engine/schemas.py` | All `snake_case` dataclasses & immutable event/output contracts (zero business imports) |
| Layer 0 Primitives | `core/engine/clock.py`, `dedup.py`, `quality.py` | `CausalClock`, shared 10k `FlowAggregateDiffer`, DuckDB `SessionQualityChecker` |
| Layer 1 Bars/VWAP | `core/market_bars/aggregator.py`, `vwap.py` | Generic RTH-aligned N-minute bar resampler + countdown; SPY-basis SPX VWAP & Flow-VWAP |
| Layer 1 Options | `core/options_math/bsm.py`, `gex.py`, `expected_move.py` | ACT/365 analytical 1/2/3-order BSM; GEX fusion + Wall Anti-Collapse + Shift; dual `±1σ` |
| Layer 1 Flow | `core/flow_pulse/ladder.py` | Parameterized N-minute `C净/P净`, cumulative `NET ASK-BUY BIAS`, 0DTE Ladder, Net Delta Thrust, Whale Tape |
| Layer 1 DarkPool | `core/darkpool/levels.py` | Dark Pool off-exchange cluster extractor (merges penny-adjacent prints) + `SPY -> SPX` basis projection |
| Layer 2 Runtime | `core/engine/registry.py`, `runtime.py`, `feeds.py` | `IndicatorPlugin` registry, `CoreEngine` orchestrator, `RelayLiveFeed`, `ParquetReplayFeed` |
| Layer 3 Backend | `web/server.py`, `web/main.py` | FastAPI HTTP + `<= 4 Hz` coalesced WS + `/dev-map` mount + CLI entrypoint |
| Layer 3 Frontend | `web/static/index.html`, `css/war_room.css`, `vendor/lightweight-charts.standalone.production.js`, `js/layer_registry.js`, `js/primitives/{gex_profile,bands_vwap}.js`, `js/components/{strike_ladder,flow_tape,event_log}.js`, `js/app.js` | Dark 3-column SPX War Room, dual Y-axis `C净/P净` + `NET` bottom pane, per-indicator On/Off `LayerRegistry`, multi-TF/window switchers |
| Tests | `tests/collector/`, `tests/core/`, `tests/web/` | Independent TDD unit + integration suites including real `2026-12-04` Parquet verification |

---

### Task 1: Mac Dev Dependencies, Collector v0.5 Config, Pagination Fix & SPX `chain_snapshot` Page-1 Poller

**Files:**
- Create: `requirements-mac.txt`
- Modify: `.env.example`, `collector/config.py`, `collector/yhs_rest.py`, `collector/intraday_poller.py`
- Test: `tests/collector/test_poller_v05.py`

**Interfaces:**
- Consumes: existing `collector/config.py:CollectorConfig`, `collector/yhs_rest.py:YhsRestClient`, `collector/intraday_poller.py:IntradayPoller`
- Produces:
  - `CollectorConfig` fields: `spx_chain_poll_interval_sec: int = 60`, `spx_chain_source: str = "chain_snapshot"`, `spx_chain_page_limit: int = 200`, `relay_queue_size: int = 4000`, `relay_bootstrap_enabled: bool = True`
  - `YhsRestClient.get_chain_snapshot(ticker: str, expiration: str, *, limit: int = 200, max_pages: int = 1) -> dict[str, Any]` and `YhsRestClient.get_darkpool_levels(ticker: str) -> dict[str, Any]` (`GET /v1/darkpool/volume-price-levels/{ticker}`)
  - `IntradayPoller.poll_spx_gex_once() -> None` (also polls `SPY` dark pool levels -> `rest_darkpool_levels.jsonl` & Relay `"darkpool_levels"`) and `IntradayPoller.poll_spx_chain_once() -> None` (publishing channel `"chain_snapshot"` and writing `rest_chain_snapshot.jsonl`)

- [ ] **Step 1: Create `requirements-mac.txt` and install Mac dev/runtime dependencies into `.venv`**

Create `requirements-mac.txt` containing `-r requirements.txt`, `fastapi>=0.115.0,<1.0.0`, `uvicorn[standard]>=0.32.0,<1.0.0`, `pytest>=8.3.0,<10.0.0`, `pytest-asyncio>=0.24.0,<1.0.0`.
Run: `.venv/bin/pip install -r requirements-mac.txt`
Expected: Exit code 0; `.venv/bin/pytest --version` prints `pytest 8.x` or `9.x`.

- [ ] **Step 2: Write failing tests in `tests/collector/test_poller_v05.py`**

```python
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock
import pytest

from collector.config import load_config
from collector.intraday_poller import IntradayPoller
from collector.yhs_rest import RestResult, YhsRestClient


def test_config_v05_defaults(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    for k in ("SPX_CHAIN_POLL_INTERVAL_SEC", "SPX_CHAIN_SOURCE", "SPX_CHAIN_PAGE_LIMIT", "RELAY_QUEUE_SIZE", "RELAY_BOOTSTRAP_ENABLED"):
        monkeypatch.delenv(k, raising=False)
    cfg = load_config(env_file)
    assert cfg.spx_chain_poll_interval_sec == 60
    assert cfg.spx_chain_source == "chain_snapshot"
    assert cfg.spx_chain_page_limit == 200
    assert cfg.relay_queue_size == 4000
    assert cfg.relay_bootstrap_enabled is True


@pytest.mark.asyncio
async def test_pagination_reads_meta_next_cursor(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(side_effect=[
        RestResult(data={"data": {"contracts": [{"right": "C"}]}, "_meta": {"next_cursor": "c2"}}),
        RestResult(data={"data": {"contracts": [{"right": "P"}]}, "_meta": {"next_cursor": None}}),
    ])
    res = await client.get_chain_greeks("SPX", "2026-12-07")
    assert [c["right"] for c in res["contracts"]] == ["C", "P"]
    assert client.request_json.await_count == 2


@pytest.mark.asyncio
async def test_chain_snapshot_stops_at_max_pages_one(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(return_value=RestResult(
        data={"data": {"ticker": "SPX", "contracts": [{"right": "C", "open_interest": 500}]}, "_meta": {"next_cursor": "more"}}
    ))
    snap = await client.get_chain_snapshot("SPX", "2026-12-07", limit=200, max_pages=1)
    assert snap["returned_contracts"] == 1
    assert client.request_json.await_count == 1
    assert client.request_json.call_args.args[1] == "/v1/options/chain-snapshot/SPX"


@pytest.mark.asyncio
async def test_poller_spx_chain_writes_and_publishes_snapshot(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\n", encoding="utf-8")
    cfg = load_config(env_file)
    rest = AsyncMock()
    rest.get_chain_snapshot.return_value = {"ticker": "SPX", "contracts": [{"strike_usd": 7300, "open_interest": 100}]}
    relay = AsyncMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))
    published: list = []
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_spx_chain_once()
    finally:
        poller.close()
    assert len(published) == 1
    assert published[0][0][0] == "chain_snapshot"
    assert list((tmp_path / "raw").rglob("rest_chain_snapshot.jsonl"))
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_poller_v05.py -v`
Expected: FAIL (`AttributeError` on new `CollectorConfig` fields / `get_chain_snapshot` / `poll_spx_chain_once`).

- [ ] **Step 4: Implement v0.5 config, `_meta.next_cursor` fix, `get_chain_snapshot`, and split SPX polling loops**

- Update `.env.example`: document `SPX_CHAIN_POLL_INTERVAL_SEC=60`, `SPX_CHAIN_SOURCE=chain_snapshot`, `SPX_CHAIN_PAGE_LIMIT=200`, `RELAY_QUEUE_SIZE=4000`, `RELAY_BOOTSTRAP_ENABLED=true`, and add `DIA,IWM` to default `STOCK_TICKERS`.
- Update `collector/config.py`: add the 5 fields to `CollectorConfig` and `load_config()` (default `RELAY_QUEUE_SIZE=4000`, `SPX_CHAIN_POLL_INTERVAL_SEC=60`, `SPX_CHAIN_SOURCE="chain_snapshot"`, `SPX_CHAIN_PAGE_LIMIT=200`, `RELAY_BOOTSTRAP_ENABLED=True`). Keep `DEFAULT_STOCK_TICKERS` backward-compatible or update to include `DIA, IWM` if `STOCK_TICKERS` env is absent.
- Update `collector/yhs_rest.py`: extract `_extract_next_cursor(payload: dict[str, Any], data: dict[str, Any]) -> str | None` checking `payload.get("_meta", {}).get("next_cursor") or payload.get("next_cursor") or data.get("next_cursor")`; use it in `get_chain_greeks` and `get_stock_bars`; implement `get_chain_snapshot(self, ticker: str, expiration: str, *, limit: int = 200, max_pages: int = 1) -> dict[str, Any]` against `/v1/options/chain-snapshot/{ticker}`.
- Update `collector/intraday_poller.py`: add `self._snapshot_writer = JsonlAppender(config.data_dir, "rest_chain_snapshot", flush_every=1)`; split SPX polling into `poll_spx_gex_once()` (300s loop: dealer_gex + dealer_heatmap) and `poll_spx_chain_once()` (60s loop: `chain_snapshot` Page 1 when `spx_chain_source == "chain_snapshot"`, else legacy `chain_greeks`). Preserve `poll_spx_once()` as a convenience wrapper calling both for backward compatibility with tests/CLI.

- [ ] **Step 5: Run tests to verify pass**

Run: `.venv/bin/pytest tests/collector/test_poller_v05.py -v`
Expected: 4/4 PASSED.

- [ ] **Step 6: Commit Task 1**

```bash
git add requirements-mac.txt .env.example collector/config.py collector/yhs_rest.py collector/intraday_poller.py tests/collector/test_poller_v05.py
git commit -m "feat(collector): fix _meta.next_cursor pagination and add 60s SPX chain_snapshot polling

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: collector
YHS-Intent: Fix Nightwatch cursor pagination bug and switch SPX intraday chain polling to 60s ATM-first chain_snapshot Page 1"
```

---

### Task 2: `ThinRelayHub` Pre-Filter, Monotonic `seq`, Async `/today`, `<2MB` `RelayBootstrapCache` & `option-quotes` Spike

**Files:**
- Create: `collector/bootstrap_cache.py`, `tools/spike_option_quotes.py`
- Modify: `collector/relay.py`
- Test: `tests/collector/test_relay_bootstrap.py`

**Interfaces:**
- Consumes: `collector/config.py:CollectorConfig`
- Produces:
  - `collector/bootstrap_cache.py`: `RelayBootstrapCache(max_lru: int = 10_000, active_export_sec: float = 30.0)` with `.ingest(channel: str, ticker: str, data: dict[str, Any], ts_utc: str, seq: int) -> None` and `.export_bootstrap(ticker: str) -> dict[str, Any]`
  - `collector/relay.py`: WS envelope adds `"seq": int`; HTTP endpoints add `GET /bootstrap/{ticker}` returning `{session_date, ticker, last_seq, ts_utc, bars_1m, vwap_state, spx_vwap_1m, flow_vwap_1m, atm_iv_1m, dealer_gex_history, latest_heatmap, latest_chain_snapshot, flow_ladder_0dte, flow_minute_buckets, delta_thrust_session, delta_thrust_15m, recent_whales, active_aggregate_ids}`; async `_process_request` with `/today/{stream}?ticker=SPX&tail=N` running file I/O in `asyncio.to_thread`
  - `tools/spike_option_quotes.py`: CLI probe (`--count 60 --duration 30`)

- [ ] **Step 1: Write failing tests in `tests/collector/test_relay_bootstrap.py`**

```python
import asyncio
import json
from pathlib import Path
from unittest.mock import patch
import pytest

from collector.bootstrap_cache import RelayBootstrapCache
from collector.config import load_config
from collector.relay import ThinRelayHub


def test_bootstrap_cache_lru_incremental_dedup_and_30s_active_export() -> None:
    cache = RelayBootstrapCache(max_lru=100, active_export_sec=30.0)
    # Seed chain delta lookup for 7300C
    cache.ingest("chain_snapshot", "SPX", {
        "ticker": "SPX", "expiration": "2026-12-07",
        "data": {"underlying_price_usd": 7300.0, "contracts": [
            {"strike_usd": 7300.0, "right": "C", "delta": 0.50, "implied_vol_pct": 0.25}
        ]},
    }, "2026-12-07T15:00:00.000Z", seq=1)
    # Initial flow aggregate_id: 10 contracts, $10,000
    cache.ingest("flow", "SPX", {
        "aggregate_id": "agg-1", "kind": "order", "min_dte": 0, "right": "C",
        "side": "at_ask", "min_strike_usd": 7300.0, "max_strike_usd": 7300.0,
        "contracts": 10, "premium_usd": 10000, "underlying_price_usd": 7300.0,
        "occurred_at": "2026-12-07T15:00:10.000Z",
    }, "2026-12-07T15:00:10.200Z", seq=2)
    # Follow-up update on SAME aggregate_id: cumulative 15 contracts, $16,000 (delta = +5, +$6,000)
    cache.ingest("flow", "SPX", {
        "aggregate_id": "agg-1", "kind": "order", "min_dte": 0, "right": "C",
        "side": "at_ask", "min_strike_usd": 7300.0, "max_strike_usd": 7300.0,
        "contracts": 15, "premium_usd": 16000, "underlying_price_usd": 7300.0,
        "occurred_at": "2026-12-07T15:00:12.000Z",
    }, "2026-12-07T15:00:12.200Z", seq=3)
    # Stale old aggregate_id >30s earlier should NOT be exported in active_aggregate_ids
    cache.ingest("flow", "SPX", {
        "aggregate_id": "agg-2", "kind": "order", "min_dte": 0, "right": "P",
        "side": "at_bid", "min_strike_usd": 7295.0, "max_strike_usd": 7295.0,
        "contracts": 5, "premium_usd": 5000, "underlying_price_usd": 7300.0,
        "occurred_at": "2026-12-07T15:01:00.000Z",
    }, "2026-12-07T15:01:00.200Z", seq=4)

    boot = cache.export_bootstrap("SPX")
    assert boot["last_seq"] == 4
    row_7300 = boot["flow_ladder_0dte"]["7300.0"]
    assert row_7300["call_contracts"] == 15
    assert row_7300["call_prem_usd"] == 16000.0
    assert "agg-2" in boot["active_aggregate_ids"]
    assert "agg-1" not in boot["active_aggregate_ids"]
    assert len(boot["flow_minute_buckets"]) >= 2


def test_relay_skips_json_dumps_when_no_client_matches_ticker(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    hub = ThinRelayHub(load_config(env_file))
    # Add a subscriber listening ONLY to SPX
    from collector.relay import _ClientSub
    hub._clients[1] = _ClientSub(queue=asyncio.Queue(maxsize=10), channels=frozenset(), tickers=frozenset({"SPX"}))
    with patch("collector.relay.json.dumps", wraps=json.dumps) as spy_dumps:
        hub.publish("flow", {"ticker": "AAPL", "premium_usd": 500}, ticker="AAPL")
        assert spy_dumps.call_count == 0
        hub.publish("flow", {"ticker": "SPX", "premium_usd": 500}, ticker="SPX")
        assert spy_dumps.call_count == 1
    msg = json.loads(hub._clients[1].queue.get_nowait())
    assert msg["seq"] == 2
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_relay_bootstrap.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'collector.bootstrap_cache'`).

- [ ] **Step 3: Implement `collector/bootstrap_cache.py`, upgrade `collector/relay.py`, and add `tools/spike_option_quotes.py`**

- Implement `collector/bootstrap_cache.py`:
  - `RelayBootstrapCache` auto-resets on ET date rollover (`today_et_str()`).
  - Pure O(1) updates: 1m OHLC bars per ticker (`maxlen=480`), per-ticker RTH stock VWAP (`09:30 <= t_et < 16:00` + rolling 60-trade median `±0.5%` outlier filter), `SPY` VWAP × `EMA(SPX/SPY, alpha=0.05)` -> 1m `spx_vwap_1m`, `flow_vwap_1m`, `atm_iv_1m`, `dealer_gex_history` (cap 120), `latest_heatmap`, `latest_chain_snapshot` + `(strike, right) -> delta` lookup table, SPX 0DTE `flow_ladder_0dte` + `flow_minute_buckets` (`call_buy, call_sell, put_buy, put_sell`) + `delta_thrust_session` + `delta_thrust_15m` (15-min rolling buckets) + `recent_whales` (`deque(maxlen=200)`, `>= 25_000` or `has_sweep and >= 10_000`), deduplicated via `OrderedDict` LRU (`max_lru=10_000`); `export_bootstrap(ticker)` exports only `active_aggregate_ids` updated within `active_export_sec=30.0`.
- Update `collector/relay.py`:
  - Add `self._seq: int = 0`, increment on every `publish()`, include `"seq": seq` in every envelope.
  - Add `"chain_snapshot"` and `"darkpool_levels"` to `SNAPSHOT_CHANNELS`, and `"rest_chain_snapshot"`, `"rest_darkpool_levels"` to `ALLOWED_TODAY_STREAMS`.
  - Feed `self._bootstrap.ingest(...)` when `config.relay_bootstrap_enabled` is True.
  - Compute `matching_subs` BEFORE calling `json.dumps()`; return immediately if empty.
  - Convert `_process_request` to `async def _process_request`; handle `GET /bootstrap/{ticker}` (or `GET /bootstrap` defaulting to `SPX`); run `/today/{stream}` file scanning inside `asyncio.to_thread` with optional `?ticker=...` substring/JSON filter.
- Create `tools/spike_option_quotes.py`: standalone CLI reading `.env`, fetching stream token, computing `N` (`--count 60`) nearest ATM `SPXW` 0DTE OCC symbols (no `O:` prefix), subscribing to `option-quotes` for `--duration 30` seconds, printing server ack/error, active contract count, message rate, and 2 sample payloads; warns in docstring/banner not to run while Dell WS collector is active.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/collector/ -v`
Expected: All collector tests PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add collector/bootstrap_cache.py collector/relay.py tools/spike_option_quotes.py tests/collector/test_relay_bootstrap.py
git commit -m "feat(relay): add pre-filtered publish, monotonic seq, async /today, <2MB bootstrap cache and option-quotes probe

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: relay
YHS-Intent: Eliminate event-loop blocking and wasted JSON serialization on Dell, add <2MB /bootstrap/{ticker} cutover and option-quotes WS probe"
```

---

### Task 3: `core/engine/` Canonical Schemas, Causal Clock, Flow Differ & DuckDB Session Quality Checker

**Files:**
- Create: `core/__init__.py`, `core/engine/__init__.py`, `core/engine/schemas.py`, `core/engine/clock.py`, `core/engine/dedup.py`, `core/engine/quality.py`
- Test: `tests/core/test_engine_primitives.py`

**Interfaces:**
- Consumes: Python stdlib + `duckdb`
- Produces:
  - `core/engine/schemas.py`: frozen/mutable `snake_case` dataclasses (`EventEnvelope`, `OhlcBar`, `OptionContract`, `ChainGeneration`, `DealerGexNode`, `DealerGexSnapshot`, `DealerHeatmapCell`, `DealerHeatmapSnapshot`, `GexStructureState`, `StrikeLadderRow`, `FlowMinuteBucket`, `WhalePrint`, `SignalEvent`, `SessionQualityReport`) + `to_dict()` serialization helper + `parse_utc_ts(val) -> datetime`
  - `core/engine/clock.py`: `CausalClock` (`.advance(ts_utc: datetime)`, `.now_utc() -> datetime`, `.now_et() -> datetime`, `.seconds_to_rth_close() -> float`, `.is_rth() -> bool`)
  - `core/engine/dedup.py`: `FlowAggregateDiffer(max_size: int = 10_000)` with `.diff(aggregate_id: str, contracts: int, premium_usd: float, ts_epoch: float) -> tuple[int, float]` and `.hydrate(active_entries: dict[str, list[Any]]) -> None`
  - `core/engine/quality.py`: `SessionQualityChecker(archive_root: Path)` with `.list_sessions() -> list[SessionQualityReport]` and `.inspect_session(session_date: str, ticker: str = "SPX") -> SessionQualityReport`

- [ ] **Step 1: Write failing tests in `tests/core/test_engine_primitives.py`**

```python
from datetime import datetime, timezone
from pathlib import Path
import pytest

from core.engine.clock import CausalClock
from core.engine.dedup import FlowAggregateDiffer
from core.engine.quality import SessionQualityChecker
from core.engine.schemas import parse_utc_ts


def test_causal_clock_et_conversion_and_rth_remaining() -> None:
    clock = CausalClock()
    # 2026-12-04 15:20:00 UTC == 10:20:00 EST (5h 40m = 20400s to 16:00 ET)
    clock.advance(parse_utc_ts("2026-12-04T15:20:00Z"))
    assert clock.is_rth() is True
    assert clock.seconds_to_rth_close() == pytest.approx(20400.0, abs=1.0)
    # Post-close 21:05:00 UTC == 16:05:00 EST
    clock.advance(parse_utc_ts("2026-12-04T21:05:00Z"))
    assert clock.is_rth() is False
    assert clock.seconds_to_rth_close() == 0.0


def test_flow_aggregate_differ_hydration_and_idempotency() -> None:
    differ = FlowAggregateDiffer(max_size=100)
    differ.hydrate({"agg-live": [10, 10000.0, 1700000000.0]})
    # Follow-up fill after cutover only yields delta
    dc, dp = differ.diff("agg-live", 14, 15000.0, 1700000002.0)
    assert (dc, dp) == (4, 5000.0)
    # Identical duplicate frame yields (0, 0.0)
    assert differ.diff("agg-live", 14, 15000.0, 1700000003.0) == (0, 0.0)


def test_session_quality_checker_on_real_archive() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")
    checker = SessionQualityChecker(archive)
    reports = checker.list_sessions()
    assert any(r.session_date == "2026-12-04" for r in reports)
    rep = checker.inspect_session("2026-12-04", ticker="SPX")
    assert rep.gex_snapshot_count >= 60
    assert rep.bars_1m_count == 391
    assert rep.is_complete_rth is False  # WS started at 10:19:56 ET on 2026-12-04
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/core/test_engine_primitives.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'core'`).

- [ ] **Step 3: Implement `core/engine/schemas.py`, `clock.py`, `dedup.py`, and `quality.py`**

- `schemas.py`: pure dataclasses + `parse_utc_ts` accepting ISO strings, `datetime` (naive treated as UTC per DuckDB Parquet output), or epoch seconds; `to_dict()` converting datetimes to ISO UTC and dates to `YYYY-MM-DD`.
- `clock.py`: uses `ZoneInfo("America/New_York")` exclusively; RTH `09:30:00 <= t < 16:00:00`.
- `dedup.py`: `OrderedDict[str, tuple[int, float, float]]` capped at `max_size`, monotonic clamp `max(0, new - prev)`.
- `quality.py`: uses a single DuckDB connection (`memory_limit='8GB'`, `preserve_insertion_order=false`), inspects `ws_index_price`, `rest_bars_1m`, and `rest_dealer_gex` for coverage start/end ET, `max_gap_sec` via `LAG(as_of)`, and `is_complete_rth` (`start <= 09:35 ET`, `end >= 15:55 ET`, `max_gap_sec <= 120`).

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_engine_primitives.py -v`
Expected: 3/3 PASSED (including real `2026-12-04` Parquet check).

- [ ] **Step 5: Commit Task 3**

```bash
git add core/__init__.py core/engine/__init__.py core/engine/schemas.py core/engine/clock.py core/engine/dedup.py core/engine/quality.py tests/core/test_engine_primitives.py
git commit -m "feat(core): add Layer-0 schemas, causal clock, flow LRU differ and DuckDB session quality checker

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: core
YHS-Intent: Establish zero-coupling Layer-0 contracts, causal clock, aggregate_id deduplication and Parquet session quality checks"
```

---

### Task 4: `core/market_bars/` Parameterized Multi-TF Bar Aggregator & Dual SPX VWAP

**Files:**
- Create: `core/market_bars/__init__.py`, `core/market_bars/aggregator.py`, `core/market_bars/vwap.py`
- Test: `tests/core/test_market_bars.py`

**Interfaces:**
- Consumes: `core/engine/schemas.py` (`OhlcBar`, `parse_utc_ts`)
- Produces:
  - `core/market_bars/aggregator.py`:
    - `MultiTfBarAggregator()` with `.seed_bars_1m(ticker: str, bars: list[OhlcBar]) -> None`, `.on_tick(ticker: str, ts_utc: datetime, price: float, size: int = 0) -> OhlcBar`, `.get_bars(ticker: str, interval_min: int = 1) -> list[OhlcBar]`, `.current_bar_end_utc(ticker: str, interval_min: int) -> datetime | None`
    - `resample_bars(bars_1m: list[OhlcBar], interval_min: int) -> list[OhlcBar]` (supports ANY positive integer `interval_min`: `1, 2, 3, 5, 10, 15, 30, 60...` aligned to `09:30 ET`)
  - `core/market_bars/vwap.py`:
    - `SpxVwapCalculator(outlier_band_pct: float = 0.005, ratio_alpha: float = 0.05)` with `.hydrate(vwap_state: dict, spx_vwap_1m: list, flow_vwap_1m: list) -> None`, `.on_index_tick(ticker: str, ts_utc: datetime, price: float) -> None`, `.on_stock_trade(ticker: str, ts_utc: datetime, price: float, size: int) -> bool`, `.on_spx_0dte_flow(ts_utc: datetime, underlying_price: float, delta_premium_usd: float) -> None`, `.get_vwap_series(ticker: str) -> list[dict[str, Any]]`, `.get_flow_vwap_series() -> list[dict[str, Any]]`, `.latest_spx_vwap() -> float | None`

- [ ] **Step 1: Write failing tests in `tests/core/test_market_bars.py`**

```python
from datetime import datetime, timedelta, timezone
import pytest

from core.engine.schemas import OhlcBar, parse_utc_ts
from core.market_bars.aggregator import MultiTfBarAggregator, resample_bars
from core.market_bars.vwap import SpxVwapCalculator


def test_resample_bars_rth_aligned_for_arbitrary_intervals() -> None:
    # 10 consecutive 1m bars starting 09:30 ET (14:30 UTC in Dec EST)
    start = parse_utc_ts("2026-12-04T14:30:00Z")
    bars_1m = [
        OhlcBar(
            bar_start_utc=start + timedelta(minutes=i),
            bar_end_utc=start + timedelta(minutes=i + 1),
            open=7300.0 + i, high=7302.0 + i, low=7299.0 + i, close=7301.0 + i, volume=100,
        )
        for i in range(10)
    ]
    b3 = resample_bars(bars_1m, 3)
    assert len(b3) == 4  # 09:30, 09:33, 09:36, 09:39
    assert b3[0].open == 7300.0 and b3[0].close == 7303.0 and b3[0].high == 7304.0 and b3[0].volume == 300
    assert [int(b.bar_start_utc.timestamp()) for b in b3] == sorted({int(b.bar_start_utc.timestamp()) for b in b3})

    b10 = resample_bars(bars_1m, 10)
    assert len(b10) == 1
    assert b10[0].open == 7300.0 and b10[0].close == 7310.0 and b10[0].volume == 1000


def test_spx_synthetic_vwap_rejects_off_market_and_post_close_spikes() -> None:
    calc = SpxVwapCalculator()
    t0 = parse_utc_ts("2026-12-04T15:20:00Z")  # 10:20 ET (RTH)
    calc.on_index_tick("SPX", t0, 7300.0)
    for i in range(10):
        assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=i), 730.0, 100) is True
    # Inject 2026-12-04 real spike outlier (739.297 = +1.27% off median!)
    assert calc.on_stock_trade("SPY", t0 + timedelta(seconds=11), 739.297, 50000) is False
    # Inject post-close print at 16:05 ET (21:05 UTC)
    assert calc.on_stock_trade("SPY", parse_utc_ts("2026-12-04T21:05:00Z"), 731.0, 50000) is False
    assert calc.latest_spx_vwap() == pytest.approx(7300.0, abs=0.5)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/core/test_market_bars.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/market_bars/aggregator.py` and `core/market_bars/vwap.py`**

- `aggregator.py`: store 1m bars in sorted per-minute dict keyed by UTC minute epoch (guarantees strict ascending order & zero duplicate timestamps even when stitching `rest_bars_1m` warmup + live ticks!); `resample_bars(bars_1m, interval_min)` buckets each 1m bar relative to `09:30 ET` of its ET session date (`bucket_idx = floor((et_minutes - 570) / interval_min)` for RTH, anchored consistently for pre/post-market).
- `vwap.py`: maintain per-ticker rolling 60-trade median (`deque(maxlen=60)`) and reject trades outside RTH (`09:30 <= t_et < 16:00`) or `abs(price - med) / med > outlier_band_pct`; compute per-equity native VWAP (`sum_pv / sum_v`) and `SPX` synthetic VWAP (`spy_vwap * ratio_ema`), recording 1 point per UTC minute for strictly ascending chart series; also maintain `0DTE Flow-VWAP` (`premium >= 1000`).

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_market_bars.py -v`
Expected: 2/2 PASSED.

- [ ] **Step 5: Commit Task 4**

```bash
git add core/market_bars/__init__.py core/market_bars/aggregator.py core/market_bars/vwap.py tests/core/test_market_bars.py
git commit -m "feat(core): add parameterized multi-TF RTH bar aggregator and outlier-guarded SPX synthetic VWAP

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: core
YHS-Intent: Implement arbitrary N-minute bar resampling and SPY-basis synthetic SPX VWAP + 0DTE Flow-VWAP"
```

---

### Task 5: `core/options_math/` Pure Analytical ACT/365 BSM, GEX Fusion, Wall Anti-Collapse, Structural Shift & Dual `±1σ`

**Files:**
- Create: `core/options_math/__init__.py`, `core/options_math/bsm.py`, `core/options_math/gex.py`, `core/options_math/expected_move.py`
- Test: `tests/core/test_options_math.py`

**Interfaces:**
- Consumes: `core/engine/schemas.py` (`OptionContract`, `ChainGeneration`, `DealerGexSnapshot`, `DealerHeatmapSnapshot`, `GexStructureState`, `SignalEvent`)
- Produces:
  - `core/options_math/bsm.py`:
    - `tau_years_act365(seconds_to_close: float) -> float` (floor `15.0 / (365 * 86400)`)
    - `bsm_greeks(spot: float, strike: float, tau_years: float, sigma: float, right: str, r: float = 0.0) -> dict[str, float]` returning `{price, delta, gamma, vega, theta, vanna, charm_per_year, speed, zomma}`
    - `solve_forward_iv(forward: float, strike: float, tau_years: float, mid_price: float, right: str) -> float | None` (8-step guarded Newton-Raphson, `sigma in [0.01, 5.0]`)
    - `estimate_forward_and_atm_iv(chain: ChainGeneration, tau_years: float) -> tuple[float | None, float | None, bool]` (Parity $F$ with `>max(25, spot*0.01)` unsynced guard + Call-only legacy `F = spot` fallback)
  - `core/options_math/gex.py`:
    - `GexFusionEngine()` with `.on_dealer_gex(snap: DealerGexSnapshot) -> tuple[GexStructureState, list[SignalEvent]]`, `.on_dealer_heatmap(snap: DealerHeatmapSnapshot) -> GexStructureState | None`, `.on_chain(chain: ChainGeneration, tau_years: float) -> GexStructureState | None`, `.latest(ticker: str) -> GexStructureState | None`
  - `core/options_math/expected_move.py`:
    - `ExpectedMoveTracker()` with `.on_iv(ts_utc: datetime, spot: float, atm_iv: float, open_0930: float | None, seconds_to_close: float) -> dict[str, float]`, `.get_series() -> list[dict[str, Any]]` (outputs ACT/365 consistent `cone_up`, `cone_down`, `session_up`, `session_down`, `atm_iv`)

- [ ] **Step 1: Write failing tests in `tests/core/test_options_math.py`**

```python
from datetime import date, datetime, timezone
import math
import pytest

from core.engine.schemas import (
    ChainGeneration, DealerGexNode, DealerGexSnapshot,
    DealerHeatmapCell, DealerHeatmapSnapshot, OptionContract, parse_utc_ts,
)
from core.options_math.bsm import bsm_greeks, estimate_forward_and_atm_iv, solve_forward_iv, tau_years_act365
from core.options_math.expected_move import ExpectedMoveTracker
from core.options_math.gex import GexFusionEngine


def test_bsm_matches_real_2026_12_04_spx_0dte_call_and_higher_order_greeks() -> None:
    # Real 2026-12-04 10:19:54 ET (5.67h = 20406s left): spot=7330.04, K=7330 C, mid=22.15, iv=0.2960
    tau = tau_years_act365(20406.0)
    g = bsm_greeks(7330.04, 7330.0, tau, 0.2960, "C")
    assert g["price"] == pytest.approx(22.15, abs=0.35)
    assert 0.49 <= g["delta"] <= 0.53
    assert g["gamma"] > 0 and g["vega"] > 0
    for key in ("vanna", "charm_per_year", "speed", "zomma"):
        assert math.isfinite(g[key])
    solved = solve_forward_iv(7330.04, 7330.0, tau, 22.15, "C")
    assert solved is not None and solved == pytest.approx(0.2960, abs=0.005)


def test_call_only_legacy_chain_falls_back_to_spot_for_atm_iv() -> None:
    tau = tau_years_act365(20406.0)
    chain = ChainGeneration(
        ticker="SPX", expiration=date(2026, 12, 4), as_of_utc=parse_utc_ts("2026-12-04T15:19:54Z"),
        spot_usd=7330.04, contracts=[
            OptionContract("SPXW261204C07330000", 7330.0, "C", 22.1, 22.2, None, 0.2960),
            OptionContract("SPXW261204C07335000", 7335.0, "C", 19.4, 19.6, None, 0.2928),
        ],
    )
    fwd, atm_iv, synced = estimate_forward_and_atm_iv(chain, tau)
    assert synced is True and fwd == pytest.approx(7330.04)
    assert atm_iv is not None and atm_iv == pytest.approx(0.295, abs=0.01)


def test_wall_anti_collapse_repairs_real_2026_12_04_collapsed_walls_and_detects_shift() -> None:
    eng = GexFusionEngine()
    hm = DealerHeatmapSnapshot(
        ticker="SPX", generated_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7322.05, expirations=[date(2026, 12, 4)], cells=[
            DealerHeatmapCell(7350.0, date(2026, 12, 4), +330_000_000.0),
            DealerHeatmapCell(7330.0, date(2026, 12, 4), +180_000_000.0),
            DealerHeatmapCell(7310.0, date(2026, 12, 4), -210_000_000.0),
            DealerHeatmapCell(7275.0, date(2026, 12, 4), +750_000_000.0),
        ],
    )
    eng.on_dealer_heatmap(hm)
    # Real 2026-12-04 collapsed walls: both call_wall and put_wall == 7350 > spot 7322.05!
    gex1 = DealerGexSnapshot(
        ticker="SPX", snapshot_at_utc=parse_utc_ts("2026-12-04T15:15:00Z"),
        spot_usd=7322.05, total_gex_usd=27_697_777.0, king_strike_usd=7330.0,
        gamma_flip_usd=7325.53, call_wall_strike_usd=7350.0, put_wall_strike_usd=7350.0,
        strikes=[DealerGexNode(7330.0, 2_781_353.0, "king", 2, 1.0)],
    )
    state1, events1 = eng.on_dealer_gex(gex1)
    assert state1.walls_repaired is True
    assert state1.call_wall == 7350.0
    assert state1.put_wall == 7310.0  # largest negative GEX below spot!
    assert state1.king_strike == 7330.0

    # Shift call_wall 7350 -> 7380 and flip across spot -> must emit STRUCTURAL_SHIFT
    gex2 = DealerGexSnapshot(
        ticker="SPX", snapshot_at_utc=parse_utc_ts("2026-12-04T15:20:00Z"),
        spot_usd=7320.0, total_gex_usd=-5_000_000.0, king_strike_usd=7330.0,
        gamma_flip_usd=7335.0, call_wall_strike_usd=7380.0, put_wall_strike_usd=7310.0,
        strikes=[DealerGexNode(7330.0, 2_500_000.0, "king", 1, 1.0)],
    )
    state2, events2 = eng.on_dealer_gex(gex2)
    assert any(e.event_type == "STRUCTURAL_SHIFT" for e in events2)


def test_expected_move_cone_equals_session_at_0930_open() -> None:
    em = ExpectedMoveTracker()
    pt = em.on_iv(parse_utc_ts("2026-12-04T14:30:00Z"), spot=7330.0, atm_iv=0.296, open_0930=7330.0, seconds_to_close=23400.0)
    assert pt["cone_up"] == pytest.approx(pt["session_up"], abs=1e-6)
    assert pt["cone_down"] == pytest.approx(pt["session_down"], abs=1e-6)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/core/test_options_math.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/options_math/bsm.py`, `gex.py`, and `expected_move.py`**

- `bsm.py`: pure Python `math` stdlib (`erf`, `exp`, `log`, `sqrt`, `pi`) analytical BSM (zero `scipy`/`numpy` overhead); implements exact closed-form 1st/2nd/3rd-order partials (`price, delta, gamma, vega, theta, vanna, charm_per_year, speed, zomma`), 8-step guarded Newton-Raphson `solve_forward_iv`, and `estimate_forward_and_atm_iv` with `|F - spot| > max(25, spot*0.01)` unsynced guard + Call-only `F = spot` fallback.
- `gex.py`: maintains separate unit-safe `dealer_profile` (from `dealer_heatmap` 0DTE + `dealer_gex` top-5 tags) and `standard_oi_profile` (from `ChainGeneration` when `open_interest` present: `(+call_oi * gamma_c - put_oi * gamma_p) * 100 * spot**2 * 0.01`); detects sign divergence (`divergent_strikes: list[float]`) between the two profiles; applies Wall Anti-Collapse Guard (`dealer_heatmap` 0DTE first, `standard_oi_profile` second; `put_wall` picks largest negative GEX `<= spot`, fallback largest positive `<= spot`; repaired `gamma_flip` picks nearest-to-spot sign-crossing linear interpolation); emits `STRUCTURAL_SHIFT` `SignalEvent` on `>= 5pt` wall/king jumps or flip sign crossing on `dealer_gex` updates.
- `expected_move.py`: computes `cone_up/down = spot ± spot * atm_iv * sqrt(tau_years_act365(sec_to_close))` and `session_up/down = anchor ± anchor * atm_iv * sqrt(6.5 / 8760.0)` and stores 1 point per minute.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_options_math.py -v`
Expected: 4/4 PASSED.

- [ ] **Step 5: Commit Task 5**

```bash
git add core/options_math/__init__.py core/options_math/bsm.py core/options_math/gex.py core/options_math/expected_move.py tests/core/test_options_math.py
git commit -m "feat(core): add ACT/365 analytical BSM, GEX fusion with wall anti-collapse, structural shift and dual +-1sigma

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: core
YHS-Intent: Implement pure analytical 1/2/3-order BSM, Dealer/Standard GEX fusion with anti-collapse guard, and consistent ACT/365 expected move bands"
```

---

### Task 6: `core/flow_pulse/` Parameterized `C净 / P净` Rolling Curves, `NET ASK-BUY BIAS`, 0DTE Ladder, Net Delta Thrust & Whale Tape

**Files:**
- Create: `core/flow_pulse/__init__.py`, `core/flow_pulse/ladder.py`
- Test: `tests/core/test_flow_ladder.py`

**Interfaces:**
- Consumes: `core/engine/schemas.py` (`StrikeLadderRow`, `FlowMinuteBucket`, `WhalePrint`), `core/engine/dedup.py` (`FlowAggregateDiffer`), optional `delta_provider: Callable[[float, str, float], float]` injected by Layer-2 orchestrator (keeping zero sibling import of `core/options_math`!)
- Produces:
  - `core/flow_pulse/ladder.py`:
    - `ACTIVE_BUY_SIDES = frozenset({"at_ask", "above_ask", "above_mid"})`
    - `ACTIVE_SELL_SIDES = frozenset({"at_bid", "below_bid", "below_mid"})`
    - `SpxFlowLadderEngine(whale_min_usd: float = 25_000.0, sweep_min_usd: float = 10_000.0, max_whales: int = 200)` with:
      - `.hydrate(boot_payload: dict[str, Any]) -> None`
      - `.on_flow(record: dict[str, Any], delta_lookup: Callable[[float, str, float], float] | None = None) -> WhalePrint | None`
      - `.get_cp_net_series(window_min: int | None = 10) -> dict[str, Any]` (returns `{window_min, series: [{time, c_net, p_net, diff, net_bias, bar_net}], latest: {c_net, p_net, diff, net_bias}}`, supporting ANY `window_min` such as `1, 2, 3, 5, 10, 15, 30` or `None` for full-day)
      - `.get_strike_ladder(spot: float | None = None, window_strikes: int = 24) -> dict[str, Any]`
      - `.get_delta_thrust_profile(window_min: int | None = None) -> dict[float, float]` (`None` = full session from 09:30, or rolling `5 / 15 / 30` minutes)
      - `.get_whales(filter_mode: str = "all") -> list[WhalePrint]` (`"all" | "sweep" | "large50k" | "0dte" | "package"`)

- [ ] **Step 1: Write failing tests in `tests/core/test_flow_ladder.py`**

```python
import pytest
from core.flow_pulse.ladder import SpxFlowLadderEngine


def test_cp_net_rolling_windows_net_ask_buy_bias_and_mid_package_exclusion() -> None:
    eng = SpxFlowLadderEngine()
    # Minute 15:00: Call Ask Buy +$500k, Put Ask Buy +$200k -> c_net=+500k, p_net=+200k, net_bias=+300k
    eng.on_flow({
        "aggregate_id": "a1", "kind": "order", "ticker": "SPX", "min_dte": 0, "right": "C",
        "side": "at_ask", "min_strike_usd": 7400.0, "max_strike_usd": 7400.0,
        "contracts": 500, "premium_usd": 500_000, "underlying_price_usd": 7400.0,
        "occurred_at": "2026-12-04T15:00:10Z",
    }, delta_lookup=lambda k, r, s: 0.50)
    eng.on_flow({
        "aggregate_id": "a2", "kind": "order", "ticker": "SPX", "min_dte": 0, "right": "P",
        "side": "at_ask", "min_strike_usd": 7395.0, "max_strike_usd": 7395.0,
        "contracts": 200, "premium_usd": 200_000, "underlying_price_usd": 7400.0,
        "occurred_at": "2026-12-04T15:00:20Z",
    }, delta_lookup=lambda k, r, s: -0.45)
    # Mid & Package MUST NOT pollute C净, P净, or NET ASK-BUY BIAS
    eng.on_flow({
        "aggregate_id": "a3", "kind": "order", "ticker": "SPX", "min_dte": 0, "right": "C",
        "side": "mid", "min_strike_usd": 7400.0, "max_strike_usd": 7400.0,
        "contracts": 999, "premium_usd": 999_000, "underlying_price_usd": 7400.0,
        "occurred_at": "2026-12-04T15:00:30Z",
    })
    eng.on_flow({
        "aggregate_id": "a4", "kind": "package", "ticker": "SPX", "min_dte": 0, "right": None,
        "side": None, "min_strike_usd": 7390.0, "max_strike_usd": 7410.0,
        "contracts": 1000, "premium_usd": 2_000_000, "underlying_price_usd": 7400.0,
        "occurred_at": "2026-12-04T15:00:40Z",
    })
    # Minute 15:12 (outside 10m rolling window from 15:00!): Put Ask Buy +$1,000k
    eng.on_flow({
        "aggregate_id": "a5", "kind": "order", "ticker": "SPX", "min_dte": 0, "right": "P",
        "side": "above_ask", "min_strike_usd": 7395.0, "max_strike_usd": 7395.0,
        "contracts": 1000, "premium_usd": 1_000_000, "underlying_price_usd": 7395.0,
        "occurred_at": "2026-12-04T15:12:05Z",
    }, delta_lookup=lambda k, r, s: -0.50)

    res10 = eng.get_cp_net_series(window_min=10)
    assert res10["latest"]["c_net"] == pytest.approx(0.0)
    assert res10["latest"]["p_net"] == pytest.approx(1_000_000.0)
    assert res10["latest"]["diff"] == pytest.approx(-1_000_000.0)
    # Cumulative NET ASK-BUY BIAS since 09:30 = +300k - 1,000k = -700k
    assert res10["latest"]["net_bias"] == pytest.approx(-700_000.0)

    res_all = eng.get_cp_net_series(window_min=None)
    assert res_all["latest"]["c_net"] == pytest.approx(500_000.0)
    assert res_all["latest"]["p_net"] == pytest.approx(1_200_000.0)

    # Delta thrust: 7400C buy (+500*100*0.5*7400 = +$185M), 7395P buy (-200*100*0.45*7400 - 1000*100*0.5*7395)
    dt_sess = eng.get_delta_thrust_profile(window_min=None)
    assert dt_sess[7400.0] == pytest.approx(185_000_000.0)
    assert dt_sess[7395.0] < -400_000_000.0
    dt_5m = eng.get_delta_thrust_profile(window_min=5)
    assert 7400.0 not in dt_5m  # 15:00 aged out of 5m window at 15:12
    assert any(w.kind == "package" for w in eng.get_whales("package"))
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/core/test_flow_ladder.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/flow_pulse/ladder.py`**

- Use `FlowAggregateDiffer` for exact incremental `delta_contracts` and `delta_premium_usd`.
- Store sorted 1-minute `FlowMinuteBucket` (`call_buy, call_sell, put_buy, put_sell`) and per-minute strike delta-thrust buckets so `get_cp_net_series(window_min)` and `get_delta_thrust_profile(window_min)` compute any requested rolling window (`1m/2m/3m/5m/10m/15m/30m/None`) cleanly in O(N_minutes) with strictly ascending unique timestamps.
- Separate `package` flows into whale tape + package totals without altering single-leg `buy_pct` or `C净/P净`.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_flow_ladder.py -v`
Expected: PASSED.

- [ ] **Step 5: Commit Task 6**

```bash
git add core/flow_pulse/__init__.py core/flow_pulse/ladder.py tests/core/test_flow_ladder.py
git commit -m "feat(core): add 0DTE strike ladder, rolling C/P net premium curves, NET ASK-BUY BIAS and delta thrust

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: core
YHS-Intent: Implement parameterized rolling C/P net flow curves, cumulative NET ASK-BUY BIAS, 0DTE strike ladder and denoised delta thrust"
```

---

### Task 7: `core/engine/` Modular Plugin Orchestrator (`CoreEngine`), `RelayLiveFeed`, `ParquetReplayFeed` & DAG Guard Test

**Files:**
- Create: `core/darkpool/__init__.py`, `core/darkpool/levels.py`, `core/engine/registry.py`, `core/engine/runtime.py`, `core/engine/feeds.py`
- Test: `tests/core/test_replay_and_runtime.py`

**Interfaces:**
- Consumes: `core/engine/{schemas,clock,dedup,quality}`, `core/market_bars/{aggregator,vwap}`, `core/options_math/{bsm,gex,expected_move}`, `core/flow_pulse/ladder`
- Produces:
  - `core/darkpool/levels.py`: `DarkPoolLevelsEngine(top_n: int = 8, cluster_width_usd: float = 0.05)` with `.on_darkpool_levels(ticker: str, payload: dict[str, Any]) -> None`, `.get_levels(ticker: str, spot: float | None = None, spx_spy_ratio: float | None = None) -> list[dict[str, Any]]` (clusters adjacent off-exchange penny levels, filters/flags >2% outlier prints, and maps `SPY` Dark Pool levels onto `SPX` via `spx_spy_ratio`)
  - `core/engine/registry.py`: `IndicatorPlugin` Protocol (`plugin_id: str`, `reset()`, `snapshot(ticker: str, params: dict) -> dict`) + `PluginRegistry`
  - `core/engine/runtime.py`: `CoreEngine()` with `.reset()`, `.hydrate_from_bootstrap(boot: dict) -> None`, `.on_event(env: EventEnvelope) -> list[SignalEvent]`, `.get_state(ticker: str = "SPX", tf_min: int = 1, flow_win_min: int | None = 10, delta_win_min: int | None = None) -> dict[str, Any]` (returning namespaced `overlays: {"gex_walls", "em_bands", "vwap", "cp_net_flow", "right_profile", "darkpool_levels"}` so each frontend layer maps 1-to-1)
  - `core/engine/feeds.py`:
    - `RelayLiveFeed(hub_url: str, engine: CoreEngine, tickers: tuple[str, ...], relay_token: str = "")` with `.run(stop_event, on_update)` (exact-once `seq` cutover via `/bootstrap/SPX`)
    - `ParquetReplayFeed(archive_root: Path, engine: CoreEngine, session_date: str, tickers: tuple[str, ...])` with `.load()`, `.step_until(target_ts_utc)`, `.run(stop_event, speed_ref, paused_event, on_update)`, `.seek_et(hhmm: str)`

- [ ] **Step 1: Write failing tests in `tests/core/test_replay_and_runtime.py`**

```python
import ast
from pathlib import Path
import pytest

from core.engine.feeds import ParquetReplayFeed
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope, parse_utc_ts


def test_strict_one_way_modularity_no_sibling_imports() -> None:
    """Enforce zero cross-imports among Layer-1 modules (market_bars, options_math, flow_pulse, darkpool)."""
    layer1 = ("market_bars", "options_math", "flow_pulse", "darkpool")
    for mod in layer1:
        others = {m for m in layer1 if m != mod}
        for py in (Path("core") / mod).rglob("*.py"):
            tree = ast.parse(py.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module:
                    for other in others:
                        assert not node.module.startswith(f"core.{other}"), f"{py} illegally imports {node.module}"


def test_live_bootstrap_seq_cutover_drops_old_frames_and_prevents_double_count() -> None:
    engine = CoreEngine()
    engine.hydrate_from_bootstrap({
        "session_date": "2026-12-07", "ticker": "SPX", "last_seq": 50,
        "bars_1m": {"SPX": [{"bar_start_utc": "2026-12-07T14:30:00Z", "bar_end_utc": "2026-12-07T14:31:00Z", "open": 7300, "high": 7305, "low": 7298, "close": 7304, "volume": 0}]},
        "flow_ladder_0dte": {"7300.0": {"call_prem_usd": 10000.0, "call_contracts": 10, "call_buy_prem": 10000.0, "call_sell_prem": 0.0, "put_prem_usd": 0.0, "put_contracts": 0, "put_buy_prem": 0.0, "put_sell_prem": 0.0}},
        "active_aggregate_ids": {"agg-open": [10, 10000.0, 1796654000.0]},
    })
    # Frame with seq <= 50 MUST be dropped
    engine.on_event(EventEnvelope(seq=50, channel="flow", ticker="SPX", ts_utc=parse_utc_ts("2026-12-07T14:31:00Z"), data={
        "aggregate_id": "agg-dup", "kind": "order", "min_dte": 0, "right": "C", "side": "at_ask",
        "min_strike_usd": 7300.0, "max_strike_usd": 7300.0, "contracts": 99, "premium_usd": 99000,
        "occurred_at": "2026-12-07T14:31:00Z",
    }))
    # Frame with seq=51 updating active agg-open from 10->12 contracts adds ONLY +2 / +$2,000
    engine.on_event(EventEnvelope(seq=51, channel="flow", ticker="SPX", ts_utc=parse_utc_ts("2026-12-07T14:31:02Z"), data={
        "aggregate_id": "agg-open", "kind": "order", "min_dte": 0, "right": "C", "side": "at_ask",
        "min_strike_usd": 7300.0, "max_strike_usd": 7300.0, "contracts": 12, "premium_usd": 12000,
        "occurred_at": "2026-12-07T14:31:02Z",
    }))
    st = engine.get_state("SPX", tf_min=1, flow_win_min=10)
    row = next(r for r in st["strike_ladder"]["rows"] if r["strike"] == 7300.0)
    assert row["call_contracts"] == 12 and row["call_prem_usd"] == pytest.approx(12000.0)


def test_parquet_replay_end_to_end_on_real_2026_12_04_archive() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")
    engine = CoreEngine()
    feed = ParquetReplayFeed(archive, engine, session_date="2026-12-04")
    feed.load()
    # Replay through 10:45 ET (15:45 UTC)
    feed.step_until(parse_utc_ts("2026-12-04T15:45:00Z"))
    st_1m = engine.get_state("SPX", tf_min=1, flow_win_min=10)
    st_3m = engine.get_state("SPX", tf_min=3, flow_win_min=5)
    assert len(st_1m["candles"]) >= 70  # 09:30-10:19 warmup + 10:20-10:45 ticks!
    assert len(st_3m["candles"]) >= 23
    # Verify strictly ascending unique timestamps for lightweight-charts v5
    ts_list = [c["time"] for c in st_3m["candles"]]
    assert ts_list == sorted(set(ts_list))
    # Verify walls repaired & VWAP clean (not 7390!)
    gex = st_1m["overlays"]["gex_walls"]
    assert gex["walls_repaired"] is True and gex["put_wall"] < gex["call_wall"]
    vwap = st_1m["overlays"]["vwap"]["spx_vwap"][-1]["value"]
    assert 7250.0 <= vwap <= 7360.0
    assert st_1m["overlays"]["em_bands"]["latest"]["cone_down"] < st_1m["spot"] < st_1m["overlays"]["em_bands"]["latest"]["cone_up"]
    assert len(st_1m["overlays"]["cp_net_flow"]["series"]) > 0
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/core/test_replay_and_runtime.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/engine/registry.py`, `runtime.py`, and `feeds.py`**

- `registry.py`: `IndicatorPlugin` protocol + `PluginRegistry` holding registered layer producers by unique `plugin_id` (`gex_walls`, `em_bands`, `vwap`, `cp_net_flow`, `right_profile`) so adding M2/M3/M4/M5 indicators requires zero edits to existing plugins.
- `runtime.py`: `CoreEngine` owns `CausalClock`, `MultiTfBarAggregator`, `SpxVwapCalculator`, `GexFusionEngine`, `ExpectedMoveTracker`, `SpxFlowLadderEngine`, and `last_applied_seq`; injects a `delta_lookup(strike, right, spot)` closure (checking latest `ChainGeneration` delta first, falling back to `bsm_greeks` ACT/365 delta) into `SpxFlowLadderEngine.on_flow()` so `flow_pulse` never imports `options_math`! Exposes `get_state(ticker, tf_min, flow_win_min, delta_win_min)`.
- `feeds.py`:
  - `RelayLiveFeed`: connects WS first (`?tickers=...`), buffers incoming envelopes while calling `GET /bootstrap/SPX` via `httpx.AsyncClient` (falls back gracefully to `/snapshots` if 404/disabled), hydrates `CoreEngine`, drains buffer dropping `seq <= last_seq`, then streams live with exponential reconnect.
  - `ParquetReplayFeed`: single DuckDB connection (`memory_limit='8GB'`, `preserve_insertion_order=false`); loads `rest_bars_1m` pre-WS warmup (`bar_at < first_ws_ts`) directly via `seed_bars_1m`, then merges `ws_index_price`, `ws_stock_trades` (core tickers), `ws_flow` (`WHERE ticker = 'SPX'` pruned by Hive+SBBF), `rest_dealer_gex`, `rest_dealer_heatmap`, and `rest_chain_snapshot` (fallback `rest_chain_greeks`) in strict UTC timestamp order; supports `step_until`, `seek_et(hhmm)` (resets engine + fast-forwards via `step_until` in ~0.5s), and async `run(stop_event, speed_ref, paused_event, on_update)`.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/ -v`
Expected: All core tests PASS, including the real `2026-12-04` Parquet replay & strict DAG import check.

- [ ] **Step 5: Commit Task 7**

```bash
git add core/engine/registry.py core/engine/runtime.py core/engine/feeds.py tests/core/test_replay_and_runtime.py
git commit -m "feat(core): add modular CoreEngine plugin orchestrator, Live seq-cutover feed and ParquetReplayFeed

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: core
YHS-Intent: Implement decoupled IndicatorPlugin runtime, exact-once Live Relay cutover, and 2026-12-04 verified Parquet Replay engine"
```

---

### Task 8: `web/` FastAPI Backend, `<= 4 Hz` Coalesced WS Broadcaster & `/dev-map` Mount

**Files:**
- Create: `web/__init__.py`, `web/server.py`, `web/main.py`
- Test: `tests/web/test_api_server.py`

**Interfaces:**
- Consumes: `core/engine/{runtime,feeds,quality}`, `collector/config.py:load_config`
- Produces:
  - `web/server.py`: `create_app(archive_root: Path | None = None, hub_url: str | None = None, initial_mode: str = "replay", initial_date: str | None = None, initial_speed: float = 10.0) -> FastAPI`
  - Endpoints:
    - `GET /` (serves `web/static/index.html`)
    - `GET /dev-map` (serves `data_lake/dev_map.html` if present, else 404 JSON)
    - `GET /api/sessions` (list archived dates + quality reports)
    - `GET /api/state?ticker=SPX&tf_min=1&flow_win=10&delta_win=session` (`tf_min` accepts any int `1..60`; `flow_win` accepts int `1..390` or `"all"`; `delta_win` accepts `"session"` or int `1..390`)
    - `POST /api/playback` (body `{mode: "live"|"replay", session_date?: str, speed?: float, paused?: bool, seek_et?: str}`)
    - `WS /ws/stream?ticker=SPX&tf_min=1&flow_win=10&delta_win=session` (coalesced `<= 4 Hz` state delta push + immediate `STRUCTURAL_SHIFT` event push; supports client control messages `{"type": "subscribe", "ticker": ..., "tf_min": ..., "flow_win": ..., "delta_win": ...}` so changing timeframe/window doesn't even require WS reconnect!)
  - `web/main.py`: CLI entrypoint (`python -m web.main --mode replay --date 2026-12-04 --speed 10 --port 8000`)

- [ ] **Step 1: Write failing tests in `tests/web/test_api_server.py`**

```python
from pathlib import Path
from fastapi.testclient import TestClient
import pytest

from web.server import create_app


def test_api_sessions_state_playback_and_ws_stream() -> None:
    archive = Path("data_lake/archive")
    if not (archive / "ws_index_price" / "session_date=2026-12-04" / "part-0.parquet").exists():
        pytest.skip("Local 2026-12-04 archive not present")
    app = create_app(archive_root=archive, initial_mode="replay", initial_date="2026-12-04", initial_speed=10.0, auto_start=False)
    with TestClient(app) as client:
        r_sess = client.get("/api/sessions")
        assert r_sess.status_code == 200
        assert any(s["session_date"] == "2026-12-04" for s in r_sess.json()["sessions"])

        r_seek = client.post("/api/playback", json={"mode": "replay", "session_date": "2026-12-04", "seek_et": "10:40", "paused": True})
        assert r_seek.status_code == 200

        for tf in (1, 2, 3, 5, 10, 15):
            r_st = client.get(f"/api/state?ticker=SPX&tf_min={tf}&flow_win=10&delta_win=session")
            assert r_st.status_code == 200
            body = r_st.json()
            assert body["ticker"] == "SPX" and body["tf_min"] == tf
            assert len(body["candles"]) > 0
            assert "overlays" in body and "cp_net_flow" in body["overlays"]

        with client.websocket_connect("/ws/stream?ticker=SPX&tf_min=3&flow_win=10") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "state"
            assert hello["payload"]["tf_min"] == 3
            ws.send_json({"type": "subscribe", "ticker": "SPX", "tf_min": 5, "flow_win": "all", "delta_win": 15})
            updated = ws.receive_json()
            assert updated["payload"]["tf_min"] == 5
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/web/test_api_server.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'web'`).

- [ ] **Step 3: Implement `web/server.py` and `web/main.py`**

- Implement `WarRoomController` managing the active `CoreEngine`, feed task (`RelayLiveFeed` or `ParquetReplayFeed`), `paused` flag, `speed`, and connected browser WS clients with a `250ms` coalescing broadcaster loop (`<= 4 Hz`) + immediate push on `STRUCTURAL_SHIFT`.
- Mount `web/static` at `/static`, serve `index.html` at `/` and `data_lake/dev_map.html` at `/dev-map`.
- Validate `tf_min` (`1..60`), `flow_win` (`"all"` or `1..390`), `delta_win` (`"session"` or `1..390`).

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/web/test_api_server.py -v`
Expected: PASSED.

- [ ] **Step 5: Commit Task 8**

```bash
git add web/__init__.py web/server.py web/main.py tests/web/test_api_server.py
git commit -m "feat(web): add FastAPI SPX War Room backend, coalesced WS stream and playback API

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: web
YHS-Intent: Expose multi-TF/multi-window state API, Live/Replay playback control, 4Hz WS stream and /dev-map mount"
```

---

### Task 9: `web/static/` Dark 3-Column SPX War Room UI (`lightweight-charts v5` + Modular `LayerRegistry` Primitives) & Final Verification

**Files:**
- Create:
  - `web/static/vendor/lightweight-charts.standalone.production.js` (vendored v5 standalone build)
  - `web/static/index.html`
  - `web/static/css/war_room.css`
  - `web/static/js/layer_registry.js` (per-indicator Switch On/Off registry + `localStorage` persistence)
  - `web/static/js/primitives/gex_profile.js` (`ISeriesPrimitive` Canvas2D: glowing golden `CW·MAG`/`KING` halo, diamond-dotted `PW/CW`, amber `FLIP`, right-axis horizontal `Dealer GEX ⇄ Standard OI ⇄ 净Delta` bars, live candle countdown pill)
  - `web/static/js/primitives/darkpool_levels.js` (`ISeriesPrimitive` Canvas2D: toggleable Dark Pool institutional volume lines `DP 7318.2 · 1.19M` mapped from `SPY` on SPX or native on equities)
  - `web/static/js/primitives/bands_vwap.js` (manages toggleable `±1σ 剩余锥`, `±1σ 日内`, `SPX VWAP`, `Flow VWAP`, and dual left-axis `C净` cyan dashed / `P净` purple dashed series + end labels)
  - `web/static/js/components/strike_ladder.js` (Image 2 style `GEX 阶梯(含⚡背离)` | `逐档资金梯` tabs + interleaved `CW/PW/FLIP/KING/VWAP/▼现价` dividers + `C/P` totals header)
  - `web/static/js/components/flow_tape.js` (bottom-right filterable `全部 / 扫单 / >=$50K / 0DTE / 组合PKG` live whale tape)
  - `web/static/js/components/event_log.js` (right-top `⚡结构移位` cards + top alert banner + session quality badge)
  - `web/static/js/app.js` (wires WS stream, dual-chart time-scale sync with bottom `NET ASK-BUY BIAS` emerald-gold area pane + optional 1m directional histogram, top ticker bar, multi-TF `1m|2m|3m|5m|10m|15m|30m|60m`, `C/P净` window `1m|2m|3m|5m|10m|15m|30m|全天`, `净Delta` window `全天|5m|15m|30m`, and Live/Replay controls)

**Interfaces:**
- Consumes: `GET /api/sessions`, `GET /api/state`, `POST /api/playback`, `WS /ws/stream` from Task 8
- Produces: Complete zero-bundler modular browser UI at `http://127.0.0.1:8000` where every single indicator layer is registered in `LayerRegistry` and independently switchable On/Off without affecting any sibling layer.

- [ ] **Step 1: Vendor `lightweight-charts v5` standalone JS locally**

Download `lightweight-charts@5` standalone production UMD/IIFE bundle into `web/static/vendor/lightweight-charts.standalone.production.js` (verify non-empty and exposes `window.LightweightCharts.createChart`).

- [ ] **Step 2: Build modular frontend layers (`layer_registry.js`, `primitives/`, `components/`, `app.js`, `index.html`, `war_room.css`)**

- `layer_registry.js`: exposes `LayerRegistry` with `.register(id, {label, group, defaultOn, onToggle})`, `.toggle(id)`, `.isEnabled(id)`, `.renderToolbar(container)` persisting all toggle states to `localStorage` under `yhs_war_room_layers_v1`.
- Register every single indicator independently:
  1. `gex_walls` (`GEX 墙`, default ON)
  2. `gex_king_flip` (`King/Flip`, default ON)
  3. `darkpool_levels` (`暗池 DP 位`, default ON)
  4. `right_bars` (`右轴水平柱`, default ON, with 3-way mode selector `Dealer GEX | Standard OI | 净Delta`)
  5. `cp_c_net` (`C净 虚线`, default ON, left Y-axis cyan dashed)
  6. `cp_p_net` (`P净 虚线`, default ON, left Y-axis purple dashed)
  7. `em_cone` (`±1σ 剩余锥`, default ON)
  8. `em_session` (`±1σ 日内`, default OFF)
  9. `spx_vwap` (`SPX VWAP`, default ON)
  10. `flow_vwap` (`Flow VWAP`, default OFF)
  11. `net_bias_area` (`底部 NET 面积`, default ON)
  12. `net_bar_1m` (`底部 1m 净柱`, default OFF)
  13. `candle_countdown` (`K线倒计时`, default ON)
- Keep toolbar clean with dark high-contrast chips (matching Images 1–5), multi-TF pills (`1m, 2m, 3m, 5m, 10m, 15m, 30m, 60m`), `C/P净` window select (`1m, 2m, 3m, 5m, 10m, 15m, 30m, 全天`), `净Delta` window select (`全天, 5m, 15m, 30m`), and disabled preview pills for `⚡脉冲(M2)` & `ICT(M3)`.
- Enforce strict ascending timestamp deduplication guard before every `series.setData(...)` / `series.update(...)` call in `app.js` and clean `detachPrimitive` / visibility toggling in `gex_profile.js` so toggling rapidly never leaves orphan graphics.

- [ ] **Step 3: Add frontend smoke check to `tests/web/test_api_server.py` and run full test suite**

Add test asserting `GET /` returns 200 HTML referencing `layer_registry.js` and `lightweight-charts.standalone.production.js`, and all static JS/CSS assets return HTTP 200.
Run: `.venv/bin/pytest -v`
Expected: 100% of collector, core, and web tests PASS.

- [ ] **Step 4: Live/Replay end-to-end verification + visual check**

Start local server in Replay mode on `2026-12-04` (`python -m web.main --mode replay --date 2026-12-04 --speed 10 --port 8000`), verify zero JS console errors, verify candles (`1m/3m/5m/10m/15m`), dual-axis `C净/P净` dashed lines, bottom `NET ASK-BUY BIAS` area chart, right-axis `Dealer GEX ⇄ Standard OI ⇄ 净Delta` horizontal bars, Strike Ladder, Whale Tape, and indicator On/Off toggles in browser!

- [ ] **Step 5: Commit Task 9 & refresh roadmap/dev-map**

```bash
git add web/static/ tests/web/test_api_server.py
git commit -m "feat(web): add 3-column dark SPX War Room UI with Lightweight-Charts v5 primitives and switchable LayerRegistry

Agy-Conversation: 298ec489-71eb-41ce-a149-c25e6aa375e3
YHS-Module: web
YHS-Intent: Deliver modular Canvas2D SPX War Room with dual-axis C/P net curves, NET ASK-BUY BIAS pane, strike ladder, and per-indicator toggles"
```
