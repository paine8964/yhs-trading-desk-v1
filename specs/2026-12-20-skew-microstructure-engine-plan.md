# Multi-Plane Skew Shadow Engine, Zero-Pollution Sidecar Collector & Live Control-vs-Shadow A/B Harness (`skew_micro.v1`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Harden Dell's collector/relay via zero-pollution additive sidecar channels & tables, implement the pure-stdlib `skew_micro.v1` multi-plane (`0DTE/7D/30D`) surface & 5-layer screening funnel with `200ms` L1 hot-overlay, and run a Mac 16G dual-engine (`ControlArm` vs `ShadowArm`) live & replay A/B comparison harness.

**Architecture:** Phase 0 upgrades `collector/` and `core/engine/feeds.py` with a single background `AsyncDiskFlusher` thread, `SPXW`-filtered 200-contract 3-plane `200ms` trailing-edge coalescer, nearest-ATM 200 slicer for legacy `chain_snapshot` from single `limit=600` requests, descending `/v1/flow/trades` gap-fill, dual-lane `ThinRelayHub` (`snapshot_lane` + `stream_lane` + opt-in `?batch=1` + `client_seq`), and 4 additive Hive tables leaving all 13 legacy tables untouched. Phase A builds 3 sibling-isolated pure-stdlib Layer-1 packages (`core/variance_clock/`, `core/vol_surface/`, `core/quote_microstructure/`), Layer-2 `core/skew_funnel/` (`SkewExperimentConfig`, `ParamControlSpec`, fast/slow L1 hot-overlay, F0–F4 funnel, clock-isolated `SkewMicroPlugin`), plus DuckDB/Parquet Stage-1/Stage-2 sweep & zero-CDN HTML tuner in `tools/`. Phase B builds `core/skew_funnel/ab_compare.py`, `tools/run_shadow_ab.py`, and `tools/build_shadow_ab_report.py` to compare `ControlArm` vs `ShadowArm` across M1 zero-regression parity (`shared_seq` + non-mutating `peek=True`), Greeks (including realized `1m/5m` Delta+Vega hedge residual RMSE), Skew, and Signals (`5m..60m` MFE/MAE/IV reversion).

**Tech Stack:** Python 3.11+ pure stdlib (`math`, `dataclasses`, `datetime`, `zoneinfo.ZoneInfo("America/New_York")`, `statistics`, `hashlib`, `json`, `collections`) across `core/variance_clock`, `core/vol_surface`, `core/quote_microstructure`, and `core/skew_funnel`; existing `httpx`, `websockets`, `duckdb`, and `pyarrow` in `collector/`, `core/engine/feeds.py`, and `tools/`.

**Spec:** `specs/2026-12-20-skew-microstructure-engine-design.md`

## Global Constraints

- Zero new third-party dependencies: `core/variance_clock`, `core/vol_surface`, `core/quote_microstructure`, and `core/skew_funnel` MUST use 100% Python stdlib (`zero numpy/scipy/duckdb/httpx` inside those packages).
- Strict Layer-1 sibling isolation: `variance_clock`, `vol_surface`, and `quote_microstructure` MUST NOT import one another or `market_bars`, `options_math`, `flow_pulse`, `darkpool`, `greek_surface`, `ict`, `collector`, or `web` (enforced via AST test).
- Zero legacy pollution (`AG1–AG3`): `"chain_snapshot"` / `rest_chain_snapshot.jsonl` MUST remain strictly SPX 0DTE nearest-ATM 200 contracts sorted by `strike_usd ASC`; default `/relay` (without `?batch=1`) MUST emit legacy single JSON envelopes; `ws_option_quotes.jsonl` MUST remain flat 1-row-per-contract without a top-level `ticker` column; `ws_flow.jsonl` MUST remain full-market unfiltered; at most 1 upstream WS connection per Nightwatch endpoint; REST `<= 45 RPM`, `<= 3` concurrency, `1` `/v1/flow/*` lock.
- Zero fabricated data: missing `bid_size`/`ask_size` MUST degrade to `"mid_only"` + 3-observable price/flow fallback without inventing `1`-lot sizes; `< min_tod_sessions` (default `5`) returns `z_spread=None` (`TOD_WARMUP`); event jumps $\hat{V}_m^e$ are extracted model-free from straddling total variances.
- Zero baseline runtime regression: `CoreEngine(include_skew_micro=False)` (default) leaves `/api/state` and M1 / `SpatialField v1.1` / `GreekSurface v2.1` outputs byte-identical, and even with `include_skew_micro=True`, the 4 sidecar channels MUST NOT advance `CoreEngine.clock` or touch legacy `_handle_flow`.
- Work strictly inside `.worktrees/agy-skew-microstructure` on branch `agy/skew-microstructure` (run pytest using `/Users/painej/yhs-trading-desk v1/.venv/bin/pytest`).
- Every git commit MUST include footer trailers:
  - `Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37`
  - `YHS-Module: collector` (Tasks 1–3) / `core` (Tasks 4–9) / `apps` (Tasks 10–11)
  - `YHS-Intent: <one-line human-readable intent>`

## Review Focus

1. **Single `limit=600` SPX 0DTE `chain_snapshot` sorted ascending by `strike_usd` + 3rd-Friday `roots=['SPX','SPXW']` collision**: `slice_nearest_atm_contracts` MUST filter to `SPXW` when present, select the 200 contracts closest to `underlying_price_usd`, and re-sort ascending by `(strike_usd, right, contract_symbol)` instead of `contracts[:200]`, while `VarianceClock` prices AM-only `SPX` expiries to `09:30 ET`. (Pinned in Task 2, Task 4 & Task 5)
2. **Filtered `ThinRelayHub` global `seq` jumps, empty-ticker `macro_ref` (`SOFR`/`economic_calendar`), and `1 <-> 2` lot WS quote flicker**: Relay MUST cache empty-ticker snapshots by `(channel, "", subkey)`, track per-client contiguous `client_seq` + `client_dropped_frames` so filtered ticks never trigger `/snapshots` storms, and gate `200ms` size-only disk writes on `abs(delta_size) >= 10 and rel_delta >= 0.25` without adding a `ticker` column to `ws_option_quotes`. (Pinned in Task 1, Task 2 & Task 3)
3. **`GET /v1/flow/trades` lacking time-window params (`limit <= 25`) & pre-market `09:20/09:25 ET` edge cases**: Flow gap-fill MUST paginate `direction="desc", sort_by="occurredAt", limit=25` for `SPX + multiplane_equity_tickers` until `< last_ts - 2s`; `09:20 ET` SOFR queries `[today-14d, today]` (`date <= session_date`) and skips `SPX/VIX` on dividends/earnings; `09:25 ET` unsubscribes stale-date contracts even when `_latest_spx_spot is None`. (Pinned in Task 2)
4. **Exact Black-Scholes OTM Put curve projection, event/diffusive clock separation & missing-L1 fallback**: Zero-strike anchor $(K_0=0, C_0=DF\cdot F)$ preserves valid BSM put wings to `< 1e-10`; `VarianceClock` separates `tau_eff_diff` from `event_var_sum` (`16.81% -> 15.40% -> 15.32%`); `None` quote sizes activate `mid_pcp_wedge_zscore + quote_retreat_asym + nbbo_penetration_share`. (Pinned in Task 4, Task 5, Task 7 & Task 8)
5. **Live/Replay `regression_guard` false-alarm prevention (`GreekSurfaceEngine` read-side mutation & sidecar clock/chunk drift)**: `get_realtime_overlay(peek=True)` MUST NOT mutate `vanna_median`/`gamma_median` buffers, sidecar channels MUST NOT advance `CoreEngine.clock`, and `ParquetReplayFeed(include_shadow_sidecars=True)` MUST keep 15m chunk boundaries and legacy `_handle_flow` inputs identical to `False` while projecting the 5 extra microstructure flow columns to `SkewMicroPlugin`. (Pinned in Task 3, Task 9 & Task 11)

---

### Task 1: `collector/storage.py`, `collector/config.py`, `collector/eod_archiver.py` & `tools/sync_dell_archive.py` — `AsyncDiskFlusher`, Sidecar Configs, EOD Sort/Dedup Guards & 28-Day Sync Window

**Files:**
- Modify: `collector/storage.py`
- Modify: `collector/config.py`
- Modify: `collector/eod_archiver.py:604-720`
- Modify: `tools/sync_dell_archive.py`
- Test: `tests/collector/test_storage_and_eod_sidecars.py`

**Interfaces:**
- Produces in `collector/storage.py`:
  - `serialize_jsonl_record(record: dict[str, Any]) -> str` (`json.dumps(record, ensure_ascii=False, separators=(",", ":"))`).
  - `AsyncDiskFlusher`: process-wide singleton background writer thread (`flush_interval_sec: float = 0.25`, `batch_bytes: int = 65536`), `.enqueue(appender: JsonlAppender, session_date: str, line: str) -> None`, `.flush_appender(appender: JsonlAppender) -> None`, `AsyncDiskFlusher.flush_all() -> None`.
  - `JsonlAppender(..., async_flush: bool | None = None)`: defaults to `async_flush = (flush_every > 1)` so `flush_every == 1` REST writers stay synchronous while high-freq WS writers batch asynchronously; adds `.append_serialized(line: str, session_date: str | None = None) -> None` and barrier `.flush() / .close()`.
- Produces in `collector/config.py`:
  - New `CollectorConfig` fields (all defaulted safely for zero breaking changes): `multiplane_sidecar_enabled: bool = True`, `multiplane_equity_tickers: tuple[str, ...] = ("TSLA", "MU", "BE")` (never falling back to `stock_tickers`), `spx_multiplane_page_limit: int = 600`, `equity_multiplane_page_limit: int = 400`, `spx_multiplane_high_quota_sec: int = 300`, `spx_multiplane_cruise_sec: int = 600`, `spx_multiplane_eco_sec: int = 900`, `equity_multiplane_high_quota_sec: int = 720`, `equity_multiplane_cruise_sec: int = 780`, `equity_multiplane_eco_sec: int = 900`, `multiplane_high_quota_threshold: int = 55000`, `multiplane_eco_quota_threshold: int = 25000`, `multiplane_min_quota_reserve: int = 15000`, `option_quotes_3plane_counts: tuple[int, int, int] = (110, 50, 40)`, `option_quotes_coalesce_ms: int = 200`, `option_quotes_3plane_recenter_pts: float = 20.0`, `option_quotes_silence_timeout_sec: float = 60.0`, `stock_trades_silence_timeout_sec: float = 120.0`, `flow_gapfill_enabled: bool = True`, `flow_gapfill_max_daily_runs: int = 10`, `flow_gapfill_max_pages: int = 8`.
- Produces in `collector/eod_archiver.py` & `tools/sync_dell_archive.py`:
  - Calls `AsyncDiskFlusher.flush_all()` at start of `EodArchiver.archive_session()`; routes `stream_name in ("ws_flow", "rest_flow_gapfill")` to `_convert_flow_chunked`; adds `"quoted_at"` and `"occurred_at"` to `sort_tiers[4]` in `_build_cleaned_sorted_query`.
  - Updates default `--days` in `tools/sync_dell_archive.py` from `6` to `28`.

- [ ] **Step 1: Write failing tests in `tests/collector/test_storage_and_eod_sidecars.py`**

Cover:
1. `test_async_disk_flusher_batches_ws_writes_and_flush_all_barrier_makes_rows_visible`: write 200 pre-serialized lines to `JsonlAppender(flush_every=25)`, call `AsyncDiskFlusher.flush_all()`, assert exact 200 UTF-8 lines on disk across ET `session_date` rotation, while `JsonlAppender(flush_every=1)` writes synchronously before returning.
2. `test_eod_archiver_sorts_ws_option_quotes_by_contract_symbol_and_quoted_at_and_dedups_flow_gapfill`: verify `ws_option_quotes.jsonl` (without `ticker` column) sorts by `(contract_symbol ASC, quoted_at ASC)`, `rest_flow_gapfill.jsonl` deduplicates duplicate `aggregate_id` rows via `_convert_flow_chunked`, and `rest_macro_reference.jsonl` flat `payload_json` schema converts with zero DuckDB type drift.
3. `test_multiplane_equity_tickers_defaults_to_tsla_mu_be_even_when_poll_equity_blank`: when `POLL_EQUITY_TICKERS` is unset, `cfg.multiplane_equity_tickers == ("TSLA", "MU", "BE")` and `sync_dell_archive` default `--days` is `28`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/collector/test_storage_and_eod_sidecars.py -v` (from `.worktrees/agy-skew-microstructure`)
Expected: FAIL (`ImportError: cannot import name 'AsyncDiskFlusher'`).

- [ ] **Step 3: Implement `AsyncDiskFlusher`, `CollectorConfig` extensions, `EodArchiver` sort/dedup updates, and 28-day sync default**

- [ ] **Step 4: Run new and existing collector/sync tests**

Run: `../../.venv/bin/pytest tests/collector/test_storage_and_eod_sidecars.py tests/collector/test_poller_v05.py tests/tools/test_dell_archive_sync.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 1**

```bash
git add collector/storage.py collector/config.py collector/eod_archiver.py tools/sync_dell_archive.py tests/collector/test_storage_and_eod_sidecars.py
git commit -m "feat(collector): add AsyncDiskFlusher, multiplane sidecar configs, and EOD sort/dedup guards

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: collector
YHS-Intent: Eliminate event-loop disk flush stalls while preserving Parquet sort locality and 28-day TodBaseline retention"
```

---

### Task 2: `collector/yhs_rest.py`, `collector/intraday_poller.py`, `collector/ws_recorder.py`, `collector/pro_plus_poller.py` & `collector/main.py` — `SPXW` 200-Contract 5Hz Coalescer, Nearest-ATM Slicer, Descending Flow Gap-Fill, Watchdogs & Supervisor

**Files:**
- Modify: `collector/yhs_rest.py`
- Modify: `collector/intraday_poller.py`
- Modify: `collector/ws_recorder.py`
- Modify: `collector/pro_plus_poller.py`
- Modify: `collector/main.py`
- Test: `tests/collector/test_sidecar_collector_hardening.py`

**Interfaces:**
- Produces in `collector/yhs_rest.py`:
  - `get_flow_trades_window(self, session_date: str, tickers: tuple[str, ...], start_utc: datetime, end_utc: datetime, *, max_pages: int = 8) -> list[dict[str, Any]]` (queries `/v1/flow/trades` with `session_date`, `tickers=",".join(tickers)`, `sort_by="occurredAt"`, `direction="desc"`, `limit=25` under `_flow_lock`, stops when page oldest `occurred_at < start_utc` or `max_pages` reached, filters `[start_utc, end_utc]`, returns ascending chronological list).
  - `get_risk_free_rates(self, from_date: str, to_date: str, *, symbol: str = "SOFR") -> dict[str, Any]`, `get_dividends(self, ticker: str) -> dict[str, Any]`, `get_stock_earnings(self, ticker: str) -> dict[str, Any]`, `get_economic_calendar(self) -> dict[str, Any]`.
- Produces in `collector/intraday_poller.py`:
  - `filter_preferred_spx_root(contracts: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str]` (returns `(spxw_only, "PM_CLOSE")` whenever any `contract_symbol` starts with `"SPXW"`; else `(contracts, "AM_OPEN")`).
  - `slice_nearest_atm_contracts(chain_payload: dict[str, Any], limit: int = 200) -> dict[str, Any]` (ranks by `(abs(float(c["strike_usd"]) - spot), float(c["strike_usd"]), c["right"], c["contract_symbol"])`, selects `limit`, re-sorts ascending by `(float(c["strike_usd"]), c["right"], c["contract_symbol"])`, sets `returned_contracts`).
  - `select_bracket_expirations(session_date: str, expirations: list[str], *, bracket_7d: tuple[int, int] = (4, 11), bracket_30d: tuple[int, int] = (21, 45)) -> dict[str, tuple[str, int]]`
  - `IntradayPoller(..., notifier: DiscordNotifier | None = None, multiplane_chain_callback: Callable[[str, str, dict[str, Any]], None] | None = None)`: adds `poll_spx_multiplane_once()`, `poll_equity_multiplane_once()`, `poll_macro_reference_once()` (`09:20 ET` or startup-if-missing, skipping `SPX/VIX` on dividends/earnings, picking latest `SOFR` `date <= session_date` over `[today-14d, today]`), and 4-tier quota cadence resolver `resolve_multiplane_intervals() -> tuple[int, int] | None`.
- Produces in `collector/ws_recorder.py` & `collector/main.py`:
  - `allocate_3plane_ws_contracts(planes: dict[str, dict[str, Any]], spot: float, session_date: str, counts: tuple[int, int, int] = (110, 50, 40)) -> list[str]` (strictly `SPXW`-filtered when present, `<= 200` total: `0DTE` 60 paired ATM + 35 OTM Put + 15 OTM Call; `7D` 20 paired ATM + 20 OTM Put + 10 OTM Call; `30D` 16 paired ATM + 16 OTM Put + 8 OTM Call).
  - `DualWsRecorder.on_multiplane_chain_snapshot(plane_slot: str, expiration: str, chain_payload: dict[str, Any]) -> None` (wakes WS market sync to send `unsubscribe` diff BEFORE `subscribe` diff so active count never exceeds `200`).
  - Strict OCC regex `^[A-Z]{1,6}\d{6}[CP]\d{8}$` rejecting null/control frames; 200ms async trailing-edge coalescer emitting lossless `option_quotes_batch` to Relay and flat `ticker`-free rows to `ws_option_quotes` (200ms on price change or `abs(delta_size) >= 10 and rel_delta >= 0.25`, else `1.0s`; deterministic immediate write fallback when async coalescer loop is not active); independent RTH silence watchdogs for `index-price`, `option-quotes`, `stock-trades` (Step-1 in-band resubscribe, Step-2 reconnect); `09:25 ET` unconditional stale-contract unsubscribe even when `_latest_spx_spot is None`; `WS[flow]` reconnect auto gap-fill into `rest_flow_gapfill.jsonl` + `"flow_gapfill"`.
  - `_supervise_task` exponential-backoff coroutine supervisor + fatal exit `notifier.send_now` + full `notifier` wiring into `IntradayPoller` & `ProPlusPoller` in `collector/main.py`.

- [ ] **Step 1: Write failing tests in `tests/collector/test_sidecar_collector_hardening.py`**

Cover:
1. `test_slice_nearest_atm_contracts_and_spxw_filter_preserve_atm_on_3rd_friday_600_response`: build an ascending 600-contract 3rd-Friday payload (`strikes 6800..7500`, `spot=7195.0`) containing dead `SPX` AM rows + live `SPXW` PM rows; assert `slice_nearest_atm_contracts(..., 200)` keeps `7195` ATM strikes centered around spot in ascending strike order, and `allocate_3plane_ws_contracts` selects `200` `SPXW`-only OCC symbols (`<= 200`, `unsubscribe` sent before `subscribe`).
2. `test_option_quotes_coalescer_rejects_null_symbol_suppresses_1lot_disk_flicker_and_streams_lossless_5hz_relay`: feed empty-symbol control frame (dropped), price change (written at 200ms without `ticker` key), and `1 -> 2 -> 1 -> 2` lot size flicker with unchanged `bid/ask` across five 200ms ticks (Relay receives all 5 `option_quotes_batch` updates; disk writes only at `1.0s` boundary).
3. `test_flow_gapfill_paginates_descending_without_illegal_time_params_and_reverses_chronologically`: verify `/v1/flow/trades` request params contain `direction="desc", sort_by="occurredAt", limit="25"` and NO `from`/`to` keys, stops once `occurred_at < start_utc`, and writes chronological rows to `rest_flow_gapfill.jsonl`.
4. `test_premarket_0920_macro_ref_and_0925_null_spot_unsubscribe_and_subchannel_inband_resubscribe`: verify `SOFR` picks latest `date <= session_date` (ignoring future date), `SPX` is skipped for `dividends`/`stock_earnings`, `09:25 ET` unsubscribes yesterday's contracts when `_latest_spx_spot is None`, `option-quotes` 60s silence sends in-band `subscribe` first while `index-price` continues, and `_supervise_task` restarts a crashing task with Discord alert.
5. `test_multiplane_quota_tiers_throttle_and_pause_below_15k_reserve`: verify `last_quota_remaining` transitions (`60000 -> (300, 720)`, `40000 -> (600, 780)`, `18000 -> (900, 900)`, `12000 -> None / paused_quota`).

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/collector/test_sidecar_collector_hardening.py -v`
Expected: FAIL (`ImportError`).

- [ ] **Step 3: Implement REST methods, poller multiplane/macro sidecars, WS 3-plane coalescer & gap-fill, and `main.py` supervisor**

- [ ] **Step 4: Run full collector test suite (new + all 7 legacy test modules)**

Run: `../../.venv/bin/pytest tests/collector/ -v`
Expected: PASS (zero regressions across `test_ws_option_quotes.py`, `test_poller_v05.py`, `test_pro_plus_adaptive.py`, `test_pro_plus_hub.py`, `test_discord_notifier.py`, `test_yhs_rest_resilience.py`).

- [ ] **Step 5: Commit Task 2**

```bash
git add collector/yhs_rest.py collector/intraday_poller.py collector/ws_recorder.py collector/pro_plus_poller.py collector/main.py tests/collector/test_sidecar_collector_hardening.py
git commit -m "feat(collector): add 3-plane SPXW 5Hz coalescer, sidecar multiplane poller, flow gap-fill, and supervisor

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: collector
YHS-Intent: Maximize 3-plane L1 and wide-wing chain supply for shadow engine without polluting legacy tables or overloading Dell"
```

---

### Task 3: `collector/relay.py` & `core/engine/feeds.py` — Dual-Lane Priority Relay, `?batch=1` Wire Mode, `client_seq` & Shadow-Enriched Live/Replay Feeds

**Files:**
- Modify: `collector/relay.py`
- Modify: `core/engine/feeds.py`
- Test: `tests/collector/test_relay_dual_lane_and_feeds.py`

**Interfaces:**
- Produces in `collector/relay.py`:
  - Adds `"chain_snapshot_multiplane"` and `"macro_ref"` to `SNAPSHOT_CHANNELS`; adds `"rest_chain_snapshot_multiplane"`, `"rest_flow_gapfill"`, `"rest_macro_reference"` to `ALLOWED_TODAY_STREAMS`; calls `AsyncDiskFlusher.flush_all()` before `_read_today_tail`.
  - `_ClientSub`: preserves `queue: asyncio.Queue[str]` for legacy compatibility while adding `snapshot_lane: dict[tuple[str, str, str], str]`, `batch_mode: bool = False` (`/relay?batch=1`), `client_seq: int = 0`, `client_dropped_frames: int = 0`, and wakeup event so `snapshot_lane` (including empty-ticker `macro_ref` and `(channel, ticker, expiration)` multiplane snapshots) is NEVER evicted by `flow`/`stock_trades` bursts and drains before `queue`.
  - `_latest_snapshots`: caches legacy `(channel, norm_ticker)` entries AND multi-subkey `(channel, norm_ticker, subkey)` entries (allowing `norm_ticker == ""` when `subkey` is present).
- Produces in `core/engine/feeds.py`:
  - `SHADOW_LIVE_CHANNELS: tuple[str, ...] = (*DEFAULT_LIVE_CHANNELS, "option_quotes_batch", "chain_snapshot_multiplane", "flow_gapfill", "macro_ref")`.
  - `RelayLiveFeed(..., batch_mode: bool = False, shadow_warmup: bool = False)`: appends `batch=1` query param when `batch_mode=True`; reuses a single persistent `stop_wait_task` (0 per-frame `stop_wait` task allocations, 100% compatible with `_InMemoryWs` test doubles); unpacks `{"channel": "relay_batch", "frames": [...]}` calling `on_update` once per batch; detects real drops via `client_dropped_frames` (never false-triggering on filtered global `seq` jumps); when `shadow_warmup=True`, loads `/snapshots` (`seq=0`) + per-ticker `/today/ws_flow?ticker=<tk>&tail=20000` + `/today/rest_flow_gapfill?tail=5000` deduplicated via `FlowAggregateDiffer`.
  - `ParquetReplayFeed(..., include_shadow_sidecars: bool = False)`: when `True`, keeps 15m chunk anchors & legacy `"flow"` events 100% identical to `False`, pre-loads/sorts `ws_option_quotes` once in `load()` (emitting `"option_quotes_batch"` 200ms buckets without 26x full-file rescans), merges `rest_chain_snapshot_multiplane`, `rest_flow_gapfill`, `rest_macro_reference`, and emits `"flow_shadow"` rows covering `self.tickers`, `0DTE/7D/30D`, and schema-inspected optional columns `size_greater_than_oi, open_interest, contains_stock_leg, nbbo_bid_usd, nbbo_ask_usd`.

- [ ] **Step 1: Write failing tests in `tests/collector/test_relay_dual_lane_and_feeds.py`**

Cover:
1. `test_relay_snapshot_lane_survives_stream_queue_overflow_and_preserves_empty_ticker_macro_ref`: overflow a client's `maxsize=5` stream queue with 50 `stock_trades` ticks after publishing `macro_ref` (`ticker=""`, `kind="sofr"`) and three `chain_snapshot_multiplane` expiries (`0dte`, `7d`, `30d`); assert all 4 snapshots arrive intact ahead of stream ticks and `GET /snapshots` returns all 4.
2. `test_relay_batch_opt_in_vs_legacy_single_frame_and_no_false_seq_gap_storm`: connect Client A (`/relay`) and Client B (`/relay?batch=1&tickers=SPX`), publish 500 `AAPL` flow frames (filtered out) + 10 `SPX` frames; assert Client A receives 10 single dict frames, Client B receives `relay_batch` frames triggering `on_update` once per batch, and `GET /snapshots` is called `0` extra times after initial cutover.
3. `test_parquet_replay_shadow_sidecars_preserve_chunk_anchors_and_project_5_micro_flow_columns`: build synthetic Hive archive with pre-open `09:20` `rest_macro_reference`, `ws_option_quotes`, `rest_chain_snapshot_multiplane`, and `ws_flow` containing `nbbo_bid_usd/nbbo_ask_usd/size_greater_than_oi`; assert `CoreEngine(include_skew_micro=False)` produces byte-identical M1 state under `include_shadow_sidecars=False` vs `True` while `flow_shadow` delivers all 5 microstructure columns.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/collector/test_relay_dual_lane_and_feeds.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement dual-lane `ThinRelayHub` and batch/sidecar-capable `RelayLiveFeed` & `ParquetReplayFeed`**

- [ ] **Step 4: Run relay, replay, and spatial field regression tests**

Run: `../../.venv/bin/pytest tests/collector/test_relay_dual_lane_and_feeds.py tests/collector/test_relay_bootstrap.py tests/core/test_replay_and_runtime.py tests/core/test_spatial_field.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add collector/relay.py core/engine/feeds.py tests/collector/test_relay_dual_lane_and_feeds.py
git commit -m "feat(relay,feeds): add dual-lane snapshot priority, opt-in micro-batching, and shadow sidecar feeds

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: collector
YHS-Intent: Guarantee lossless multi-plane snapshots and 5Hz L1 delivery while keeping legacy single-frame feeds untouched"
```

---

### Task 4: `core/variance_clock/` — Calendar (PM `16:00` vs AM `09:30` Settlement), BV-FFF Seasonality, Event Jump Extractor & Variance Clock

**Files:**
- Create: `core/variance_clock/__init__.py`
- Create: `core/variance_clock/contracts.py`
- Create: `core/variance_clock/calendar.py`
- Create: `core/variance_clock/seasonality.py`
- Create: `core/variance_clock/events.py`
- Create: `core/variance_clock/clock.py`
- Test: `tests/core/test_variance_clock.py`

**Interfaces:**
- Produces in `core/variance_clock/contracts.py`:
  - `ClockParams(frozen=True)`: `clock_mode: str = "variance_clock"`, `w_overnight: float = 0.22`, `w_auc_rth: float = 0.045`, `auc_friday_opex_mult: float = 1.35`, `w_weekend_day: float = 1e-6`, `trading_days_per_year: float = 252.0`, `u_curve_mode: str = "parametric_biexp"`, `u_base: float = 0.55`, `u_open_amp: float = 1.85`, `u_open_decay: float = 0.08`, `u_close_amp: float = 2.40`, `u_close_decay: float = 0.06`, `fff_harmonics: int = 2`, `event_aftershock_sec: float = 900.0`, `event_decay_shape: str = "linear"`, `event_baseline_mode: str = "nearest_clean_pair"`.
  - `ScheduledEvent(frozen=True)`: `event_id: str`, `scheduled_at_utc: datetime`, `variance_jump: float`, `aftershock_sec: float = 900.0`, `source: str = "term_structure"`.
  - `EffectiveTimeReading(frozen=True)`: `tau_eff_diff: float`, `tau_act365: float`, `event_var_sum: float`, `clock_speed_per_rth_min: float`, `rth_progress_u: float`, `is_rth: bool`.
- Produces in `core/variance_clock/`:
  - `rth_session_bounds_et(session_date: date, early_close_dates: frozenset[date] = ...) -> tuple[datetime, datetime]`
  - `expiry_settlement_utc(expiry_date: date, settlement: str = "PM_CLOSE", early_close_dates: frozenset[date] = ...) -> datetime` (`"PM_CLOSE"` -> `16:00 ET` / `13:00 ET` half-day; `"AM_OPEN"` -> `09:30 ET` SOQ for AM-only `SPX`).
  - `fit_fff_intraday_density(intraday_5m_returns: list[list[float]], harmonics: int = 2, grid_points: int = 391) -> tuple[float, ...]`
  - `extract_event_variance_jumps(expiry_nodes: list[tuple[datetime, float, float]], event_times_utc: list[tuple[str, datetime]], aftershock_sec: float = 900.0) -> list[ScheduledEvent]`
  - `VarianceClock.effective_time(now_utc: datetime, expiry_utc: datetime, events: tuple[ScheduledEvent, ...] = (), *, include_closing_auction: bool = True, ...) -> EffectiveTimeReading` & `to_act365_iv(sigma_eff: float, tau_eff_diff: float, tau_act365: float) -> float`.

- [ ] **Step 1: Write failing tests in `tests/core/test_variance_clock.py`**

Cover:
1. `test_intraday_u_curve_auction_mass_and_am_vs_pm_settlement`: verify `09:30` 0DTE `tau_eff_diff == pytest.approx(0.78 / 252.0, rel=1e-4)`, `15:59:59 ET` retains discrete auction mass, and `"AM_OPEN"` expiry excludes expiry-day RTH session variance compared to `"PM_CLOSE"`.
2. `test_event_variance_is_separated_from_tau_eff_diff_and_decays_in_aftershock`: verify next-day CPI (`0.0095 ** 2`) leaves `tau_eff_diff` unchanged while populating `event_var_sum` and decaying `50%` at `+450s` and `0.0` at `+900s`.
3. `test_extract_event_variance_jumps_from_straddling_expiries`: recover `9.025e-5` jump from synthetic `(1d, 2d, 5d)` total variances with zero hardcoded constant.
4. `test_fff_bipower_variation_calibration_resists_single_bar_jump_and_integrates_to_one` & `test_early_close_half_day_and_dual_clock_variance_conservation`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_variance_clock.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/variance_clock/` pure-stdlib modules**

- [ ] **Step 4: Run `test_variance_clock.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_variance_clock.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 4**

```bash
git add core/variance_clock/ tests/core/test_variance_clock.py
git commit -m "feat(core): add variance_clock package with diffusive/event separation, AM/PM settlement, and FFF calibrator

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Model intraday U-curve, closing auction mass, AM/PM settlement, and model-free event variance jumps"
```

---

### Task 5: `core/vol_surface/cleaner.py` — `SPXW` Root Deduplicator, 4-Stage Quote Sanitizer, SOFR Huber IRLS, BAW EEP & Hildreth Zero-Strike-Anchored Convex Projection

**Files:**
- Create: `core/vol_surface/__init__.py`
- Create: `core/vol_surface/contracts.py`
- Create: `core/vol_surface/cleaner.py`
- Test: `tests/core/test_vol_surface_cleaner.py`

**Interfaces:**
- Produces in `core/vol_surface/contracts.py`:
  - `CleanerParams(frozen=True)`, `SurfaceParams(frozen=True)`, `RawStrikeQuote(frozen=True)`, `CleanSliceQuotes(frozen=True)`, `EssviSlice(frozen=True)`, `ShadowGreeksSlice(frozen=True)`, `CrossTermFeatures(frozen=True)`.
- Produces in `core/vol_surface/cleaner.py`:
  - `pair_raw_contracts_to_strikes(contracts: list[dict[str, Any]], *, ticker: str = "SPX") -> tuple[list[RawStrikeQuote], str]` (on SPX, strips `SPX` AM rows whenever `SPXW` PM rows exist so 3rd-Friday slices never duplicate strikes or mix AM/PM roots!).
  - `compute_adaptive_microprice(bid: float, ask: float, bid_size: int | None, ask_size: int | None, tick_size: float, cap_half_ticks: float = 0.5) -> tuple[float, float, float | None, str]`
  - `extract_forward_df_sofr_irls(...) -> tuple[float, float]`
  - `baw_otm_eep_approx(...) -> float`
  - `project_arbitrage_free_calls(strikes: list[float], raw_calls: list[float], weights: list[float], forward: float, df: float) -> tuple[float, ...]` (anchors $(K_0=0, C_0=DF\cdot F)$ so $K_{i+1}P_i \le K_i P_{i+1}$ via pure-stdlib Hildreth dual coordinate ascent).
  - `clean_option_slice(...) -> CleanSliceQuotes`.

- [ ] **Step 1: Write failing tests in `tests/core/test_vol_surface_cleaner.py`**

Cover:
1. `test_pair_raw_contracts_filters_3rd_friday_am_spx_collision_and_adaptive_microprice_handles_none_sizes`: verify 4-row-per-strike `SPX + SPXW` input collapses cleanly to 1 `SPXW` `RawStrikeQuote` per strike with `"PM_CLOSE"`, and `None` sizes yield `micro_mode == "mid_only"`.
2. `test_hildreth_projection_preserves_true_bsm_put_wing_and_repairs_butterfly_glitch`: exact BSM curve across `5700..6300` projected within `< 1e-10` (`K_{i+1}P_i <= K_i P_{i+1}` verified), and perturbed butterfly glitch repaired to `< 1e-9`.
3. `test_sofr_anchored_irls_resists_0dte_df_collinearity_and_stale_pair_outlier` & `test_american_equity_slice_subtracts_pv_dividends_and_nonnegative_baw_eep`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_cleaner.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/vol_surface/contracts.py` and `cleaner.py`**

- [ ] **Step 4: Run `test_vol_surface_cleaner.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_cleaner.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 5**

```bash
git add core/vol_surface/ tests/core/test_vol_surface_cleaner.py
git commit -m "feat(core): add SPXW-safe 4-stage option quote cleaner and Hildreth no-arbitrage convex projector

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Sanitize multi-plane option chains without SciPy, 3rd-Friday root collisions, or zero-strike put distortion"
```

---

### Task 6: `core/vol_surface/inversion.py` & `shadow_greeks.py` — Dual-Mode Jäckel/`erfcx` Inverter & Curvature-Complete SSR Shadow Greeks

**Files:**
- Create: `core/vol_surface/inversion.py`
- Create: `core/vol_surface/shadow_greeks.py`
- Test: `tests/core/test_vol_surface_inversion_and_greeks.py`

**Interfaces:**
- Produces in `core/vol_surface/inversion.py`: `erfcx_safe`, `jaeckel_2017_normal_iv`, `normal_to_lognormal_iv_4th`, `invert_lognormal_iv`.
- Produces in `core/vol_surface/shadow_greeks.py`: `compute_regularized_shadow_greeks` (enforcing $w_{reg}$, $\frac{d\sigma_{eff}}{dF}$, curvature-complete $\frac{d^2\sigma_{eff}}{dF^2} = \frac{\partial_{kk}\sigma_{eff} - (R_\tau\psi_\tau - \partial_k\sigma_{eff})}{F^2}$, and $+DF\cdot\varphi(d_1)\frac{d_2}{2\tau_{reg}}$ physical-time `charm_per_rth_min`) and `RealizedSsrTracker`.

- [ ] **Step 1: Write failing tests in `tests/core/test_vol_surface_inversion_and_greeks.py`**

Cover:
1. `test_erfcx_safe_and_jaeckel_bachelier_roundtrip_to_machine_precision` (`x=50.0` no overflow, `< 1e-13` Bachelier roundtrip).
2. `test_dual_mode_lognormal_inversion_eliminates_small_tau_cancellation_and_masks_extreme_tails` (`T-90m`, `T-15m`, `T-12s`, and `|d_N| > 12.0` -> `0.0`).
3. `test_shadow_greeks_converge_atm_gamma_fix_charm_sign_and_include_smile_curvature` (`T-12s` regularized ATM Gamma `< 0.04`, OTM Call `charm_per_rth_min < 0`, positive `d2sigma_dk2` adds `vega_reg * d2sigma_dk2 / F**2`).
4. `test_realized_ssr_tracker_recovers_synthetic_sticky_strike_vs_super_skew`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_inversion_and_greeks.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `inversion.py` and `shadow_greeks.py`**

- [ ] **Step 4: Run `test_vol_surface_inversion_and_greeks.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_inversion_and_greeks.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 6**

```bash
git add core/vol_surface/ tests/core/test_vol_surface_inversion_and_greeks.py
git commit -m "feat(core): add dual-mode Jäckel/erfcx IV inverter and curvature-complete SSR shadow Greeks

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Eliminate 0DTE tail IV cancellation, ATM Gamma/Charm singularities, and missing smile-curvature bias"
```

---

### Task 7: `core/vol_surface/essvi.py`, `svi_jw.py` & `cross_term.py` — Multi-Plane eSSVI, SVI-JW Fallback & Event-Stripped Cross-Term Factors

**Files:**
- Create: `core/vol_surface/essvi.py`
- Create: `core/vol_surface/svi_jw.py`
- Create: `core/vol_surface/cross_term.py`
- Test: `tests/core/test_essvi_and_cross_term.py`

**Interfaces:**
- Produces `brent_minimize_bounded`, `calibrate_multiplane_essvi`, `eliminate_svi_butterfly_via_jw`, `solve_fixed_delta_iv`, and `extract_cross_term_features` (decoupled `sos_pl_magnitude` + `short_skew_polarity`, `clean_iv_ratio_short_long`, `fwd_var_concavity`, `norm_rr25_spread`, `tail_bf25_spread`, `call_skew_inversion_7_30`, `ssr_wedge`).

- [ ] **Step 1: Write failing tests in `tests/core/test_essvi_and_cross_term.py`**

Cover:
1. `test_sequential_essvi_guarantees_butterfly_and_calendar_no_arbitrage_across_three_planes` (`min g(k) >= -1e-10`, `psi * (1 + |rho|) < 4`, `w_30d >= w_7d >= w_0dte`).
2. `test_cross_term_reproduces_cpi_clean_iv_and_power_law_skew_of_skew_benchmarks` (`clean_iv_7d ≈ 0.1540`, `ratio ≈ 1.091`, `alpha ≈ 0.409`, `sos_pl_magnitude ≈ 0.364`, `polarity == -1`).
3. `test_equity_call_skew_inversion_preserves_positive_sos_magnitude` & `test_svi_jw_fallback_eliminates_local_butterfly_violation_on_kinked_0dte_wing`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_essvi_and_cross_term.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `essvi.py`, `svi_jw.py`, and `cross_term.py`**

- [ ] **Step 4: Run `test_essvi_and_cross_term.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_essvi_and_cross_term.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 7**

```bash
git add core/vol_surface/ tests/core/test_essvi_and_cross_term.py
git commit -m "feat(core): add sequential arbitrage-free eSSVI, SVI-JW fallback, and clean cross-term factors

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Calibrate static-arbitrage-free 0DTE/7D/30D surfaces and extract event-stripped Skew-of-Skew factors"
```

---

### Task 8: `core/quote_microstructure/` & AST Guard — ToD Spread Baseline, Adaptive Parity Wedge & Hysteretic Sweep Flow-VPIN

**Files:**
- Create: `core/quote_microstructure/__init__.py`
- Create: `core/quote_microstructure/contracts.py`
- Create: `core/quote_microstructure/tod_baseline.py`
- Create: `core/quote_microstructure/parity_wedge.py`
- Create: `core/quote_microstructure/flow_toxicity.py`
- Modify: `tests/core/test_replay_and_runtime.py:66-100`
- Test: `tests/core/test_quote_microstructure.py`

**Interfaces:**
- Produces `MicroGateParams`, `TodSpreadReading`, `ParityWedgeReading`, `FlowToxicityReading`, `TodBaselineStore`, `ParityAsymmetryTracker` (`"ws_l1_micro"` + 3-observable `"mid_cw_retreat_fallback"`), and `SingleLegFlowToxicityTracker` (single-leg filter, `nbbo_penetration_share`, OI-weighted `OOI`, Schmitt-latched `SweepFlowVPIN`).
- Extends `layer1` tuple in `tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports` with `("variance_clock", "vol_surface", "quote_microstructure")` and verifies zero `duckdb`/`httpx`/`numpy`/`scipy` imports inside `core/variance_clock`, `core/vol_surface`, `core/quote_microstructure`, and `core/skew_funnel`.

- [ ] **Step 1: Write failing tests in `tests/core/test_quote_microstructure.py` and extend AST guard**

Cover cold-start `< 5` sessions (`TOD_WARMUP`), event-day exclusion, midday spread normalization, multi-leg package rejection, VPIN Schmitt hysteresis (`0.88 / 0.72`), `mid_only` CW wedge + Delta-adjusted quote retreat + flow penetration fallback, and AST sibling isolation.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports -v`
Expected: FAIL.

- [ ] **Step 3: Implement `core/quote_microstructure/` pure-stdlib modules**

- [ ] **Step 4: Run microstructure and AST modularity tests**

Run: `../../.venv/bin/pytest tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 8**

```bash
git add core/quote_microstructure/ tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py
git commit -m "feat(core): add quote_microstructure ToD spread baseline, parity wedge, and hysteretic flow VPIN

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Separate toxic single-leg sweep adverse selection from midday lulls and multi-leg retail spreads"
```

---

### Task 9: `core/skew_funnel/` & `core/engine/runtime.py` — `SkewExperimentConfig` + `ParamControlSpec`, Fast/Slow L1 Hot-Overlay State Machine, F0–F4 Funnel & Clock-Isolated `SkewMicroPlugin`

**Files:**
- Create: `core/skew_funnel/__init__.py`
- Create: `core/skew_funnel/config.py`
- Create: `core/skew_funnel/contracts.py`
- Create: `core/skew_funnel/pipeline.py`
- Create: `core/skew_funnel/plugin.py`
- Modify: `core/engine/runtime.py`
- Test: `tests/core/test_skew_funnel_and_plugin.py`

**Interfaces:**
- Produces in `core/skew_funnel/`:
  - `ParamControlSpec(frozen=True)`, `SignalFunnelParams(frozen=True)` (including `eval_interval_ms: int = 1000`), `SkewExperimentConfig(frozen=True)` (`.stage1_hash()`, `.stage2_hash()`, `.full_hash()`, `.from_overrides()`, `get_tunable_param_schema()`).
  - `SkewScreeningFunnel.evaluate_ticker(...) -> SkewSignalPacket` (`F0 -> F4` with full `FunnelTrace` & representative `ATM / 25Δ Put / 25Δ Call` `ShadowGreeksSlice` summary).
  - `SkewMicroPlugin` (`100%` pure stdlib): maintains per-`(ticker, plane_slot)` `limit=600` chain skeleton (`on_multiplane_chain`), overlays `200ms` `option_quotes_batch` BBO + L1 sizes in-place (`on_option_quotes_batch`), consumes `flow` + `flow_gapfill` + `flow_shadow` (`FlowAggregateDiffer` deduplicated) and `macro_ref` (`SOFR`, `dividends`, `stock_earnings`, `economic_calendar`), and evaluates on `eval_interval_ms` cadence or immediate `has_sweep=True` single-leg trigger.
- Produces in `core/engine/runtime.py`:
  - `CoreEngine(..., include_skew_micro: bool = False, skew_config: SkewExperimentConfig | None = None)`: routes `"option_quotes_batch"`, `"chain_snapshot_multiplane"`, `"flow_gapfill"`, `"macro_ref"`, and `"flow_shadow"` **directly to `self.skew_micro` before `self.clock.advance()`** so `CoreEngine.clock`, `open_0930`, and all legacy M1 / `SpatialField` / `GreekSurface` states remain 100% invariant to sidecar traffic!

- [ ] **Step 1: Write failing tests in `tests/core/test_skew_funnel_and_plugin.py`**

Cover:
1. `test_config_stage1_vs_stage2_hashes_and_tunable_schema_completeness`.
2. `test_f0_rejects_preopen_0930_degenerate_and_stale_source_at_slices`.
3. `test_fast_slow_l1_hot_overlay_updates_skeleton_quotes_and_triggers_f0_to_f4_on_sweep`: seed `(0dte, 7d, 30d)` `chain_snapshot_multiplane`, push `200ms` `option_quotes_batch` widening OTM Put Ask with heavy Ask-side L1 imbalance + single-leg sweep `flow`, assert `"ws_l1"` mode activates and `F4` emits `DIRECTIONAL_TAIL_ALERT`.
4. `test_core_engine_sidecar_events_do_not_drift_legacy_clock_or_m1_overlays`: feed identical shared events to `e_ctrl = CoreEngine(include_skew_micro=False)` and `e_shdw = CoreEngine(include_skew_micro=True)` while injecting pre-open `macro_ref` + `option_quotes_batch` + `chain_snapshot_multiplane` + `flow_gapfill` into `e_shdw`; assert all M1 overlay payloads (`gex_walls`, `em_bands`, `vwap`, `cp_net_flow`, `spatial_field`) and `clock_utc` match bit-for-bit!

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_skew_funnel_and_plugin.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement pure-stdlib `core/skew_funnel/` and clock-isolated `CoreEngine` wiring**

- [ ] **Step 4: Run funnel, AST, and runtime regression tests**

Run: `../../.venv/bin/pytest tests/core/test_skew_funnel_and_plugin.py tests/core/test_replay_and_runtime.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 9**

```bash
git add core/skew_funnel/ core/engine/runtime.py tests/core/test_skew_funnel_and_plugin.py
git commit -m "feat(core): add 5-layer skew funnel, L1 hot-overlay plugin, and clock-isolated CoreEngine routing

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: core
YHS-Intent: Fuse 600-contract multi-plane skeletons with 200ms L1 quotes at zero drift to existing M1 overlays"
```

---

### Task 10: `tools/skew_backtest_lab.py`, `tools/run_skew_sweep.py`, `tools/build_skew_tuner_report.py` & `tools/backfill_multiplane_chains.py` — Two-Stage Cached Sweep, Zero-CDN HTML Switch/Slider Tuner & Naive-ET-Safe `5m` Backfill CLI

**Files:**
- Create: `tools/skew_backtest_lab.py`
- Create: `tools/run_skew_sweep.py`
- Create: `tools/build_skew_tuner_report.py`
- Create: `tools/backfill_multiplane_chains.py`
- Test: `tests/tools/test_skew_backtest_and_backfill.py`

**Interfaces:**
- Produces in `tools/skew_backtest_lab.py` (keeping `duckdb`/`pyarrow` out of `core/`!):
  - `ArchiveSessionQualityGate`, `Stage1FeatureRow`, `build_or_load_stage1_cache`, `run_stage2_parameter_sweep` (strictly causal `[d - tod_lookback_sessions, d - 1]` ToD Median/MAD and trailing VPIN CDF, F0–F4 drop-off attribution, `5m..60m` hit-rate/MFE/MAE/IV-reversion metrics).
- Produces `tools/run_skew_sweep.py` & `tools/build_skew_tuner_report.py` (zero-CDN single-file interactive HTML with `core` + `latent` Switch/Slider controls rendered from `get_tunable_param_schema()`, `< 30 ms` JS Stage-2 re-evaluation, and one-click JSON config export).
- Produces `tools/backfill_multiplane_chains.py`:
  - Defaults to `interval="5m"` (avoiding `1m` 7-contract budget truncation), converts naive US-Eastern historical timestamps via `ZoneInfo("America/New_York") -> UTC`, enforces `<= 40 RPM`, `<= 2` concurrency, `202/429` backoff, and hard `--max-units` circuit breaker, writing isolated Hive tables under `data_lake/archive/backfill_multiplane_chains/` and `data_lake/archive/backfill_reference/`.

- [ ] **Step 1: Write failing tests in `tests/tools/test_skew_backtest_and_backfill.py`**

Cover:
1. `test_stage1_cache_hit_on_stage2_grid_sweep_and_causal_rolling_tod_zero_lookahead`.
2. `test_interactive_html_tuner_embeds_param_schema_controls_and_config_exporter`.
3. `test_backfill_runner_converts_naive_et_timestamps_to_utc_handles_202_429_and_enforces_max_units`: verify `"2026-12-18 09:35:00"` naive ET converts to `"2026-12-18T14:35:00Z"` (not `09:35Z`!), `09:30:00` degenerate bar is flagged, and `--max-units` halts cleanly.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/tools/test_skew_backtest_and_backfill.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `skew_backtest_lab.py`, `run_skew_sweep.py`, `build_skew_tuner_report.py`, and `backfill_multiplane_chains.py`**

- [ ] **Step 4: Run backtest & backfill tests**

Run: `../../.venv/bin/pytest tests/tools/test_skew_backtest_and_backfill.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 10**

```bash
git add tools/skew_backtest_lab.py tools/run_skew_sweep.py tools/build_skew_tuner_report.py tools/backfill_multiplane_chains.py tests/tools/test_skew_backtest_and_backfill.py
git commit -m "feat(tools): add two-stage skew backtest lab, interactive HTML tuner, and ET-safe 5m multiplane backfill

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: apps
YHS-Intent: Enable millisecond interactive hyperparameter tuning and historical multi-plane backtesting with zero lookahead"
```

---

### Task 11: `core/greek_surface/engine.py`, `core/skew_funnel/ab_compare.py`, `tools/run_shadow_ab.py` & `tools/build_shadow_ab_report.py` — Mac Control-vs-Shadow Live & Replay A/B Comparison Harness

**Files:**
- Modify: `core/greek_surface/engine.py`
- Create: `core/skew_funnel/ab_compare.py`
- Create: `tools/run_shadow_ab.py`
- Create: `tools/build_shadow_ab_report.py`
- Test: `tests/tools/test_shadow_ab_harness.py`

**Interfaces:**
- Produces in `core/greek_surface/engine.py`:
  - `get_realtime_overlay(self, ticker: str, active_slot: str = "0dte", *, peek: bool = False) -> dict[str, Any]` (`peek=True` computes/reads current overlay snapshot **without** pushing into `vanna_median`/`gamma_median` or mutating `last_flip_eval_ts`/`crossing_guard`, eliminating read-cadence state divergence!).
- Produces in `core/skew_funnel/ab_compare.py` (`100%` pure stdlib):
  - `RegressionParityCheck(frozen=True)`, `GreeksAbPoint(frozen=True)`, `SkewAbPoint(frozen=True)`, `SignalAbEntry(frozen=True)`, `ShadowAbComparator`:
    - `.record_checkpoint(shared_seq: int, ts_utc: datetime, control_state: dict[str, Any], shadow_state: dict[str, Any], control_greek_overlay: dict[str, Any], shadow_greek_overlay: dict[str, Any]) -> None`
    - Computes: (1) `regression_guard` exact equality across `spot`, `vwap`, `gex_walls`, `em_bands`, `cp_net_flow`, `greek_surface` 0DTE flips at matched `shared_seq`; (2) `greeks_comparison` (`ACT/365` B76 vs Variance-Clock SSR Curvature Shadow Greeks + tail `15:30–16:00 ET` singularity ratio + realized `1m / 5m` local Delta+Vega hedge residual RMSE as subsequent spot/IV ticks arrive); (3) `skew_comparison` (`SpatialField` RND asymmetry & 0DTE 25Δ spread vs 3-plane eSSVI `theta/rho/psi`, clean `R_IV_0_7`, `SoS_PL`, `ws_l1` vs `mid_only` wedge); (4) `signal_attribution` (`STRUCTURAL_SHIFT` / `FlipAlertEvent` vs `F4` signals + `F0–F4` `FunnelTrace` counts + rolling `5m, 10m, 20m, 30m, 60m` realized return/MFE/MAE/IV reversion).
- Produces `tools/run_shadow_ab.py` (`--mode live --hub-url ...` running dual `ControlArm` + `ShadowArm` feeds concurrently with `[d-20, d-1]` `TodBaselineStore` archive warmup, AND `--mode replay --session-date YYYY-MM-DD`, writing `ab_timeseries.parquet`, `ab_signals.parquet`, `ab_summary.json` to Mac `data_lake/shadow_ab/session_date=YYYY-MM-DD/`) & `tools/build_shadow_ab_report.py` (zero-CDN single-file HTML side-by-side comparison dashboard).

- [ ] **Step 1: Write failing tests in `tests/tools/test_shadow_ab_harness.py`**

Cover:
1. `test_greek_surface_peek_mode_does_not_mutate_rolling_median_or_crossing_guard`: call `get_realtime_overlay("SPX", peek=True)` 20 times across `> 2pt` spot moves and assert `vanna_median`, `gamma_median`, and `alerts` remain identical to an unpeeked instance.
2. `test_shadow_ab_runner_replay_and_live_mock_prove_zero_m1_regression_and_quantify_hedge_rmse`: run `ShadowAbRunner` over a synthetic session containing a spot drop + super-skew IV spike (`ΔIV = 2.0 * ψ * ΔlnF`) + tail `15:55 ET` convergence; assert `ab_summary["regression_diff_count"] == 0`, Shadow SSR+curvature Greeks achieve strictly lower `1m/5m` hedge residual RMSE and bounded tail ATM Gamma than Control B76 Greeks, and `shadow_ab_report.html` renders all 4 comparison panels cleanly.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/tools/test_shadow_ab_harness.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `peek=True` in `GreekSurfaceEngine`, `core/skew_funnel/ab_compare.py`, `tools/run_shadow_ab.py`, and `tools/build_shadow_ab_report.py`**

- [ ] **Step 4: Run full project test suite across `collector`, `core`, `tools`, and `web`**

Run: `../../.venv/bin/pytest -v`
Expected: PASS (all existing + new unit and integration tests green).

- [ ] **Step 5: Commit Task 11**

```bash
git add core/greek_surface/engine.py core/skew_funnel/ab_compare.py tools/run_shadow_ab.py tools/build_shadow_ab_report.py tests/tools/test_shadow_ab_harness.py
git commit -m "feat(apps): add Mac live/replay Control-vs-Shadow A/B comparison runner and zero-CDN dashboard

Agy-Conversation: 5dda590f-97b9-4254-b929-edb664a1da37
YHS-Module: apps
YHS-Intent: Benchmark new eSSVI shadow Greeks, skew factors, and F0-F4 signals head-to-head against legacy control stream"
```
