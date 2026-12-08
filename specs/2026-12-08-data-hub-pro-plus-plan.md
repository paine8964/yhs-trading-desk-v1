# Data Hub Pro+ Dual-Track Isolation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an isolated, quota-guarded Pro+ data collection track (`dealer_gex_live`, `dealer_heatmap_live` `gex`/`vex`, EOD `dealer_gex_history_1m`) and a `GET /capabilities` contract to the root Data Hub (`collector/` + `relay`) with zero regression to existing Pro collection or Mac M1 Live clients.

**Architecture:** Build a standalone `collector/pro_plus_poller.py` decoupled from `collector/intraday_poller.py`, writing to 4 isolated Hive Parquet V2 tables and publishing on 3 isolated Relay channels while reusing `YhsRestClient`'s global `<=45 RPM` / `<=3 concurrency` limiter and `ETag/304` cache. Seed quota and capability state from `/v1/discover`, gate non-SPX 0DTE polling via same-day heatmap `expirations` + daily 404 skip cache, and expose a closed-enum `GET /capabilities` contract for downstream `core/` and `web/`.

**Tech Stack:** Python 3.11+ (`asyncio`, `dataclasses`, `pathlib.Path`, `zoneinfo.ZoneInfo`), `httpx`, `websockets>=13`, `duckdb`, `pytest`, `pytest-asyncio`.

**Spec:** `specs/2026-12-08-data-hub-pro-plus-design.md`

## Global Constraints

- Hardware & cross-platform: Dell Windows 8G RAM native `.venv` (no Docker), Mac 16G dev/test; all paths via `pathlib.Path`, all file I/O explicit `encoding="utf-8"`, all market timezones via `ZoneInfo("America/New_York")`, all schema fields strictly `snake_case`.
- Account limits: shared `<= 60 RPM` (collector capped `<= 45 RPM`, `<= 3` concurrency); `flow` REST concurrency `= 1`; finite Pro monthly cap `100,000 units` vs paid Pro+ unlimited (`monthly_limit = None`).
- Memory & isolation: `RelayBootstrapCache` stays strictly `< 2MB` (never cache full `heatmap_live` matrices inside `/bootstrap/{ticker}`); never write Pro+ records into legacy `rest_dealer_gex` / `rest_dealer_heatmap` tables or publish on legacy `dealer_gex` / `dealer_heatmap` channels.
- Existing tests: `tests/collector/`, `tests/core/`, and `tests/web/` must remain 100% green with zero regression.
- Git commits: append `.agents/rules/tracker.md` trailers (`Agy-Conversation`, `YHS-Module`, `YHS-Intent`) to every commit.

## Review Focus

1. **`_discover_loaded` vs `quota_monthly_limit=None` sentinel collision**: Before `discover()` runs, `quota_monthly_limit` is `None` — must NOT be mistaken for unlimited Pro+ once `X-Quota-Remaining` header arrives with `< min_reserve`. (Pinned in Task 2)
2. **Independent `gex` vs `vex` `402/403` revocation & ETag keys**: Both share `/v1/derived/heatmap/{ticker}/live` and discover command `derived.dealer_heatmap_live`; if Nightwatch restricts `vex` alone with HTTP 403, `dealer_heatmap_live_vex` must self-stop (`tier_unavailable`) while `dealer_heatmap_live_gex` keeps running with independent ETag cache entries. (Pinned in Task 2 & Task 3)
3. **ET calendar date rollover resets intraday 0DTE caches**: On rollover from Tuesday (`TSLA` non-0DTE / 404-skipped) to Wednesday (`TSLA` 0DTE), `_expirations_by_ticker`, `_gex_live_404_skip`, and `_initial_probe_done` must reset so Wednesday `TSLA` is polled cleanly. (Pinned in Task 3)
4. **Mid-pagination quota breach during EOD `dealer_gex_history_1m`**: If `monthly_remaining` drops below `min_quota_reserve` halfway through a 7-page ticker backfill, abort and discard that incomplete ticker rather than writing a truncated day into `rest_dealer_gex_history_1m`. (Pinned in Task 2 & Task 4)
5. **Standalone `--archive-date` for historical dates where `expiry_breakdown` omits expired dates**: `EodArchiver` must NEVER call `get_expiry_breakdown()` for historical/post-close dates; it must check local raw heatmap JSONL first and otherwise call `history-1m` directly (0 units on 404/empty). (Pinned in Task 4)

---

### File Structure Map

| File | Action | Responsibility |
| :--- | :--- | :--- |
| `collector/config.py` | Modify | Parse and validate 8 backward-compatible `PRO_PLUS_*` `.env` settings |
| `.env.example` | Modify | Document `PRO_PLUS_*` defaults (`SPX,TSLA`, `60/300/600s`, `15000` reserve, EOD 1m backfill) |
| `collector/yhs_rest.py` | Modify | Discover capability/quota seeding (`_discover_loaded`), `has_quota_headroom()`, `is_capability_available()`, and 3 Pro+ REST methods (`get_dealer_gex_live`, `get_dealer_heatmap_live`, `get_dealer_gex_history_1m`) |
| `collector/pro_plus_poller.py` | Create | Standalone Pro+ RTH poller: per-channel `auto/true/false` gating, 3 independent loops, smart 0DTE eligibility gate, quota breaker, `402/403` self-shutdown, `get_status()` & `get_session_expirations()` |
| `collector/eod_archiver.py` | Modify | Add `"minute_at"` to Parquet V2 sort tiers; add quota-guarded `_backfill_dealer_gex_history_1m()` with 3-tier 0DTE check and `get_pro_plus_status()` |
| `collector/relay.py` | Modify | Whitelist 3 Pro+ `SNAPSHOT_CHANNELS` & 4 `ALLOWED_TODAY_STREAMS`; add `capabilities_provider` + `GET /capabilities` + `/health` summary |
| `collector/main.py` | Modify | Seed `discover` in `_run_production` & `_run_archive_only`; wire `ProPlusPoller`, `EodArchiver`, and `ThinRelayHub` capabilities aggregator; add low-cost 1-unit Pro+ probe in `--test-once` |
| `tests/collector/test_pro_plus_hub.py` | Create | Comprehensive unit & integration test suite covering all Pro+ contracts, edge cases, and DuckDB nested-array archival |
| `docs/decisions/004-data-hub-pro-plus-isolation.md` | Create | ADR documenting Pro+ isolation, smart 0DTE gate, quota breaker, and capability contract |
| `ROADMAP.md` | Modify | Record `collector v0.6` / `relay v0.6` milestone and rebuild `data_lake/dev_map.html` |

---

### Task 1: Pro+ Configuration & `.env.example`

**Files:**
- Modify: `collector/config.py:21-24`, `collector/config.py:70-105`, `collector/config.py:208-259`
- Modify: `.env.example:31-40`
- Test: `tests/collector/test_pro_plus_hub.py`

**Interfaces:**
- Consumes: existing `_parse_ticker_list`, `_parse_int`, `_parse_bool` in `collector/config.py`.
- Produces: `CollectorConfig` attributes:
  - `pro_plus_mode: str = "auto"` (`"auto" | "true" | "false"`)
  - `pro_plus_tickers: tuple[str, ...] = ("SPX", "TSLA")`
  - `pro_plus_gex_live_interval_sec: int = 60`
  - `pro_plus_heatmap_gex_interval_sec: int = 300`
  - `pro_plus_heatmap_vex_interval_sec: int = 600`
  - `pro_plus_min_quota_reserve: int = 15000`
  - `pro_plus_eod_history_1m_enabled: bool = True`
  - `pro_plus_eod_history_1m_tickers: tuple[str, ...] = ("SPX", "TSLA")`

- [ ] **Step 1: Write failing config tests in `tests/collector/test_pro_plus_hub.py`**

```python
from pathlib import Path
import pytest
from collector.config import load_config


def test_config_pro_plus_defaults_and_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for k in (
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED",
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS",
    ):
        monkeypatch.delenv(k, raising=False)

    env_default = tmp_path / "default.env"
    env_default.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    cfg = load_config(env_default)
    assert cfg.pro_plus_mode == "auto"
    assert cfg.pro_plus_tickers == ("SPX", "TSLA")
    assert cfg.pro_plus_gex_live_interval_sec == 60
    assert cfg.pro_plus_heatmap_gex_interval_sec == 300
    assert cfg.pro_plus_heatmap_vex_interval_sec == 600
    assert cfg.pro_plus_min_quota_reserve == 15000
    assert cfg.pro_plus_eod_history_1m_enabled is True
    assert cfg.pro_plus_eod_history_1m_tickers == ("SPX", "TSLA")

    env_custom = tmp_path / "custom.env"
    env_custom.write_text(
        "YHS_REST_API_KEY=sk_live_r\n"
        "PRO_PLUS_MODE=invalid_val\n"
        "PRO_PLUS_TICKERS=spx, nvda, spx\n"
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC=30\n"
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=180\n"
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC=900\n"
        "PRO_PLUS_MIN_QUOTA_RESERVE=20000\n"
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED=false\n"
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS=SPX\n",
        encoding="utf-8",
    )
    cfg2 = load_config(env_custom)
    assert cfg2.pro_plus_mode == "auto"
    assert cfg2.pro_plus_tickers == ("SPX", "NVDA")
    assert cfg2.pro_plus_gex_live_interval_sec == 30
    assert cfg2.pro_plus_heatmap_gex_interval_sec == 180
    assert cfg2.pro_plus_heatmap_vex_interval_sec == 900
    assert cfg2.pro_plus_min_quota_reserve == 20000
    assert cfg2.pro_plus_eod_history_1m_enabled is False
    assert cfg2.pro_plus_eod_history_1m_tickers == ("SPX",)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py::test_config_pro_plus_defaults_and_overrides -v`
Expected: FAIL with `AttributeError: 'CollectorConfig' object has no attribute 'pro_plus_mode'`

- [ ] **Step 3: Implement Pro+ config fields in `collector/config.py` and document in `.env.example`**

Add `DEFAULT_PRO_PLUS_TICKERS = ("SPX", "TSLA")`, add the 8 fields with default values to `CollectorConfig`, parse them in `load_config()` (normalizing `PRO_PLUS_MODE` to `"auto"` if not in `("auto", "true", "false")`; enforce minimums `10s` for `gex_live`, `60s` for `heatmap_gex`/`heatmap_vex`, `0` for `min_quota_reserve`), and add the commented `PRO_PLUS_*` section to `.env.example`. Note: pass `override=True` only when `env_path is not None`? No — keep `load_dotenv(dotenv_path=env_path, encoding="utf-8")` unchanged; clear `monkeypatch.delenv` in tests or note `load_dotenv` respects existing process env (in step 1 test, ensure `env_custom` runs cleanly with `monkeypatch.delenv` or `override` is not relied on—actually `load_dotenv(dotenv_path=...)` in `config.py` does NOT set `override=True`, so in the test clear env before calling `load_config(env_custom)` too? Wait: `load_dotenv` mutates `os.environ` when called on `env_default` ONLY for keys present in `env_default` (`YHS_REST_API_KEY`), so `PRO_PLUS_*` remain unset before `env_custom`!).

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py::test_config_pro_plus_defaults_and_overrides tests/collector/test_poller_v05.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add collector/config.py .env.example tests/collector/test_pro_plus_hub.py
git commit -m "feat(collector): add backward-compatible Pro+ configuration fields

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: collector
YHS-Intent: Add .env-driven Pro+ polling, quota reserve, and EOD 1m backfill config"
```

---

### Task 2: `YhsRestClient` Discover Seeding, Quota Headroom & Pro+ REST Methods

**Files:**
- Modify: `collector/yhs_rest.py:53-102`, `collector/yhs_rest.py:259-287`, `collector/yhs_rest.py:430-444`
- Test: `tests/collector/test_pro_plus_hub.py`

**Interfaces:**
- Consumes: `YhsRestClient.request_json`, `YhsRestClient._extract_next_cursor`, `RestResult`.
- Produces on `YhsRestClient`:
  - `quota_monthly_limit: int | None` (plus private `_discover_loaded: bool`)
  - `discover_capabilities: dict[str, dict[str, Any]]`
  - `seed_from_discover(discover_data: dict[str, Any]) -> None` (called automatically inside `discover()`)
  - `is_capability_available(command: str) -> bool`
  - `has_quota_headroom(min_reserve: int) -> bool`
  - `is_unlimited_quota() -> bool`
  - `async def get_dealer_gex_live(self, ticker: str) -> RestResult`
  - `async def get_dealer_heatmap_live(self, ticker: str, *, metric: str = "gex") -> RestResult`
  - `async def get_dealer_gex_history_1m(self, ticker: str, session_date: str, *, min_quota_reserve: int | None = None) -> list[dict[str, Any]] | None`

- [ ] **Step 1: Write failing REST unit tests in `tests/collector/test_pro_plus_hub.py`**

Add tests pinning:
1. `test_rest_discover_seeding_and_quota_headroom_sentinel`:
   - Before `discover()`: `last_quota_remaining = 5000`, `quota_monthly_limit = None`, `_discover_loaded = False` $\Rightarrow$ `has_quota_headroom(15000)` MUST return `False` (never mistake pre-discover `None` for unlimited!).
   - After `seed_from_discover` with `monthly_limit: 100000, monthly_remaining: 90000` and `capabilities_detail` containing `derived.dealer_gex_live (available: true)` and `derived.dealer_heatmap_live (available: false)`:
     - `is_unlimited_quota() is False`
     - `has_quota_headroom(15000) is True`
     - `client.last_quota_remaining = 14999` $\Rightarrow$ `has_quota_headroom(15000) is False`
     - `is_capability_available("derived.dealer_gex_live") is True`
     - `is_capability_available("derived.dealer_heatmap_live") is False`
     - `is_capability_available("derived.missing_cmd") is False`
   - After `seed_from_discover` with `monthly_limit: None, monthly_remaining: None`:
     - `is_unlimited_quota() is True`
     - `has_quota_headroom(15000) is True` even if `last_quota_remaining = 0`.
2. `test_rest_pro_plus_live_endpoints_and_distinct_etag_keys`:
   - `get_dealer_gex_live("SPX")` calls `request_json("GET", "/v1/derived/dealer-gex/SPX/live", use_etag=True)`.
   - `get_dealer_heatmap_live("SPX", metric="gex")` calls `request_json("GET", "/v1/derived/heatmap/SPX/live", params={"metric": "gex"}, use_etag=True)`.
   - `get_dealer_heatmap_live("SPX", metric="vex")` calls `request_json("GET", "/v1/derived/heatmap/SPX/live", params={"metric": "vex"}, use_etag=True)`.
   - `get_dealer_heatmap_live("SPX", metric="invalid")` raises `ValueError`.
   - Verify via mocked `_client.request` that `_etags` stores separate keys for `metric=gex` and `metric=vex` and sends distinct `If-None-Match` headers on second call.
3. `test_rest_dealer_gex_history_1m_pagination_and_quota_abort`:
   - Multi-page pagination sends ONLY `{"session_date": "2026-12-08"}` on page 1 and `{"session_date": "2026-12-08", "cursor": "c2"}` on page 2 (never `from`/`to`/`limit`), merges rows across pages (`data.get("rows") or data.get("items") or data.get("minutes")`).
   - When `min_quota_reserve=15000` and `last_quota_remaining` drops from `15005` to `14995` after page 1 (with `next_cursor="c2"` still pending), `get_dealer_gex_history_1m` aborts before page 2 and returns `None` (no partial-day leakage).

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -k "rest_" -v`
Expected: FAIL with `AttributeError` on missing `YhsRestClient` methods

- [ ] **Step 3: Implement discover seeding, headroom checks, and 3 Pro+ endpoints in `collector/yhs_rest.py`**

Key implementation details:
- In `YhsRestClient.__init__`: initialize `self._discover_loaded = False`, `self.quota_monthly_limit: int | None = None`, `self.discover_capabilities: dict[str, dict[str, Any]] = {}`.
- In `seed_from_discover(discover_data)`: set `_discover_loaded = True`; parse `quota = discover_data.get("quota") or {}`; set `quota_monthly_limit` (`int` or `None`); update `last_quota_remaining` from `quota.get("monthly_remaining")` if finite int; index `capabilities_detail` (list of dicts with `"command"`). If `capabilities_detail` is absent but `capabilities` (list of strings) is present, store `{"command": cmd, "available": True}` fallback.
- Call `self.seed_from_discover(data)` inside `discover()`.
- In `get_dealer_gex_history_1m`: extract rows via `data.get("rows") or data.get("items") or data.get("minutes") or (data if isinstance(data, list) else [])` (guarding `isinstance(..., list)`). Before each page request, if `min_quota_reserve is not None and not self.has_quota_headroom(min_quota_reserve): return None`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py tests/collector/test_poller_v05.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add collector/yhs_rest.py tests/collector/test_pro_plus_hub.py
git commit -m "feat(collector): add Pro+ REST endpoints, discover seeding, and quota headroom guards

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: collector
YHS-Intent: Implement dealer_gex_live, heatmap_live(gex/vex), history-1m, and quota guard"
```

---

### Task 3: Standalone `collector/pro_plus_poller.py` (Smart 0DTE Gate & Circuit Breakers)

**Files:**
- Create: `collector/pro_plus_poller.py`
- Test: `tests/collector/test_pro_plus_hub.py`

**Interfaces:**
- Consumes: `CollectorConfig` (Task 1), `YhsRestClient` Pro+ methods & `is_capability_available` / `has_quota_headroom` (Task 2), `JsonlAppender` (`collector/storage.py`), `ThinRelayHub.publish()` (`collector/relay.py`).
- Produces `ProPlusPoller(config: CollectorConfig, rest_client: YhsRestClient, relay: ThinRelayHub | None = None)`:
  - `async def run(self, stop_event: asyncio.Event) -> None`
  - `async def poll_heatmap_live_once(self, metric: str) -> None`
  - `async def poll_gex_live_once(self) -> None`
  - `def is_0dte_eligible_today(self, ticker: str, session_date: str) -> bool | None`
  - `def get_session_expirations(self, session_date: str) -> dict[str, set[str]]`
  - `def get_status(self) -> dict[str, Any]` (returns `{"mode": ..., "tickers": [...], "channels": {"dealer_gex_live": ..., "dealer_heatmap_live_gex": ..., "dealer_heatmap_live_vex": ...}, "today_0dte_eligible": {tk: bool|None}, "last_success_utc": {...}}`)
  - `def close(self) -> None`

- [ ] **Step 1: Write failing `ProPlusPoller` tests in `tests/collector/test_pro_plus_hub.py`**

Add tests pinning:
1. `test_pro_plus_poller_smart_0dte_gate_skips_tsla_tue_thu_and_polls_mwf`:
   - On Tuesday `2026-12-08`, `heatmap_live(gex)` returns `expirations=["2026-12-08", "2026-12-09"]` for `SPX` and `expirations=["2026-12-09", "2026-12-11"]` for `TSLA`.
   - After `poll_heatmap_live_once("gex")`, `get_status()["today_0dte_eligible"] == {"SPX": True, "TSLA": False}`.
   - Running `poll_gex_live_once()` calls `get_dealer_gex_live("SPX")` once and makes **0 calls** for `TSLA`.
   - Verify JSONL written to `rest_dealer_heatmap_live_gex.jsonl` and `rest_dealer_gex_live.jsonl` (never `rest_dealer_gex.jsonl` or `rest_dealer_heatmap.jsonl`), and Relay published ONLY `dealer_heatmap_live_gex` and `dealer_gex_live`.
   - On ET rollover to Wednesday `2026-12-09`, caches reset: `TSLA` returns `expirations=["2026-12-09", "2026-12-11"]` $\Rightarrow$ `poll_gex_live_once()` polls BOTH `SPX` and `TSLA`.
2. `test_pro_plus_poller_404_daily_skip_cache`:
   - If `dealer_gex_live` returns HTTP `404` for `TSLA` on a day without heatmap probe, subsequent `poll_gex_live_once()` calls on the same `session_date` make 0 further requests for `TSLA` and mark `today_0dte_eligible["TSLA"] is False`.
3. `test_pro_plus_poller_quota_breaker_pauses_and_resumes`:
   - When `rest.has_quota_headroom(15000)` returns `False`, `poll_gex_live_once()` and `poll_heatmap_live_once("gex")` make 0 REST calls and report channel status `"paused_quota"`.
   - When quota recovers (`has_quota_headroom` returns `True`), next cycle resumes and status returns to `"active"`.
4. `test_pro_plus_poller_403_isolates_vex_without_stopping_gex`:
   - `get_dealer_heatmap_live("SPX", metric="vex")` raises HTTP `403`.
   - `dealer_heatmap_live_vex` transitions to `"tier_unavailable"` (subsequent cycles skip it with 0 calls), while `dealer_heatmap_live_gex` and `dealer_gex_live` remain `"active"` and unaffected.
5. `test_pro_plus_poller_mode_auto_true_false_gating`:
   - `PRO_PLUS_MODE=false` $\Rightarrow$ all 3 channels `"disabled"`, `run()` exits cleanly / spawns 0 polling tasks.
   - `PRO_PLUS_MODE=auto` with only `derived.dealer_gex_live` available $\Rightarrow$ `dealer_gex_live="active"`, both heatmap channels `"tier_unavailable"`.
   - `PRO_PLUS_MODE=true` with discover empty $\Rightarrow$ all 3 channels `"active"` (bypasses discover gating until runtime 402/403).

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -k "pro_plus_poller" -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'collector.pro_plus_poller'`

- [ ] **Step 3: Create `collector/pro_plus_poller.py`**

Implement `ProPlusPoller` cleanly following the exact interfaces above:
- 3 dedicated `JsonlAppender` instances (`rest_dealer_gex_live`, `rest_dealer_heatmap_live_gex`, `rest_dealer_heatmap_live_vex`, `flush_every=1`).
- Per-channel status dict initialized in `__init__` from `config.pro_plus_mode` + `rest.is_capability_available(...)`.
- `_maybe_rollover_session(session_date)` clears `_expirations_by_ticker`, `_gex_live_404_skip`, and resets `_initial_probe_done = asyncio.Event()`.
- In `run(stop_event)`: spawn tasks ONLY for channels whose initial status is `"active"`. In the `gex-live` loop, if `dealer_heatmap_live_gex` is `"active"`, await `asyncio.wait_for(self._initial_probe_done.wait(), timeout=25.0)` (ignoring TimeoutError) on first RTH cycle before polling `gex-live` so `TSLA` gets its `expirations` before any 0DTE check.
- On `HTTP 402` or `HTTP 403`: set channel status to `"tier_unavailable"`, log a single warning, return cleanly so that channel's loop terminates without raising or touching sibling loops.
- On `304 Not Modified`: skip writing and skip publishing (0 units, no duplicate JSONL lines).

- [ ] **Step 4: Run tests to verify they pass**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add collector/pro_plus_poller.py tests/collector/test_pro_plus_hub.py
git commit -m "feat(collector): add isolated ProPlusPoller with smart 0DTE gate and breakers

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: collector
YHS-Intent: Isolate Pro+ live polling with 0DTE gating, quota breaker, and 403 shutdown"
```

---

### Task 4: `EodArchiver` 1m Official History Backfill & Nested-Matrix Parquet V2 Archival

**Files:**
- Modify: `collector/eod_archiver.py:32-104`, `collector/eod_archiver.py:325-345`
- Test: `tests/collector/test_pro_plus_hub.py`

**Interfaces:**
- Consumes: `YhsRestClient.get_dealer_gex_history_1m`, `is_capability_available`, `has_quota_headroom` (Task 2); optional `expirations_provider: Callable[[str], dict[str, set[str]]] | None` (Task 3).
- Produces on `EodArchiver`:
  - `__init__(self, config: CollectorConfig, rest_client: YhsRestClient, *, expirations_provider: Callable[[str], dict[str, set[str]]] | None = None)`
  - `def get_pro_plus_status(self) -> str` (returns `"disabled" | "active" | "paused_quota" | "tier_unavailable"` for `dealer_gex_history_1m`)
  - `async def _backfill_dealer_gex_history_1m(self, session_date: str) -> None`

- [ ] **Step 1: Write failing EOD archiver tests in `tests/collector/test_pro_plus_hub.py`**

Add tests pinning:
1. `test_eod_archiver_backfills_history_1m_respecting_0dte_and_historical_dates`:
   - With `expirations_provider` returning `{"SPX": {"2026-12-08"}, "TSLA": {"2026-12-09"}}` on Tuesday `2026-12-08`, `_backfill_dealer_gex_history_1m("2026-12-08")` calls `get_dealer_gex_history_1m("SPX", "2026-12-08", min_quota_reserve=15000)` and makes **0 calls** for `TSLA` and **0 calls** to `get_expiry_breakdown`.
   - Standalone historical run (`expirations_provider=None`) with NO local heatmap file for `"2026-11-12"`: calls `get_dealer_gex_history_1m` directly (never `get_expiry_breakdown`), handles `404` on `TSLA` silently, writes `SPX` minutes to `rest_dealer_gex_history_1m.jsonl`, converts to Hive `archive/rest_dealer_gex_history_1m/session_date=2026-11-12/part-0.parquet` sorted ascending by `minute_at`.
   - Standalone historical run WITH local `raw/2026-12-08/rest_dealer_heatmap_live_gex.jsonl` showing `TSLA` has no `"2026-12-08"` expiration $\Rightarrow$ skips `TSLA` with 0 API calls!
2. `test_eod_archiver_history_1m_quota_buffer_and_403_isolation`:
   - If `has_quota_headroom(min_reserve + 100)` is `False`, skips backfill, sets `get_pro_plus_status() == "paused_quota"`, and still archives `rest_bars_1m` & other streams cleanly.
   - If `get_dealer_gex_history_1m` returns `None` (mid-pagination quota abort), writes 0 lines for that ticker and sets `get_pro_plus_status() == "paused_quota"`.
   - If `HTTP 403` occurs, sets `get_pro_plus_status() == "tier_unavailable"` without breaking `archive_session()`.
3. `test_eod_archiver_converts_nested_heatmap_live_matrices_to_parquet_v2`:
   - Write multi-ticker (`SPX` with 3 expirations, `TSLA` with 2 expirations) nested 2D array records (`strikes_usd: [[...]]`, `net_usd: [[...]]`) into `rest_dealer_heatmap_live_gex.jsonl` and `rest_dealer_heatmap_live_vex.jsonl`, plus `rest_dealer_gex_live.jsonl`.
   - Run `archive_session("2026-12-08", skip_backfill=True)`.
   - Verify all 3 Hive Parquet files exist under `archive/<stream>/session_date=2026-12-08/part-0.parquet` and DuckDB reads back exact `ticker`, `metric`, `data.expirations`, `data.strikes_usd`, `data.net_usd` without errors.

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -k "eod_archiver" -v`
Expected: FAIL with `TypeError` / `AttributeError`

- [ ] **Step 3: Implement EOD 1m backfill & sort tier in `collector/eod_archiver.py`**

Key details:
- Add `"minute_at"` to the timestamp tuple in `_build_cleaned_sorted_query` `sort_tiers`.
- Compute initial `_history_1m_status` from `config.pro_plus_eod_history_1m_enabled`, `config.pro_plus_mode`, and `rest.is_capability_available("derived.dealer_gex_history_1m")` (re-evaluated dynamically in `get_pro_plus_status()` unless latched to `"tier_unavailable"` or `"paused_quota"`).
- In `archive_session(..., skip_backfill=False)`: call `await self._backfill_dealer_gex_history_1m(target_date)` after `_backfill_volatility(target_date)` (wrapped so errors never abort Parquet conversion).
- Helper `_local_heatmap_expirations(session_date, ticker) -> set[str] | None`: scans `raw/{session_date}/rest_dealer_heatmap_live_gex.jsonl` then `rest_dealer_heatmap.jsonl` if present.
- Before calling `get_dealer_gex_history_1m(ticker, session_date, min_quota_reserve=reserve)`, check `rest.has_quota_headroom(reserve + 100)`. Only append rows to `rest_dealer_gex_history_1m.jsonl` when a non-`None` complete list is returned!

- [ ] **Step 4: Run tests to verify they pass**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add collector/eod_archiver.py tests/collector/test_pro_plus_hub.py
git commit -m "feat(collector): add EOD 1m Dealer GEX backfill and nested heatmap Parquet archival

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: collector
YHS-Intent: Backfill 1m official Dealer GEX ground truth and archive Pro+ Hive tables"
```

---

### Task 5: `ThinRelayHub` `/capabilities` Contract & `collector/main.py` Orchestration

**Files:**
- Modify: `collector/relay.py:39-60`, `collector/relay.py:105-120`, `collector/relay.py:235-285`
- Modify: `collector/main.py:12-20`, `collector/main.py:77-182`
- Test: `tests/collector/test_pro_plus_hub.py`

**Interfaces:**
- Consumes: `ProPlusPoller.get_status()`, `ProPlusPoller.get_session_expirations()`, `EodArchiver.get_pro_plus_status()`, `YhsRestClient.quota_monthly_limit`, `last_quota_remaining`, `is_unlimited_quota()`.
- Produces:
  - `ThinRelayHub(config: CollectorConfig, *, capabilities_provider: Callable[[], dict[str, Any]] | None = None)`
  - HTTP `GET /capabilities` returning the exact JSON schema in Spec §5.5 (`session_date`, `is_rth`, `account`, `pro_plus`, `ts_utc`).
  - HTTP `GET /health` augmented with `"pro_plus_channels"` summary dict (preserving all existing keys).
  - `collector/main.py` helper `build_capabilities_snapshot(config, rest, pro_plus_poller, archiver) -> dict[str, Any]` for clean testability.

- [ ] **Step 1: Write failing Relay `/capabilities` and `main.py` wiring tests in `tests/collector/test_pro_plus_hub.py`**

Add tests pinning:
1. `test_relay_pro_plus_channels_snapshots_today_and_bootstrap_isolation`:
   - Publish `dealer_gex_live`, `dealer_heatmap_live_gex`, `dealer_heatmap_live_vex` on `ThinRelayHub`.
   - Verify all 3 appear in `GET /snapshots`, all 4 new stream names are accepted by `GET /today/{stream}` (HTTP 200), AND `GET /bootstrap/SPX` payload stays untouched (does NOT embed large `heatmap_live` arrays; existing keys preserved).
2. `test_relay_capabilities_and_health_endpoints`:
   - Wire `capabilities_provider` using `build_capabilities_snapshot(...)` into `ThinRelayHub`.
   - Assert `GET /capabilities` returns HTTP 200 with exact schema: `session_date`, `is_rth` (`bool`), `account` (`monthly_limit`, `monthly_remaining`, `is_unlimited`, `pro_plus_min_reserve`), `pro_plus` (`mode`, `tickers`, `channels` containing all 4 keys with values in `{"disabled", "active", "paused_quota", "tier_unavailable"}`, `today_0dte_eligible` containing every configured ticker as `bool | None`), `ts_utc`.
   - Assert `GET /health` preserves all existing fields AND includes `pro_plus_channels`.
   - Assert `GET /capabilities` enforces `RELAY_TOKEN` auth when configured (HTTP 401 without token).
3. `test_main_archive_only_seeds_discover_when_not_convert_only`:
   - Mock `YhsRestClient` and `EodArchiver` in `_run_archive_only(..., convert_only=False)` $\Rightarrow$ verifies `rest.discover()` is awaited once before `archive_session()`.
   - With `convert_only=True` $\Rightarrow$ verifies `rest.discover()` is NOT called.

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py -k "relay_ or main_" -v`
Expected: FAIL with `TypeError` / `404` / `ImportError`

- [ ] **Step 3: Implement Relay `/capabilities` and `collector/main.py` wiring**

- In `collector/relay.py`:
  - Add `"dealer_gex_live"`, `"dealer_heatmap_live_gex"`, `"dealer_heatmap_live_vex"` to `SNAPSHOT_CHANNELS`.
  - Add `"rest_dealer_gex_live"`, `"rest_dealer_heatmap_live_gex"`, `"rest_dealer_heatmap_live_vex"`, `"rest_dealer_gex_history_1m"` to `ALLOWED_TODAY_STREAMS`.
  - Accept optional `capabilities_provider` in `ThinRelayHub.__init__`, serve `GET /capabilities` (fallback to a sensible default snapshot if provider is `None`), and include `"pro_plus_channels"` in `GET /health`.
- In `collector/main.py`:
  - Add `build_capabilities_snapshot(config, rest, pro_plus_poller, archiver)` assembling the exact §5.5 JSON payload (using `is_rth_et()`).
  - In `_run_production`: pass `expirations_provider=pro_plus_poller.get_session_expirations` into `EodArchiver`, pass `capabilities_provider` into `ThinRelayHub`, and add `asyncio.create_task(pro_plus_poller.run(stop_event), name="pro-plus-poller")`.
  - In `_run_archive_only`: when `not convert_only`, call `await rest.discover()` before `archiver.archive_session(...)`.
  - In `_run_test_once`: log Pro+ discover status and if `pro_plus_mode != "false"` and `rest.is_capability_available("derived.dealer_gex_live")` (or `mode == "true"`), run a single 1-unit `SPX` `get_dealer_gex_live("SPX")` connectivity check (never 10-unit heatmap).

- [ ] **Step 4: Run tests to verify they pass**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_hub.py tests/collector/test_relay_bootstrap.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add collector/relay.py collector/main.py tests/collector/test_pro_plus_hub.py
git commit -m "feat(relay): expose /capabilities contract and wire ProPlusPoller in collector main

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: relay
YHS-Intent: Expose Pro/Pro+ /capabilities contract and run ProPlusPoller alongside Pro hub"
```

---

### Task 6: Full Regression Verification, ADR & Dev Map Distillation

**Files:**
- Create: `docs/decisions/004-data-hub-pro-plus-isolation.md`
- Modify: `ROADMAP.md`
- Regenerate: `data_lake/dev_map.html` (via `python tools/build_dev_map.py`)

**Interfaces:**
- Consumes: completed Tasks 1–5 and all existing tests (`tests/collector/`, `tests/core/`, `tests/web/`).
- Produces: verified full test pass, ADR 004 (<60 lines per `.agents/rules/tracker.md`), updated `ROADMAP.md` (`v0.6`), refreshed `data_lake/dev_map.html`.

- [ ] **Step 1: Verify live Nightwatch OpenAPI paths (0 quota) if network available, and run full test suite**

Run: `.venv/bin/pytest tests/ -v`
Expected: 100% PASS across `tests/collector/`, `tests/core/`, `tests/web/` with zero skipped regressions.

- [ ] **Step 2: Write concise ADR `docs/decisions/004-data-hub-pro-plus-isolation.md` (<60 lines)**

Document: context (temporary Pro+ access under 100k Pro quota), Approach A decision (isolated `ProPlusPoller`, 4 Hive tables, 3 Relay channels, smart 0DTE gate for TSLA 1/3/5, `15,000` quota breaker, `/capabilities` contract, Mac Mini single-machine portability), commit hashes, and conversation link `conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438`.

- [ ] **Step 3: Update `ROADMAP.md` (`collector` & `relay` to `v0.6`) and rebuild `data_lake/dev_map.html`**

Run: `.venv/bin/python tools/build_dev_map.py`
Expected: `data_lake/dev_map.html` regenerated cleanly with exit code 0.

- [ ] **Step 4: Commit documentation & tracker updates**

```bash
git add docs/decisions/004-data-hub-pro-plus-isolation.md ROADMAP.md specs/2026-12-08-data-hub-pro-plus-design.md specs/2026-12-08-data-hub-pro-plus-plan.md
git commit -m "docs(tracker): record Data Hub Pro+ isolation design, plan, and ADR-004

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: collector
YHS-Intent: Distill collector/relay v0.6 Pro+ isolation architecture into specs, ADR, and ROADMAP"
```
