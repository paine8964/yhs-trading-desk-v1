# Greek Surface & Dynamic Risk Engine (`greek_surface.v2.1`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the modular continuous Gamma Surface, $\kappa=1.0$ dynamic Vanna Flip tracker, discrete-first tail CEX estimator, 3-factor `NetHedgeFlow` HUD, IV-gated debounce alerts, and adaptive quota-guarded `ProPlusPoller` cadence within Nightwatch's 100k monthly unit budget.

**Architecture:** `collector/` adds event-driven adaptive GEX polling (5m cruise $\rightarrow$ 2m spot-move burst / 3m tail-hour with a hard daily burst cap), skips non-0DTE tickers on heatmap loops, and disables redundant VEX polling by default. A new sibling-isolated Layer-1 package `core/greek_surface/` computes dual-slot (`0dte` / `next`) position inversion, mass-conserving Gamma surface columns, Black-76 scenario-profile Vanna Flip roots, CEX, `NetHedgeFlow`, and freshness/crossing/tail guards, wired on-demand into `CoreEngine`, `RelayLiveFeed` (`/today` intraday catchup), `web/server.py` (HTTP full matrix + $<3\text{ KB}$ WS delta), and 4 independent `web/static/js/` visual modules.

**Tech Stack:** Python 3.11+ pure stdlib (`math`, `dataclasses`, `datetime`, `zoneinfo.ZoneInfo("America/New_York")`, `statistics`), `httpx`, `websockets`, `duckdb`, FastAPI, Vanilla ES Modules + Lightweight-Charts v5.3.0 `ISeriesPrimitive` Canvas2D.

**Spec:** `specs/2026-12-15-greek-surface-risk-engine-design.md`

## Global Constraints

- Zero Docker, zero `numpy`/`scipy`: pure Python stdlib inside `core/greek_surface/` so Dell 8GB Windows `.venv` and Mac 16GB run identically.
- Strict Layer-1 sibling isolation: `core/greek_surface/` MUST NOT import `core.market_bars`, `core.options_math`, `core.flow_pulse`, `core.darkpool`, `core.ict`, `collector`, or `web` (enforced via AST test).
- Cross-platform file/time hygiene: use `pathlib.Path`, explicit `encoding="utf-8"` on all file I/O, and `zoneinfo.ZoneInfo("America/New_York")` with ACT/365 (`31,536,000` sec / `525,600` min).
- Strict expiry isolation: `0dte` (`expiration == session_date_et`) and `next` (`min(exp > session_date_et)`) slots never sum across expiries and never silently substitute `next` into `0dte` when upstream drops the 0DTE row before 16:00 ET.
- Zero regression when `include_greek_surface=False` (default): `/api/state` and `WS /ws/stream` JSON payloads remain byte-identical to existing M1 + ICT contracts.
- Git commits in this repo MUST append footer trailers `Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76`, `YHS-Module: <collector|core|web>`, and `YHS-Intent: <one-line intent>`.

## Review Focus

1. **Upstream drops 0DTE row in final minutes before 16:00 ET** (e.g., `2026-12-14 15:59:55 ET` frame only starts at `2026-12-15`): `0dte` slot MUST transition to `tail_status="SOURCE_DROPPED"` and retain last valid 0DTE book rather than overwriting `0dte` with `2026-12-15` (`next`). (Pinned in Task 3 & Task 5)
2. **Same-sign GEX on both sides of spot**: naive strike-smoothed VEX crosses zero right at spot $S$, whereas scenario-profile $P_{\text{VEX}}(y)$ root (`vanna_flip_px`) MUST remain anchored at the true portfolio flip level without drifting with spot ticks. (Pinned in Task 4)
3. **304 Not Modified response when upstream `source_at` is frozen/stalled**: freshness age MUST be evaluated against `source_at` (fallback `generated_at`), NOT `_polled_at`, so stale upstream data still triggers `is_stale=True` after `2 * active_poll_interval_sec`. (Pinned in Task 2 & Task 5)
4. **Rapid SPX whipsaw on volatile open**: adaptive poller MUST enforce both the `120s` minimum cooldown and `DAILY_BURST_CAP=15` so early-morning swings cannot exhaust monthly quota. (Pinned in Task 1)
5. **Mid-session Mac launch or brief WS reconnect (`11:30 ET`)**: `RelayLiveFeed` `/today` catchup + same-session freeze preservation MUST reconstruct 09:30–11:30 columns without duplicating columns or blanking the heatmap on reconnect. (Pinned in Task 6)

---

### Task 1: Adaptive Quota-Guarded `ProPlusPoller` & Non-0DTE Heatmap Gating

**Files:**
- Modify: `.env.example`
- Modify: `collector/config.py`
- Modify: `collector/pro_plus_poller.py`
- Modify: `collector/ws_recorder.py`
- Modify: `collector/main.py`
- Test: `tests/collector/test_pro_plus_adaptive.py`

**Interfaces:**
- Produces in `CollectorConfig`:
  - `pro_plus_heatmap_vex_enabled: bool = False` (`PRO_PLUS_HEATMAP_VEX_ENABLED`)
  - `pro_plus_heatmap_gex_interval_sec: int = 300` (`PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC`, default updated from `900` to `300`)
  - `pro_plus_heatmap_gex_tail_interval_sec: int = 180` (`PRO_PLUS_HEATMAP_GEX_TAIL_INTERVAL_SEC`, active `15:00–16:00 ET`)
  - `pro_plus_heatmap_gex_burst_interval_sec: int = 120` (`PRO_PLUS_HEATMAP_GEX_BURST_INTERVAL_SEC`)
  - `pro_plus_heatmap_gex_spot_trigger_pts: float = 8.0` (`PRO_PLUS_HEATMAP_GEX_SPOT_TRIGGER_PTS`)
  - `pro_plus_heatmap_gex_daily_burst_cap: int = 15` (`PRO_PLUS_HEATMAP_GEX_DAILY_BURST_CAP`)
- Produces in `ProPlusPoller`:
  - `on_spot_tick(ticker: str, spot: float, now_utc: datetime | None = None) -> None` (O(1) non-blocking spot observer called from `DualWsRecorder` when `SPX` `index-price` arrives; wakes `_burst_wakeup_event` if `|spot - last_gex_poll_spot| >= spot_trigger_pts`, cooldown `>= burst_interval_sec` elapsed, and `daily_bursts_used < daily_burst_cap`, arming `2` burst cycles).
  - Non-0DTE skip in `poll_heatmap_live_once`: for `tk != "SPX"`, probes `expiry_breakdown` once per ET day if eligibility is `None`; skips `get_dealer_heatmap_live` when `is_0dte_eligible_today(tk, session_date) is False`.
  - `get_status()` adds `"active_heatmap_gex_interval_sec": int` and `"daily_bursts_used": int`.

- [ ] **Step 1: Write failing tests in `tests/collector/test_pro_plus_adaptive.py`**

Cover:
1. `test_vex_disabled_by_default_sets_channel_disabled`: default `CollectorConfig` sets `dealer_heatmap_live_vex` status to `"disabled"` even when `derived.dealer_heatmap_live` is in `/v1/discover`, while `dealer_heatmap_live_gex` stays `"active"`.
2. `test_non_0dte_ticker_skipped_in_heatmap_live`: on a Tuesday (`2026-12-15`) where `TSLA` `expiry_breakdown` returns `["2026-12-18"]`, `poll_heatmap_live_once("gex")` requests `SPX` (`1` call) and issues `0` `get_dealer_heatmap_live("TSLA")` calls across 3 consecutive cycles.
3. `test_adaptive_spot_burst_cooldown_and_daily_cap`: `on_spot_tick("SPX", 7009.0)` after poll at `7000.0` does NOT wake before `120s`, wakes immediately once `>=120s` has elapsed, runs 2 burst cycles at `120s` before returning to `300s` cruise (or `180s` during `15:00-16:00 ET`), and stops waking once `daily_bursts_used == 15` (resetting to `0` on next ET `session_date`).

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/collector/test_pro_plus_adaptive.py -v`
Expected: FAIL (missing config fields and `on_spot_tick`).

- [ ] **Step 3: Implement adaptive cadence, VEX toggle, non-0DTE heatmap gate, and WS spot hook**

Update `.env.example`, `collector/config.py`, `collector/pro_plus_poller.py`, `collector/ws_recorder.py` (optional `spot_callback: Callable[[str, float], None] | None = None`), and wire `spot_callback=pro_plus_poller.on_spot_tick` in `collector/main.py`. Update any existing assertion in `tests/collector/test_pro_plus_hub.py` or `tests/collector/test_poller_v05.py` if it asserts the old `900` default or VEX default active status (pass explicit `pro_plus_heatmap_vex_enabled=True` in legacy VEX poller tests).

- [ ] **Step 4: Run collector test suite**

Run: `.venv/bin/pytest tests/collector/ -v`
Expected: PASS (all existing and new collector tests green).

- [ ] **Step 5: Commit Task 1**

```bash
git add .env.example collector/config.py collector/pro_plus_poller.py collector/ws_recorder.py collector/main.py tests/collector/
git commit -m "feat(collector): add adaptive SPX GEX heatmap cadence, VEX off default, and non-0DTE gate

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: collector
YHS-Intent: Keep SPX Gamma Surface low-latency on >=8pt moves and tail hour while capping monthly Nightwatch quota"
```

---

### Task 2: Layer-0 `source_at` Schema Preservation & `core/greek_surface` Contracts + `black76.py`

**Files:**
- Modify: `core/engine/schemas.py`
- Modify: `core/engine/runtime.py` (preserve `source_at_utc` when parsing `dealer_heatmap` / `dealer_heatmap_live_gex` into `DealerHeatmapSnapshot`)
- Create: `core/greek_surface/__init__.py`
- Create: `core/greek_surface/contracts.py`
- Create: `core/greek_surface/black76.py`
- Test: `tests/core/test_greek_surface_math.py`

**Interfaces:**
- Modifies `DealerHeatmapSnapshot` in `core/engine/schemas.py`: adds optional `source_at_utc: datetime | None = None` and `is_full_matrix: bool = False`.
- Produces in `core/greek_surface/contracts.py` (only imports stdlib + `core.engine.schemas`):
  - `GreekSurfaceConfig` (frozen dataclass with defaults: `grid_span_pct=0.04`, `grid_rel_step=0.00035`, `kernel_rel_bw=0.0012`, `cex_horizon_min=30.0`, `hedge_window_min=5`, `hedge_moneyness_window=0.03`, `flip_median_window=5`, `cross_buffer_pct=0.001`, `cross_buffer_pts=3.0`, `cross_buffer_mode="pct"`, `cross_debounce_sec=25.0`, `iv_gate_threshold=0.005`, `default_poll_interval_sec=300`)
  - `VolSurfaceInput(as_of_utc: datetime, spot_usd: float, forward_usd: float, atm_iv: float, strike_ivs: dict[float, float], iv_source: str)` (`iv_source`: `"chain_0dte"` | `"0dte_skew_proxy"` | `"fallback_const"`)
  - `SpotMicrostructureReading(as_of_utc: datetime, net_active_flow_usd: float, oims_imbalance: float)` (Phase-2 reserved slot)
  - `StrikePosition(strike_usd: float, gex_1pct_usd: float, sigma: float, net_contracts: float | None)`
  - `ExpirySlotBook(slot: str, expiration: date | None, source_at_utc: datetime | None, anchor_spot: float, tau_years: float, source_tier: str, strikes: dict[float, StrikePosition], source_dropped: bool = False)`
  - `SurfaceColumn(col_seq: int, col_time_sec: int, source_kind: str, values_musd: tuple[float, ...], vanna_flip_px: float | None, gamma_flip_px: float | None)` (`values_musd` quantized in `$1M` units rounded to 3 decimals)
  - `HedgeFlowReading(window_min: int, net_hedge_flow_usd: float, gamma_flow_usd: float, vanna_flow_usd: float, charm_flow_usd: float, cross_residual_usd: float, dominant_driver: str, is_stale: bool)`
  - `TailShiftReading(active: bool, status: str, major_pos_strike: float | None, major_neg_strike: float | None, prev_major_strike: float | None, decay_pct_per_5m: float | None)` (`status`: `"INACTIVE"` | `"STABLE"` | `"FAST_DECAY"` | `"SHIFTED"` | `"SOURCE_DROPPED"`)
  - `FlipAlertEvent(ts_utc: datetime, level: str, direction: str, spot_usd: float, flip_px: float, delta_iv: float, message: str)` (`level`: `"REGULAR_CROSS"` | `"BRITTLE_BREAK"`)
  - `FreshnessReading(source_at_utc: datetime | None, age_sec: float | None, threshold_sec: float, is_stale: bool, source_tier: str)`
- Produces in `core/greek_surface/black76.py`:
  - `ACT365_SECONDS = 31_536_000.0`, `ACT365_MINUTES = 525_600.0`, `MIN_TAU_YEARS = 14.0 / 525_600.0`
  - `effective_tau_years(raw_tau_years: float) -> float` (`max(raw_tau_years, MIN_TAU_YEARS)`)
  - `b76_call_delta(forward: float, strike: float, tau_years: float, sigma: float) -> float`
  - `b76_gamma_vanna_charm(forward: float, strike: float, tau_years: float, sigma: float) -> tuple[float, float, float]` (returns `(gamma, vanna, charm_d_delta_dt)` where `vanna = -phi(d1)*d2/sigma` and `charm_d_delta_dt = phi(d1)*(ln(F/K) - 0.5*sigma^2*tau)/(2*tau*sigma*sqrt(tau))` = rate of change of option delta as calendar time advances `dt > 0`).

- [ ] **Step 1: Write failing AST isolation and Black-76 math tests in `tests/core/test_greek_surface_math.py`**

Cover:
1. `test_greek_surface_ast_zero_sibling_imports`: scans all `core/greek_surface/*.py` and forbids imports from `core.market_bars`, `core.options_math`, `core.flow_pulse`, `core.darkpool`, `core.ict`, `collector`, `web`, `numpy`, `scipy`.
2. `test_b76_vanna_gamma_identity_kappa_one`: verifies `vanna / (gamma * F) == pytest.approx((math.log(K / F) + 0.5 * sigma**2 * tau) / sigma, rel=1e-12)` across strikes `[6850, 7000, 7150]`.
3. `test_b76_charm_matches_finite_difference_under_5pct`: for `F=7000`, `|K-F|/F <= 0.02`, `tau = 120 / 525600`, `dt = 1 / 525600`, `sigma = 0.15`, verifies analytic `100 * GEX_1pct * ((ln(F/K) - 0.5*sigma^2*tau)/(2*tau)) * dt` matches `N_K * 100 * F * (b76_call_delta(F, K, tau - dt, sigma) - b76_call_delta(F, K, tau, sigma))` within `< 1%` (well inside spec's `< 5%` gate), and verifies `effective_tau_years(0.0) == pytest.approx(14.0 / 525600.0)`.
4. `test_heatmap_snapshot_preserves_source_at_utc`: parsing a `dealer_heatmap_live_gex` payload with `"source_at": "2026-12-14T20:55:00Z"` and `"_polled_at": "2026-12-14T20:58:00Z"` populates `snap.source_at_utc == 20:55:00Z` and `snap.is_full_matrix is True`.

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/core/test_greek_surface_math.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'core.greek_surface'`).

- [ ] **Step 3: Implement schema fields, runtime parser preservation, `contracts.py`, and `black76.py`**

Keep `black76.py` pure stdlib (`math.erf`, `math.exp`, `math.log`, `math.sqrt`). In `core/engine/runtime.py`, ensure `_parse_heatmap_snapshot` (or equivalent heatmap ingestion helper) extracts `data.get("source_at")` into `source_at_utc` and marks `is_full_matrix = ("strikes_usd" in data and "net_usd" in data)`.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_greek_surface_math.py tests/core/test_hybrid_gex.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add core/engine/schemas.py core/engine/runtime.py core/greek_surface/ tests/core/test_greek_surface_math.py
git commit -m "feat(core): add greek_surface contracts, pure Black-76 kernel, and heatmap source_at preservation

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: core
YHS-Intent: Establish sibling-isolated contracts and verified Black-76 analytical primitives for Greek Surface v2.1"
```

---

### Task 3: Dual-Slot Position Inversion (`positions.py`) & Mass-Conserving Gamma Surface (`gamma_surface.py`)

**Files:**
- Create: `core/greek_surface/positions.py`
- Create: `core/greek_surface/gamma_surface.py`
- Test: `tests/core/test_greek_surface_columns.py`

**Interfaces:**
- Consumes: `DealerHeatmapSnapshot`, `VolSurfaceInput`, `ExpirySlotBook`, `StrikePosition`, `SurfaceColumn`, `GreekSurfaceConfig`, `black76.*`.
- Produces in `core/greek_surface/positions.py`:
  - `DualSlotPositionStore`:
    - `ingest_heatmap(snap: DealerHeatmapSnapshot, session_date_et: date, vol_0dte: VolSurfaceInput, *, is_pro_plus: bool) -> None`
      - Splits `snap.cells` strictly into `"0dte"` (`exp == session_date_et`) and `"next"` (`min(exp > session_date_et)`).
      - If `"0dte"` previously had an active book on `session_date_et` and a new `is_pro_plus` snapshot arrives on the same `session_date_et` with `expirations` containing only dates `> session_date_et`, sets `slots["0dte"].source_dropped = True` and keeps last valid `"0dte"` strikes untouched (Review Focus #1).
      - Computes `tau_years` to `16:00:00 ET` of each slot's expiration date; maps `sigma_K` for `"next"` via moneyness `m = (K - spot) / spot` interpolation over `vol_0dte` (`iv_source="0dte_skew_proxy"`).
      - Inverts `net_contracts = gex_1pct_usd / (gamma * F * F)` using `effective_tau_years(tau_years)`, setting `net_contracts = None` when `gamma * F * F < 1e-4 * F`.
      - Prunes flow deltas older than `snap.source_at_utc or snap.generated_at_utc`.
    - `ingest_0dte_flow_gex_delta(ts_utc: datetime, strike_usd: float, delta_gex_1pct_usd: float) -> None` (accumulates interim 0DTE single-leg flow GEX adjustments between official anchors).
    - `effective_strikes(slot: str, vol: VolSurfaceInput, now_utc: datetime) -> tuple[ExpirySlotBook | None, dict[float, StrikePosition]]` (returns current book + flow-adjusted `StrikePosition` map).
- Produces in `core/greek_surface/gamma_surface.py`:
  - `choose_price_step(ref_spot: float, rel_step: float = 0.00035) -> float` (snaps to `{0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0}`; returns `2.5` for SPX `~7000`).
  - `build_price_grid(center_spot: float, span_pct: float = 0.04, rel_step: float = 0.00035) -> tuple[float, ...]`
  - `smooth_strike_density_musd(strikes_gex_usd: dict[float, float], y_grid: tuple[float, ...], spot_usd: float, kernel_rel_bw: float = 0.0012) -> tuple[float, ...]` (mass-conserving adaptive Gaussian kernel $h_i = \max(h_{\text{rel}} S_t, 0.85 \Delta K_i)$ returning `$1M` floats).
  - `GammaColumnStore`: holds `y_grid`, frozen 1-minute `SurfaceColumn` list (max `420` cols per slot, keyed by minute epoch `col_time_sec = (epoch_sec // 60) * 60`, strictly causal: never mutates already-frozen `col_time_sec`), plus mutable `live_column: SurfaceColumn | None`.

- [ ] **Step 1: Write failing tests in `tests/core/test_greek_surface_columns.py`**

Cover:
1. `test_dual_slot_strict_isolation_and_0dte_drop_guard`: ingesting a snapshot on `2026-12-14` with `2026-12-14` and `2026-12-15` cells populates both `"0dte"` and `"next"` independently; a subsequent `15:59:55 ET` snapshot containing only `2026-12-15` marks `slots["0dte"].source_dropped is True` and preserves the `2026-12-14` strike map instead of copying `2026-12-15` into `"0dte"`.
2. `test_mass_conserving_kernel_handles_mixed_spx_spacings`: across mixed strikes (`5pt` near `7000`, `25pt` at `7150`, `100pt` at `7250`), `sum(col_values_musd) * 1e6 == pytest.approx(total_in_range_gex_usd, rel=0.03)` and single remote `100pt`-spaced strike does not produce an artificially amplified peak height vs equal-dollar `5pt` strikes.
3. `test_causal_column_freeze_and_flow_pruning`: minute `10:01` column freezes once clock crosses `10:02` and is unaffected by a `10:05` anchor; interim `ingest_0dte_flow_gex_delta` modifies `live_column` immediately and is pruned once an anchor with newer `source_at_utc` arrives.

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/core/test_greek_surface_columns.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `positions.py` and `gamma_surface.py`**

Bound the Gaussian evaluation loop per strike to `|y - K_i| <= 4.0 * h_i` so smoothing ~280 strikes onto ~225 grid rows runs in `< 1.0 ms` in pure Python.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_greek_surface_columns.py tests/core/test_greek_surface_math.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add core/greek_surface/positions.py core/greek_surface/gamma_surface.py tests/core/test_greek_surface_columns.py
git commit -m "feat(core): add dual-slot position inversion and mass-conserving Gamma surface store

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: core
YHS-Intent: Isolate 0DTE vs Next expiry position books and build causal mass-conserving Gamma heatmap columns"
```

---

### Task 4: Non-Degenerate Scenario-Profile Vanna Flip (`vanna_flip.py`) & Discrete CEX / `NetHedgeFlow` (`charm_and_flow.py`)

**Files:**
- Create: `core/greek_surface/vanna_flip.py`
- Create: `core/greek_surface/charm_and_flow.py`
- Test: `tests/core/test_vanna_flip_and_flow.py`

**Interfaces:**
- Consumes: `StrikePosition`, `VolSurfaceInput`, `HedgeFlowReading`, `GreekSurfaceConfig`, `black76.*`.
- Produces in `core/greek_surface/vanna_flip.py`:
  - `compute_scenario_flips(strikes: dict[float, StrikePosition], y_grid: tuple[float, ...], spot_usd: float, basis_f_minus_s: float, tau_years: float, *, noise_ratio: float = 0.05, min_abs_vex_usd: float = 1_000_000.0, prev_vanna_flip: float | None = None) -> tuple[float | None, float | None]`
    - Evaluates $P_{\text{VEX}}(y) = \sum_{K: N_K \ne \text{None}} N_K \cdot (y + \text{basis}) \cdot \text{Vanna}(y + \text{basis}, K, \sigma_K, \tau_{\text{eff}})$ and $P_{\text{GEX}}(y) = \sum_K N_K \cdot (y + \text{basis})^2 \cdot \Gamma(y + \text{basis}, K, \sigma_K, \tau_{\text{eff}})$ across `y_grid` (note: shifting candidate spot $y$ shifts candidate forward $F(y) = y + \text{basis}$).
    - Linearly interpolates zero crossings, discards crossings whose local peak within `±0.0022 * spot_usd` (`~15 pts` on SPX) is `< max(min_abs_vex_usd, noise_ratio * global_max_abs)`, matches within `±0.004 * spot_usd` of `prev_vanna_flip` if available, else nearest to `spot_usd`.
  - `RollingMedianTracker(window: int = 5)`: `.push(val: float | None) -> float | None`.
- Produces in `core/greek_surface/charm_and_flow.py`:
  - `compute_discrete_cex_slice(strikes: dict[float, StrikePosition], forward_usd: float, tau_years: float, horizon_min: float = 30.0) -> dict[str, Any]`
    - Computes discrete per-strike `cex_usd` via exact Black-76 call-delta finite difference with `tau_eff = effective_tau_years(tau_years)` and `dt_eff = min(horizon_min / 525600.0, tau_eff - 1e-9)`, returns `{"horizon_min": horizon_min, "is_estimate": True, "total_dealer_hedge_usd": -sum(cex_K), "strikes": [{"strike_usd": K, "dealer_hedge_usd": -cex_K}, ...]}` (sorted top strikes / local window for overlay).
  - `compute_net_hedge_flow(strikes: dict[float, StrikePosition], vol_now: VolSurfaceInput, vol_prev: VolSurfaceInput, tau_now: float, tau_prev: float, *, window_min: int = 5, moneyness_window: float = 0.03, is_stale: bool = False) -> HedgeFlowReading`
    - Evaluates `gamma_flow_usd`, `vanna_flow_usd`, `charm_flow_usd`, exact `net_hedge_flow_usd`, and `cross_residual_usd` over `|K - S|/S <= moneyness_window` (or full chain if `moneyness_window <= 0`), tagging `dominant_driver` (`"gamma"` | `"vanna"` | `"charm"` | `"neutral"`).

- [ ] **Step 1: Write failing tests in `tests/core/test_vanna_flip_and_flow.py`**

Cover:
1. `test_vanna_flip_non_degenerate_when_gex_same_sign_around_spot`: construct a book with Long Gamma at `6950` (`+$800M`) and Short Gamma at `7080` (`-$900M`), plus positive GEX on both `6995` and `7005` around `spot=7000`. Verify scenario-profile `vanna_flip_px` stays anchored between the major structural clusters (`~7020–7045`) and moves `< 1.0 pt` when spot ticks from `6990` to `7010` (Review Focus #2).
2. `test_vanna_flip_empirical_2026_12_14_archive_consistency` (auto-skipped if `data_lake/archive` absent, runs locally against `2026-12-14` Parquet): verifies derived per-strike $\text{VEX}_K = N_K F \cdot \text{Vanna}_K$ matches archived `rest_dealer_heatmap_live_vex` with $R^2 \ge 0.98$.
3. `test_discrete_first_cex_tail_clamp_and_estimate_flag`: at `tau = 10 min` (`< 14 min` floor) and `horizon_min = 60`, verifies `tau_eff == 14/525600`, `dt_eff <= tau_eff`, finite non-exploding `dealer_hedge_usd`, and `is_estimate is True`.
4. `test_net_hedge_flow_three_regimes_signs_and_residual`:
   - Pure spot rally (`ΔF = +14 pts`, `Δσ = 0`, `Δt = 0`) under positive GEX $\rightarrow$ `gamma_flow_usd < 0` (dealers sell into rally), `dominant_driver == "gamma"`.
   - Pure IV spike (`ΔF = 0`, `Δσ = +0.01`, `Δt = 0`) under negative VEX $\rightarrow$ `vanna_flow_usd > 0`, `dominant_driver == "vanna"`.
   - Spot drop + IV spike resonance (`ΔF = -25 pts`, `Δσ = +0.015`) under Short Gamma & positive OTM Put Vanna $\rightarrow$ negative selling pressure compounds and `net_hedge_flow_usd == pytest.approx(gamma + vanna + charm + cross_residual)`.

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/core/test_vanna_flip_and_flow.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `vanna_flip.py` and `charm_and_flow.py`**

Keep `compute_scenario_flips` under `< 8 ms` by filtering `strikes` to `|K - spot_usd| / spot_usd <= 0.08` (deep tail contracts beyond 8% have negligible 0DTE/1DTE Vanna/Gamma contribution in `±4%` scan range).

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_vanna_flip_and_flow.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 4**

```bash
git add core/greek_surface/vanna_flip.py core/greek_surface/charm_and_flow.py tests/core/test_vanna_flip_and_flow.py
git commit -m "feat(core): add scenario-profile Vanna Flip solver, discrete CEX, and 3-factor NetHedgeFlow

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: core
YHS-Intent: Eliminate spot-hugging VEX zero-line degeneracy and unify Gamma/Vanna/Charm dollar hedging flows"
```

---

### Task 5: Guards (`guards.py`) & Unified `GreekSurfaceEngine` Facade (`engine.py`) + `<25ms` Latency Benchmark

**Files:**
- Create: `core/greek_surface/guards.py`
- Create: `core/greek_surface/engine.py`
- Modify: `core/greek_surface/__init__.py`
- Test: `tests/core/test_greek_surface_guards_and_engine.py`

**Interfaces:**
- Produces in `core/greek_surface/guards.py`:
  - `FlipCrossingGuard`: 25s (configurable) debounce outside buffer (`±0.1%` or fixed `±3 pts`) + IV gate (`Δσ_ATM >= +0.005` $\rightarrow$ `"BRITTLE_BREAK"`, else `"REGULAR_CROSS"`; disabled/downgraded to `"REGULAR_CROSS"` if `iv_source == "fallback_const"`).
  - `TailGammaShiftMonitor`: active for `0dte` when `0 < tau_min <= 60` (or `source_dropped`); compares consecutive official anchor profiles only (`STABLE` | `FAST_DECAY` (`>25%` drop normalized per 5m) | `SHIFTED` (peak strike changed and new peak `>= 1.15x` old strike's current abs GEX) | `SOURCE_DROPPED`).
  - `evaluate_freshness(source_at_utc: datetime | None, now_utc: datetime, active_interval_sec: int, source_tier: str) -> FreshnessReading` (`threshold_sec = 2.0 * active_interval_sec`, `is_stale = source_at_utc is None or (now_utc - source_at_utc).total_seconds() > threshold_sec`).
- Produces in `core/greek_surface/engine.py`:
  - `GreekSurfaceEngine(config: GreekSurfaceConfig | None = None)`:
    - `reset() -> None`
    - `session_date_et(ticker: str) -> date | None`
    - `on_capabilities(caps: dict[str, Any]) -> None` (reads `active_heatmap_gex_interval_sec` and Pro+ channel availability)
    - `on_vol_update(ticker: str, vol: VolSurfaceInput) -> None` (maintains rolling 1m/5m `(ts, spot, forward, atm_iv)` history for `NetHedgeFlow` and IV gating)
    - `on_spot_tick(ticker: str, ts_utc: datetime, spot_usd: float) -> list[FlipAlertEvent]` (shifts `forward = spot + basis`, freezes 1m column when minute boundary crossed, updates `live_column`, runs `FlipCrossingGuard`)
    - `on_heatmap_snapshot(snap: DealerHeatmapSnapshot, *, is_pro_plus: bool) -> None`
    - `on_0dte_flow_gex_delta(ticker: str, ts_utc: datetime, strike_usd: float, delta_gex_1pct_usd: float) -> None`
    - `get_matrix_payload(ticker: str, slot: str = "0dte") -> dict[str, Any]` (full HTTP matrix: `ticker`, `slot`, `available_slots`, `session_date_et`, `y_grid`, `col_times_sec`, `gex_cols_musd`, `vanna_flip_series`, `gamma_flip_series`, `freshness`)
    - `get_realtime_overlay(ticker: str, slot: str = "0dte") -> dict[str, Any]` (compact `<3 KB` WS delta: `slot`, `available_slots`, `y_grid_meta` (`min`, `max`, `step`, `count`), `latest_frozen_col`, `live_col`, `vanna_flip_px`, `gamma_flip_px`, `cex_slice`, `hedging_hud`, `tail_monitor`, `freshness`, `recent_alerts`).

- [ ] **Step 1: Write failing tests in `tests/core/test_greek_surface_guards_and_engine.py`**

Cover:
1. `test_crossing_debounce_rejects_chatter_and_upgrades_brittle_break`: 60s oscillation within `±0.05%` of `vanna_flip_px` emits `0` alerts; sustained `+0.15%` breakout for `26s` with `Δσ = +0.001` emits `REGULAR_CROSS`; sustained breakout with `Δσ = +0.006` emits `BRITTLE_BREAK`.
2. `test_freshness_uses_source_at_not_polled_time`: when `active_interval_sec=300` and `source_at_utc` is `605s` old, `is_stale is True` even if `on_spot_tick` arrived `1s` ago (Review Focus #3).
3. `test_tail_monitor_detects_shift_decay_and_source_dropped`: in final 45m, verifies transitions across `STABLE` $\rightarrow$ `FAST_DECAY` $\rightarrow$ `SHIFTED` $\rightarrow$ `SOURCE_DROPPED`.
4. `test_single_tick_recompute_latency_under_50ms_sla`: with 200 active strikes in `0dte` and `next`, measures 20 consecutive `on_spot_tick` + `get_realtime_overlay` calls via `time.perf_counter()` and asserts average `< 25 ms` and max `< 50 ms` (spec §6.2 SLA), plus re-runs the AST zero-sibling-import check over all files in `core/greek_surface/`.

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/core/test_greek_surface_guards_and_engine.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `guards.py`, `engine.py`, and package exports in `__init__.py`**

Throttle full 225-point `compute_scenario_flips` inside `on_spot_tick` when `|spot - last_flip_eval_spot| < 0.25` and `< 5s` elapsed (reusing cached flip root between sub-quarter-point micro-ticks while always recomputing on minute boundary, Vol update, or anchor update) so high-frequency ticks stay `< 5 ms`.

- [ ] **Step 4: Run tests to verify pass**

Run: `.venv/bin/pytest tests/core/test_greek_surface_guards_and_engine.py tests/core/test_greek_surface_math.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 5**

```bash
git add core/greek_surface/ tests/core/test_greek_surface_guards_and_engine.py
git commit -m "feat(core): add IV-gated crossing alerts, tail shift monitor, freshness guard, and GreekSurfaceEngine

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: core
YHS-Intent: Complete standalone GreekSurfaceEngine facade meeting <50ms tick recompute SLA"
```

---

### Task 6: Layer-2 `CoreEngine` Wiring, `RelayLiveFeed` `/today` Catchup, & FastAPI Endpoints

**Files:**
- Modify: `core/engine/runtime.py`
- Modify: `core/engine/feeds.py`
- Modify: `web/server.py`
- Test: `tests/web/test_greek_surface_api.py`

**Interfaces:**
- Modifies `CoreEngine`:
  - Instantiates `self.greek_surface = GreekSurfaceEngine()` (lightweight, only updates SPX events).
  - Feeds `dealer_heatmap_live_gex`, `dealer_heatmap`, `capabilities`, SPX `chain_snapshot`/`chain_greeks` (converting already-computed `estimate_forward_and_atm_iv` + per-strike contract `implied_vol` into `VolSurfaceInput`), SPX `index_price` ticks, and incremental deduplicated 0DTE single-leg `ws_flow` GEX deltas into `self.greek_surface`.
  - In `hydrate_from_bootstrap(payload)`: if `self.greek_surface.session_date_et("SPX") == bootstrap_session_date`, preserves already-frozen columns in `self.greek_surface` instead of wiping them on transient WS reconnect (Review Focus #5).
- Modifies `RelayLiveFeed`:
  - Adds `_catchup_today_greek_surface(http_client: httpx.AsyncClient, session_date: str | None) -> None` during cutover after `hydrate_from_bootstrap`: fetches `GET /today/rest_chain_snapshot` and `GET /today/rest_dealer_heatmap_live_gex` (falling back to `GET /today/rest_dealer_heatmap` if empty) for `SPX`, sorts chronologically by event timestamp, and replays into `self.engine` (or `self.engine.replay_greek_surface_history(...)`) before live buffered WS frames drain, skipping timestamps already frozen. Best-effort with 5s timeout so a missing `/today` endpoint never blocks live trading.
- Modifies `web/server.py`:
  - `_WsClient` adds `include_greek_surface: bool = False` and `greek_slot: str = "0dte"`.
  - `GET /api/state` and `WS /ws/stream` (plus WS `"subscribe"` message) accept optional `include_greek_surface: bool = False` and `greek_slot: str = "0dte"` (`"0dte"` | `"next"`). When `include_greek_surface=False`, `state["overlays"]` does NOT include `"greek_surface"` (byte-identical backwards compatibility). When `True` and `ticker == "SPX"`, attaches `state["overlays"]["greek_surface"] = self.engine.greek_surface.get_realtime_overlay("SPX", slot=greek_slot)`.
  - Adds `GET /api/greek-surface/matrix?ticker=SPX&slot=0dte` returning `controller.engine.greek_surface.get_matrix_payload(ticker, slot)`.

- [ ] **Step 1: Write failing integration tests in `tests/web/test_greek_surface_api.py`**

Cover:
1. `test_default_state_excludes_greek_surface_zero_regression`: `GET /api/state?ticker=SPX` has exact M1 6 overlay keys (`"greek_surface"` absent); `GET /api/state?ticker=SPX&include_greek_surface=true` includes `overlays["greek_surface"]` with `hedging_hud`, `freshness`, `vanna_flip_px`, `available_slots`, and non-SPX `ticker=TSLA&include_greek_surface=true` returns empty/inactive payload cleanly.
2. `test_matrix_endpoint_and_ws_subscribe_slot_switch`: feeds synthetic `09:30..09:35` SPX chain + heatmap + ticks into `WarRoomController.engine`, calls `GET /api/greek-surface/matrix?ticker=SPX&slot=0dte` and `slot=next` verifying isolated strike structures, and tests WS `"subscribe"` toggling `include_greek_surface: true` and `greek_slot: "next"`.
3. `test_same_day_bootstrap_reconnect_preserves_frozen_columns_and_today_catchup`: simulates `RelayLiveFeed` `/today` JSONL parsing + mid-session WS reconnect on the same ET date and verifies frozen 09:30–11:25 columns remain intact without duplicate `col_times_sec` (Review Focus #5).

- [ ] **Step 2: Run tests to verify failure**

Run: `.venv/bin/pytest tests/web/test_greek_surface_api.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `CoreEngine` wiring, `RelayLiveFeed` `/today` catchup, and `web/server.py` routes**

Ensure `cached_states` key in `WarRoomController.broadcast_States` (around `web/server.py:648`) includes `(..., client.include_ict, client.include_greek_surface, client.greek_slot)` so clients with different slot selections never receive cross-contaminated cached snapshots.

- [ ] **Step 4: Run core & web test suites**

Run: `.venv/bin/pytest tests/core/ tests/web/ -v`
Expected: PASS (all existing M1, Hybrid GEX, Spatial Field, ICT, and new Greek Surface API tests green).

- [ ] **Step 5: Commit Task 6**

```bash
git add core/engine/runtime.py core/engine/feeds.py web/server.py tests/web/test_greek_surface_api.py
git commit -m "feat(core,web): wire GreekSurfaceEngine, /today intraday catchup, and HTTP/WS delta endpoints

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: core
YHS-Intent: Expose zero-quota intraday catchup, full matrix HTTP endpoint, and <3KB WS Greek Surface stream"
```

---

### Task 7: Modular Frontend Layers (`gamma_surface.js`, `vanna_flip_line.js`, `cex_overlay.js`, `hedging_hud.js`)

**Files:**
- Create: `web/static/js/primitives/gamma_surface.js`
- Create: `web/static/js/primitives/vanna_flip_line.js`
- Create: `web/static/js/primitives/cex_overlay.js`
- Create: `web/static/js/components/hedging_hud.js`
- Modify: `web/static/index.html`
- Modify: `web/static/css/war_room.css`
- Modify: `web/static/js/app.js`
- Modify: `tests/web/test_greek_surface_api.py` (add static asset & HTML wiring contract checks)

**Interfaces:**
- `GammaSurfacePrimitive` (`web/static/js/primitives/gamma_surface.js`):
  - Lightweight-Charts v5 `ISeriesPrimitive` (`zOrder() { return "bottom"; }`).
  - `setBaseMatrix(matrixPayload)`: caches `y_grid`, `col_times_sec`, and renders frozen columns onto an offscreen `<canvas>` (`1px` per frozen column × `y_grid.length` rows) using Electric Blue (`+` Long Gamma) and Lava Gold (`-` Short Gamma) `tanh`/percentile color mapping, desaturating to cool gray when `is_stale` is true.
  - `applyDelta(overlayDelta)`: appends 1 pixel column when `latest_frozen_col.col_seq` advances, updates `live_col`, and triggers `requestUpdate()`. Draws stretched slices onto chart viewport via `timeScale().timeToCoordinate(t)` and `series.priceToCoordinate(y)` with `imageSmoothingEnabled = true`.
- `VannaFlipLinePrimitive` (`web/static/js/primitives/vanna_flip_line.js`):
  - `ISeriesPrimitive` (`zOrder() { return "normal"; }`) rendering high-contrast neon-green/white-halo Vanna Flip trajectory, right-edge pill `"Vanna Flip · 净VEX变号参考线"`, and crossing markers (`REGULAR_CROSS` diamond / `BRITTLE_BREAK` high-alert badge).
- `CexOverlayPrimitive` (`web/static/js/primitives/cex_overlay.js`):
  - `ISeriesPrimitive` (`defaultOn: false` — Intraday Off) rendering directional $-\text{CEX}_{\Delta t}$ hedging flow bars in the right price corridor with mandatory badge `"[CEX 估算值 · 静态IV]"`.
- `HedgingHudComponent` (`web/static/js/components/hedging_hud.js`):
  - Self-contained DOM card showing bidirectional `NetHedgeFlow` bar + `Gamma / Vanna / Charm` split + dominant driver badge, 0DTE 60m tail shift lamp (`稳定` / `快速衰减` / `已移箱` / `0DTE源已归档`), and `source_at` freshness pill (`最近底仓快照: HH:MM:SS ET` + stale warning banner).
- Toolbar & `LayerRegistry` wiring in `app.js` / `index.html`:
  - Registers 4 independent toggles: `gamma_surface` (`"Gamma曲面"`, `defaultOn: false`), `vanna_flip` (`"Vanna Flip"`, `defaultOn: false`), `cex_overlay` (`"尾盘CEX"`, `defaultOn: false`), `hedging_hud` (`"合力HUD"`, `defaultOn: false`), plus expiry segmented pill `0DTE` | `次到期` (`id="greek-slot-switch"`).
  - Turning ANY of the 4 toggles ON enables `include_greek_surface: true` over WS `subscribe` (and fetches `/api/greek-surface/matrix` when `gamma_surface` or `vanna_flip` turns on or slot changes, or on playback session change); turning ALL 4 OFF sends `include_greek_surface: false` and detaches primitives for zero overhead.

- [ ] **Step 1: Add frontend asset & wiring contract test in `tests/web/test_greek_surface_api.py`**

Cover:
1. `test_static_greek_surface_modules_served_and_html_hooks_present`: `GET /` contains `#greek-slot-switch` and `#hedging-hud-panel`; `GET /static/js/primitives/gamma_surface.js`, `vanna_flip_line.js`, `cex_overlay.js`, and `components/hedging_hud.js` return `200` with expected ES module exports and mandatory disclaimers (`"净VEX变号参考线"`, `"估算值"`).

- [ ] **Step 2: Run test to verify failure**

Run: `.venv/bin/pytest tests/web/test_greek_surface_api.py::test_static_greek_surface_modules_served_and_html_hooks_present -v`
Expected: FAIL (`404` on new JS modules).

- [ ] **Step 3: Implement the 4 frontend modules, HTML/CSS slots, and `app.js` `LayerRegistry` + HTTP/WS sync**

Validate JS syntax with `node --check` (if `node` is installed) or Python ES syntax smoke check, ensuring switching replay sessions (`POST /api/playback` / session dropdown) re-fetches `/api/greek-surface/matrix` when active.

- [ ] **Step 4: Run full test suite and archived replay smoke verification**

Run: `.venv/bin/pytest -v`
Expected: PASS across entire repository (`tests/collector/`, `tests/core/`, `tests/web/`).

- [ ] **Step 5: Commit Task 7**

```bash
git add web/static/ tests/web/test_greek_surface_api.py
git commit -m "feat(web): add modular Gamma Surface, Vanna Flip, tail CEX, and NetHedgeFlow HUD layers

Agy-Conversation: 542eb34a-3f04-4cba-9360-863237460d76
YHS-Module: web
YHS-Intent: Deliver plug-and-play 4-layer Greek Surface visualization and risk HUD in SPX War Room"
```
