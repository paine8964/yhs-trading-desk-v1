# Spatial Potential Field v1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build Version 1 of the Spatial Potential Field (`core v1.1`) — combining unit-isolated Hybrid Live GEX (`core/options_math/hybrid_gex.py`), pure-stdlib PAVA convex Breeden-Litzenberger RND probability cones (`core/options_math/rnd_cone.py`), unified `spatial_field.v1` facade (`core/options_math/spatial_field.py`), dual-track Pro/Pro+ `CoreEngine` & feed wiring (`core/engine/{schemas,runtime,feeds}.py`), and an offline single-file interactive HTML diagnostic report (`tools/build_spatial_report.py`).

**Architecture:** All new math engines live inside Layer-1 `core/options_math/` reusing `core/options_math/bsm.py` and Layer-0 `core/engine/{schemas,dedup,clock}.py` with zero sibling Layer-1 imports. `HybridGexEngine` strictly separates the `$10^9` per-1%-move Surface Track (`dealer_heatmap_live_gex` / `dealer_heatmap` / warmup `StdOI`) from the `$10^7` Orb Authority Track (`dealer_gex_live` / `dealer_gex`), applying guarded BSM $\Gamma$ re-valuation and O(1) 15s-bucketed `ws_flow` increments only to the Surface Track while flagging `model_divergence`. `CoreEngine` runs `SpatialFieldEngine` always-on via `get_spatial_field(ticker)` with opt-in `enable_spatial_field_overlay=False` so all 108 existing M1 tests and `web/` remain 100% untouched.

**Tech Stack:** Python 3.12 stdlib (`math`, `statistics`, `collections`, `dataclasses`, `json`, `argparse`, `zoneinfo`, `pathlib`) + `duckdb` (Parquet reads only) + `pytest`. Zero `numpy`/`scipy`/`pandas`.

**Spec:** `specs/2026-12-08-spatial-potential-field-v1-design.md`

## Global Constraints

- **Pure Python stdlib math**: No `numpy`, `scipy`, or `pandas` imports anywhere in `core/`, `tools/`, or `tests/`.
- **Zero M1 / `web/` regressions**: Do not modify `web/`, `core/options_math/gex.py`, or `core/options_math/expected_move.py`. All 108 existing tests must continue passing unmodified.
- **Layer-1 AST isolation**: Files in `core/options_math/` may only import `core.engine.*` and `core.options_math.*`; never import `core.flow_pulse`, `core.darkpool`, `core.market_bars`, `collector`, or `web`.
- **Cross-platform conventions**: `pathlib.Path`, explicit `encoding="utf-8"`, `ZoneInfo("America/New_York")`, `snake_case` everywhere, no Docker, no `sk_live_*` secrets.
- **Git commit trailers (`.agents/rules/tracker.md`)**: Every commit message must end with:
  - `Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438`
  - `YHS-Module: core`
  - `YHS-Intent: <one-line human-readable intent>`
- **Unit & scale isolation**: Never subtract or overwrite `dealer_gex` / `dealer_gex_live` Orb USD values into the `dealer_heatmap` / `dealer_heatmap_live_gex` per-1%-move surface. Evaluate RMSE strictly within like-for-like units.

## Review Focus

1. **Expired dates inside heatmap payloads**: Real `rest_dealer_heatmap` archives include expired dates (e.g., `2026-12-04` inside `2026-12-07`); 0DTE extraction must select the nearest `exp >= session_date_et` (fallback `max(exps)` only if none upcoming) rather than `min(exps)` — pinned in Task 2.
2. **Duplicate strikes or non-monotonic / wide-spread quotes in raw chains**: Real chains can carry zero bids, inverted `ask < bid`, wide spreads, or duplicate strikes; `rnd_cone.py` must sanitize, deduplicate by tightest spread, enforce strict ascending strikes, and fall back cleanly to `bsm_fallback` without `ZeroDivisionError`/`NaN` — pinned in Task 1.
3. **2D matrix vs flat `cells[]` in `dealer_heatmap_live_gex` and flat vs wrapped `rest_dealer_gex_history_1m`**: Pro+ live heatmap uses `expirations[]`, `strikes_usd[][]`, `net_usd[][]` (and may also arrive as flat `cells[]`), while `rest_dealer_gex_history_1m` is written flat at top level without a `data` wrapper — pinned in Tasks 4 & 5.
4. **High-volume `ws_flow` performance & deduplication**: Single-day SPX `ws_flow` exceeds 860k rows with repeated `aggregate_id` cumulative updates; `HybridGexEngine.on_flow()` must be strictly O(1) using its own `FlowAggregateDiffer` without calling BSM per tick, and anchor refreshes must prune buckets `<= anchor_ts` to prevent double counting — pinned in Task 2.
5. **Default `CoreEngine()` 6-key `overlays` contract & `RelayLiveFeed` older-Relay tolerance**: `CoreEngine().get_state("SPX")["overlays"]` must keep exact 6 M1 keys by default (`enable_spatial_field_overlay=False`), and `RelayLiveFeed` must silently ignore `404` or errors from `/capabilities` and Pro+ `/snapshots` — pinned in Task 4.

---

### Task 1: Layer-0 Spatial Schemas & Model-Free PAVA RND Probability Cone

**Files:**
- Modify: `core/engine/schemas.py:270-285`
- Create: `core/options_math/rnd_cone.py`
- Create: `tests/core/test_spatial_rnd.py`

**Interfaces:**
- Consumes: `core.engine.schemas.{ChainGeneration, OptionContract, parse_utc_ts, to_dict}`, `core.options_math.bsm.{tau_years_act365, estimate_forward_and_atm_iv}`
- Produces:
  - In `core/engine/schemas.py`: frozen dataclasses `RndDensityPoint`, `RndConeSnapshot`, `HybridGexSnapshot`, `SpatialSynthesis`, `SpatialFieldSnapshot`
  - In `core/options_math/rnd_cone.py`:
    - `weighted_pava_nondecreasing(values: list[float], weights: list[float]) -> list[float]`
    - `compute_rnd_snapshot(chain: ChainGeneration, tau_years: float, seconds_to_close: float, forward: float | None = None, atm_iv: float | None = None, synced: bool | None = None) -> RndConeSnapshot | None`
    - `class RndConeTracker`: `reset() -> None`, `on_chain(chain: ChainGeneration, tau_years: float, seconds_to_close: float, forward: float | None = None, atm_iv: float | None = None, synced: bool | None = None) -> RndConeSnapshot | None`, `latest(ticker: str) -> RndConeSnapshot | None`, `get_series(ticker: str) -> list[dict[str, Any]]`, `snapshot_dict(ticker: str) -> dict[str, Any]`

- [ ] **Step 1: Write failing tests in `tests/core/test_spatial_rnd.py`**

Tests to include (assert exact spec invariants):
1. `test_weighted_pava_enforces_nondecreasing_and_weighted_mean`: verify non-decreasing output and weighted mean conservation on `[0.0, -0.4, -0.6, -0.2]` with unequal weights.
2. `test_rnd_pava_bl_eliminates_butterfly_arbitrage_and_is_strictly_nonnegative`: generate synthetic 0DTE SPX chain (`spot=7275`, 5-pt grid `7125..7425`, `tau` for 3h remaining) using `bsm_greeks` prices + artificial jagged bid-ask noise & butterfly arbitrage violation at `7280`; assert `snap.method == "pava_bl"`, every point has `pdf >= 0.0`, `cdf` non-decreasing in `[0, 1]`, `p05 <= p16 <= p25 <= p50 <= p75 <= p84 <= p95`, `interior_mass >= 0.50`, finite `rnd_mean/rnd_std/rnd_skew/rnd_excess_kurtosis`, and `left_wing_1s == pytest.approx(p50 - p16)`, `right_wing_1s == pytest.approx(p84 - p50)`, `tail_asymmetry_pts == pytest.approx(left_wing_1s - right_wing_1s)`.
3. `test_rnd_captures_left_skew_crash_tail`: synthesize chain with steep downside IV skew (`iv(K) = 0.16 + max(0, (F-K)/F)*2.5`); assert `rnd_skew < -0.15` and `tail_asymmetry_pts > 0.0`.
4. `test_rnd_detects_bimodal_distribution`: synthesize Call/Put prices from an exact 50/50 mixture of two lognormal distributions centered at `7250` and `7310` (60-pt separation, low intra-mode vol); assert `snap.method == "pava_bl"`, `snap.is_bimodal is True`, `snap.secondary_mode_strike is not None`, and `{round(snap.mode_strike, -1), round(snap.secondary_mode_strike, -1)} == {7250.0, 7310.0}` (within 5 pts).
5. `test_rnd_bsm_fallback_under_5min_or_sparse_or_unsynced`: verify `seconds_to_close=180.0` (< 300s), `< 10` valid strikes, `< 3` strikes on one side of `F`, or `synced=False` with valid `(forward, atm_iv)` all return `snap.method == "bsm_fallback"` with exact lognormal quantiles (`p50 == pytest.approx(F * exp(-0.5 * iv^2 * tau))`, `mode_strike == pytest.approx(F * exp(-1.5 * iv^2 * tau))`, `density_curve` populated and non-negative), and no exceptions on degenerate/duplicate/inverted-spread quotes.
6. `test_rnd_tracker_minute_dedup_and_serialization`: feed multiple frames in the same minute and across minutes; assert `get_series("SPX")` returns strictly ascending unique-minute dicts with keys `time, spot, p05, p16, p50, p84, p95, mode_strike, method`, and `snapshot_dict("SPX")` returns `{"latest": ..., "series": ...}`.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/core/test_spatial_rnd.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'core.options_math.rnd_cone'`).

- [ ] **Step 3: Add Layer-0 spatial dataclasses to `core/engine/schemas.py`**

Append to `core/engine/schemas.py`:
- `RndDensityPoint(strike: float, pdf: float, cdf: float)`
- `RndConeSnapshot(ticker, as_of_utc, method, spot_usd, forward_usd, atm_iv, interior_mass, p05, p16, p25, p50, p75, p84, p95, mode_strike, mode_strike_grid, is_bimodal, secondary_mode_strike, rnd_mean, rnd_std, rnd_skew, rnd_excess_kurtosis, left_wing_1s, right_wing_1s, tail_asymmetry_pts, density_curve: list[RndDensityPoint])`
- `HybridGexSnapshot(ticker, as_of_utc, spot_usd, track_mode, active_track, surface_anchor_as_of_utc, orb_anchor_as_of_utc, anchor_source, orb_source, total_gex_usd, orb_total_gex_usd, call_wall, put_wall, king_strike, gamma_flip, walls_repaired, surface_call_wall, surface_put_wall, surface_gamma_flip, regime, orb_regime, model_divergence, hybrid_profile, anchor_profile, flow_delta_profile, dg_dt_60s, dg_dt_300s, total_gex_dg_dt_60s, total_gex_dg_dt_300s, orb_total_gex_dg_dt_60s, orb_total_gex_dg_dt_300s, wall_erosion_flags)`
- `SpatialSynthesis(spot_rnd_percentile, pinning_alignment_pts, pinning_resonance, dist_to_call_wall_pts, dist_to_put_wall_pts, dist_to_flip_pts, asymmetry_ratio, nearest_darkpool_usd, potential_regime)`
- `SpatialFieldSnapshot(schema_version, ticker, as_of_utc, spot_usd, track_mode, active_track, capabilities, hybrid_gex, rnd_cone, synthesis)`

- [ ] **Step 4: Implement `core/options_math/rnd_cone.py`**

Implement verbatim per Spec §5.3:
- Liquid quote filter: `bid >= 0`, `ask >= bid`, `ask > 0`, `mid >= 0.05`, `(ask - bid) <= max(25.0, 0.35 * mid + 0.50)`. Deduplicate duplicate `(strike, right)` by smallest spread. Require `bid > 0` for primary support (allow `bid == 0, ask <= 0.25` tail quotes only when outside the `bid > 0` span).
- OTM composite Call-equivalent pricing (`K > F + 5.0` uses Call mid, `K < F - 5.0` uses `P_mid + (F - K)`, `|K - F| <= 5.0` blends Call & Parity Put weighted by `1 / max(spread, 0.05)`).
- Exact $O(m)$ stack-based `weighted_pava_nondecreasing` on discrete slopes `s_i = (C_{i+1} - C_i) / h_i` weighted by `h_i`, then clamp every slope to `[-1.0, 0.0]`.
- Discrete masses `p_j = s*_j - s*_{j-1} >= 0`, `interior_mass = s*_{m-2} - s*_0`; fall back to `bsm_fallback` if `interior_mass < 0.50` or `< 10` valid strikes or `< 3` strikes on either side of `F` or `seconds_to_close < 300.0` or `not synced`.
- Positive Gaussian kernel smoothing on density `f_j = p_j / h_bar_j` with bandwidth `sigma_k = 0.75 * median(h_i)` and radius `3 * sigma_k`, renormalized so smoothed interior mass equals `interior_mass` exactly.
- Tail closure with single left/right tail bins of width `max(median_h, 0.5 * atm_iv * F * sqrt(tau))` carrying `m_L = 1 + s*_0` and `m_R = -s*_{m-2}` so CDF spans `[0.0, 1.0]` strictly monotonically; piecewise-linear inverse CDF for `p05, p16, p25, p50, p75, p84, p95`.
- Parabolic 3-point vertex refinement (clamped to `[K_{j*-1}, K_{j*+1}]`) for `mode_strike`; bimodal check (`|K_{j'} - K_{j*}| >= 15.0`, valley `<= 0.75 * min(f_{j*}, f_{j'})`, `f_{j'} >= 0.45 * f_{j*}`).
- Moments (`rnd_mean`, `rnd_std`, `rnd_skew`, `rnd_excess_kurtosis`), wing asymmetry, and `RndConeTracker` per-ticker 1m bucketed series.

- [ ] **Step 5: Run tests and verify pass**

Run: `.venv/bin/pytest tests/core/test_spatial_rnd.py -v`
Expected: All tests PASS.

- [ ] **Step 6: Commit Task 1**

```bash
git add core/engine/schemas.py core/options_math/rnd_cone.py tests/core/test_spatial_rnd.py
git commit -m "feat(core): add spatial schemas and PAVA model-free RND cone

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Implement Layer-0 spatial field schemas and pure-stdlib PAVA Breeden-Litzenberger RND probability cone"
```

---

### Task 2: Hybrid Live GEX Engine with Dual-Track & Unit Isolation

**Files:**
- Create: `core/options_math/hybrid_gex.py`
- Create: `tests/core/test_hybrid_gex.py`

**Interfaces:**
- Consumes: `core.engine.schemas.{ChainGeneration, DealerGexSnapshot, DealerHeatmapSnapshot, HybridGexSnapshot, parse_utc_ts}`, `core.engine.dedup.FlowAggregateDiffer`, `core.engine.clock.ET_ZONE`, `core.options_math.bsm.{bsm_greeks, tau_years_act365, solve_forward_iv, MAX_IV}`
- Produces:
  - In `core/options_math/hybrid_gex.py`:
    - `class HybridGexEngine`:
      - `__init__(self, *, track_mode: str = "auto", dealer_absorption_lambda: float = 0.35, flow_half_life_sec: float = 300.0, rho_min: float = 0.25, rho_max: float = 3.0, pro_plus_stale_sec: float = 600.0)`
      - `reset() -> None`
      - `on_capabilities(caps: dict[str, Any]) -> None`
      - `on_index_tick(ticker: str, ts_utc: datetime, spot: float) -> None`
      - `on_chain(chain: ChainGeneration, tau_years: float, atm_iv: float | None = None) -> None`
      - `on_dealer_heatmap(snap: DealerHeatmapSnapshot) -> None`
      - `on_dealer_heatmap_live_gex(snap: DealerHeatmapSnapshot) -> None`
      - `on_dealer_gex(snap: DealerGexSnapshot) -> None`
      - `on_dealer_gex_live(snap: DealerGexSnapshot) -> None`
      - `on_flow(record: dict[str, Any], event_ts: datetime | None = None) -> None`
      - `materialize(ticker: str, *, as_of_utc: datetime | None = None, spot: float | None = None, tau_years: float | None = None, atm_iv: float | None = None) -> HybridGexSnapshot | None`
      - `snapshot_dict(ticker: str, *, as_of_utc: datetime | None = None, spot: float | None = None, tau_years: float | None = None, atm_iv: float | None = None) -> dict[str, Any] | None`

- [ ] **Step 1: Write failing tests in `tests/core/test_hybrid_gex.py`**

Tests to include:
1. `test_unit_isolation_surface_vs_orb_and_model_divergence`: ingest `DealerHeatmapSnapshot` (`$10^9` scale, total `+$435M`, includes expired yesterday date `2026-12-04` and today `2026-12-07` to verify `exp >= session_date_et` filtering) and `DealerGexSnapshot` (`$10^7` Orb scale, total `-$73.7M`, negative regime); assert `hybrid_profile` stays at `$10^9` scale untouched by Orb values, `total_gex_usd == pytest.approx(+435M)`, `orb_total_gex_usd == pytest.approx(-73.7M)`, `regime == "positive_gamma"`, `orb_regime == "negative_gamma"`, `model_divergence is True`.
2. `test_wall_anti_collapse_guard_repairs_from_hybrid_surface`: ingest Heatmap with clear walls (`call_wall=7310`, `put_wall=7250`) and Orb snapshot where `call_wall_strike_usd == put_wall_strike_usd == 7280` (collapsed); assert `walls_repaired is True`, `call_wall == 7310.0`, `put_wall == 7250.0`. When Orb has valid non-collapsed walls (`call_wall=7315`, `put_wall=7245`), assert `walls_repaired is False`, `call_wall == 7315.0`, `put_wall == 7245.0`, while `surface_call_wall == 7310.0`, `surface_put_wall == 7250.0`.
3. `test_flow_sign_convention_weights_decay_and_anchor_pruning`: feed Heatmap anchor at `15:00:00Z`, then `at_ask` Call buy & `at_ask` Put buy (both must reduce dealer Gamma, i.e. `flow_delta_profile[K] < 0`), then `at_bid` Call sell (must increase dealer Gamma); verify `volume_greater_than_oi=True` (1.25 vs 0.75) and `has_sweep=True` (1.20) weighting; verify `FlowAggregateDiffer` deduplicates cumulative updates on same `aggregate_id`; verify half-life decay at `t + 300s` halves the flow weight; verify 1.5x peak-anchor saturation cap; verify refreshing Heatmap anchor at `15:05:00Z` prunes buckets `<= 15:05:00Z` so `flow_delta_profile` resets cleanly.
4. `test_bsm_gamma_ratio_revaluation_clamped_and_deep_otm_guarded`: advance spot & time (`tau -> 15s`) after anchor; assert re-valued anchor stays within `[0.25, 3.0]` times anchor and deep OTM strike where anchor `Gamma < 1e-6` preserves `rho == 1.0`.
5. `test_dual_track_modes_auto_pro_only_pro_plus_only`: verify `pro_only` ignores `on_dealer_heatmap_live_gex`/`on_dealer_gex_live` (`active_track="pro"`), `pro_plus_only` ignores Pro snapshots and stays `active_track="warmup"` until Pro+ arrives, and `auto` prefers Pro+ when fresh (`<= 600s`) and falls back to Pro when Pro+ is stale (`> 600s`) or absent.
6. `test_dg_dt_ring_buffer_and_wall_erosion_flags`: feed snapshots / ticks separated by 60s and 300s where Call Wall positive Gamma drops by `> 15%/min`; assert `dg_dt_60s[call_wall] < 0`, `total_gex_dg_dt_60s < 0`, and `"call_wall_eroding"` in `wall_erosion_flags`.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/core/test_hybrid_gex.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'core.options_math.hybrid_gex'`).

- [ ] **Step 3: Implement `core/options_math/hybrid_gex.py`**

Implement verbatim per Spec §5.2:
- Validate `track_mode in ("auto", "pro_only", "pro_plus_only")` in `__init__`.
- Per-ticker state storing separate Pro and Pro+ Surface anchors (`surface_anchor_profile`, `anchor_ts`, `anchor_spot`, `anchor_tau`, `anchor_iv`, `anchor_source`) and Pro/Pro+ Orb anchors (`orb_snap`, `orb_ts`, `orb_source`), plus warmup `std_oi_profile` from `on_chain`.
- Strictly O(1) `on_flow()`: check `kind == "order"`, `min_dte == 0`, single strike (`min_strike_usd == max_strike_usd`), `right in ("C", "P")`, directional `side`, diff via per-engine `FlowAggregateDiffer(max_size=10_000)`, compute `signed_qty = w_u * (-s_aggr) * delta_contracts`, accumulate into `15s` bucket `(int(ts.timestamp()) // 15) * 15` using a bounded `deque`/dict (retain last 20 minutes = 80 buckets). Never call BSM in `on_flow()`.
- `materialize()`: select active surface & orb tracks per `track_mode` & `pro_plus_stale_sec`; apply BSM $\Gamma$ ratio re-valuation with `[rho_min, rho_max]` clamp and `gamma_anchor < 1e-6 -> rho = 1.0`; aggregate flow buckets strictly with `bucket_end_ts > surface_anchor_ts` (or `bucket_ts > surface_anchor_ts`) with half-life decay `2 ** (-(t - t_b) / T_half)`, multiply by `lambda * 100 * Gamma_BSM(S_t, K, tau_t, sigma_t) * S_t^2 * 0.01`, cap by `1.5 * max(|anchor|)` when anchor exists.
- Maintain 15s-sampled history ring buffer (`deque(maxlen=40)`) of `(ts, hybrid_profile, total_gex, orb_total_gex)` for `dg_dt_60s`, `dg_dt_300s`, `total_gex_dg_dt_60s/300s`, `orb_total_gex_dg_dt_60s/300s` (require `dt_act >= 0.5 * window_sec`, units `USD / min`).
- Extract surface walls/king/flip and apply Wall Anti-Collapse Guard against Orb authority walls; set `model_divergence = (orb_regime is not None and surface_regime != "neutral" and orb_regime != "neutral" and orb_regime != surface_regime)`.
- Compute `wall_erosion_flags` (`call_wall_eroding`, `call_wall_reinforcing`, `put_wall_eroding`, `put_wall_reinforcing`).
- `snapshot_dict()` returns JSON-ready dict with stringified float strike keys matching Spec §5.4 (`"7250.0": ...`).

- [ ] **Step 4: Run tests and verify pass**

Run: `.venv/bin/pytest tests/core/test_hybrid_gex.py -v`
Expected: All tests PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add core/options_math/hybrid_gex.py tests/core/test_hybrid_gex.py
git commit -m "feat(core): implement unit-isolated Hybrid Live GEX engine

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Implement HybridGexEngine with dual-track Pro/Pro+ support, BSM gamma revaluation, O(1) flow buckets, and dg/dt"
```

---

### Task 3: SpatialFieldEngine Unified Facade & Synthesis

**Files:**
- Create: `core/options_math/spatial_field.py`
- Create: `tests/core/test_spatial_field_facade.py`

**Interfaces:**
- Consumes: `core.options_math.hybrid_gex.HybridGexEngine`, `core.options_math.rnd_cone.RndConeTracker`, `core.engine.schemas.{ChainGeneration, DealerGexSnapshot, DealerHeatmapSnapshot, parse_utc_ts, to_dict}`
- Produces:
  - In `core/options_math/spatial_field.py`:
    - `SCHEMA_VERSION = "spatial_field.v1"`
    - `class SpatialFieldEngine`:
      - `__init__(self, *, track_mode: str = "auto", **hybrid_kwargs: Any)`
      - `reset() -> None`
      - `on_capabilities(caps: dict[str, Any]) -> None`
      - `on_index_tick(ticker: str, ts_utc: datetime, spot: float) -> None`
      - `on_flow(record: dict[str, Any], event_ts: datetime | None = None) -> None`
      - `on_chain(chain: ChainGeneration, tau_years: float, seconds_to_close: float, forward: float | None = None, atm_iv: float | None = None, synced: bool | None = None) -> None`
      - `on_dealer_gex(snap: DealerGexSnapshot) -> None`
      - `on_dealer_heatmap(snap: DealerHeatmapSnapshot) -> None`
      - `on_dealer_gex_live(snap: DealerGexSnapshot) -> None`
      - `on_dealer_heatmap_live_gex(snap: DealerHeatmapSnapshot) -> None`
      - `snapshot(ticker: str, *, darkpool_levels: list[dict[str, Any]] | None = None) -> dict[str, Any]`

- [ ] **Step 1: Write failing tests in `tests/core/test_spatial_field_facade.py`**

Tests to include:
1. `test_spatial_field_schema_v1_contract_and_pinned_positive_regime`: feed index tick, 0DTE chain (peaked near `7300`), heatmap (`king_strike=7300`, `call_wall=7310`, `put_wall=7250`, positive GEX), and `darkpool_levels=[{"mapped_price_usd": 7268.0}, {"mapped_price_usd": 7295.0}]`; assert `snap["schema_version"] == "spatial_field.v1"`, all top-level keys match Spec §5.4 (`schema_version, ticker, as_of_utc, spot_usd, track_mode, active_track, capabilities, hybrid_gex, rnd_cone, synthesis`), `synthesis["nearest_darkpool_usd"] == 7268.0` (closest to spot `7275.5`), `synthesis["pinning_resonance"] == "strong"`, `synthesis["potential_regime"] == "pinned_positive"`, `0.0 <= synthesis["spot_rnd_percentile"] <= 1.0`.
2. `test_potential_regime_precedence_rules`: verify deterministic precedence in exact order:
   - `event_bimodal` wins whenever `rnd.is_bimodal` is True (even in negative gamma);
   - `trending_negative` when `hybrid_gex.regime == "negative_gamma"` (and not bimodal);
   - `wall_contested` when `"call_wall_eroding"` / `"put_wall_eroding"` and `dist_to_wall <= 15.0`;
   - `pinned_positive` when `positive_gamma` + `pinning_resonance == "strong"` (`|mode - king| <= 5.0` and `put_wall <= spot <= call_wall`);
   - `neutral` otherwise, and clean empty snapshot when no data ingested yet.
3. `test_capabilities_propagation_and_reset`: verify `on_capabilities({"pro_plus": {"channels": {"dealer_gex_live": "active", "dealer_heatmap_live_gex": "active"}}})` updates `capabilities` in snapshot and `reset()` clears all sub-engines cleanly.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/core/test_spatial_field_facade.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'core.options_math.spatial_field'`).

- [ ] **Step 3: Implement `core/options_math/spatial_field.py`**

Implement verbatim per Spec §5.4:
- Compose `self.hybrid_gex = HybridGexEngine(track_mode=track_mode, **hybrid_kwargs)` and `self.rnd_cone = RndConeTracker()`.
- Track per-ticker latest `(ts_utc, spot, tau_years, atm_iv)` and latest `/capabilities` channel map (`dealer_gex_live`, `dealer_heatmap_live_gex`, defaulting to `"unknown"`).
- Compute `synthesis`:
  - `spot_rnd_percentile`: linear interpolation of `spot` on latest `density_curve` CDF (clamped `[0.0, 1.0]`).
  - `pinning_alignment_pts`: `abs(mode_strike - king_strike)` if both present else `None`; `pinning_resonance`: `"strong"` (`<= 5.0`), `"moderate"` (`<= 15.0`), `"weak"` (`> 15.0`), `"unknown"` (`None`).
  - `dist_to_call_wall_pts = call_wall - spot`, `dist_to_put_wall_pts = spot - put_wall`, `dist_to_flip_pts = spot - gamma_flip`.
  - `asymmetry_ratio = left_wing_1s / right_wing_1s` when `right_wing_1s > 1e-9`.
  - `nearest_darkpool_usd`: pick price (`mapped_price_usd` or `price_usd`) closest to `spot` from `darkpool_levels`.
  - Deterministic `potential_regime` per Spec §5.4 rules 1–5.

- [ ] **Step 4: Run tests and verify pass**

Run: `.venv/bin/pytest tests/core/test_spatial_field_facade.py -v`
Expected: All tests PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add core/options_math/spatial_field.py tests/core/test_spatial_field_facade.py
git commit -m "feat(core): add SpatialFieldEngine unified facade and synthesis

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Implement SpatialFieldEngine combining HybridGexEngine and RndConeTracker into spatial_field.v1 snapshots"
```

---

### Task 4: `CoreEngine` Runtime & Dual-Track Feed Integration

**Files:**
- Modify: `core/engine/runtime.py`
- Modify: `core/engine/feeds.py`
- Create: `tests/core/test_spatial_field.py`

**Interfaces:**
- Consumes: `core.options_math.spatial_field.SpatialFieldEngine`
- Produces:
  - `CoreEngine(spatial_track_mode: str = "auto", enable_spatial_field_overlay: bool = False)`
  - `CoreEngine.get_spatial_field(ticker: str = "SPX") -> dict[str, Any]`
  - `_SpatialFieldPlugin` (`plugin_id = "spatial_field"`, registered only when `enable_spatial_field_overlay=True`)
  - Channel handlers in `CoreEngine._on_event_unlocked`: `"dealer_gex_live"`, `"dealer_heatmap_live_gex"` (2D `expirations[]` + `strikes_usd[][]` + `net_usd[][]` + flat `cells[]` fallback), `"dealer_heatmap_live_vex"` (no-op), `"capabilities"`
  - `ParquetReplayFeed(..., include_pro_plus: bool = True)` discovering optional `rest_dealer_gex_live` (prio 11) and `rest_dealer_heatmap_live_gex` (prio 10)
  - `RelayLiveFeed`: best-effort `GET /capabilities` and (after bootstrap) best-effort Pro+ `/snapshots` warm-up (`dealer_gex_live`, `dealer_heatmap_live_gex`)

- [ ] **Step 1: Write failing integration tests in `tests/core/test_spatial_field.py`**

Tests to include:
1. `test_core_engine_default_keeps_6_overlays_and_exposes_get_spatial_field`: verify `CoreEngine().get_state("SPX")["overlays"].keys()` has exact 6 M1 keys; `CoreEngine(enable_spatial_field_overlay=True).get_state("SPX")["overlays"]["spatial_field"]["schema_version"] == "spatial_field.v1"`; `engine.get_spatial_field("SPX")` works in both modes and populates `nearest_darkpool_usd` from `darkpool`.
2. `test_core_engine_routes_pro_plus_matrix_and_live_gex_without_polluting_m1_gex`: feed Pro `dealer_gex` & `dealer_heatmap`, then Pro+ `dealer_heatmap_live_gex` (2D `expirations`, `strikes_usd`, `net_usd` payload), `dealer_gex_live`, `dealer_heatmap_live_vex`, and `capabilities`; assert M1 `engine.gex.latest("SPX")` still reflects only Pro values, while `engine.get_spatial_field("SPX")["active_track"] == "pro_plus"` and parses 2D matrix cells accurately (also test flat `cells[]` fallback).
3. `test_core_engine_bootstrap_hydrates_spatial_field`: call `hydrate_from_bootstrap(...)` containing `latest_chain_snapshot`, `latest_heatmap`, `dealer_gex_history`; assert `engine.get_spatial_field("SPX")["hybrid_gex"]` and `["rnd_cone"]["latest"]` are hydrated.
4. `test_parquet_replay_feed_optional_pro_plus_tables`: create temporary Parquet archive directory with synthetic `rest_dealer_gex_live` and `rest_dealer_heatmap_live_gex` (and a second temp archive without them); assert `ParquetReplayFeed(include_pro_plus=True)` replays Pro+ seamlessly when present (`active_track == "pro_plus"`) and succeeds without errors when absent (`active_track == "pro"`), while `include_pro_plus=False` skips Pro+ tables.
5. `test_relay_live_feed_capabilities_and_pro_plus_snapshot_warmup_tolerant_to_404`: mock HTTP transport returning `/bootstrap/SPX`, `/capabilities` (both 200 and 404 cases), and `/snapshots` containing `dealer_gex_live` + `dealer_heatmap_live_gex`; verify `RelayLiveFeed` hydrates `capabilities` and Pro+ snapshots on 200 and degrades silently on 404 without breaking bootstrap cutover.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/core/test_spatial_field.py -v`
Expected: FAIL (`TypeError: CoreEngine.__init__() got an unexpected keyword argument 'spatial_track_mode'`).

- [ ] **Step 3: Update `core/engine/runtime.py` and `core/engine/feeds.py`**

In `core/engine/runtime.py`:
- Add `_SpatialFieldPlugin(spatial_field, get_darkpool_levels_cb)` with `plugin_id = "spatial_field"`.
- Update `CoreEngine.__init__(self, *, spatial_track_mode: str = "auto", enable_spatial_field_overlay: bool = False)` to instantiate `self.spatial_field = SpatialFieldEngine(track_mode=spatial_track_mode)` and conditionally register `_SpatialFieldPlugin`.
- Reset `self.spatial_field.reset()` inside `CoreEngine.reset()` (even when plugin is not registered).
- Add thread-safe `get_spatial_field(self, ticker: str = "SPX") -> dict[str, Any]` injecting mapped `darkpool.get_levels(...)`.
- Parse 2D matrix (`expirations`, `strikes_usd`, `net_usd`) and flat `cells[]` in helper `_parse_dealer_heatmap_snapshot(...)` shared by `_handle_dealer_heatmap` and `_handle_dealer_heatmap_live_gex`.
- Route `"dealer_gex_live"`, `"dealer_heatmap_live_gex"`, `"dealer_heatmap_live_vex"` (no-op), `"capabilities"` in `_on_event_unlocked()` and add timestamp extraction in `_extract_channel_ts()` for those channels.
- Forward `index_price`, `flow` (SPX), `chain_snapshot`/`chain_greeks` (reusing the already-computed `(forward, atm_iv, synced)` from `estimate_forward_and_atm_iv` — zero duplicate BSM), `dealer_gex`, `dealer_heatmap` into `self.spatial_field`.
- Ensure `hydrate_from_bootstrap()` hydrates `self.spatial_field` via existing `_handle_chain`, `_handle_dealer_heatmap`, `_handle_dealer_gex` calls (plus `on_index_tick` for latest seeded bar spot).

In `core/engine/feeds.py`:
- `ParquetReplayFeed.__init__`: add optional `include_pro_plus: bool = True`.
- `ParquetReplayFeed.load()` & `_load_rest_events()`: when `include_pro_plus=True`, discover optional `rest_dealer_heatmap_live_gex` (prio `10`, channel `"dealer_heatmap_live_gex"`) and `rest_dealer_gex_live` (prio `11`, channel `"dealer_gex_live"`).
- `RelayLiveFeed._consume_once()`: best-effort fetch `GET /capabilities` (silent on non-200/error) and apply `EventEnvelope(seq=0, channel="capabilities", ...)`; when `mode == "bootstrap"`, also best-effort fetch `GET /snapshots` and apply only Pro+ channels (`dealer_gex_live`, `dealer_heatmap_live_gex`) with `seq=0` so bootstrap `last_applied_seq` is undisturbed.

- [ ] **Step 4: Run new tests + all existing tests (including AST guard)**

Run: `.venv/bin/pytest tests/ -q`
Expected: All 108 existing tests + all new spatial tests PASS (0 failures, 0 skipped).

- [ ] **Step 5: Commit Task 4**

```bash
git add core/engine/runtime.py core/engine/feeds.py tests/core/test_spatial_field.py
git commit -m "feat(core): wire SpatialFieldEngine and Pro+ dual-track feeds into CoreEngine

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Integrate SpatialFieldEngine, Pro+ channels, and dual-track Parquet/Relay feeds with zero M1 regression"
```

---

### Task 5: Offline Interactive HTML Diagnostic Report (`tools/build_spatial_report.py`)

**Files:**
- Create: `tools/build_spatial_report.py`
- Create: `tests/core/test_spatial_report.py`

**Interfaces:**
- Consumes: `core.engine.runtime.CoreEngine`, `core.engine.feeds.ParquetReplayFeed`, `core.engine.clock.ET_ZONE`, `core.engine.schemas.parse_utc_ts`
- Produces:
  - CLI: `.venv/bin/python tools/build_spatial_report.py --date YYYY-MM-DD [--ticker SPX] [--track-mode auto|pro_only|pro_plus_only] [--archive-root data_lake/archive] [--out data_lake/spatial_field_report_YYYY-MM-DD.html]`
  - Functions: `run_spatial_replay(archive_root: Path, session_date: str, ticker: str = "SPX", track_mode: str = "auto") -> dict[str, Any]`, `render_spatial_report_html(report_data: dict[str, Any]) -> str`, `build_spatial_report(...) -> tuple[Path, dict[str, Any]]`

- [ ] **Step 1: Write failing tests in `tests/core/test_spatial_report.py`**

Tests to include:
1. `test_load_history_1m_flat_and_nested_truth_and_like_for_like_metrics`: build a small synthetic session Parquet directory (10 minutes of RTH `ws_index_price`, `rest_chain_snapshot`, `rest_dealer_heatmap`, `rest_dealer_gex`, `ws_flow`, `rest_bars_1m`, plus flat top-level `rest_dealer_gex_history_1m` matching `collector/eod_archiver.py:464-471`); run `run_spatial_replay(...)` and assert:
   - `close_1600_usd` resolved cleanly;
   - `metrics["negative_pdf_frames"] == 0`;
   - `metrics["surface_eval"]` compares `hybrid_profile` only against next `dealer_heatmap` 0DTE slice (never Orb `$10^7`);
   - `metrics["orb_eval"]` reads flat top-level `rest_dealer_gex_history_1m` (`minute_at`, `summary.*`) and computes structural wall/flip & `orb_total_gex_usd` errors + `model_divergence_rate`;
   - `render_spatial_report_html(report_data)` produces self-contained dark-mode HTML (`<!DOCTYPE html>`, no external CDN `http://`/`https://` `<script>` or `<link>`, contains slider controls, full-day dual-cone chart, RND PDF & Hybrid GEX/$\partial_t G$ views, and valid embedded JSON).
2. `test_build_spatial_report_handles_missing_pro_plus_gracefully`: run against synthetic Pro-only archive (no `rest_dealer_gex_live`, no `rest_dealer_heatmap_live_gex`, no `rest_dealer_gex_history_1m`) and verify HTML file written with UTF-8 encoding and zero errors.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/pytest tests/core/test_spatial_report.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'tools.build_spatial_report'`).

- [ ] **Step 3: Implement `tools/build_spatial_report.py`**

Implement verbatim per Spec §5.6:
- Single DuckDB connection opened via `ParquetReplayFeed(..., con=con)` to replay RTH `09:30..16:00 ET` minute-by-minute (`step_until` per minute), capturing compact RTH 1m slices (`ts_et`, `spot`, `em_cone_up/down`, `rnd` quantiles + `mode_strike` + `is_bimodal` + `density_curve`, `hybrid_gex` top strikes/walls/flip/regime/`model_divergence`/`hybrid_profile`/`anchor_profile`/`dg_dt_60s`/`wall_erosion_flags`, `synthesis`), rounding floats cleanly to keep single HTML `< 2 MB`.
- Load actual 16:00 ET close (prefer `rest_bars_1m` 15:59 ET close, fallback last RTH `ws_index_price`).
- Load optional `rest_dealer_gex_history_1m` supporting flat top-level rows (`minute_at`, `summary`, `strikes`, `spot_usd`) AND defensive optional nested `data` dict.
- Compute EOD calibration KPIs:
  - RND `[p16, p84]` & `[p05, p95]` close capture rates vs M1 symmetric `±1σ` (`em_bands`) capture rate, average cone width, `pava_bl` valid-frame ratio, `negative_pdf_frames` (must be 0).
  - 14:00–15:45 ET Pinning MAE (`mode_strike` vs close, `king_strike` vs close).
  - Strictly like-for-like **Surface Track Eval** (`hybrid_profile` at end of anchor interval vs next official 0DTE `dealer_heatmap` / `dealer_heatmap_live_gex` slice: total GEX RMSE, strike-profile RMSE, improvement % vs static anchor baseline, direction hit rate) and **Orb Authority Track Eval** (wall/king/flip & `orb_total_gex_usd` vs next `dealer_gex` / `dealer_gex_live` and optional `rest_dealer_gex_history_1m`, plus `model_divergence_rate`).
- Generate zero-CDN dark-mode interactive HTML (Canvas/SVG + inline JS):
  - Top KPI bar (date, track, valid RND %, asym vs sym capture %, pinning MAE, surface RMSE delta, replay time);
  - Full-day chart (SPX 1m path + Model-Free `P05/P16/P50/P84/P95` + Mode + toggleable M1 symmetric `±1σ` cone + 16:00 close horizontal line + clickable minute sync);
  - Interactive `09:30 -> 16:00 ET` scrubber (range slider + Play/Pause + `-1m`/`+1m` buttons + keyboard arrows):
    - Left panel: RND PDF $f_Q(S_T)$ (`P16-P84` shaded, Spot vertical line, Mode marker, 16:00 close dashed line, bimodal badge);
    - Right panel: Hybrid Live GEX vs Anchor GEX horizontal strike bars + 60s $\partial_t G$ overlay + Call Wall / Put Wall / King / Gamma Flip markers;
    - Bottom synchronized synthesis cards (`potential_regime`, `spot_rnd_percentile`, `pinning_resonance`, `tail_asymmetry_pts`, `model_divergence`, `wall_erosion_flags`).

- [ ] **Step 4: Run tests and verify pass**

Run: `.venv/bin/pytest tests/core/test_spatial_report.py -v`
Expected: All tests PASS.

- [ ] **Step 5: Commit Task 5**

```bash
git add tools/build_spatial_report.py tests/core/test_spatial_report.py
git commit -m "feat(tools): add offline spatial field diagnostic HTML report generator

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Implement single-file offline replay and interactive HTML diagnostic report for Spatial Potential Field v1"
```

---

### Task 6: Real-Archive Integration Test, ADR Distillation & Project Map Refresh

**Files:**
- Modify: `tests/core/test_spatial_field.py` (add real-archive `2026-12-07` conditional integration test when `data_lake/archive` exists)
- Create: `docs/decisions/005-spatial-potential-field-v1.md` (<60 lines)
- Modify: `ROADMAP.md`

**Interfaces:**
- Consumes: `tools/build_spatial_report.py`, `tools/build_dev_map.py`, real `data_lake/archive/` (verified on `main` post-merge because `data_lake/` is gitignored)
- Produces: ADR `docs/decisions/005-spatial-potential-field-v1.md`, updated `ROADMAP.md`, refreshed `data_lake/dev_map.html`, and verified `data_lake/spatial_field_report_2026-12-07.html`.

- [ ] **Step 1: Add real-archive conditional integration test to `tests/core/test_spatial_field.py`**

Add `test_real_archive_2026_12_07_spatial_replay_zero_negative_density`: resolves `Path("data_lake/archive")` (also checks `git rev-parse --git-common-dir` parent if run inside a linked worktree); skips cleanly only if `2026-12-07` archive is absent on CI, otherwise runs `run_spatial_replay(..., "2026-12-07")` and asserts `frames >= 350`, `negative_pdf_frames == 0`, `pava_bl_ratio >= 0.90`, `replay_seconds < 45.0`, and valid HTML rendering.

- [ ] **Step 2: Write concise ADR `docs/decisions/005-spatial-potential-field-v1.md` (<60 lines)**

Document:
- Context: M1 static 5m GEX + symmetric `±1σ` blind spots; real-archive proof of `$10^9` Heatmap vs `$10^7` Orb unit/sign divergence.
- Decisions: (1) Unit-isolated Surface Track + Orb Authority Track + `model_divergence`, (2) Pure-stdlib $O(N)$ weighted PAVA convex Breeden-Litzenberger RND + BSM fallback, (3) Opt-in `enable_spatial_field_overlay=False` preserving 6-key M1 contract, (4) Offline zero-CDN HTML diagnostic report.
- Link `conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438` and commit hashes.

- [ ] **Step 3: Update `ROADMAP.md`**

Add `core v1.1` Spatial Potential Field v1 milestone (`Build [x]`, `Learn [ ]`) with 30-second ASCII architecture summary and 2 self-check questions each paired with `- **参考答案**: ...`.

- [ ] **Step 4: Run full test suite and commit Task 6**

Run: `.venv/bin/pytest tests/ -q`
Expected: All tests PASS.

```bash
git add tests/core/test_spatial_field.py docs/decisions/005-spatial-potential-field-v1.md ROADMAP.md
git commit -m "docs(core): record ADR-005 and update roadmap for spatial potential field v1

Agy-Conversation: bad94850-bf6c-454c-a7dc-c53ab4aef438
YHS-Module: core
YHS-Intent: Add real-archive integration test, ADR-005, and ROADMAP milestone for core v1.1"
```
