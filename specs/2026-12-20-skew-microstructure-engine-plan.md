# Multi-Plane Skew Microstructure & Arbitrage-Free eSSVI Engine (`skew_micro.v1`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a pure-stdlib, zero-hallucination multi-plane (`0DTE/7D/30D`) Skew microstructure engine, 5-layer screening funnel (`F0–F4`), and two-stage cached hyperparameter sweep backtester strictly aligned with Nightwatch API field boundaries.

**Architecture:** Three sibling-isolated Layer-1 packages (`core/variance_clock/`, `core/vol_surface/`, `core/quote_microstructure/`) implement diffusive/event-separated variance time, 4-stage quote sanitization with Hildreth convex-cone projection, dual-mode Jäckel/erfcx IV inversion, sequential arbitrage-free eSSVI (+ 0DTE SVI-JW fallback), curvature-complete SSR shadow Greeks, and adaptive `ws_l1`/`mid_only` microstructure gates. Layer-2 `core/skew_funnel/` wires `F0–F4` with a hierarchical `SkewExperimentConfig` (`stage1_hash` vs `stage2_hash`) into both `CoreEngine` (opt-in `include_skew_micro=False`) and a DuckDB/Parquet two-stage grid-sweep lab (`tools/run_skew_sweep.py` + `tools/backfill_multiplane_chains.py`).

**Tech Stack:** Python 3.11+ pure stdlib (`math`, `dataclasses`, `datetime`, `zoneinfo.ZoneInfo("America/New_York")`, `statistics`, `hashlib`, `json`) in `core/`, plus existing `duckdb`, `pyarrow`, and `httpx` in backtest/backfill tools.

**Spec:** `specs/2026-12-20-skew-microstructure-engine-design.md`

## Global Constraints

- Zero new third-party dependencies: `core/` uses 100% Python stdlib (`zero numpy/scipy`) so Dell 8G Windows `.venv` and Mac 16G produce bit-consistent results.
- Strict Layer-1 sibling isolation: `variance_clock`, `vol_surface`, and `quote_microstructure` MUST NOT import one another or `market_bars`, `options_math`, `flow_pulse`, `darkpool`, `greek_surface`, `ict`, `collector`, or `web` (enforced via AST test).
- Zero fabricated data: when `bid_size`/`ask_size` are `None` (all REST `chain_snapshot` and `chain_history` slices), `micro_mode` MUST degrade to `"mid_only"` without inventing `1`-lot sizes; when `TodBaselineStore` has `< min_tod_sessions` (default `5`), `z_spread` MUST return `None` (`TOD_WARMUP`); event variance jumps $\hat{V}_m^e$ MUST be extracted from straddling expiry total variances rather than hardcoded constants.
- Zero regression on existing runtime: `CoreEngine(include_skew_micro=False)` (default) leaves `/api/state` and existing M1 / `SpatialField v1.1` / `GreekSurface v2.1` payloads untouched.
- Work strictly inside `.worktrees/agy-skew-microstructure` on branch `agy/skew-microstructure` (run pytest from that directory using `/Users/painej/yhs-trading-desk v1/.venv/bin/pytest`).
- Every git commit MUST include footer trailers:
  - `Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf`
  - `YHS-Module: core` (or `apps` for Phase-4 CLI tools)
  - `YHS-Intent: <one-line human-readable intent>`

## Review Focus

1. **REST `chain_snapshot` / `chain_history` missing `bid_size` & `ask_size` (`None`)**: `compute_adaptive_microprice` MUST return exact arithmetic mid (`micro_mode="mid_only"`) without inventing `1`-lot sizes, while `ParityAsymmetryTracker`, `SingleLegFlowToxicityTracker`, and `SkewScreeningFunnel` (`F2`) MUST automatically activate the **3-observable price/flow fallback** (`mid_pcp_wedge_z` anchored to smoothed spot-basis forward + `spread_asymmetry_z` / Delta-adjusted `quote_retreat_asym` + `ws_flow` `nbbo_penetration_share`), with `asymmetry_mode="force_mid_fallback"` available to A/B benchmark fallback vs `"ws_l1"` on sessions that have both. (Pinned in Task 2, Task 5 & Task 6)
2. **Exact Black-Scholes OTM Put curve fed into `project_arbitrage_free_calls`**: zero-strike put secant slope $P(K)/K$ is non-decreasing ($K_{i+1}P_i \le K_i P_{i+1}$); anchoring $(K_0=0, C_0=DF\cdot F)$ MUST preserve valid BSM call/put curves to `< 1e-10` instead of flattening OTM puts as the research report's inverted inequality did. (Pinned in Task 2)
3. **Cross-day CPI/earnings event variance (`V_event > 0`) straddled by 7D/30D planes**: `VarianceClock` MUST keep `tau_eff_diff` purely diffusive and separate from `event_var_sum`, so `clean_iv = sqrt(max(theta - event_var, eps) / tau_eff_diff)` reproduces `16.81% -> 15.40% -> 15.32%` without double-penalizing event time in the denominator. (Pinned in Task 1 & Task 4)
4. **Pre-open `09:30:00 ET` degenerate chain rows (`bid=0, ask=0, iv=0`) and `< 5` historical sessions cold start**: F0 rejects degenerate pre-open or stale `source_at` slices before inversion, and `TodBaselineStore` returns `z_spread=None` (`MicroRegime.TOD_WARMUP`) when `< min_tod_sessions` non-event days are loaded. (Pinned in Task 5 & Task 6)
5. **Stage-2 grid sweep causal rolling baseline & Stage-1 cache reuse**: modifying `MicroGateParams` or `SignalFunnelParams` MUST hit the existing Stage-1 Parquet cache (`stage1_hash` unchanged) and compute day $d$'s ToD Median/MAD and VPIN empirical CDF strictly over `[d - tod_lookback_sessions, d - 1]`, never across full future sessions. (Pinned in Task 7)

---

### Task 1: `core/variance_clock/` — Calendar, Seasonality (BV + FFF), Event Jump Extractor & Variance Clock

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
  - `ClockParams(frozen=True)`: `clock_mode: str = "variance_clock"` (`"variance_clock" | "linear_act365"`), `w_overnight: float = 0.22`, `w_auc_rth: float = 0.045`, `auc_friday_opex_mult: float = 1.35`, `w_weekend_day: float = 1e-6`, `trading_days_per_year: float = 252.0`, `u_curve_mode: str = "parametric_biexp"` (`"parametric_biexp" | "fitted_fff"`), `u_base: float = 0.55`, `u_open_amp: float = 1.85`, `u_open_decay: float = 0.08`, `u_close_amp: float = 2.40`, `u_close_decay: float = 0.06`, `fff_harmonics: int = 2`, `event_aftershock_sec: float = 900.0`, `event_decay_shape: str = "linear"` (`"linear" | "exponential"`), `event_baseline_mode: str = "nearest_clean_pair"`.
  - `ScheduledEvent(frozen=True)`: `event_id: str`, `scheduled_at_utc: datetime`, `variance_jump: float`, `aftershock_sec: float = 900.0`, `source: str = "term_structure"`.
  - `EffectiveTimeReading(frozen=True)`: `tau_eff_diff: float`, `tau_act365: float`, `event_var_sum: float`, `clock_speed_per_rth_min: float`, `rth_progress_u: float`, `is_rth: bool`.
- Produces in `core/variance_clock/`:
  - `rth_session_bounds_et(session_date: date, early_close_dates: frozenset[date] = ...) -> tuple[datetime, datetime]` (handles regular `09:30–16:00 ET` = `390m` and half-day `09:30–13:00 ET` = `210m`).
  - `fit_fff_intraday_density(intraday_5m_returns: list[list[float]], harmonics: int = 2, grid_points: int = 391) -> tuple[float, ...]` (normalizes each day by Bipower Variation $BV_d = \frac{\pi}{2}\sum_{i=2}^M |r_{d,i}||r_{d,i-1}|$, fits Flexible Fourier Form via pure-stdlib Gaussian elimination OLS, returns normalized density grid $\int_0^1 \lambda(u)du = 1$).
  - `extract_event_variance_jumps(expiry_nodes: list[tuple[datetime, float, float]], event_times_utc: list[tuple[str, datetime]], aftershock_sec: float = 900.0) -> list[ScheduledEvent]` (given sorted `(expiry_utc, tau_eff_diff, total_variance_w)` and event timestamps, solves local diffusive forward variance rate from nearest non-event adjacent pair and extracts $\hat{V}_m^e = \max(w_{post} - w_{pre} - \hat{f}_{diff}(\tau_{post} - \tau_{pre}), 0.0)$).
  - `VarianceClock(params: ClockParams = ClockParams(), custom_density_grid: tuple[float, ...] | None = None)`:
    - `.effective_time(now_utc: datetime, expiry_utc: datetime, events: tuple[ScheduledEvent, ...] = (), holidays: frozenset[date] = ..., early_closes: frozenset[date] = ...) -> EffectiveTimeReading`
    - `to_act365_iv(sigma_eff: float, tau_eff_diff: float, tau_act365: float) -> float` ($\sigma_{eff}\sqrt{\tau_{eff,diff}/\tau_{365}}$).

- [ ] **Step 1: Write failing tests in `tests/core/test_variance_clock.py`**

Cover:
1. `test_intraday_u_curve_and_auction_mass_match_benchmark_ratios`: with default `ClockParams(w_overnight=0.22, w_auc_rth=0.045)`, verify 0DTE `tau_eff_diff / tau_lin` at `09:30 (390m)` is `1.00` (`tau_eff_diff == pytest.approx(0.78 / 252.0, rel=1e-4)`), monotonically rises through `14:30`, `15:45`, `15:59`, and retains `>= 0.78 * 0.045 / 252.0` discrete auction variance at `15:59:59 ET`.
2. `test_event_variance_is_separated_from_tau_eff_diff_and_decays_in_aftershock`: `effective_time` across a next-day CPI event (`variance_jump = 0.0095 ** 2`) returns identical `tau_eff_diff` with or without the event while populating `event_var_sum == pytest.approx(9.025e-5)`, decaying linearly to `50%` at `scheduled_at + 450s` and `0.0` at `+900s`.
3. `test_extract_event_variance_jumps_from_straddling_expiries`: synthetic term structure with clean `15.40%` diffusive vol (`tau_eff_diff` = `1d, 2d, 5d`) plus `+9.025e-5` jump on day 2 recovers `variance_jump == pytest.approx(9.025e-5, rel=1e-3)` with zero hardcoded jump input.
4. `test_fff_bipower_variation_calibration_resists_single_bar_jump_and_integrates_to_one`: injecting a `10x` jump into one 5m bar leaves BV-normalized `fit_fff_intraday_density` U-shape intact and trapezoidal integral `== pytest.approx(1.0, abs=1e-4)`.
5. `test_early_close_half_day_and_dual_clock_variance_conservation`: on a `13:00 ET` early-close session, `u=1.0` occurs at `13:00 ET`, and `to_act365_iv(0.16, reading.tau_eff_diff, reading.tau_act365) ** 2 * reading.tau_act365 == pytest.approx(0.16 ** 2 * reading.tau_eff_diff)`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_variance_clock.py -v` (from `.worktrees/agy-skew-microstructure`)
Expected: FAIL with `ModuleNotFoundError: No module named 'core.variance_clock'`.

- [ ] **Step 3: Implement `core/variance_clock/` pure-stdlib modules**

Implement `contracts.py`, `calendar.py`, `seasonality.py` (small dense linear solver via partial-pivoting Gaussian elimination for $2P+3 \le 9$ FFF parameters), `events.py`, `clock.py`, and `__init__.py`.

- [ ] **Step 4: Run `test_variance_clock.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_variance_clock.py -v`
Expected: PASS (all 5 tests green).

- [ ] **Step 5: Commit Task 1**

```bash
git add core/variance_clock/ tests/core/test_variance_clock.py
git commit -m "feat(core): add variance_clock package with diffusive/event separation and FFF calibrator

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Model intraday U-curve, 16:00 auction mass, and model-free event variance jumps without ACT/365 tail distortion"
```

---

### Task 2: `core/vol_surface/cleaner.py` — 4-Stage Quote Sanitizer, SOFR Huber IRLS, BAW De-Americanization & Hildreth Convex Projection

**Files:**
- Create: `core/vol_surface/__init__.py`
- Create: `core/vol_surface/contracts.py`
- Create: `core/vol_surface/cleaner.py`
- Test: `tests/core/test_vol_surface_cleaner.py`

**Interfaces:**
- Produces in `core/vol_surface/contracts.py`:
  - `CleanerParams(frozen=True)`: `enable_convex_projection: bool = True`, `enable_outlier_neighbor_filter: bool = True`, `outlier_neighbor_spread_mult: float = 3.0`, `enable_american_eep: bool = True`, `max_ask_bid_ratio: float = 5.0`, `min_tv_half_ticks: float = 1.0`, `microprice_cap_half_ticks: float = 0.5`, `max_k_sigma_mult: float = 6.0`, `min_k_band: float = 0.015`, `parity_atm_moneyness_band: float = 0.02`, `r_sofr_default: float = 0.043`, `sofr_funding_sigma: float = 0.005`, `huber_delta_usd: float = 0.12`, `box_fee_tol_usd: float = 0.05`, `min_strikes_per_wing: int = 3`.
  - `SurfaceParams(frozen=True)`: `enable_bachelier_bridge: bool = True`, `bachelier_switch_min: float = 15.0`, `max_bachelier_d: float = 12.0`, `essvi_hinge_penalty: float = 10.0`, `enable_svi_jw_fallback: bool = True`, `svi_jw_fallback_spread_mult: float = 1.25`, `durrleman_g_grid_range: float = 0.35`, `tau_floor_rth_min: float = 3.0`, `ssr_mode: str = "shrunk_blend"` (`"fixed_prior" | "realized_rolling" | "shrunk_blend"`), `default_ssr: float = 1.25`, `realized_ssr_window_pts: int = 20`, `ssr_shrinkage_weight: float = 0.50`, `psi_clip_abs: float = 25.0`, `psi_ewma_halflife_sec: float = 5.0`, `wing_delta_targets: tuple[float, float] = (0.25, 0.10)`.
  - `RawStrikeQuote(frozen=True)`: `strike_usd: float`, `call_bid: float | None`, `call_ask: float | None`, `put_bid: float | None`, `put_ask: float | None`, `call_bid_size: int | None = None`, `call_ask_size: int | None = None`, `put_bid_size: int | None = None`, `put_ask_size: int | None = None`.
  - `CleanSliceQuotes(frozen=True)`: `strikes: tuple[float, ...]`, `call_euro_clean: tuple[float, ...]`, `call_bid_synth: tuple[float, ...]`, `call_ask_synth: tuple[float, ...]`, `spread_weights: tuple[float, ...]`, `forward: float`, `discount_factor: float`, `micro_mode: str` (`"ws_l1"` or `"mid_only"`), `pcp_wedge_usd: tuple[float, ...]`, `otm_quoted_spread: tuple[float, ...]`, `otm_depth_imbalance: tuple[float | None, ...]`, `dropped_reasons: dict[str, int]`.
  - Also define `EssviSlice(frozen=True)`, `ShadowGreeksSlice(frozen=True)`, and `CrossTermFeatures(frozen=True)` used by Tasks 3–4.
- Produces in `core/vol_surface/cleaner.py`:
  - `compute_adaptive_microprice(bid: float, ask: float, bid_size: int | None, ask_size: int | None, tick_size: float) -> tuple[float, float, float | None, str]`
  - `extract_forward_df_sofr_irls(strikes: list[float], call_mids: list[float], put_mids: list[float], weights: list[float], tau_cal: float, r_sofr: float, params: CleanerParams) -> tuple[float, float]`
  - `baw_otm_eep_approx(spot_ex_div: float, strike: float, tau_cal: float, r_sofr: float, b_carry: float, sigma: float, is_call: bool) -> float`
  - `project_arbitrage_free_calls(strikes: list[float], raw_calls: list[float], weights: list[float], forward: float, df: float) -> tuple[float, ...]` (anchors $(K_0=0, C_0=DF\cdot F)$ so $-DF+\epsilon \le s_0 \le s_1 \le \dots \le s_{N-1} \le -\epsilon$ and $C_N \ge \epsilon$, solved via pure-stdlib Hildreth sparse dual coordinate ascent).
  - `clean_option_slice(quotes: list[RawStrikeQuote], tau_cal: float, tau_eff_diff: float, *, is_american: bool = False, spot_usd: float | None = None, pv_dividends_usd: float = 0.0, r_sofr: float | None = None, approx_atm_iv: float = 0.18, params: CleanerParams = CleanerParams()) -> CleanSliceQuotes`

- [ ] **Step 1: Write failing tests in `tests/core/test_vol_surface_cleaner.py`**

Cover:
1. `test_adaptive_microprice_degrades_to_mid_only_when_sizes_missing`: when `bid_size=None` or `ask_size=None` (REST `chain_snapshot`), returns `micro_mode == "mid_only"`, `micro == mid`, `imbalance is None`; when `bid_size=90, ask_size=10`, shifts toward `ask` capped strictly by `0.5 * tick_size` with `micro_mode == "ws_l1"`.
2. `test_hildreth_projection_preserves_true_bsm_put_wing_and_repairs_butterfly_glitch`: feed an exact BSM call curve across `K = [5700..6300]` (`F=6000, df=0.999, iv=0.18, tau=7/365`) and assert `max(|c_proj - c_bsm|) < 1e-10` (proving OTM put secant $K_{i+1}P_i \le K_i P_{i+1}$ is NOT inverted!); then perturb one strike inside half-spread to violate butterfly convexity and assert `project_arbitrage_free_calls` restores all 4 discrete no-arbitrage bounds to `< 1e-9`.
3. `test_sofr_anchored_irls_resists_0dte_df_collinearity_and_stale_pair_outlier`: at `tau_cal = 15 / 525600` (`15m` left) with one `+4.0 USD` corrupted strike pair, `df` stays within `5e-5` of `exp(-r_sofr * tau_cal)` (never `> 1.0`) and `forward` recovers true `6002.50` within `0.05` pts.
4. `test_american_equity_slice_subtracts_pv_dividends_and_nonnegative_baw_eep`: with `is_american=True`, `spot_usd=400.0`, `pv_dividends_usd=1.20`, OTM put EEP is `> 0`, OTM synthetic European calls satisfy all 4 discrete no-arbitrage inequalities, and `dropped_reasons` tallies crossed/wide/sub-half-tick strikes accurately.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_cleaner.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'core.vol_surface'`.

- [ ] **Step 3: Implement `core/vol_surface/contracts.py` and `cleaner.py`**

Implement the 4-stage cleaner and sparse Hildreth dual coordinate ascent QP projector (`max_iter=600`, early exit when all $N+2$ tridiagonal constraints hold within `1e-11`).

- [ ] **Step 4: Run `test_vol_surface_cleaner.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_cleaner.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add core/vol_surface/ tests/core/test_vol_surface_cleaner.py
git commit -m "feat(core): add 4-stage option quote cleaner and Hildreth no-arbitrage convex projector

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Sanitize multi-plane option chains without SciPy, fake quote sizes, or zero-strike put slope distortion"
```

---

### Task 3: `core/vol_surface/inversion.py` & `shadow_greeks.py` — Dual-Mode Jäckel/erfcx Inverter & Curvature-Complete SSR Shadow Greeks

**Files:**
- Create: `core/vol_surface/inversion.py`
- Create: `core/vol_surface/shadow_greeks.py`
- Test: `tests/core/test_vol_surface_inversion_and_greeks.py`

**Interfaces:**
- Produces in `core/vol_surface/inversion.py`:
  - `erfcx_safe(x: float) -> float` (`math.exp(x*x) * math.erfc(x)` for `x <= 25.0`; Laplace continued fraction for `x > 25.0` to avoid overflow; exact identity `2.0 * math.exp(x*x) - erfcx(-x)` for `x < 0`).
  - `jaeckel_2017_normal_iv(undisc_price: float, forward: float, strike: float, tau_eff_diff: float, is_call: bool = True) -> float`
  - `normal_to_lognormal_iv_4th(sigma_n: float, forward: float, strike: float, tau_eff_diff: float) -> float` ($\frac{\sigma_N}{\sqrt{FK}}\cdot\frac{1 + \sigma_N^2\tau_{eff,diff}/(24FK)}{1 + k^2/24 + k^4/1920}$).
  - `invert_lognormal_iv(disc_call: float, strike: float, forward: float, df: float, tau_eff_diff: float, *, use_bachelier_bridge: bool, max_bachelier_d: float = 12.0) -> float` (returns `0.0` masked sentinel when `|F - K| / (sigma_n * sqrt(tau_eff_diff)) > max_bachelier_d` or time value `<= 0`; otherwise Bachelier + 4th-order bridge for `use_bachelier_bridge=True`, and `erfcx`-stabilized 3rd-order Householder refinement for `use_bachelier_bridge=False`).
- Produces in `core/vol_surface/shadow_greeks.py`:
  - `compute_regularized_shadow_greeks(strikes: tuple[float, ...], is_call: tuple[bool, ...], forward: float, df: float, tau_eff_diff: float, sigma_k: tuple[float, ...], dsigma_dk: tuple[float, ...], d2sigma_dk2: tuple[float, ...], atm_iv: float, atm_skew_dk: float, *, ssr: float = 1.25, tau_floor_eff: float = ..., clock_speed_per_rth_min: float = ...) -> ShadowGreeksSlice`
    - Enforces $w_{reg}(k) = \sigma_k^2 \tau_{eff,diff} + \sigma_{ATM}^2 \tau_{floor,eff}$, $\frac{d\sigma_{eff}}{dF} = \frac{R_\tau \psi_\tau - \partial_k \sigma_{eff}}{F}$, $\frac{d^2\sigma_{eff}}{dF^2} = \frac{\partial_{kk}\sigma_{eff} - (R_\tau \psi_\tau - \partial_k \sigma_{eff})}{F^2}$, and $\mathrm{Charm}_{eff} = +DF\cdot\varphi(d_1)\frac{d_2}{2\tau_{reg}}$ scaled by `clock_speed_per_rth_min` (`charm_per_rth_min` and `charm_per_session = charm_per_rth_min * 390.0`).
  - `RealizedSsrTracker(window_points: int = 20)`: `.update(ts_utc: datetime, forward: float, atm_iv: float, atm_skew_dk: float) -> float | None` (rolling quadratic covariation estimator $\widehat{SSR}_t = \frac{1}{\psi_\tau}\frac{\sum \Delta\sigma_{ATM}\Delta\ln F}{\sum (\Delta\ln F)^2}$ when $\sum(\Delta\ln F)^2 > 10^{-9}$ and $|\psi_\tau| > 0.02$).

- [ ] **Step 1: Write failing tests in `tests/core/test_vol_surface_inversion_and_greeks.py`**

Cover:
1. `test_erfcx_safe_and_jaeckel_bachelier_roundtrip_to_machine_precision`: verify `erfcx_safe(x)` has zero overflow at `x = 50.0` and `< 1e-15` relative error against asymptotic expansion; verify `jaeckel_2017_normal_iv` roundtrips Bachelier prices across ATM (`K == F`) and `|d_N| = 8` to `< 1e-13`.
2. `test_dual_mode_lognormal_inversion_eliminates_small_tau_cancellation_and_masks_extreme_tails`: roundtrip Black-76 prices at `T-90m`, `T-15m`, and `T-12s` within `< 1e-10` (Householder) / `< 1e-7` (4th-order Bachelier bridge), and return `0.0` when `|d_N| > 12.0`.
3. `test_shadow_greeks_converge_atm_gamma_fix_charm_sign_and_include_smile_curvature`:
   - At `F=6000, K=6000, iv=0.16, T-12s`, raw BSM Gamma `> 0.25` while regularized `gamma_shadow` converges near `0.032` (`< 0.04`);
   - For OTM Call (`K=6050 > F=6000`), `charm_per_rth_min < 0.0` (Delta decays toward `0` as time passes, fixing report's sign inversion);
   - With positive smile curvature `d2sigma_dk2 = +12.0` at ATM (`ssr=1.0`), `gamma_shadow > gamma_bs_reg` explicitly by `vega_reg * d2sigma_dk2 / F**2`.
4. `test_realized_ssr_tracker_recovers_synthetic_sticky_strike_vs_super_skew`: feeding synthetic path $\Delta\sigma_{ATM} = R \cdot \psi \cdot \Delta\ln F$ with `R=0.0` (Sticky Delta) and `R=2.2` (Super-Skew) recovers `0.0` and `2.2` within `1e-3`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_inversion_and_greeks.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `inversion.py` and `shadow_greeks.py`**

Implement `erfcx_safe`, Jäckel (2017) rational normal vol, 4th-order normal-to-lognormal bridge, `erfcx`-ratio Householder polisher, regularized SSR shadow Greeks, and `RealizedSsrTracker`.

- [ ] **Step 4: Run `test_vol_surface_inversion_and_greeks.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_vol_surface_inversion_and_greeks.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add core/vol_surface/ tests/core/test_vol_surface_inversion_and_greeks.py
git commit -m "feat(core): add dual-mode Jäckel/erfcx IV inverter and curvature-complete SSR shadow Greeks

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Eliminate 0DTE tail IV cancellation, ATM Gamma/Charm singularities, and missing smile-curvature bias"
```

---

### Task 4: `core/vol_surface/essvi.py`, `svi_jw.py` & `cross_term.py` — Multi-Plane eSSVI, SVI-JW Fallback & Cross-Term Factors

**Files:**
- Create: `core/vol_surface/essvi.py`
- Create: `core/vol_surface/svi_jw.py`
- Create: `core/vol_surface/cross_term.py`
- Test: `tests/core/test_essvi_and_cross_term.py`

**Interfaces:**
- Produces in `core/vol_surface/essvi.py`:
  - `brent_minimize_bounded(fn: Callable[[float], float], lo: float, hi: float, tol: float = 1e-6, max_iter: int = 80) -> tuple[float, float]` (pure-stdlib golden-section + parabolic Brent minimizer).
  - `calibrate_multiplane_essvi(planes: list[tuple[str, float, float, float, CleanSliceQuotes]], params: SurfaceParams = SurfaceParams()) -> tuple[list[EssviSlice], list[str]]`
    - Input tuple per plane: `(plane_name, physical_minutes_left, tau_eff_diff, event_var_sum, clean_quotes)`.
    - Returns `(fitted_slices_sorted_by_tau, guardrail_warnings)`. Each `EssviSlice` implements `.total_variance(k)`, `.iv_slope_curvature(k) -> tuple[float, float, float]` ($\sigma, \partial_k\sigma, \partial_{kk}\sigma$), and `.durrleman_min_g(k_grid) -> float`.
    - If `0DTE` plane bid-ask violation rate exceeds `params.svi_jw_fallback_spread_mult` of mean spread, triggers `fit_svi_jw_fallback` from `svi_jw.py` and checks no calendar crossing against `7D`.
- Produces in `core/vol_surface/cross_term.py`:
  - `solve_fixed_delta_iv(sl: EssviSlice, target_delta: float, is_call: bool) -> float`
  - `extract_cross_term_features(slices_by_name: dict[str, EssviSlice], *, realized_ssr: float | None = None, model_ssr: float = 1.25, alpha_bounds: tuple[float, float] = (0.15, 0.50)) -> CrossTermFeatures`
    - Supports both 3-plane index (`"0dte"`, `"7d"`, `"30d"`) and 2-plane equity (`"7d"`, `"30d"`, plus optional `"0dte"`).
    - Computes `clean_iv_0dte`, `clean_iv_7d`, `clean_iv_30d`, `clean_iv_ratio_short_long`, `fwd_var_concavity`, `power_law_alpha`, `sos_pl_magnitude` ($\ln(|\psi_{short}|/|\hat{\psi}_{short}^{proj}|)$), `short_skew_polarity` ($\mathrm{sign}(\psi_{short})$), `norm_rr25_spread`, `tail_bf25_spread`, `rho_rotation`, `call_skew_inversion_7_30`, `ssr_wedge`.

- [ ] **Step 1: Write failing tests in `tests/core/test_essvi_and_cross_term.py`**

Cover:
1. `test_sequential_essvi_guarantees_butterfly_and_calendar_no_arbitrage_across_three_planes`: fit synthetic `(0dte, 7d, 30d)` chains where `0dte` is symmetric U-smile (`rho ≈ -0.05`) and `30d` is steep left smirk (`rho ≈ -0.72`); assert `sl.durrleman_min_g(grid) >= -1e-10`, `psi * (1 + |rho|) < 4.0`, and `w_30d(k) >= w_7d(k) >= w_0dte(k)` across `k ∈ [-0.35, 0.35]`.
2. `test_cross_term_reproduces_cpi_clean_iv_and_power_law_skew_of_skew_benchmarks`: construct `EssviSlice` trio matching report Chart 3 (`tau_0=0.00108, iv_0=0.1680, event_0=0`; `tau_7=0.01984, raw_iv_7=0.1681, event_7=0.0095**2`; `tau_30=0.08333`; ATM skews `|-6.557|, |-1.383|, |-0.769|`); assert `clean_iv_7d == pytest.approx(0.1540, abs=2e-4)`, `clean_iv_ratio_short_long == pytest.approx(1.091, abs=2e-3)`, `power_law_alpha == pytest.approx(0.409, abs=2e-3)`, `sos_pl_magnitude == pytest.approx(0.364, abs=3e-3)`, and `short_skew_polarity == -1`.
3. `test_equity_call_skew_inversion_preserves_positive_sos_magnitude`: on 2-plane equity (`7d` positive call skew `rho_7 = +0.25, sk_7 = +1.90` vs `30d` put skew `rho_30 = -0.35, sk_30 = -0.80`), assert `call_skew_inversion_7_30 is True`, `short_skew_polarity == +1`, and `sos_pl_magnitude > 0.0` (never zeroed out by sign coupling).
4. `test_svi_jw_fallback_eliminates_local_butterfly_violation_on_kinked_0dte_wing`: construct Raw SVI parameters with `min g(k) < -0.05`, pass through `eliminate_svi_butterfly_via_jw`, and verify resulting curve satisfies `min g(k) >= -1e-10` while preserving ATM total variance `v_t * tau_eff`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_essvi_and_cross_term.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `essvi.py`, `svi_jw.py`, and `cross_term.py`**

Implement bounded Brent 1D solver, coarse-to-fine sequential ATM-anchored eSSVI calibrator, SVI-JW butterfly elimination fallback, fixed-Delta IV solver, and cross-term feature extractor.

- [ ] **Step 4: Run `test_essvi_and_cross_term.py` to verify pass**

Run: `../../.venv/bin/pytest tests/core/test_essvi_and_cross_term.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 4**

```bash
git add core/vol_surface/ tests/core/test_essvi_and_cross_term.py
git commit -m "feat(core): add sequential arbitrage-free eSSVI, SVI-JW fallback, and clean cross-term factors

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Calibrate static-arbitrage-free 0DTE/7D/30D surfaces and extract event-stripped Skew-of-Skew factors"
```

---

### Task 5: `core/quote_microstructure/` & AST Guard — ToD Spread Baseline, Adaptive Parity Wedge & Hysteretic Sweep Flow-VPIN

**Files:**
- Create: `core/quote_microstructure/__init__.py`
- Create: `core/quote_microstructure/contracts.py`
- Create: `core/quote_microstructure/tod_baseline.py`
- Create: `core/quote_microstructure/parity_wedge.py`
- Create: `core/quote_microstructure/flow_toxicity.py`
- Modify: `tests/core/test_replay_and_runtime.py:66-100`
- Test: `tests/core/test_quote_microstructure.py`

**Interfaces:**
- Produces in `core/quote_microstructure/contracts.py`:
  - `MicroGateParams(frozen=True)`: `asymmetry_mode: str = "auto"` (`"auto" | "ws_l1_only" | "force_mid_fallback"`), `enable_tod_deseasonalization: bool = True`, `enable_flow_penetration_gate: bool = True`, `use_oi_opening_weight: bool = True`, `wing_spread_slot: str = "25d_main"` (`"25d_main" | "10d_tail"`), `tod_lookback_sessions: int = 20`, `min_tod_sessions: int = 5`, `tod_bucket_minutes: int = 5`, `z_spread_toxic: float = 2.2`, `z_spread_event: float = 2.0`, `z_spread_sym_max: float = 1.2`, `z_spread_asym_min: float = 1.2`, `z_spread_inv_max: float = 1.8`, `wedge_z_min: float = 1.8`, `mid_pcp_wedge_z_min: float = 1.8`, `quote_retreat_asym_min: float = 0.70`, `nbbo_penetration_min: float = 0.35`, `spot_basis_ema_alpha: float = 0.15`, `vpin_buckets_window: int = 20`, `vpin_target_buckets_per_day: int = 50`, `vpin_min_bucket_contracts: int = 25`, `vpin_enter_cdf: float = 0.88`, `vpin_exit_cdf: float = 0.72`, `ooi_window_sec: float = 300.0`, `ooi_z_thresh: float = 1.8`, `pre_event_freeze_min: float = 15.0`.
  - `TodSpreadReading(frozen=True)`: `z_put_otm: float | None`, `z_call_otm: float | None`, `session_count: int`, `is_warmup: bool`.
  - `ParityWedgeReading(frozen=True)`: `asymmetry_source: str` (`"ws_l1_micro" | "mid_cw_retreat_fallback" | "unavailable"`), `raw_wedge: float`, `micro_wedge_zscore: float | None`, `mid_pcp_wedge_zscore: float | None`, `spread_asymmetry_z: float | None`, `quote_retreat_asym: float | None`, `is_asymmetric_confirmed: bool`.
  - `FlowToxicityReading(frozen=True)`: `signed_ooi_usd: float`, `signed_ooi_zscore: float | None`, `sweep_vpin: float`, `sweep_vpin_cdf: float | None`, `nbbo_penetration_share: float`, `is_toxic_latched: bool`, `single_leg_count: int`, `multi_leg_ignored_count: int`, `hard_opening_share: float`.
- Produces in `core/quote_microstructure/`:
  - `TodBaselineStore(params: MicroGateParams = MicroGateParams())`:
    - `.ingest_historical_session(ticker: str, session_date: date, is_event_day: bool, observations: list[tuple[int, str, float]]) -> None` (stores per-session median Vega-normalized spread $\tilde{QS} = (P_a - P_b)/\max(\mathcal{V}_{reg}, \epsilon)$ by `(bucket_5m, wing)` where `wing ∈ {"put_otm", "call_otm", "atm"}`, skips `is_event_day=True`, trims strictly to sessions `< current_session_date` within `tod_lookback_sessions`).
    - `.score(ticker: str, current_session_date: date, bucket_5m: int, put_otm_qs: float | None, call_otm_qs: float | None) -> TodSpreadReading` (`1.4826 * MAD` denominator; returns `None` z-scores and `is_warmup=True` when valid prior sessions `< min_tod_sessions`).
  - `ParityAsymmetryTracker`:
    - Primary track (`"ws_l1_micro"` when `micro_mode == "ws_l1"` and `asymmetry_mode != "force_mid_fallback"`): rolling robust Z-score of Stoikov `pcp_wedge_usd` near ATM.
    - Fallback track (`"mid_cw_retreat_fallback"` when sizes are absent or `asymmetry_mode == "force_mid_fallback"`): computes (a) **Cremers-Weinbaum mid-parity basis wedge Z-score** (`mid_pcp_wedge_zscore`, deviation of `C_mid - P_mid` from smoothed spot-basis forward $S_t + \mathrm{EMA}(F_{pcp}-S)$), (b) **cross-wing spread skew** (`spread_asymmetry_z = z_put_otm - z_call_otm`), and (c) **Delta-adjusted one-sided quote retreat** (`quote_retreat_asym`, share of spread widening coming from upward Ask pull minus downward Bid drop after subtracting $\Delta_{shadow}\Delta F$).
  - `SingleLegFlowToxicityTracker`: consumes deduplicated `ws.flow` rows (`kind == "order"`, `leg_count == 1`, `not contains_stock_leg`) plus Layer-2 injected `delta_lookup(contract_symbol) -> float | None`; ignores multi-leg packages; computes `nbbo_penetration_share` (volume-weighted share of sweep prints executing at/through `nbbo_ask_usd` or `nbbo_bid_usd`, e.g. `above_ask` / `below_bid` or normalized fill location $> 0.85$ / $< 0.15$); accumulates rolling `ooi_window_sec` signed Delta-notional `OOI` and adaptive volume-synchronized `SweepFlowVPIN` (`has_sweep=True`), updating Schmitt-trigger `is_toxic_latched`.

- [ ] **Step 1: Write failing tests in `tests/core/test_quote_microstructure.py` and extend AST guard in `tests/core/test_replay_and_runtime.py`**

Cover:
1. `test_tod_baseline_enforces_cold_start_excludes_event_days_and_filters_midday_lull`: with `3` prior sessions (`< 5`), `score()` returns `z_put_otm is None` and `is_warmup is True`; with `10` prior non-event sessions + `1` FOMC event day (ignored) + normal midday wide raw spread matching historical `12:30 ET` median, `|z_put_otm| < 0.5`; with sudden `3x` put spread blowout, `z_put_otm > 2.5`.
2. `test_flow_toxicity_filters_multileg_packages_and_applies_schmitt_hysteresis`: multi-leg vertical spread packages (`kind="package"` or `leg_count=2`) increment `multi_leg_ignored_count` without polluting `signed_ooi_usd`; a burst of `at_ask` single-leg `has_sweep=True` OTM puts drives `sweep_vpin_cdf > 0.88` (`is_toxic_latched is True`), a dip to `0.78` keeps `is_toxic_latched is True`, and decay to `0.65` resets `is_toxic_latched is False`.
3. `test_mid_only_fallback_detects_one_sided_put_ask_pull_via_cw_wedge_retreat_and_flow_penetration`: without `bid_size`/`ask_size` (`micro_mode="mid_only"`), verify symmetric pre-event Call+Put widening yields `is_asymmetric_confirmed is False`, whereas one-sided Put Ask jump + Call Bid drop yields `asymmetry_source == "mid_cw_retreat_fallback"`, `|mid_pcp_wedge_zscore| > 1.8`, `quote_retreat_asym > 0.70`, and `is_asymmetric_confirmed is True` (and `asymmetry_mode="force_mid_fallback"` runs this exact fallback even on `"ws_l1"` inputs for A/B comparison).
4. Extend `layer1` tuple in `tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports` to `("market_bars", "options_math", "flow_pulse", "darkpool", "greek_surface", "ict", "variance_clock", "vol_surface", "quote_microstructure")`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/quote_microstructure/` modules**

Implement `contracts.py`, `tod_baseline.py`, `parity_wedge.py`, `flow_toxicity.py`, and `__init__.py` using pure stdlib `collections.deque` and `statistics.median`.

- [ ] **Step 4: Run microstructure and AST modularity tests**

Run: `../../.venv/bin/pytest tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 5**

```bash
git add core/quote_microstructure/ tests/core/test_quote_microstructure.py tests/core/test_replay_and_runtime.py
git commit -m "feat(core): add quote_microstructure ToD spread baseline, parity wedge, and hysteretic flow VPIN

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Separate toxic single-leg sweep adverse selection from midday lulls and multi-leg retail spreads"
```

---

### Task 6: `core/skew_funnel/` — Hierarchical `SkewExperimentConfig`, F0–F4 5-Layer Screening Funnel & `CoreEngine` Plugin

**Files:**
- Create: `core/skew_funnel/__init__.py`
- Create: `core/skew_funnel/config.py`
- Create: `core/skew_funnel/contracts.py`
- Create: `core/skew_funnel/pipeline.py`
- Create: `core/skew_funnel/plugin.py`
- Modify: `core/engine/runtime.py`
- Test: `tests/core/test_skew_funnel_and_plugin.py`

**Interfaces:**
- Produces in `core/skew_funnel/config.py`:
  - `ParamControlSpec(frozen=True)`: `path: str`, `group: str`, `stage: int` (`1 | 2`), `tier: str` (`"core" | "latent"`), `widget: str` (`"switch" | "slider" | "select" | "range_slider"`), `value_type: str`, `default: Any`, `min_val: float | None = None`, `max_val: float | None = None`, `step: float | None = None`, `options: tuple[str, ...] = ()`, `unit: str = ""`, `label_zh: str = ""`, `why_tunable_zh: str = ""`, `overfit_risk: str = "low"`.
  - `SignalFunnelParams(frozen=True)`: `enable_f2_micro_gate: bool = True`, `enable_f3_cross_term_gate: bool = True`, `enable_f4_gex_gate: bool = True`, `enable_event_var_stripping: bool = True`, `active_wing_delta_slot: str = "25d"` (`"25d" | "10d"`), `max_spot_age_sec: float = 10.0`, `max_0dte_quote_age_sec: float = 240.0`, `max_anchor_quote_age_sec: float = 900.0`, `dte_7d_bracket: tuple[int, int] = (4, 11)`, `dte_30d_bracket: tuple[int, int] = (21, 45)`, `alpha_pl_bounds: tuple[float, float] = (0.15, 0.50)`, `clean_iv_ratio_spx_min: float = 1.08`, `clean_iv_ratio_eq_min: float = 1.15`, `fwd_concavity_min: float = 0.15`, `sos_pl_min: float = 0.25`, `norm_rr_spread_min: float = 0.12`, `rho_rotation_spx_max: float = -0.10`, `call_skew_inv_rho7_min: float = 0.05`, `call_skew_inv_rho30_max: float = -0.10`, `gex_source_mode: str = "auto_hybrid"` (`"auto_hybrid" | "pro_plus_dealer" | "pro_standard"`), `gex_deadband_usd: float = 5e7`, `neg_gex_mult: float = 1.65`, `pos_gex_mult: float = 0.45`, `super_skew_ssr_min: float = 2.0`, `super_skew_mult: float = 1.25`, `scoring_mode: str = "quantile_additive_gated"` (`"quantile_additive_gated" | "multiplicative_report"`), `enable_r1_open: bool = True`, `enable_r2_midday: bool = True`, `enable_r3_tail: bool = True`, `enable_r4_close: bool = True`, `r1_open_threshold_mult: float = 1.15`, `debounce_sec: float = 3.0`, `signal_cooldown_sec: float = 300.0`.
  - `SkewExperimentConfig(frozen=True)`: `clock: ClockParams`, `cleaner: CleanerParams`, `surface: SurfaceParams`, `micro: MicroGateParams`, `funnel: SignalFunnelParams`, plus `.stage1_hash() -> str` (SHA-256 of canonical JSON of `clock + cleaner + surface`), `.stage2_hash() -> str` (`micro + funnel`), `.full_hash() -> str`, `.to_dict() / .from_dict() / .from_overrides(flat_or_nested_dict)` (strict validation, zero hardcoded fallback), and `get_tunable_param_schema() -> tuple[dict[str, Any], ...]` (complete UI control schema covering every `core` and `latent` parameter for automatic HTML/Web switch & slider rendering).
- Produces in `core/skew_funnel/`:
  - `FunnelStage` (`"F0_UNIVERSE"`, `"F1_ARBITRAGE"`, `"F2_MICRO_REGIME"`, `"F3_CROSS_TERM"`, `"F4_GAMMA_ACTION"`), `MicroRegime` (`"TOD_WARMUP"`, `"PRE_EVENT_SYMMETRIC_WITHDRAWAL"`, `"TOXIC_ADVERSE_SELECTION"`, `"INVENTORY_QUOTE_FLEX_REVERSAL"`, `"MIDDAY_OR_NORMAL_DIURNAL_FLOW"`).
  - `SkewScreeningFunnel(config: SkewExperimentConfig = SkewExperimentConfig())`:
    - `.evaluate_ticker(ticker: str, as_of_utc: datetime, ...) -> SkewSignalPacket` (executes `F0 -> F1 -> F2 -> F3 -> F4` strictly in sequence, recording `FunnelTrace(highest_stage_reached, passed_all, reject_code, regime, debounce_armed)`).
  - `SkewMicroPlugin`: `plugin_id = "skew_micro"`, registered into `CoreEngine` ONLY when `CoreEngine(..., include_skew_micro=True)`.

- [ ] **Step 1: Write failing tests in `tests/core/test_skew_funnel_and_plugin.py`**

Cover:
1. `test_config_stage1_vs_stage2_hashes_isolate_surface_from_gate_tuning`: changing `micro.z_spread_toxic` from `2.2` to `2.0` changes `stage2_hash()` and `full_hash()` while keeping `stage1_hash()` byte-identical; changing `surface.tau_floor_rth_min` changes `stage1_hash()`.
2. `test_f0_rejects_preopen_0930_degenerate_and_stale_source_at_slices`: a `09:30:00 ET` slice with `bid=0, ask=0` or a slice whose `quote_as_of` is `300s` behind `as_of_utc` (`> 240s`) halts at `F0_UNIVERSE` with `reject_code="PREOPEN_DEGENERATE"` / `"STALE_0DTE_QUOTES"`.
3. `test_f2_routes_four_regimes_and_f3_f4_confirm_spx_toxic_tail_vs_equity_call_inversion`:
   - Symmetric双翼 wide spreads `10m` before CPI -> `PRE_EVENT_SYMMETRIC_WITHDRAWAL` (directional alert suppressed);
   - High `OOI` with calm spread & low VPIN -> `INVENTORY_QUOTE_FLEX_REVERSAL` (`signal_track="VOL_MEAN_REVERSION"`);
   - Asymmetric put spread blowout + latched VPIN + `SoS_PL > 0.25` + `NetGEX < 0` sustained `>= 3.0s` -> passes `F4_GAMMA_ACTION` (`signal_track="DIRECTIONAL_TAIL_ALERT"`, amplified by `neg_gex_mult` vs damped under `NetGEX > 0`);
   - Equity `7D/30D` with `rho_7 > 0.05, rho_30 < -0.10` + call sweep OOI -> emits `"EQUITY_CALL_SKEW_INVERSION"`.
4. `test_core_engine_default_has_zero_payload_change_and_opt_in_exposes_skew_micro`: `CoreEngine().get_state("SPX")["overlays"]` keys match baseline unchanged; `CoreEngine(include_skew_micro=True).get_state("SPX")["overlays"]` includes `"skew_micro"`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/core/test_skew_funnel_and_plugin.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/skew_funnel/` and opt-in `CoreEngine` wiring**

Implement `config.py`, `contracts.py`, `pipeline.py`, `plugin.py`, and add `include_skew_micro: bool = False` in `core/engine/runtime.py`.

- [ ] **Step 4: Run funnel and runtime tests**

Run: `../../.venv/bin/pytest tests/core/test_skew_funnel_and_plugin.py tests/core/test_replay_and_runtime.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 6**

```bash
git add core/skew_funnel/ core/engine/runtime.py tests/core/test_skew_funnel_and_plugin.py
git commit -m "feat(core): add 5-layer skew screening funnel, staged config hashing, and opt-in CoreEngine plugin

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: core
YHS-Intent: Orchestrate F0-F4 skew microstructure filtering with full stage attribution and zero M1 regression"
```

---

### Task 7: `core/skew_funnel/backtest.py`, `tools/run_skew_sweep.py` & `tools/build_skew_tuner_report.py` — Two-Stage Cached Backtest, CLI Grid Sweep & Interactive HTML Switch/Slider Tuner

**Files:**
- Create: `core/skew_funnel/backtest.py`
- Create: `tools/run_skew_sweep.py`
- Create: `tools/build_skew_tuner_report.py`
- Test: `tests/tools/test_skew_backtest_sweep.py`

**Interfaces:**
- Produces in `core/skew_funnel/backtest.py`:
  - `ArchiveSessionQualityGate`: enforces pre-flight local archive guards before Stage-1: flags/skips `ws_flow` drop-out sessions (`rth_flow_rows < min_rth_flow_rows`, catching `2026-12-18` and partial `2026-12-15` unless REST-backfilled), blocks same-day post-close `rest_volatility_term` (`_fetched_at > close_utc`) lookahead, strips `contract_symbol IS NULL` rows in `ws_option_quotes`, and normalizes `JSON`-typed columns in `ws_flow`.
  - `Stage1FeatureRow(frozen=True)`: flat per-`(session_date, ts_utc, ticker)` precomputed record containing F0/F1 validity, `(0dte, 7d, 30d)` eSSVI `(tau_eff_diff, tau_act365, event_var, theta, rho, psi, forward, min_g)`, both `25Δ` and `10Δ` cross-term wing metrics (`rr25, bf25, rr10, bf10`), raw OTM put/call Vega-normalized spreads for both `"25d_main"` and `"10d_tail"` bands, `micro_mode`, both raw `"ws_l1"` micro-wedge (when available) AND `"mid_only"` fallback observables (`mid_pcp_basis_dev`, `quote_retreat_asym`, `nbbo_penetration_share`), OI-weighted and unweighted single-leg flow increments, prior & realized `ssr`, `net_gex_dealer_usd` + `net_gex_standard_usd`, `spot_usd`, and `minutes_to_event` — enabling Stage-2 switches/sliders to toggle structural ablations instantly without rebuilding Stage-1.
  - `build_or_load_stage1_cache(sessions_data: ..., config: SkewExperimentConfig, cache_dir: Path, *, force_rebuild: bool = False) -> tuple[Path, bool]` (keyed by `stage1_{config.stage1_hash()[:16]}.parquet`; returns `(parquet_path, cache_hit)`).
  - `run_stage2_parameter_sweep(stage1_parquet: Path, configs: list[SkewExperimentConfig], *, horizons_min: tuple[int, ...] = (5, 10, 20, 30, 60)) -> SweepExperimentResult`
    - Strictly rolls causal `[d - tod_lookback_sessions, d - 1]` ToD spread Median/MAD and trailing empirical VPIN distribution per session $d$.
    - Computes per-`config.full_hash()` **F0–F4 Funnel Drop-off Attribution** (`total_frames`, `f0_pass`, `f1_pass`, `f2_regime_counts`, `f3_pass`, `f4_emitted`) and forward outcome stats at `5m, 10m, 20m, 30m, 60m` (`signal_count`, `directional_hit_rate`, `mean_signed_bps`, `mfe_bps`, `mae_bps`, `realized_vol_ratio`, `iv_reversion_bps` for `INVENTORY_QUOTE_FLEX_REVERSAL`).
- Produces CLI `tools/run_skew_sweep.py`:
  - Supports `--base-config <json>`, `--override key=val`, `--sweep-grid <json>` (Cartesian product over named `micro.*` / `funnel.*` / `surface.*` keys, grouping automatically by `stage1_hash` so Stage-1 runs only once per unique Stage-1 group!), `--archive-dir`, `--cache-dir`, `--out-dir`, and `--dump-tunable-schema`.
- Produces Interactive HTML Tuner `tools/build_skew_tuner_report.py`:
  - Follows `tools/build_spatial_report.py` zero-CDN single-file HTML pattern: embeds `get_tunable_param_schema()` (`core` + `latent` collapsible drawers) and Stage-1 feature frames (supporting `1..K` precomputed Stage-1 presets for instant Stage-1 preset switching + real-time `< 30 ms` client-side JS re-evaluation of all Stage-2 `switch`, `slider`, `select`, and `range_slider` controls), updating spot/signal timeline markers, F0–F4 drop-off funnel bars, `5m..60m` hit-rate/MFE/MAE/IV-reversion tables, and one-click `"Export Current Config JSON"`.

- [ ] **Step 1: Write failing tests in `tests/tools/test_skew_backtest_sweep.py`**

Cover:
1. `test_stage1_cache_hit_on_stage2_grid_sweep_and_rebuilds_only_on_stage1_change`: sweep 6 parameter combinations (3 `z_spread_toxic` × 2 `sos_pl_min` sharing one `stage1_hash`, plus 1 altered `tau_floor_rth_min`); assert Stage-1 calibration runs exactly `2` times (not `7`), producing deterministic results identical to uncached execution.
2. `test_causal_rolling_tod_baseline_has_zero_future_session_leakage`: run sweep over sessions `[D1..D7]`, then append extreme spread blowout session `D8` and re-run; assert all `FunnelTrace` and `z_spread` readings on `[D1..D7]` remain bit-for-bit identical.
3. `test_cli_and_interactive_html_tuner_export_schema_controls_and_metrics`: invoke `tools/run_skew_sweep.py` and `tools/build_skew_tuner_report.py` on synthetic multi-day fixture in `tmp_path`; verify `manifest.json`, `funnel_attribution.parquet`, `horizon_metrics.parquet`, and zero-CDN `skew_tuner_report.html` (containing serialized `PARAM_SCHEMA` switches/sliders, Stage-1 slice payload, and config JSON exporter) are generated and valid.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/tools/test_skew_backtest_sweep.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `core/skew_funnel/backtest.py` and `tools/run_skew_sweep.py`**

Use `pyarrow` / `duckdb` for flat Parquet cache read/write and Cartesian grid grouping by `stage1_hash()`.

- [ ] **Step 4: Run backtest sweep tests**

Run: `../../.venv/bin/pytest tests/tools/test_skew_backtest_sweep.py -v`
Expected: PASS.

- [ ] **Step 5: Commit Task 7**

```bash
git add core/skew_funnel/backtest.py tools/run_skew_sweep.py tools/build_skew_tuner_report.py tests/tools/test_skew_backtest_sweep.py
git commit -m "feat(core): add two-stage cached skew backtest lab and parameter grid sweep CLI

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: apps
YHS-Intent: Enable millisecond human hyperparameter sweeps with F0-F4 funnel drop-off attribution and zero lookahead"
```

---

### Task 8: `tools/backfill_multiplane_chains.py` — Quota-Guarded Historical Multi-Plane (`0DTE/7D/30D`) & Reference Data Backfill Adapter

**Files:**
- Create: `tools/backfill_multiplane_chains.py`
- Test: `tests/tools/test_backfill_multiplane_chains.py`

**Interfaces:**
- Produces in `tools/backfill_multiplane_chains.py`:
  - `select_multiplane_expirations(session_date: date, listed_expiries: list[date], *, include_0dte: bool = True, bracket_7d: tuple[int, int] = (4, 11), bracket_30d: tuple[int, int] = (21, 45)) -> dict[str, date]`
  - `MultiplaneBackfillRunner`:
    - Reuses `YHS_REST_API_KEY` (or `YHS_BACKFILL_API_KEY` if present in `.env`) with strict `<= 40 RPM` pacing, `<= 2` concurrency (leaving headroom per `AGENTS.md`), `202` `retry_after_seconds` wait, `429` `Retry-After` backoff, and hard `--max-units` budget circuit breaker (estimating `15 units` per `options.chain_history` C/P call + `1 unit` per `SOFR` / `dividends` / `stock_earnings` call before issuing).
    - Writes normalized Hive partitions under `data_lake/archive/backfill_multiplane_chains/session_date=YYYY-MM-DD/part-0.parquet` and `data_lake/archive/backfill_reference/kind=<sofr|dividends|earnings>/part-0.parquet` without touching live `collector` tables.

- [ ] **Step 1: Write failing tests in `tests/tools/test_backfill_multiplane_chains.py`**

Cover:
1. `test_select_multiplane_expirations_picks_exact_0dte_and_nearest_7d_30d_in_brackets`: on `2026-12-18`, picks `0dte=2026-12-18`, `7d=2026-12-24` (`6d`, closest to `7` inside `[4,11]`), `30d=2027-01-15` (`28d`, closest to `30` inside `[21,45]`), and omits missing slots cleanly instead of picking a `2d` expiry as `7d`.
2. `test_backfill_runner_handles_202_materializing_429_backoff_and_max_units_breaker`: via `httpx.MockTransport`, verify `202` retries after `retry_after_seconds`, `429` honors `Retry-After`, SOFR percent `3.92` normalizes to `0.0392`, and execution halts cleanly before exceeding `--max-units 50`.

- [ ] **Step 2: Run tests to verify failure**

Run: `../../.venv/bin/pytest tests/tools/test_backfill_multiplane_chains.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `tools/backfill_multiplane_chains.py`**

Implement bracketed expiry resolver, quota-budgeted async `httpx` backfill client, and Parquet V2 ZSTD Hive writer.

- [ ] **Step 4: Run backfill and full new module test suite**

Run: `../../.venv/bin/pytest tests/tools/test_backfill_multiplane_chains.py tests/tools/test_skew_backtest_sweep.py tests/core/test_variance_clock.py tests/core/test_vol_surface_cleaner.py tests/core/test_vol_surface_inversion_and_greeks.py tests/core/test_essvi_and_cross_term.py tests/core/test_quote_microstructure.py tests/core/test_skew_funnel_and_plugin.py -v`
Expected: PASS (all new unit & integration tests green).

- [ ] **Step 5: Commit Task 8**

```bash
git add tools/backfill_multiplane_chains.py tests/tools/test_backfill_multiplane_chains.py
git commit -m "feat(tools): add quota-guarded historical 0DTE/7D/30D chain and SOFR/dividend backfill CLI

Agy-Conversation: be6c2041-6f58-4f77-bbe2-b56b6938f0cf
YHS-Module: collector
YHS-Intent: Backfill multi-plane historical chains and reference rates within Nightwatch RPM and quota guardrails"
```
