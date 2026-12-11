# ICT-AIO v19.1 独立模块实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 将 `ICT-AIO-v19.1`（Pine Script v6）优化为完全独立的后端引擎 `core/ict/` 与前端指标列插件 `web/static/js/primitives/ict_suite.js`，支持独立开/关、逐子项单测、自适应 `1m–60m` 周期，且关闭时对现有系统零计算/零传输/零架构影响。

**Architecture:** 后端新建零兄弟依赖的 Layer-1 子包 `core/ict/`，仅消费 Layer-0 `OhlcBar` 与 `tf_min` 输出带 UTC 秒级时间戳的 JSON 快照并内置签名 LRU 缓存；`web/server.py` 通过默认 `False` 的 `include_ict` 开关按需附带 `overlays.ict_suite`；前端新增独立 Canvas2D `ISeriesPrimitive` 挂载到 `LayerRegistry` 指标列（替换 `ICT(M3)` 占位按钮），旁挂 9 项子模块开关弹窗。

**Tech Stack:** Python 3.11+ stdlib (`dataclasses`, `math`, `zoneinfo`), FastAPI/WebSocket, Lightweight-Charts v5 (`ISeriesPrimitive` Canvas2D), Vanilla ES Modules, `pytest`.

**Spec:** `specs/2026-12-09-ict-suite-module-design.md`

## Global Constraints

- **零兄弟依赖**：`core/ict/` 严禁 import `core.market_bars`、`core.options_math`、`core.flow_pulse`、`core.darkpool`、`collector`、`web`（仅允许 `core.engine.schemas.OhlcBar`）。
- **零侵入既有契约**：`include_ict=False`（默认）时，`GET /api/state` 与 `WS /ws/stream` 响应与现状 100% 一致，不改动 M1 默认 6 个 overlay 键。
- **跨平台规范**：仅用 stdlib + `pathlib.Path` + `encoding="utf-8"` + `ZoneInfo("America/New_York")`；零新增第三方依赖；不改动 `collector/`（无需重启 Dell 端）。
- **Git 提交尾注**：每次 commit 附带 `Agy-Conversation`、`YHS-Module: core` / `web`、`YHS-Intent`。

## Review Focus

- **空 K 线 / 少于 3 根 K 线输入**：刚开盘（09:30–09:32）或无数据标的必须安全返回空结构快照，不得抛出 `IndexError` / `ZeroDivisionError`。
- **异常/非正 OHLC 或 NaN 值**：脏数据 K 线须在入口过滤，不能污染 ATR、FVG 或箱体边界。
- **全周期切换（`1m/2m/3m/5m/10m/15m/30m/60m`）**：所有输出时间戳 `t/t1/t2` 必须为有效整数 UTC 秒且严格对齐到图表周期边界，高周期（如 `60m`）自动关闭低周期专属项（09:30 1st FVG、Macro 窗）。
- **跨市场 SMT 对照标的缺失或长度错位**：当 `peer_bars_1m` 为 `None`、空或时间不重叠时优雅降级返回空 `smts`/`qt_ssmts`，不报错。
- **前端未开开关 / 切周期竞态**：`ict_suite` 关闭时必须 `detachPrimitive()` 且向 WS 发送 `include_ict: false`；切换周期时忽略旧 `tf_min` 的滞后帧。

---

## File Structure

- **Create**: `core/ict/__init__.py` — 导出 `IctConfig`, `IctSuiteEngine`
- **Create**: `core/ict/config.py` — `IctConfig` 参数 dataclass、标的对映射表与周期自适应辅助
- **Create**: `core/ict/resampler.py` — 自包含 09:30 ET 对齐重采样器、ATR/Pivot 基础函数
- **Create**: `core/ict/engine.py` — `IctSuiteEngine`（9 大子系统 + 签名 LRU 缓存）
- **Create**: `tests/core/test_ict_suite.py` — 独立完整单元测试 + AST 零互引守卫 + `1m–60m` 矩阵测试
- **Modify**: `web/server.py` — `_WsClient.include_ict`、`GET /api/state`、`WS /ws/stream`、`WarRoomController.build_state` 按需挂载 `overlays["ict_suite"]`
- **Modify**: `tests/web/test_api_server.py` — 新增 `include_ict=false/true` 契约与动态订阅单测
- **Create**: `web/static/js/primitives/ict_suite.js` — 独立 Canvas2D `IctSuitePrimitive`（暗黑高对比渲染 + GEX 右轴柱避让）
- **Modify**: `web/static/index.html` — 移除禁用的 `ICT(M3)` 占位，在指标列挂载 `ICT v19` 与子开关弹窗容器
- **Modify**: `web/static/js/app.js` — 注册 `ict_suite` 图层、子开关 `localStorage` 持久化与 WS `include_ict` 联动
- **Modify**: `web/static/css/war_room.css` — 轻量暗黑子开关弹窗样式

---

### Task 1: `core/ict/` 基础包、配置与 09:30 ET 自包含重采样器

**Files:**
- Create: `core/ict/__init__.py`
- Create: `core/ict/config.py`
- Create: `core/ict/resampler.py`
- Test: `tests/core/test_ict_suite.py`

**Interfaces:**
- Consumes: `core.engine.schemas.OhlcBar`
- Produces:
  - `IctConfig` dataclass in `core/ict/config.py`
  - `resolve_smt_peers(ticker: str, cfg: IctConfig) -> tuple[str, ...]`
  - `resample_ohlc(bars_1m: list[OhlcBar], interval_min: int) -> list[OhlcBar]` in `core/ict/resampler.py`
  - `compute_atr_series(bars: list[OhlcBar], period: int = 14) -> list[float]`
  - `et_components(ts_utc: datetime) -> tuple[int, int, int, int, int]` (`hour, minute, hm, dow, date_ord`)

- [ ] **Step 1: Write failing tests in `tests/core/test_ict_suite.py`**

涵盖：
1. `test_ict_ast_zero_sibling_imports`: AST 校验 `core/ict/*.py` 不 import 任何兄弟 Layer-1 包、`collector` 或 `web`。
2. `test_resample_ohlc_rth_aligned_and_filters_dirty_bars`: 验证 09:30 ET 对齐重采样（`1m -> 5m / 15m / 60m`）及剔除 `NaN`/负价格脏柱。
3. `test_resolve_smt_peers_mapping`: 验证 `SPX`/`SPY` -> `("QQQ", "DIA", "IWM")`，`QQQ` -> `("SPY", "SPX", "DIA")`。

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'core.ict'`

- [ ] **Step 3: Implement `core/ict/config.py`, `core/ict/resampler.py`, `core/ict/__init__.py`**

实现 `IctConfig`（对齐 Pine v19.1 默认阈值：`clean_mode=True`, `cisd_min_swing_r=0.22`, `cisd_max_ext=22`, `cisd_neutral_pct=16.0`, `r_gap_ratio=0.14`, `req_tol_atr=0.18`, `smt_max_slope_atr=1.65`, `min_rr_target=1.8`, `max_rr_target=3.0`, `rr_max_hold_bars=65`, `min_conf_score=3`, `cache_size=32`）、`resolve_smt_peers`、`resample_ohlc`、`compute_atr_series`、`et_components`。

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add core/ict/__init__.py core/ict/config.py core/ict/resampler.py tests/core/test_ict_suite.py
git commit -m "feat(core): add isolated core/ict foundation and RTH resampler"
```

---

### Task 2: `core/ict/engine.py` 核心引擎 Part 1（FVG/09:30 1st/融合、渐进 CISD、AMT 箱体、Macro 窗）

**Files:**
- Create: `core/ict/engine.py`
- Modify: `core/ict/__init__.py`
- Test: `tests/core/test_ict_suite.py`

**Interfaces:**
- Consumes: `IctConfig`, `resample_ohlc`, `compute_atr_series`, `et_components`
- Produces: `IctSuiteEngine.compute(bars_1m: list[OhlcBar], tf_min: int, ticker: str = "SPX", peer_bars_1m: dict[str, list[OhlcBar]] | None = None, config: IctConfig | None = None) -> dict[str, Any]`，输出包含 `meta`, `zones`, `cisds`, `consols`, `macros`（以及 Part 2 的其余键空壳）。

- [ ] **Step 1: Write failing tests in `tests/core/test_ict_suite.py`**

涵盖：
1. `test_empty_and_tiny_bars_safe`: 0 根、1 根、2 根 K 线不报错并返回完整空 schema。
2. `test_fvg_unfilled_wick_shrink_and_0930_first_fvg_inversion`: 构造含 09:30 首缺口、影线半回补收缩、完全回补销毁及实体击穿翻转 `1st·iFVG` 的序列并断言 `zones` 状态。
3. `test_ltf_fvg_fusion_into_htf`: 构造同一位移腿相邻两个 LTF FVG，验证融合为带 `·融` 标记的单一区域。
4. `test_progressive_cisd_promotion_and_invalidation`: 构造空头/多头 CISD 触发、更高周期确认 `prom=True`、以及反向击穿极值后立即销毁（`clean_mode=True`）。
5. `test_amt_balance_box_breakout_and_judas_trap`: 构造紧凑横盘 14 根 K 线 + 上刺诱多假突破 + 向下破位，验证 `consols` 状态与 `trap_dir == -1`。
6. `test_rth_macro_windows_and_tf_gating`: 验证 09:50–10:10 ET 产出 `Macro 09:50`，且 `tf_min=30` 时不产出 Macro 框。

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: FAIL with `ImportError` / missing `IctSuiteEngine`

- [ ] **Step 3: Implement `IctSuiteEngine` Part 1 in `core/ict/engine.py`**

实现状态推进主循环、多周期 Tracker（动态筛选 `tf > tf_min`）、FVG/iFVG/09:30 1st/融合渲染筛选、渐进 CISD 状态机与失效清理、AMT 紧凑平衡箱体评估与 Judas 诱多/诱空、全 11 窗 Macro 追踪。

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add core/ict/engine.py core/ict/__init__.py tests/core/test_ict_suite.py
git commit -m "feat(core): implement ICT FVG, CISD, AMT box, and Macro engines"
```

---

### Task 3: `core/ict/engine.py` 核心引擎 Part 2（流动性天际线、Sweep、R/EQH·L、跨市场 SMT、PO3/Auto RR、缓存与全周期矩阵测试）

**Files:**
- Modify: `core/ict/engine.py`
- Test: `tests/core/test_ict_suite.py`

**Interfaces:**
- Produces: 完整的 `overlays.ict_suite` 契约：
  `{meta, hud, liquidity, sweeps, eq_hl, smts, qt_ssmts, zones, cisds, consols, macros, confs, po3, auto_rr}`

- [ ] **Step 1: Write failing tests in `tests/core/test_ict_suite.py`**

涵盖：
1. `test_skyline_liquidity_and_sweep_invalidation`: 验证 `HOD/LOD/09:30 Open`、孤立波段 `BSL/SSL`、触碰收回生成 Sweep 连线，且后续刺破极值后 Sweep 销毁。
2. `test_eq_hl_detection_and_body_break_invalidation`: 构造平齐双顶，验证生成 `EQH`/`REQH`，实体上破后销毁。
3. `test_cross_market_smt_with_peer_and_graceful_missing_peer`: 构造 `SPX` 创新高而 `QQQ` 未创新高的背离序列，断言产出 Bearish SMT；不传 `peer_bars_1m` 时返回空 `smts` 不报错。
4. `test_po3_auto_rr_and_signature_cache`: 验证右侧 PO3 仅输出高于当前 `tf_min` 的在途周期；验证签名 LRU 缓存命中返回同一对象且新 K 线到来时自动刷新。
5. `test_all_supported_timeframes_matrix`: 同一份完整 390 根 RTH `1m` 序列分别以 `tf_min in (1, 2, 3, 5, 10, 15, 30, 60)` 运行，校验无异常、所有时间戳有效且为 int。

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: FAIL on missing liquidity / sweeps / smts / po3 / cache assertions

- [ ] **Step 3: Implement Part 2 + LRU cache in `core/ict/engine.py`**

补齐日历与跨日/日内流动性池（含多日数据时自动激活 PDH/PDL/PWH/PWL）、Skyline BSL/SSL 垂直去重、Sweep 存活定律、R/EQH·L、Pivot SMT & 季度 SSMT、共振微标(★/◆)、右侧 PO3（15m/1H/4H）、单活跃 Auto RR、4 行 HUD 摘要及签名 LRU 缓存。

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/core/test_ict_suite.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add core/ict/engine.py tests/core/test_ict_suite.py
git commit -m "feat(core): complete ICT liquidity, sweep, SMT, PO3, Auto RR, and cache"
```

---

### Task 4: `web/server.py` 极薄按需接线（`include_ict` 默认关闭）

**Files:**
- Modify: `web/server.py`
- Test: `tests/web/test_api_server.py`

**Interfaces:**
- Consumes: `core.ict.IctSuiteEngine`, `core.ict.config.resolve_smt_peers`
- Produces:
  - `GET /api/state?ticker=SPX&tf_min=5&include_ict=true`
  - `WS /ws/stream` query param `include_ict` & `subscribe` message key `include_ict: bool`

- [ ] **Step 1: Write failing tests in `tests/web/test_api_server.py`**

涵盖：
1. `test_api_state_default_excludes_ict_suite`: 默认不传 `include_ict` 时 `overlays` 中不含 `"ict_suite"`，现有 6 键完好。
2. `test_api_state_include_ict_true_across_timeframes`: 传 `include_ict=true` 且切换 `tf_min=1,5,15` 时返回合法 `overlays["ict_suite"]` 且不影响其他 overlay。
3. `test_ws_subscribe_toggles_include_ict_dynamically`: WS 默认不含 `ict_suite`，发送 `{"type":"subscribe","include_ict":true}` 后下发 `ict_suite`，发送 `false` 后立即停止下发。

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/web/test_api_server.py -k ict -v`
Expected: FAIL (`ict_suite` missing when `include_ict=true`)

- [ ] **Step 3: Wire `include_ict` in `web/server.py`**

在 `WarRoomController.__init__` 实例化独立的 `self.ict_engine = IctSuiteEngine()`；`_WsClient` 增加 `include_ict: bool = False`；`build_state(..., include_ict: bool = False)` 仅在 `include_ict=True` 时读取 `1m` K 线与可用 peer `1m` K 线并注入 `state["overlays"]["ict_suite"]`；更新 `get_state`、`ws_stream`、`send_state_to_client`、`_broadcast_state_snapshot`。

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/web/test_api_server.py -v`
Expected: PASS (all existing + new ICT tests)

- [ ] **Step 5: Commit**

```bash
git add web/server.py tests/web/test_api_server.py
git commit -m "feat(web): add opt-in include_ict overlay plumbing to server and WS"
```

---

### Task 5: 前端独立指标列模块（`ict_suite.js` + 子开关面板 + 暗黑渲染）与全量回归验证

**Files:**
- Create: `web/static/js/primitives/ict_suite.js`
- Modify: `web/static/index.html`
- Modify: `web/static/js/app.js`
- Modify: `web/static/css/war_room.css`

**Interfaces:**
- Consumes: `state.overlays.ict_suite`
- Produces: `IctSuitePrimitive` (`attached`, `detached`, `isAttached`, `setState`, `paneViews`), `LayerRegistry` key `"ict_suite"` (`defaultOn: false`), sub-layer storage key `"yhs_ict_sublayers_v1"`

- [ ] **Step 1: Create `web/static/js/primitives/ict_suite.js`**

实现独立 Canvas2D `IctSuitePrimitive`：
- 分层绘制（背景层：Macro 窗、AMT 箱体、Unfilled FVG/iFVG/09:30 1st + CE 虚线、Auto RR 盈亏区；前景层：Skyline BSL/SSL 水平线与右走廊避让标签、Sweep 连线、R/EQH·L、SMT/SSMT 斜线、渐进 CISD 线、共振微标★/◆、诱多/诱空微标、右侧 PO3 微缩烛轨、右下角精简 4 行暗黑 HUD 卡片）。
- 自动检测 `rightBarsEnabled`：当右轴 GEX 水平柱开启时，右侧 PO3 烛轨与右走廊标签向左避让预留空间，避免重叠。
- 严格遵守每个子项开关（`subFlags`），单开任意 1 项可独立渲染。

- [ ] **Step 2: Wire `ict_suite` into `web/static/index.html`, `web/static/js/app.js`, and `web/static/css/war_room.css`**

- 移除 `index.html` 中禁用的 `ICT(M3)` 占位按钮，在 `layer-strip-wrap` 保留 `⚡脉冲(M2)` 并新增轻量 `⚙` 按钮与悬浮子开关菜单（含 9 项子开关 + “全选 / 仅核心”快捷按钮）。
- `app.js`：导入 `IctSuitePrimitive`，在 `LayerRegistry` 注册 `ict_suite`（`label: "ICT v19"`, `defaultOn: false`）；开启/关闭时调用 `_syncPrimitiveAttachments()` 并通过 `_resubscribeStream()` 同步 `include_ict` 到后端；`_fetchStateSnapshot` 与 `_connectWebSocket` 携带当前 `include_ict`。
- `war_room.css`：为 `⚙` 触发按钮与暗黑悬浮子开关面板添加紧凑样式。

- [ ] **Step 3: Run syntax check and full test suite**

Run:
- `node --check web/static/js/primitives/ict_suite.js`
- `node --check web/static/js/app.js`
- `pytest -q`

Expected: 0 JS syntax errors, all Python tests PASS (including AST guard & API tests).

- [ ] **Step 4: Commit**

```bash
git add web/static/js/primitives/ict_suite.js web/static/index.html web/static/js/app.js web/static/css/war_room.css
git commit -m "feat(web): add toggleable ICT v19 Canvas2D primitive and sub-layer controls"
```
