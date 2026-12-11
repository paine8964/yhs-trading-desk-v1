# ICT-AIO v19.1 独立模块架构设计（`core/ict` + `web` 指标列插件）

- **日期**: 2026-12-09
- **状态**: 待确认（Draft for Approval）
- **目标模块**: `core/ict/`（新增独立子包）、`web/static/js/primitives/ict_suite.js`（新增独立 Canvas2D Primitive）、`web/server.py` & `web/static/js/app.js`（极薄按需接线）

---

## 1. 意图与目标（Intent & Why）

将用户提供的 Pine Script v6 旗舰指标 `ICT-AIO-v19.1` 优化并重构为**完全独立、可插拔、零副作用**的模块，直接放入 `web/` 作战室工具栏的**指标列**（替换当前灰显占位的 `ICT(M3)` 按钮）：

- **独立可测**：用户可在指标列一键开/关 `ICT` 总开关，并可通过轻量折叠子面板逐项开关内部子模块，方便单独验证每个组件能否正常运行；后端 `core/ict/` 可脱离 `CoreEngine` 单独运行 `pytest` 单元测试。
- **零影响其他模块**：关闭态下后端 **0 计算、0 带宽增量**，前端 `detachPrimitive()` **0 绘制开销**；不改动现有 M1 的 6 个默认 overlay 契约，不破坏任何既有单测或 Layer-1 零互引 DAG。
- **全分钟周期自适应**：原生适配作战室全部 `1m / 2m / 3m / 5m / 10m / 15m / 30m / 60m` 周期切换，统一采用 09:30 ET 对齐重采样与 UTC 秒级时间戳锚定，避免 Pine `bar_index` 错位。

### 非目标（Non-Goals）与反目标（Anti-Goals）
- **非目标**：不修改 `collector/` 采集逻辑，不强求接入 CME 24h 期货数据源；不替换现有 GEX/暗池/VWAP/±1σ 图层。
- **反目标**：严禁让 `core/ict/` import 其他 Layer-1 模块（`market_bars` / `options_math` / `flow_pulse` / `darkpool`）；严禁在 `include_ict=false` 时改变 `/api/state` 或 `WS /ws/stream` 现有 JSON 结构；严禁在开启时把白色 Pine 面板硬塞进暗黑终端或遮挡右轴 GEX 水平柱。

---

## 2. 方案对比与选型（Approaches）

| 方案 | 实现方式 | 优势 | 局限 | 结论 |
| :--- | :--- | :--- | :--- | :--- |
| **方案 A（已选定）** | 后端独立子包 `core/ict/` + WS/HTTP 可选参数 `include_ict`（默认 `false`）+ 前端独立 `ISeriesPrimitive` | 完整保留多周期联动精度（基于 `1m` 底座）、支持跨市场 SMT（`SPX/SPY ↔ QQQ/DIA/IWM`）、可独立跑 `pytest`、关闭态零开销、未来 `apps/` 可直接复用 | 需在 `web/server.py` 与 `app.js` 做极薄按需接线 | **采用** |
| **方案 B** | 纯前端独立 JS 计算引擎 + `ISeriesPrimitive`（后端 0 改动） | 后端一行不改 | 无法拿到多标的同步 K 线（SMT 缺失）、切到 `5m/15m` 时丢失 `1m` 明细精度、Python 策略层无法复用 | 放弃 |
| **方案 C** | 后端 `core/ict/` + 独立 HTTP 轮询 `/api/ict` | 完全不碰 WS 协议 | `10x–60x` 高倍回放时与主 WS 帧异步错拍、产生多余 HTTP 往返 | 放弃 |

---

## 3. 架构设计与模块隔离

```text
MultiTfBarAggregator (1m bars)          [仅当 include_ict=True 时按需读取]
   ├── primary ticker 1m bars ──┐
   └── peer tickers 1m bars  ───┼──► core/ict/engine.py (纯独立计算 + 签名缓存)
                                │        • 零兄弟依赖 (仅依赖 Layer-0 OhlcBar)
                                │        • 内置 09:30 ET 对齐重采样 (1m..60m / 240m / 1D)
                                ▼
                  overlays["ict_suite"] (仅 include_ict=True 时附带)
                                │
                                ▼
web/static/js/primitives/ict_suite.js (独立 ISeriesPrimitive Canvas2D)
   ├── LayerRegistry 指标列注册 `ict_suite` (defaultOn: false)
   ├── 旁挂轻量折叠子开关面板 (localStorage: yhs_ict_sublayers_v1)
   └── 关闭时 detachPrimitive()，零绘制、零干扰
```

### 3.1 后端独立子包 `core/ict/`
目录结构：
- `core/ict/__init__.py` — 导出 `IctSuiteEngine`、`IctConfig`
- `core/ict/config.py` — 参数配置（对标 Pine Script v19.1 参数默认值，支持按需覆盖）
- `core/ict/resampler.py` — 轻量自包含 `09:30 ET` 对齐 K 线重采样器（不 import `core.market_bars`，确保 AST 零互引守卫通过）
- `core/ict/engine.py` — `IctSuiteEngine.compute(bars_1m, tf_min, ticker, peer_bars_1m=None, config=None) -> dict`

**跨平台与性能约束**：
- 纯 Python 标准库（`math`, `dataclasses`, `datetime`, `zoneinfo.ZoneInfo("America/New_York")`），零第三方新增依赖，Mac / Dell Windows 100% 通用。
- **签名缓存（O(1) 命中）**：`WarRoomController` 侧为 `IctSuiteEngine` 维护轻量 LRU 缓存，键为 `(ticker, tf_min, len(bars_1m), last_bar_ts, last_close, peer_sig)`；4Hz 广播无新 K 线变动时直接复用快照，不重复计算。

### 3.2 Pine Script v19.1 九大子系统优化与数据源适配

所有几何坐标统一输出 **UTC 秒级时间戳 (`t`, `t1`, `t2`)** 与价格 (`p`, `top`, `bottom`)，前端通过 `timeScale().timeToCoordinate()` 和 `series.priceToCoordinate()` 精确映射到任意缩放与分钟周期。

| 子模块 ID | 对应 Pine v19.1 模块 | 优化与 `1m–60m` / RTH 适配策略 |
| :--- | :--- | :--- |
| `fvg` | Unfilled FVG / iFVG / ★09:30 1st FVG & LTF→HTF 融合 | 严格影线回补动态收缩 (`uT/uB`)，完全回补即销毁；09:30 1st FVG 仅在 `tf_min <= 5` 且 3 根柱均 `>= 09:30 ET` 时触发，当日实体击穿翻转 iFVG、反向再击穿销毁；相邻/重叠 LTF FVG 自动融合升维 (`·融`) 并绘 50% CE 虚线。 |
| `cisd` | 渐进确认 LTF→HTF CISD | 按 `tf_min` 动态启用 `chart_tf` 及更高周期波段状态机（如 `1m` 追踪 `1m/2m/3m/5m/15m/60m`，`5m` 追踪 `5m/15m/60m`，`15m` 追踪 `15m/60m`）；同极值高周期确认时升维标 `✓`；极值被刺破或深度收盘击穿立即销毁失效旧线。 |
| `amt_box` | AMT 紧凑横盘箱体 & Judas 诱多/诱空 | 保留去孤立针尖核心 `[VAL..VAH]` + `POC`、三等分水平漂移检测与 ATR 压缩上限；窗口长度按 `tf_min` 自适应（`1m–5m` 用 `[26,20,14,10]`，`10m–30m` 用 `[16,12,8]`，`60m` 关闭或 `[8,6]`）；突破后右缘定格并标 `突破▲/破位▼`，失败拍卖针尖标 `诱多▼/诱空▲`。 |
| `liquidity` | 显性天际线 BSL/SSL & 关键开盘位 | Tier-A：`HOD/LOD`、`09:30 Open`（若传入多日/盘前数据则自动激活 `PDH/PDL`、`PWH/PWL`、`00:00 Open`、`Asia/London H·L`）；Tier-B：按 `tf_min` 自适应 `skyL/skyR` 的孤立显性波段 `BSL/SSL` + `H1/H4` 外部池，带 `minSkyGap` 垂直去重，触碰即出列。 |
| `sweeps` | 未破极值 Sweep 猎杀连线 | 触碰流动性池且实体收回生成 `✕ Tag` 连线；后续任意 K 线刺破猎杀极值 `extr` 立即销毁，杜绝虚线穿瀑布。 |
| `eq_hl` | H4/H1/M15/LTF 精准 R/EQH·L | 多周期平齐顶/底检测 + 无穿线校验，实体击破即销毁。 |
| `smt` | 跨市场 SMT & 季度 SSMT | 自动映射美股对照标的：`SPX`/`SPY` ↔ `QQQ`（可选 `DIA`/`IWM`），`QQQ` ↔ `SPY`/`SPX`，`DIA`/`IWM` ↔ `SPY`/`QQQ`；若当前会话无对照标的 K 线则优雅返回空数组不报错。 |
| `macros` | ICT Macro Time 时段框 | 完整内置全 11 个 ET 官方窗口（`tf_min <= 15` 启用）；RTH 单日自动高亮 `09:50 / 10:50 / 11:50 / 13:10 / 13:50 / 15:15`（若含盘前/隔夜数据则自动显示其余 5 窗）。 |
| `po3_rr` | 右侧 PO3 微缩烛轨 + 共振微标(★/◆) + Auto RR + 决策状态条 | 暗黑主题适配；PO3 仅显示高于当前 `tf_min` 的在途周期（如 `1m–5m` 显 `15m/1H`，`15m–30m` 显 `1H`），并自动避让右轴 GEX 水平柱；Auto RR 单活跃仓位（Entry/SL/TP/BE + 五大模型）；4 行精简状态徽章可随 `ICT` 开关显隐。 |

### 3.3 极薄接线边界（零侵入设计）
1. **`web/server.py`**：
   - `_WsClient` 新增 `include_ict: bool = False`。
   - `GET /api/state` 与 `WS /ws/stream`（及 `subscribe` 消息）新增可选布尔参数 `include_ict`（默认 `false`）。
   - `WarRoomController.build_state(..., include_ict=False)`：当 `include_ict=False` 时行为与现状 100% 字节一致；仅当 `include_ict=True` 时从 `self.engine.bars` 只读取出主标的与对照标的 `1m` K 线，调用 `IctSuiteEngine` 并将结果挂到 `state["overlays"]["ict_suite"]`。
2. **`web/static/index.html` & `web/static/js/app.js`**：
   - 移除 `roadmap-preview-chips` 中禁用的 `ICT(M3)` 占位按钮，改为在 `LayerRegistry` 正式注册 `ict_suite`（标签 `ICT v19`，`defaultOn: false`），并在其右侧附带一个极小设置图标按钮 `⚙` 展开子模块开关弹窗（9 个子开关独立持久化到 `localStorage`，方便逐项开关测试）。
   - 切换 `ict_suite` 总开关时：
     - 开启 → `attachPrimitive(this.ictPrimitive)` + 通过 WS `subscribe` 发送 `include_ict: true` 立即拉取最新计算结果；
     - 关闭 → `detachPrimitive(this.ictPrimitive)` + 通过 WS `subscribe` 发送 `include_ict: false` 停止后端计算与传输。
3. **`web/static/js/primitives/ict_suite.js`**：
   - 独立实现 Lightweight-Charts v5 `ISeriesPrimitive`（`zOrder: "bottom"` 渲染背景箱体/FVG/Macro，`zOrder: "normal"` 或单视图分层绘制线条/标注/PO3/Auto RR），全暗黑高对比配色，带右走廊防叠字避让算法与 GEX 右轴柱避让偏移。

---

## 4. 验证与独立测试策略

1. **独立单元测试 `tests/core/test_ict_suite.py`**：
   - AST 守卫校验：`core/ict/` 不得 import `core.market_bars` / `core.options_math` / `core.flow_pulse` / `core.darkpool` / `collector` / `web`。
   - 逐子模块确定性测试：FVG 影线收缩与回补销毁、09:30 1st FVG & iFVG、LTF→HTF FVG 融合、CISD 渐进升维与击穿失效、AMT 箱体与诱多/诱空、Skyline BSL/SSL & Sweep 失效、R/EQH·L、跨市场 SMT（构造 SPY/QQQ 背离序列）、RTH Macro 窗、Auto RR 触发与止盈/止损归零。
   - 多周期全覆盖矩阵测试：同一份 `1m` 序列分别以 `tf_min in (1, 2, 3, 5, 10, 15, 30, 60)` 调用，确保无异常、时间戳严格落在对应周期柱上。
2. **服务端契约回归测试 `tests/web/test_api_server.py`**：
   - 校验默认 `include_ict=false` 时 `/api/state` 与 WS 返回**不包含** `ict_suite`，现有所有测试全绿；
   - 校验 `include_ict=true` 及 WS 动态 `subscribe` 切换 `include_ict` 时正常返回并可跨周期切换。
3. **前端语法与实测验证**：
   - `node --check` 校验 `ict_suite.js` / `app.js` 语法；
   - 运行全量 `pytest` 确认零回归。

---

## 5. 留给实施阶段决定的细节（Builder Calls）
- Canvas2D 暗黑配色具体十六进制色值与透明度微调（确保在 `#0b1220` 背景下与 GEX/DP 清晰区分）；
- 右侧 PO3 烛轨在 `right_bars` 开启时的像素级水平避让距离；
- `IctSuiteEngine` 内部缓存条目上限（默认 32 条 LRU）。
