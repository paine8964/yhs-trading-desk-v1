# 空间势能场 v1 设计文档（Hybrid Live GEX & Model-Free 前瞻概率锥）

- **日期**：2026-12-08
- **关联模块**：`core`（`core/options_math/`、`core/engine/`）、`tools/build_spatial_report.py`
- **版本目标**：`core v1.1`（空间势能场 v1 骨架，零改动现网 `web/`）
- **运行约束**：Mac 16G / Dell 8G 跨平台原生 `.venv`（纯 Python stdlib + `duckdb`，**禁止引入 `numpy`/`scipy`/`pandas`**，无 Docker）

---

## 1. 意图与背景（Why）

SPX 0DTE 量化决策系统的底层哲学将日内价格演化建模为受做市商微结构约束的随机过程：

$$\mathrm{d}S_t = \mu_{\text{eff}}(S_t, \mathbf{X}_t, t)\,\mathrm{d}t + \sigma_{\text{eff}}(S_t, \mathbf{X}_t, t)\,\mathrm{d}W_t$$

在 9 维框架与“何时（When）× 方向（Direction）× 幅度（Magnitude）”买点锁定机制中，最先需要夯实的是**空间势能场（Spatial Potential Field）**——即刻画“价格脚下的物理地形在哪里、盘中如何形变、市场隐含的收盘概率分布长什么样”。

当前 `core v1.0 (M1)` 已具备 5m `DealerGexSnapshot`/`DealerHeatmapSnapshot` 融合与对称 ACT/365 `±1σ` 锥，但存在两处结构性短板：
1. **地形盲区与滞后**：5m（Pro）甚至 1m（Pro+）官方快照间隔内，0DTE 价格与巨额单腿订单流足以击穿关键行权价墙体，静态曲线无法反映连续重估与地形形变速率 $\partial_t G$。
2. **概率分布失真**：对称对数正态 `±1σ` 仅依赖单个 ATM IV，完全丢失 SPX 0DTE 标志性的左偏肥尾（Crash Skew）、事件日双峰以及高正 Gamma 日的尖峰吸盘（Pinning）结构。

随着 `collector v0.6` / `relay v0.6` 已在 Dell 投产 Pro+ 隔离通道（`dealer_gex_live`、`dealer_heatmap_live_gex`、`dealer_heatmap_live_vex`、`dealer_gex_history_1m`）并暴露 `GET /capabilities`，本设计旨在构建**空间势能场 v1 底层骨架**：先在 `core/` 内把 **Hybrid Live GEX** 与 **Model-Free 前瞻概率锥（Breeden-Litzenberger RND）** 做成高稳健、双轨兼容、毫秒级纯 Python 数学引擎，并配套零依赖离线交互式 HTML 诊断报告用于实盘归档验货。

---

## 2. 目标、非目标与反目标

### 2.1 本次目标（Goals）
1. **落地 `HybridGexEngine`（`core/options_math/hybrid_gex.py`）**：
   - 支持三态轨道模式 `auto | pro_only | pro_plus_only`，统一融合官方锚点与实时演化；
   - 在官方快照间隔内完成“存量 BSM $\Gamma$ 比值连续重估 + 去重 `ws_flow` 0DTE 单腿增量流修正”，输出实时曲线 $G_{\text{hybrid}}(K, t)$、关键结构位（Call Wall / Put Wall / King / Gamma Flip）以及 60s / 300s 地形形变速率 $\partial_t G(K, t)$ 与墙体侵蚀/加固标记。
2. **落地 `RndConeTracker`（`core/options_math/rnd_cone.py`）**：
   - 基于 60s 0DTE 期权链 OTM Call/Put 复合价格曲线，通过纯 Python **$O(N)$ 加权 PAVA 保序回归（斜率无套利保凸投影）** + 温和保正核平滑 + Breeden-Litzenberger 二阶差分，提取严格非负的收盘风险中性概率密度 $f_Q(S_T)$；
   - 输出非对称分位数锥（`p05 / p16 / p25 / p50 / p75 / p84 / p95`）、主/次众数峰（Pinning 靶心与双峰检测）、偏度/峰度与左右不对称度，以及尾盘 $\tau < 5\text{ min}$ 显式 BSM 回退机制。
3. **落地 `SpatialFieldEngine` 统一骨架（`core/options_math/spatial_field.py`）**：
   - 将 Hybrid GEX 地形与 RND 概率几何合成为结构化 `SpatialFieldSnapshot`（版本化契约 `spatial_field.v1`），输出 Pinning 共振度、现价 RND 分位点、距墙/Flip 距离与空间制度分类，为后续 Vanna/Charm、Order-Flow 脉冲（M2）、蝴蝶 EV 与买点门控预留稳定接口。
4. **打通 `CoreEngine` 与双轨 Feeds**：
   - 将 `spatial_field` 作为独立新插件注册进 `PluginRegistry`，零改动 M1 既有 6 个插件；
   - `CoreEngine`、`RelayLiveFeed` 与 `ParquetReplayFeed` 增量消费 v0.6 Pro+ 通道（`dealer_gex_live`、`dealer_heatmap_live_gex`、预留 `dealer_heatmap_live_vex`）与 `/capabilities`，缺失 Pro+ 数据时无缝运行 Pro 轨。
5. **落地离线可视化验货工具（`tools/build_spatial_report.py`）**：
   - 一条命令回放任意归档日（如 `2026-12-07` 或含 Pro+ 的 `2026-12-08`），生成单文件交互式 HTML 报告（全天双锥对比、分钟级时间轴拖拽看 RND 密度与 Hybrid GEX/$\partial_t G$、盘后校准体检表）。

### 2.2 非目标（Non-Goals）
- **不修改** `web/` 任何前后端文件（包括 `web/server.py` 与前端 Canvas2D 图元）。
- **不修改** 现有 `core/options_math/gex.py` 与 `core/options_math/expected_move.py` 的行为与输出契约。
- **不在 v1 实现** Vanna/Charm 对冲流（`VEX × ΔIV`、`Charm Flow`）、Order-Flow 脉冲 M2、Skew/Smile 状态机、ICT Macros M3 或蝴蝶策略 EV 选点（保留接口扩展位给后续版本）。
- **不引入** `numpy`、`scipy`、`pandas` 等重第三方科学计算依赖。

### 2.3 反目标（Anti-Goals，出现任一项即视为失败）
- 破坏现有 108 个单测或 M1 既有 `get_state()` 6 个 overlay 的任何字段。
- 违反 Layer-1 零互引 AST 守卫（`tests/core/test_replay_and_runtime.py::test_strict_one_way_modularity_no_sibling_imports`）。
- RND 输出出现负概率密度、`NaN`/`Inf`、分位数逆序（如 `p16 > p50`），或在尾盘 $\tau \to 0$ / 稀疏链时抛异常崩溃。
- `HybridGexEngine.on_flow()` 在单日 `~860k` 条 `ws_flow` 回放时产生每帧 O(N) 重算导致回放卡死（必须严格 O(1) 增量入桶、按需物化）。
- 对 Pro+ 缺失日期（如 `2026-12-07`）或 Pro+ 通道停用时报错或拒绝回放。

---

## 3. 工程与数据硬约束（经代码与归档实测核实）

1. **纯 Python stdlib 依赖红线**：当前 `.venv` 仅装有 `duckdb`、`pyarrow`、`httpx`、`websockets`、`fastapi` 等；所有数学算法必须使用 Python 标准库（`math`、`statistics`、`collections`、`dataclasses`）。
2. **Layer-1 单向依赖 DAG**：`core/options_math/` 只能引用 `core/engine/`（Layer-0 `schemas.py`、`dedup.py`、`clock.py`）及自身内部模块（如 `bsm.py`），**禁止** import `core.flow_pulse`、`core.darkpool`、`core.market_bars`、`collector` 或 `web`。
3. **实盘归档数据结构实证（`2026-12-07` SPX）**：
   - `rest_chain_snapshot`：全天 387 帧，单帧约 200 张合约（100 个行权价 × C/P，均匀 5 点步长，覆盖 `spot ± 250` 点），含 `bid_usd`, `ask_usd`, `open_interest`, `implied_vol_pct`, `delta`, `gamma`, `vega`, `theta`, `charm`。
   - `rest_dealer_gex`（78 帧）与 `rest_dealer_heatmap`（78 帧）存在**量纲与口径差异（经 `2026-12-04` 与 `2026-12-07` 盘中全帧实测核实）**：
     - `rest_dealer_heatmap` 0DTE 切片（每帧最多 10 正 + 10 负共 20 个显著节点）处于 **`$10^9` 级别（per-1%-move 美元 Gamma：`100 × Γ × S² × 0.01`）**，与本地 `rest_chain_snapshot` 计算的 `StdOI` per-1%-move 量纲完全一致；同时该表可能包含已过期历史日期（如 `2026-12-04`），提取当日切片**必须**沿用 `exp >= session_date_et` 的最近到期日过滤。
     - `rest_dealer_gex`（Top-5 节点与 `summary`）对应夜航社网站 **Orb 0DTE 日内模型**，盘中量级为 **`$10^6–$10^7`**（比 `dealer_heatmap` 小 40×–355×，且同一行权价/同秒甚至可能出现相反符号）。因此 **严禁** 将 `dealer_gex` / `dealer_gex_live` 的原始 USD 数值直接减/覆盖到 `dealer_heatmap` / `dealer_heatmap_live_gex` 曲面上！
   - `ws_flow`：SPX 0DTE 单日约 **862,057 行**（含同一 `aggregate_id` 的多次累计更新），必须经 `FlowAggregateDiffer` 差分且热路径严格 O(1)。
4. **Pro+ 载荷精确结构（经 `collector v0.6` 与 `/v1/discover` 核实）**：
   - `dealer_gex_live` / `rest_dealer_gex_live`：信封 `{"_polled_at", "ticker", "metric": "gex", "data": payload}`，`payload` 字段为 `ticker`, `snapshot_at`, `session_date_et`, `state`, `spot_usd`, Top-5 `strikes[]`, `summary`（与 Pro `dealer_gex` 同源同口径）。
   - `dealer_heatmap_live_gex` / `rest_dealer_heatmap_live_gex`：信封 `{"_polled_at", "ticker", "metric": "gex", "data": payload}`，`payload` 含 `expirations: list[str]`、`strikes_usd: list[list[float]]`、`net_usd: list[list[float]]`（经官方元数据确认：`strikes_usd[i]` 为 `expirations[i]` 的升序行权价数组，`net_usd[i][j]` 与之一一对齐，缺值省略），同时兼容扁平 `cells[]` 降级解析。
   - `rest_dealer_gex_history_1m`：盘后 1m 官方 Ground Truth，由 `collector/eod_archiver.py` **扁平顶层写入**（**无 `data` 嵌套层**），顶层字段为 `minute_at`, `ticker`, `session_date_et`, `session_date`, `state`, `spot_usd`, Top-5 `strikes[]`, `summary`（含 `total_gex_usd`, `call_wall_strike_usd`, `put_wall_strike_usd`, `king_strike_usd`, `gamma_flip_usd`）, `_fetched_at`；解析时兼容顶层与可选 `data` 嵌套。
5. **跨平台规范**：全路径 `pathlib.Path`、文件读写显式 `encoding="utf-8"`、美东时区统一 `ZoneInfo("America/New_York")`、全链路 `snake_case`。

---

## 4. 方案比选（Approaches）

| 方案 | 核心架构与算法 | 主要取舍 | 结论 |
| :--- | :--- | :--- | :--- |
| **方案 1（已选定）**：纯 stdlib 加权 PAVA 保凸 RND + `core/options_math/` 空间势能场骨架 + 独立离线 HTML 诊断报告 | 在 `core/options_math/` 新增 `hybrid_gex.py`、`rnd_cone.py`、`spatial_field.py` 复用 `bsm.py`；RND 采用 OTM 复合价格 + 斜率加权 PAVA 无套利投影；配 `tools/build_spatial_report.py` 离线拖拽验货 | 极远端 $\pm 3\sigma$ 外不靠参数外推，但在 `P05–P95` 交易核心区严格无负概率、保双峰/Pinning、耗时 `<0.5 ms`、零改动现网 `web/` | **选用** |
| **方案 2**：5 参数 SVI 波动率曲面拟合 + 解析 Breeden-Litzenberger | 对反解 IV 做纯 Python 非线性迭代拟合 SVI，再用 Gatheral 解析式求密度 | 极远尾光滑可外推；但纯 Python 优化慢 20–50×、盘中跳空易不收敛或违背蝶式无套利，且单峰族会抹平 0DTE 双峰/吸盘峰 | 放弃（未来可作为可选 `method="svi"` 扩展） |
| **方案 3**：方案 1 核心引擎 + `web/server.py` 新增只读 `/api/spatial-preview` 调试页 | 数学底座同方案 1，可视化挂进 FastAPI 服务 | 可连 Relay 实时看帧；但提前侵入现网 `web/server.py`，且缺乏离线全天拖拽复盘与盘后校准体检表 | 放弃（v1 验稳后下一步直接并入主作战室） |

---

## 5. 详细设计

### 5.1 文件与分层结构

```text
core/
├── engine/
│   ├── schemas.py          # 增量新增 SpatialField / HybridGex / RndCone 规范 dataclass
│   ├── runtime.py          # 挂载 SpatialFieldEngine 与 _SpatialFieldPlugin，路由 Pro+ 频道
│   └── feeds.py            # ParquetReplayFeed 可选加载 Pro+ 表；RelayLiveFeed 可选拉 /capabilities
└── options_math/
    ├── bsm.py              # [不变] 复用 tau_years_act365 / bsm_greeks / estimate_forward_and_atm_iv
    ├── gex.py              # [不变] M1 既有 GexFusionEngine 零回归
    ├── expected_move.py    # [不变] M1 既有 ExpectedMoveTracker 零回归
    ├── hybrid_gex.py       # [新增] Hybrid Live GEX + ∂_t G + Pro/Pro+ 双轨融合引擎
    ├── rnd_cone.py         # [新增] Model-Free PAVA 保凸 Breeden-Litzenberger RND 概率锥
    └── spatial_field.py    # [新增] 空间势能场 v1 统一编排门面与状态合成器

tools/
└── build_spatial_report.py # [新增] 离线回放与单文件交互式 HTML 诊断报告生成器
```

---

### 5.2 模块 A：Hybrid Live GEX 与地形形变速率（`core/options_math/hybrid_gex.py`）

#### 5.2.1 三态双轨模式与锚点选择
- 构造参数：`track_mode: Literal["auto", "pro_only", "pro_plus_only"] = "auto"`。
- 轨道解析（按标的独立）：
  - `pro_only`：仅消费 Pro 频道（`dealer_heatmap`、`dealer_gex`），忽略所有 Pro+ 帧；`active_track = "pro"`。
  - `pro_plus_only`：仅消费 Pro+ 频道（`dealer_heatmap_live_gex`、`dealer_gex_live`）；若尚未收到 Pro+ 帧，则仅基于 `chain` / 空锚点返回 `active_track = "warmup"`，不混入 Pro 锚点。
  - `auto`（默认）：当收到任意 Pro+ 锚点（且未通过 `/capabilities` 标记为全部不可用，或该 Pro+ 锚点距当前时钟 $\le 600\text{ s}$ 未过期）时优先使用 Pro+ 轨道（`active_track = "pro_plus"`）；否则自动无缝回落到 Pro 锚点（`active_track = "pro"`）。

#### 5.2.2 量纲严格隔离的双通道锚点架构（Our Call：杜绝跨模型混算）
因实盘归档证实 `dealer_heatmap`（per-1%-move，`$10^9$` 量纲）与 `dealer_gex`（Orb 0DTE 模型，`$10^6–$10^7$` 量纲且可与 Heatmap 异号）不属于同一量纲/模型，**放弃跨表残差拼接，改为双通道独立建模 + 同量纲演化**：

1. **主地形曲面通道（Surface Track — 统一 per-1%-move 美元 Gamma 量纲 `100 × Γ × S² × 0.01`）**：
   - Pro+ 轨锚定 `dealer_heatmap_live_gex`（300s 完整 0DTE 切片，`exp >= session_date_et` 最近到期）；
   - Pro 轨锚定 `dealer_heatmap`（5m Top-10 正/负 0DTE 切片）；
   - 仅在开盘尚未收到任何 Heatmap 帧前的冷启动阶段，允许以 60s `chain` 计算的同量纲 `Standard OI` 曲线兜底并标 `anchor_source = "warmup_std_oi"`。
   - **永不**把 `dealer_gex` / `dealer_gex_live` 的数值写入或覆盖 `surface_anchor_profile`！
   - 每次主曲面锚点刷新（$t_0$）后，裁剪早于 $t_0$ 的增量流量桶，避免历史流量重复叠加。

2. **高频权威结构通道（Orb Authority Track — 保持原生 Orb 量纲与 60s 刷新优势）**：
   - Pro+ 轨消费 60s `dealer_gex_live`，Pro 轨消费 5m `dealer_gex`；独立维护 `orb_total_gex_usd`、`orb_top_nodes`、原生 Orb 结构位及 Orb 自身 60s/300s 变化速率（`orb_total_gex_dg_dt_60s`、`orb_total_gex_dg_dt_300s`）。
   - **关键结构位（`call_wall` / `put_wall` / `king_strike` / `gamma_flip`）合成规则**：
     - 沿用 `gex.py` 经验证的 **Wall Anti-Collapse Guard**：若最新 Orb 权威快照未发生墙体/Flip 塌缩且距当前未过期，优先采用 Orb 权威结构位（在 Pro+ 模式下获得 **60s 实时墙体/Flip 跟踪**），并同步记录曲面独立提取的 `surface_call_wall / surface_put_wall / surface_gamma_flip`；若 Orb 墙体塌缩或无 Orb 帧，自动用当前演化后的 `hybrid_profile` 修复并置 `walls_repaired = True`。
   - **模型分歧信号（`model_divergence`）**：显式比较当前 `orb_regime` 与 `surface_regime` 是否符号相反（例如 `2026-12-07 18:41Z` Orb 转负而 Heatmap 仍正），作为独立状态特征透出给上层与诊断报告。

#### 5.2.3 锚点间隔内实时演化方程（O(1) 入桶 + 按需物化）
1. **存量重估项（Spot / Time 连续重估）**：
   对于锚点时刻 $(t_0, S_{t_0}, \tau_{t_0}, \sigma_{t_0})$ 与当前评估时刻 $(t, S_t, \tau_t, \sigma_t)$（$\sigma$ 取最新 ATM IV，缺省 `0.25`）：
   $$\rho(K; t_0 \to t) = \text{clip}\!\left(\frac{\Gamma_{\text{BSM}}(S_t, K, \tau_t, \sigma_t)}{\Gamma_{\text{BSM}}(S_{t_0}, K, \tau_{t_0}, \sigma_{t_0})} \cdot \left(\frac{S_t}{S_{t_0}}\right)^2,\; \rho_{\min},\; \rho_{\max}\right)$$
   - 默认保护护栏（Our Call）：$\rho_{\min} = 0.25$，$\rho_{\max} = 3.0$；若分母 $\Gamma_{\text{BSM}}(S_{t_0}, K, \tau_{t_0}, \sigma_{t_0}) < 10^{-6}$（深虚值数值下溢），则 $\rho \equiv 1.0$ 保持原值不放大噪声。
   - 重估后存量：$G_{\text{reval}}(K, t) = G_{\text{anchor}}(K, t_0) \cdot \rho(K; t_0 \to t)$。

2. **增量成交流项（严格物理符号 + O(1) 累加）**：
   - `HybridGexEngine` 内部持有独立的 `FlowAggregateDiffer(max_size=10_000)`，仅处理 `kind == "order"`、`min_dte == 0`、单一明确行权价 `strike` 且 `right in ("C", "P")` 的 SPX（或对应标的）期权流。
   - **关键物理符号约定**（Call 与 Put 期权自身 Gamma 恒为正 $\Gamma_C = \Gamma_P > 0$）：
     - 客户主动买入（`side in {"at_ask", "above_ask", "above_mid"}` $\Rightarrow s_{\text{aggr}} = +1$）：客户做多 Gamma，做市商作为对手方承接 **负 Gamma（$-1$）**；
     - 客户主动卖出（`side in {"at_bid", "below_bid", "below_mid"}` $\Rightarrow s_{\text{aggr}} = -1$）：客户做空 Gamma，做市商承接 **正 Gamma（$+1$）**；
     - 未知/中性方向（`at_mid` / `None`）$\Rightarrow s_{\text{aggr}} = 0$（忽略）。
   - **纯度与紧迫度权重 $w_u$**（Our Call，所有系数显式配置化以便后续标定）：
     - 基础权重 `1.0`；
     - 若 `volume_greater_than_oi == True`（更可能是新开仓而非平仓）：乘以 `1.25`，否则乘以 `0.75`；
     - 若 `has_sweep == True`（机构扫单紧迫性高）：乘以 `1.20`。
   - **O(1) 增量入桶与时间衰减**：
     - 每次 `on_flow()` 仅按 15 秒时间桶（或单次累加 + 桶队列）以 **O(1)** 写入该行权价的带符号加权合约量 $q_{b, K} \mathrel{+}= w_u \cdot (-s_{\text{aggr}, u}) \cdot \Delta Q_u$；**绝不在 `on_flow()` 内遍历全行权价或调用 BSM**。
     - 当 `materialize(as_of_utc, spot, ...)` 被调用时，仅对存在活跃流量的行权价聚合未过期桶（$t_0 < t_b \le t$），施加指数半衰期衰减 $\alpha(t - t_b) = 2^{-(t - t_b) / T_{1/2}}$（默认 $T_{1/2} = 300\text{ s}$），乘以当前即时单合约美元 Gamma 系数：
       $$\Delta G_{\text{flow}}(K, t) = \lambda \cdot \left(\sum_{t_0 < t_b \le t} \alpha(t - t_b)\, q_{b, K}\right) \cdot 100 \cdot \Gamma_{\text{BSM}}(S_t, K, \tau_t, \sigma_t) \cdot S_t^2 \cdot 0.01$$
       其中默认做市商承接系数 $\lambda = 0.35$（显式构造函数参数，供盘后 `rest_dealer_gex_history_1m` 网格寻优标定）。
   - **防失真饱和上限（Our Call）**：单行权价流量修正项 $|\Delta G_{\text{flow}}(K, t)|$ 不超过该标的全曲面峰值锚点强度的 `1.5×`（若无锚点则不做相对裁剪），防止极端刷单或数据异常把整张曲线拉变形。
   - **合成实时曲线**：$G_{\text{hybrid}}(K, t) = G_{\text{reval}}(K, t) + \Delta G_{\text{flow}}(K, t)$。

3. **地形形变速率 $\partial_t G(K, t)$ 与结构位提取**：
   - `HybridGexEngine` 维护一个按 15 秒采样间隔归档的轻量历史环形缓存（保留最近 10 分钟、最多 40 帧），仅在时钟跨过新 15s 格或锚点更新时追加。
   - 对任意行权价 $K$ 及窗口 $\Delta t \in \{60\text{ s}, 300\text{ s}\}$：
     - 找到距 $t - \Delta t$ 最近的历史帧 $t_{\text{prev}}$（要求实际间隔 $\Delta t_{\text{act}} \ge 0.5\,\Delta t$）；
     - 计算每分钟变化速率（单位：`USD / min`）：
       $$\partial_t G_{\Delta t}(K, t) = \frac{G_{\text{hybrid}}(K, t) - G_{\text{hybrid}}(K, t_{\text{prev}})}{\Delta t_{\text{act}} / 60.0}$$
   - 结构位（`call_wall`、`put_wall`、`king_strike`、`gamma_flip`）沿用与 `gex.py` 完全一致的防塌缩提取规则（Call Wall：$K \ge S, G > 0$ 最大值；Put Wall：优先 $K \le S, G < 0$ 绝对值最大，其次正值最大；King：$\arg\max_K |G|$；Gamma Flip：离 $S$ 最近的线性插值过零点）。
   - 衍生地形形变标签：
     - `call_wall_dg_dt_60s`、`put_wall_dg_dt_60s`、`total_gex_dg_dt_60s`、`total_gex_dg_dt_300s`；
     - `wall_erosion_flags`：当当前 Call Wall 在 60s 内正 Gamma 衰减速率超过其自身强度的 `15%/min`（或由正转负）时标记 `"call_wall_eroding"`；当 Put Wall 负 Gamma 急剧加深或正支撑衰减超 `15%/min` 时标记 `"put_wall_eroding"`；反之标记 `"call_wall_reinforcing"` / `"put_wall_reinforcing"`。

---

### 5.3 模块 B：Model-Free 前瞻概率锥（`core/options_math/rnd_cone.py`）

#### 5.3.1 输入与 OTM 复合价格曲线构建
给定 0DTE `ChainGeneration`（每 60s 一次）、剩余时间 `seconds_to_close`（ACT/365 $\tau$）与 `estimate_forward_and_atm_iv(chain, tau)` 得到的 `(forward, atm_iv, synced)`：

1. **前置回退门控（Fallback Guard）**：
   - 若 `not synced`、`seconds_to_close < 300.0`（尾盘最后 5 分钟），或有效 OTM 行权价少于 `10` 个，或 $F$ 两侧各不足 `3` 个有效行权价：
   - 直接切换 `method = "bsm_fallback"`，使用精确 ACT/365 对数正态分布（$S_T = F \exp(-\tfrac{1}{2}\sigma^2\tau + \sigma\sqrt{\tau} Z)$，$Z \sim \mathcal{N}(0,1)$）生成对应的 `p05/p16/p25/p50/p75/p84/p95` 与 `mode = F \exp(-\tfrac{3}{2}\sigma^2\tau)`，绝不返回空壳或报错。
2. **液体盘口过滤与 OTM 拼接**：
   - 合约有效条件：`bid_usd is not None and ask_usd is not None and bid_usd >= 0.0 and ask_usd >= bid_usd`；对主工作区要求 `ask_usd > 0.0`、`mid = 0.5*(bid + ask) >= 0.05`（允许深度虚值 `bid == 0, ask <= 0.25` 记作半价尾点但降低权重或仅在严格 `bid > 0` 节点构成主支撑），相对价差 `(ask - bid) <= max(25.0, 0.35 * mid + 0.50)`。
   - **Call 等价价格转换（0DTE 下 $e^{-r\tau} \approx 1$）**：
     - $K > F + 5.0$：直接取 OTM Call 中间价 $C(K) = C_{\text{mid}}(K)$；
     - $K < F - 5.0$：取 OTM Put 中间价经 Put-Call Parity 转换 $C(K) = P_{\text{mid}}(K) + (F - K)$；
     - $|K - F| \le 5.0$（ATM 缝合区）：若同一行权价同时有有效 Call 和 Put，按各自买卖价差倒数加权融合 $C_{\text{mid}}(K)$ 与 $P_{\text{mid}}(K) + (F - K)$，消除左右拼接跳变。

#### 5.3.2 无套利加权 PAVA 保凸投影 + 保正核平滑
设按行权价严格升序排列的节点为 $K_0 < K_1 < \dots < K_{m-1}$，间隔 $h_i = K_{i+1} - K_i > 0$（SPX 典型值为 `5.0`）：

1. **离散一阶斜率**：
   $$s_i = \frac{C(K_{i+1}) - C(K_i)}{h_i}, \quad i = 0, \dots, m - 2$$
2. **精确 $O(m)$ 加权 PAVA（Pool Adjacent Violators Algorithm）**：
   - 数学定理：离散 Call 价格曲线无垂直价差套利且无蝶式套利 $\iff$ 斜率满足 $-1 \le s_0^* \le s_1^* \le \dots \le s_{m-2}^* \le 0$。
   - 以区间宽度 $h_i$ 为权重运行标准单调递增 PAVA（栈式合并相邻违背块，块均值 $\bar{s} = \frac{\sum h_k s_k}{\sum h_k}$），再对每个块结果截断到 $[-1.0, 0.0]$。
   - **零调参、零迭代失败、纯 Python 耗时 `< 0.1 ms`**。
3. **离散概率质量提取（Breeden-Litzenberger）**：
   - 对内部节点 $j = 1, \dots, m - 2$，节点 $K_j$ 处的风险中性概率质量为：
     $$p_j = s_j^* - s_{j-1}^* \ge 0$$
   - 区间总内部质量 $M_{\text{in}} = \sum_{j=1}^{m-2} p_j = s_{m-2}^* - s_0^* \in [0, 1]$；
   - 左尾未覆盖质量 $m_L = 1.0 + s_0^* \ge 0$，右尾未覆盖质量 $m_R = -s_{m-2}^* \ge 0$（恒满足 $m_L + M_{\text{in}} + m_R = 1.0$）。
   - 若 $M_{\text{in}} < 0.50$（链条覆盖严重残缺），退回 `method = "bsm_fallback"`。
4. **温和保正高斯核平滑（消除 5 点网格量化锯齿）**：
   - 将 $\{p_j\}$ 转为节点密度 $f_j = p_j / \bar{h}_j$（其中局部槽宽 $\bar{h}_j = \tfrac{1}{2}(h_{j-1} + h_j)$），在行权价坐标上做窄带宽高斯核平滑（带宽 $\sigma_K = 0.75 \cdot \Delta K_{\text{med}}$，窗口半径 $\pm 3\sigma_K$，边界重归一化以严格守恒总质量 $M_{\text{in}}$）。
   - 因为高斯核权重严格 $> 0$，平滑后依然**数学保证 $\tilde{p}_j \ge 0$ 且保留间隔 $\ge 15$ 点的双峰结构**。
5. **尾翼收口与连续分位数反解**：
   - 若 $m_L > 0$（或 $m_R > 0$），在 $K_0$ 左侧（$K_{m-1}$ 右侧）附加一个单步对称尾槽（宽度 $\Delta K_{\text{tail}} = \max(\Delta K_{\text{med}}, 0.5\,\sigma_{\text{atm}} F\sqrt{\tau})$）承载剩余质量 $m_L, m_R$，使全轴累计概率函数 $F_Q(K)$ 从 `0.0` 严格单调上升到 `1.0`。
   - 对目标分位 $q \in \{0.05, 0.16, 0.25, 0.50, 0.75, 0.84, 0.95\}$，在分段线性 CDF 节点上做精确线性插值（并断言严格满足 `p05 <= p16 <= p25 <= p50 <= p75 <= p84 <= p95`）。
6. **众数（Pinning 峰）、双峰与矩特征**：
   - **主众数 `mode_strike`**：取密度峰值节点 $j^*$，并对其相邻三点 $(K_{j^*-1}, f_{j^*-1}), (K_{j^*}, f_{j^*}), (K_{j^*+1}, f_{j^*+1})$ 做抛物线顶点精修（限幅在 $[K_{j^*-1}, K_{j^*+1}]$ 内）给出连续众数价位，同时记录最近整档 `mode_strike_grid = K_{j^*}`。
   - **双峰检测 `secondary_mode_strike`**：扫描其余局部极大值点 $j'$，若距主众数 $|K_{j'} - K_{j^*}| \ge 15.0$ 点、两者之间存在显著波谷（谷底密度 $\le 0.75 \min(f_{j^*}, f_{j'})$）且次峰高度 $f_{j'} \ge 0.45 f_{j^*}$，则记录次众数并置 `is_bimodal = True`。
   - **分布矩与偏斜度**：直接对归一化离散分布计算 `rnd_mean`, `rnd_std`, `rnd_skew`, `rnd_excess_kurtosis`；定义盘面最直观的点数不对称指标：
     - `left_wing_1s = p50 - p16`，`right_wing_1s = p84 - p50`；
     - `tail_asymmetry_pts = left_wing_1s - right_wing_1s`（正值表示下方左肥尾大于上方右翼）。
   - **时序管理**：`RndConeTracker` 按分钟桶（`(int(ts)//60)*60`）存储每分钟最新一帧摘要，供 `get_series()` 输出与 `ExpectedMoveTracker` 同构的升序分钟序列，同时保留最新帧的完整 `density_curve`（行权价 + PDF + CDF）供快照与诊断报告渲染。

---

### 5.4 模块 C：空间势能场统一骨架（`core/options_math/spatial_field.py`）

`SpatialFieldEngine` 作为 Layer-1 顶层组合器（内部组合 `HybridGexEngine` + `RndConeTracker`），面向 `CoreEngine` 与未来 M2/M3/买点锁定器暴露统一、稳定的事件输入与快照契约：

- **输入方法**：
  - `on_index_tick(ticker, ts_utc, spot)`（O(1) 更新最新现货与时钟）
  - `on_flow(record)`（O(1) 透传 `HybridGexEngine`）
  - `on_chain(chain, tau_years, seconds_to_close, forward, atm_iv, synced)`（更新 `RndConeTracker` + `HybridGexEngine` 的 ATM IV 缓存）
  - `on_dealer_gex(snap)` / `on_dealer_heatmap(snap)`（Pro 锚点）
  - `on_dealer_gex_live(snap)` / `on_dealer_heatmap_live_gex(snap)`（Pro+ 锚点）
  - `on_capabilities(caps_dict)`（记录 Relay `/capabilities` Pro+ 通道状态，辅助 `auto` 轨道判定与状态透出）
- **核心合成输出 `snapshot(ticker, *, darkpool_levels=None) -> dict[str, Any]`**（版本号 `schema_version = "spatial_field.v1"`）：
  ```json
  {
    "schema_version": "spatial_field.v1",
    "ticker": "SPX",
    "as_of_utc": "2026-12-07T15:30:00Z",
    "spot_usd": 7275.5,
    "track_mode": "auto",
    "active_track": "pro",
    "capabilities": { "dealer_gex_live": "unknown", "dealer_heatmap_live_gex": "unknown" },
    "hybrid_gex": {
      "as_of_utc": "...",
      "surface_anchor_as_of_utc": "...",
      "orb_anchor_as_of_utc": "...",
      "anchor_source": "pro_heatmap",
      "orb_source": "pro_gex",
      "total_gex_usd": 435588881.0,
      "orb_total_gex_usd": -73719245.0,
      "call_wall": 7310.0,
      "put_wall": 7250.0,
      "king_strike": 7300.0,
      "gamma_flip": 7270.4,
      "walls_repaired": false,
      "surface_call_wall": 7310.0,
      "surface_put_wall": 7250.0,
      "surface_gamma_flip": 7270.4,
      "regime": "positive_gamma",
      "orb_regime": "negative_gamma",
      "model_divergence": true,
      "hybrid_profile": { "7250.0": -120000000.0, "7300.0": 185000000.0 },
      "anchor_profile": { "7250.0": -135000000.0, "7300.0": 189000000.0 },
      "flow_delta_profile": { "7300.0": -4200000.0 },
      "dg_dt_60s": { "7300.0": -3500000.0 },
      "dg_dt_300s": { "7300.0": -1800000.0 },
      "total_gex_dg_dt_60s": -5200000.0,
      "total_gex_dg_dt_300s": -2100000.0,
      "orb_total_gex_dg_dt_60s": -1200000.0,
      "orb_total_gex_dg_dt_300s": -900000.0,
      "wall_erosion_flags": []
    },
    "rnd_cone": {
      "latest": {
        "as_of_utc": "...",
        "method": "pava_bl",
        "forward_usd": 7275.8,
        "atm_iv": 0.184,
        "interior_mass": 0.962,
        "p05": 7215.2, "p16": 7244.6, "p25": 7256.1,
        "p50": 7277.3,
        "p75": 7295.4, "p84": 7303.8, "p95": 7324.5,
        "mode_strike": 7298.4,
        "mode_strike_grid": 7300.0,
        "is_bimodal": false,
        "secondary_mode_strike": null,
        "rnd_mean": 7274.1, "rnd_std": 30.2,
        "rnd_skew": -0.48, "rnd_excess_kurtosis": 0.85,
        "left_wing_1s": 32.7, "right_wing_1s": 26.5,
        "tail_asymmetry_pts": 6.2,
        "density_curve": [ { "strike": 7200.0, "pdf": 0.0012, "cdf": 0.031 } ]
      },
      "series": [ { "time": 1796657400, "spot": 7275.5, "p05": 7215.2, "p16": 7244.6, "p50": 7277.3, "p84": 7303.8, "p95": 7324.5, "mode_strike": 7298.4, "method": "pava_bl" } ]
    },
    "synthesis": {
      "spot_rnd_percentile": 0.47,
      "pinning_alignment_pts": 1.6,
      "pinning_resonance": "strong",
      "dist_to_call_wall_pts": 34.5,
      "dist_to_put_wall_pts": 25.5,
      "dist_to_flip_pts": 5.1,
      "asymmetry_ratio": 1.23,
      "nearest_darkpool_usd": 7268.0,
      "potential_regime": "pinned_positive"
    }
  }
  ```
- **`potential_regime` 规则（确定性、无黑盒）**：
  1. 若 `rnd.is_bimodal` $\Rightarrow$ `"event_bimodal"`；
  2. 若 `hybrid_gex.regime == "negative_gamma"`（即 `spot < gamma_flip` 或 `total_gex_usd < 0` 且处于负区）$\Rightarrow$ `"trending_negative"`；
  3. 若任一墙体触发 `"call_wall_eroding"` / `"put_wall_eroding"` 且现价距该墙 $\le 15$ 点 $\Rightarrow$ `"wall_contested"`；
  4. 若 `hybrid_gex.regime == "positive_gamma"` 且 `pinning_resonance == "strong"`（`|mode - king| <= 5` 点且现价在 `put_wall..call_wall` 之间）$\Rightarrow$ `"pinned_positive"`；
  5. 否则 $\Rightarrow$ `"neutral"`。

---

### 5.5 `CoreEngine` 与双轨 Feeds 接入设计

1. **`CoreEngine`（`core/engine/runtime.py`）**：
   - 新增两个向后兼容可选构造参数（Our Call，确保 108 个既有测试与现网 `web/server.py` 4Hz 推送体积 100% 零改动）：
     - `spatial_track_mode: str = "auto"`
     - `enable_spatial_field_overlay: bool = False`
   - 无论 `enable_spatial_field_overlay` 为何值，均实例化 `self.spatial_field = SpatialFieldEngine(track_mode=spatial_track_mode)` 并实时维护状态，同时提供线程安全读取接口 `engine.get_spatial_field(ticker="SPX") -> dict[str, Any]`（自动注入 `darkpool` 已映射水位以填充 `nearest_darkpool_usd`，严守 Layer-1 零互引）。
   - 仅当 `enable_spatial_field_overlay=True` 时，将 `_SpatialFieldPlugin(self.spatial_field)`（`plugin_id = "spatial_field"`）注册进 `PluginRegistry` 暴露到 `get_state()["overlays"]["spatial_field"]`；默认 `False` 时 `CoreEngine().get_state()["overlays"]` 严格保持既有 6 个 M1 键不变，既满足 `test_indicator_plugin_registry_and_engine_namespaces` 的精确键集断言，又避免现网 M1 浏览器在接入前端图层前白白承担额外 JSON 序列化与 4Hz 带宽开销。
   - `_on_event_unlocked()` 新增 Pro+ 频道路由：
     - `"dealer_gex_live"`：复用 `DealerGexSnapshot` 解析逻辑，送入 `self.spatial_field.on_dealer_gex_live(snap)`（**绝不污染 M1 `self.gex`**）；
     - `"dealer_heatmap_live_gex"`：解析二维矩阵 `expirations[]` + `strikes_usd[][]` + `net_usd[][]`（兼容扁平 `cells[]`）构造 `DealerHeatmapSnapshot`，送入 `self.spatial_field.on_dealer_heatmap_live_gex(snap)`；
     - `"dealer_heatmap_live_vex"`：v1 静默接纳不报错（预留给 v2 Vanna 曲面）；
     - `"capabilities"`（内部或控制面快照）：送入 `self.spatial_field.on_capabilities(data)`。
   - 既有事件（`index_price`、`flow`、`chain_snapshot`/`chain_greeks`、`dealer_gex`、`dealer_heatmap`）在完成 M1 原有处理后，旁路同步送入 `self.spatial_field`；在 `_handle_chain()` 中复用已计算的 `(forward, atm_iv, synced)`，零重复 BSM 求解！
   - `hydrate_from_bootstrap()` 中同步用 bootstrap 里的 `latest_chain_snapshot`、`latest_heatmap`、`dealer_gex_history` 预热 `self.spatial_field`。

2. **`ParquetReplayFeed`（`core/engine/feeds.py`）**：
   - 新增可选参数 `include_pro_plus: bool = True`（向后兼容）。
   - `load()` 中增加发现可选表 `rest_dealer_gex_live` 与 `rest_dealer_heatmap_live_gex`（不存在时返回 `None`，完全静默跳过）。
   - `_load_rest_events()` 中按严格事件优先级合并到统一按时间戳排序的 REST 事件流（`dealer_heatmap_live_gex` 优先级 `10`，`dealer_gex_live` 优先级 `11`，保证同秒先加载主曲面再加载 Orb 权威快照，便于防塌缩修复）。
   - **零破坏 M1 回放性能**：Pro+ 帧每分钟至多 1–2 条，内存与 CPU 开销可忽略。

3. **`RelayLiveFeed`（`core/engine/feeds.py`）**：
   - 连接握手阶段除 `/bootstrap/{ticker}` 外，best-effort 并发请求 `GET /capabilities`（若旧版 Relay 返回 404 或超时则静默跳过）并注入 `EventEnvelope(seq=0, channel="capabilities", ...)`；
   - 若通过 `/bootstrap/{ticker}` 热启动成功，额外 best-effort 拉取 `GET /snapshots` 中频道为 `dealer_gex_live` / `dealer_heatmap_live_gex` 的最新 1 帧补热 `spatial_field`（因为 v0.6 刻意不把全矩阵塞入 `<2MB` BootstrapCache）。

---

### 5.6 离线交互式诊断报告生成器（`tools/build_spatial_report.py`）

- **命令行接口**：
  ```bash
  .venv/bin/python tools/build_spatial_report.py --date 2026-12-07 [--ticker SPX] [--track-mode auto] [--out data_lake/spatial_field_report_2026-12-07.html]
  ```
- **核心流程**：
  1. 用单连接 DuckDB 启动 `ParquetReplayFeed` + `CoreEngine(spatial_track_mode=...)` 顺序因果回放整日（默认跳过盘前、精确采集美东 RTH `09:30..16:00` 逐分钟快照，共约 390 个时间片）。
  2. 读取当日实际 16:00 ET 收盘价（优先 `rest_bars_1m` 15:59 bar close，其次最后一条 RTH `ws_index_price`），若存在 `rest_dealer_gex_history_1m` 则同步加载官方 1m 真值序列用于逐分钟对照评测。
  3. 计算盘后定量体检指标：
     - **RND 锥校准度**：全天各分钟中，实际 16:00 收盘价落在 `[p16, p84]` 与 `[p05, p95]` 区间的时间占比（vs 现网对称 `±1σ` 锥命中率对比）；平均区间宽度；`pava_bl` 有效帧占比；最小非负检查（必须严格 `0` 负概率帧）。
     - **Pinning 误差**：14:00–15:45 ET 尾盘段 `mode_strike` 与 `king_strike` 对实际收盘价的平均绝对偏差（MAE）。
     - **Hybrid GEX 同量纲质量评测（严格分口径，绝不跨量纲算 RMSE）**：
       - **主曲面通道（per-1%-move，`$10^9$` 量纲）**：对比锚点间隔末段 `hybrid_profile` 预测的曲面总 GEX 与显著行权价曲线，相对**下一帧官方 `dealer_heatmap` / `dealer_heatmap_live_gex` 0DTE 切片**的 RMSE 与方向提前命中率（相对“静态锚点不动”基线的误差改善百分比）；
       - **Orb 权威通道（`$10^7$` 量纲与结构位）**：对比 `call_wall / put_wall / king_strike / gamma_flip` 及 `orb_total_gex_usd` 相对下一帧 `rest_dealer_gex` / `rest_dealer_gex_live`（以及当存在 `rest_dealer_gex_history_1m` 归档时相对 1m 官方扁平真值 `summary.*`）的偏差，并统计 `model_divergence` 发生占比；同时输出单日回放耗时。
  4. 输出单文件零外链暗黑主题 HTML（内联 JS + SVG/Canvas，与 `dev_map.html` 同样双击或浏览器直开）：
     - **顶部体检 KPI 栏**：日期、运行轨道、有效 RND 帧率、非对称锥 vs 对称锥收盘命中率、Pinning MAE、回放耗时；
     - **主图区**：SPX 1m 价格走势 + Model-Free `P05/P16/P50/P84/P95` 与 Mode 轨迹 + 可勾选叠加现网对称 `±1σ` 锥；
     - **时间轴拖拽切片区（`09:30 -> 16:00 ET` 滑块 + 播放/步进按钮）**：
       - 左图：当前分钟 **RND 概率密度曲线 $f_Q(S_T)$**（高亮 `P16–P84` 阴影、Spot 竖线、Mode 标记、实际 16:00 收盘虚线、双峰提示）；
       - 右图：当前分钟 **Hybrid Live GEX vs 官方锚点 GEX 水平条形图** + **$\partial_t G$（60s）形变速率叠加** + Wall/King/Flip 标线；
       - 下方联动摘要卡：`potential_regime`、`spot_rnd_percentile`、`pinning_resonance`、`tail_asymmetry_pts`、`wall_erosion_flags`。

---

## 6. 留给实施者的工程细节（Left to the Builder）

- `HybridGexEngine` 内部 15s 流量桶与历史快照缓存的数据结构实现（如 `deque` 裁剪策略与内存上界）。
- `RndConeTracker` 中 `density_curve` 序列化点数（如按原始有效行权价输出，约 60–100 点，每帧 `< 4 KB`）与 HTML 报告内联 JSON 压缩（数值保留合理小数位控制单报告文件 `< 2 MB`）。
- 报告 HTML 的 SVG/Canvas 视觉样式细节（沿用项目暗黑作战室色系：深灰底、青色/琥珀色锥体、红绿 GEX 柱）。

---

## 7. 验证与验收标准

1. **零回归**：原有 108 个测试（`tests/collector/`、`tests/core/`、`tests/web/`）100% 全绿；AST 零互引守卫测试持续通过。
2. **数学与边界单测（新增 `tests/core/test_spatial_field.py`）**：
   - **PAVA 保凸与无负概率**：构造带 Bid-Ask 锯齿与人工蝶式套利违背的期权链，验证输出全节点 `pdf >= 0`、CDF 单调、`p05 <= p16 <= p25 <= p50 <= p75 <= p84 <= p95`、双峰合成分布准确检出 `is_bimodal=True` 与 `secondary_mode_strike`、$\tau < 5\text{ min}$ 正确回退 `bsm_fallback`。
   - **Hybrid Live GEX 物理与性能验证**：验证客户主买 Call/Put 均使做市商 Gamma 下降（$-s_{\text{aggr}}$）、主卖上升；验证锚点刷新后旧流量不重复叠加；验证 Heatmap 主曲面（`$10^9$`）与 Orb 权威轨（`$10^7$`）严格量纲隔离（Orb 更新绝不把 Heatmap 曲面打穿或制造虚假 Flip），并准确输出 `model_divergence`；验证 `pro_only` / `pro_plus_only` / `auto` 三态降级与切换；验证 $\tau \to 0$ 存量重估比值受 `[0.25, 3.0]` 护栏保护不爆炸。
   - **插件与向后兼容验证**：验证默认 `CoreEngine()` 严格保持原有 6 个 `overlays` 键且 `engine.get_spatial_field("SPX")` 完整可读，而 `CoreEngine(enable_spatial_field_overlay=True)` 在 `overlays["spatial_field"]` 正确注册并输出 `schema_version="spatial_field.v1"`。
   - **双轨 Feed & 实盘归档集成测试**：用真实归档 `data_lake/archive/`（`2026-12-07` SPX 全日回放）验证 387 帧链条零报错、零负概率、全天回放耗时合理；并运行 `tools/build_spatial_report.py --date 2026-12-07` 验证生成有效非空 HTML 报告。
3. **文档与作战图同步**：最终合并前沉淀精简 ADR（`docs/decisions/005-spatial-potential-field-v1.md`），更新 `ROADMAP.md` 并运行 `.venv/bin/python tools/build_dev_map.py`。
