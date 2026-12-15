# 希腊字母连续曲面与动态风控引擎架构设计（`greek_surface.v2.1`）

- **日期**: 2026-12-15
- **状态**: 待终审确认（v2.1 Builder-Reviewed）
- **目标模块**:
  - `collector/`（`ProPlusPoller` 现价位移/尾盘自适应提速 + 非 0DTE 热图跳过门控 + 默认停采冗余 VEX）
  - `core/greek_surface/`（新增零耦合独立 Layer-1 子包，内含 6 个纯函数/小状态子模块，网格参数按现价比例自适应，一期实盘默认对 `SPX` 启用）
  - `core/engine/`（Layer-0 契约 + `RelayLiveFeed` 零配额局域网 `/today` 早盘热图追平 + 按需接线 `include_greek_surface`）
  - `web/`（4 个独立前端可视化模块：Gamma Surface 热图底座、动态 Vanna Flip 参考线、尾盘 CEX 叠加、调仓合力与风控 HUD）

---

## 1. 意图与目标（Intent & Why）

在严守夜航社（Nightwatch）**月配额 `100,000 units` 硬边界**与**跨平台纯标准库架构铁律**的前提下，把原始规格书（v2.0）落地为一套**完全模块化、低滞后、数学闭环验证通过**的实盘监控系统：

1. **高保真、低滞后的连续 Gamma Surface（图 1 效果）**：通过“巡航 5m + 现价位移 $\ge 8$ 点 / 尾盘 60m 自适应提速至 2m/3m（带每日加速次数硬护栏）+ 5m 间隔内秒级 `ws_flow` 0DTE 成交流增量更新”，确保行权价敞口快速变化时不滞后，并以质量守恒核平滑渲染电光蓝/熔岩金连续热图底座。
2. **零额外配额、严格闭环的动态 Vanna Flip 点位追踪**：不拉取、不存储、不绘制昂贵且易混色的二维 VEX 热图；基于连续 5 个实盘交易日（`2026-12-08` 至 `2026-12-14`，154 组配对帧）验证通过的精确 Black-76 比例常数 $\kappa \equiv 1.000$（$R^2 = 0.988 \sim 0.998$），直接从 GEX 底仓与 `chain_snapshot` 分 Strike $\sigma_K$ 反演净头寸 $N_K$，在标的价格情景剖面 $P_{\text{VEX}}(y)$ 上求根并追踪不随现价退化漂移的 **Vanna Flip** 参考线。
3. **尾盘 CEX 推导、做市商调仓合力引擎与防抖风控闭环**：完整实现逐离散 Strike 的 $-\text{CEX}_{\Delta t}$ 对冲流向估算、“现价—波动率—时间”三项分拆的 `NetHedgeFlow` 调仓合力条、0DTE 尾盘 60 分钟主 Gamma 峰移箱/衰减监测、Vanna Flip 20–30s 防抖穿越 + IV 门控分级报警（常规穿越 vs 脆断预警），以及基于 `source_at` 的 2 倍间隔超时置灰鲜度监控。
4. **极致模块化（Plug-and-Play）**：每个子功能（底仓反演、Gamma 曲面、Vanna Flip、CEX、合力、门控报警、前端各图层）均为独立文件与纯数据契约交互，可单独跑单元测试、单独开关；关闭态下零计算、零额外 WS 带宽、零回归风险。

### 非目标（Non-Goals）与反目标（Anti-Goals）
- **非目标**：
  - 一期不构建完整三阶导数（Zomma / Vomma / Color）二维曲面热图（高阶交叉效应由 Black-76 全量重估残差项、IV 门控与 0DTE 尾盘移箱监测吸收）；
  - 不绘制二维 VEX 热图底座（仅计算并渲染动态 Vanna Flip 参考线及 Vanna 合力分项）；
  - 一期不接入外部期货或现货 Level-2 订单流（在 Layer-0 契约中预留 `SpotMicrostructureReading | None = None` 扩展槽位供二期交叉验证）。
- **反目标**：
  - 严禁固定 1 分钟高频轮询 `heatmap/live`（单标双指标耗 `245,700 units/月`，击穿月配额 2.5 倍）；
  - 严禁把 `0DTE` 与 `次到期（1DTE / Next Expiry）` 直接相加混表存储或混叠渲染；
  - 严禁把按行权价平滑后的“局部 VEX 密度零点”当作 Vanna Flip（实测会退化贴着现价 $S$ 跑导致持续误报）；
  - 严禁 `core/greek_surface/` import 任何兄弟 Layer-1 模块（`market_bars` / `options_math` / `flow_pulse` / `darkpool` / `ict`）或引入 `numpy`/`scipy`（保障 Dell 8G 原生 `.venv` 与 AST 零互引守卫 100% 通过）；
  - 严禁在每次 4Hz WS 推送中重复序列化整天 390×200 二维浮点矩阵（避免吃满局域网带宽与浏览器 GC 卡顿）。

---

## 2. 夜航社数据边界约束与实证标定结论

1. **单位与符号实证锁定（$\kappa = 1.0$）**：
   - 夜航社 `/v1/derived/heatmap/{ticker}/live` 返回每个到期日 `expirations[i]` 的非空升序行权价 `strikes_usd[i]`（SPX 实测间距 `5/10/25/50/75/100/200` 混合，约 280+ 个 Strike）与 `net_usd[i]`。
   - 经 5 日 154 帧实盘交叉回归核验：
     - `metric=gex` 单位严格为 $\text{GEX}_{K, 1\%} = N_K \cdot 100 \cdot \Gamma_K F \cdot (0.01 F) = N_K \Gamma_K F^2$（现价变动 1% 时做市商净美元 Delta 变化量，正值为 Long Gamma）；
     - `metric=vex` 单位严格为 $\text{VEX}_{K, 1\text{pt}} = N_K \cdot 100 \cdot \text{Vanna}_K F \cdot 0.01 = N_K \text{Vanna}_K F$（隐含波动率变动 +1 个百分点即 $\Delta\sigma = +0.01$ 时做市商净美元 Delta 变化量）；
     - 两者满足无自由参数 Black-76 恒等式：$\text{VEX}_K = \text{GEX}_K \cdot \frac{\ln(K/F) + 0.5 \sigma_K^2 \tau}{\sigma_K}$，跨日固定 $\kappa=1.0$ 中位 $R^2 \in [0.988, 0.998]$。
   - 做市商维持 Delta 中性的预期被动对冲流向符号统一为：$-\Delta\text{Delta}_{\text{Dealer}}$（正值 = 被迫买入标的，负值 = 被迫卖出标的）。
2. **到期日口径与尾盘提前消失边界**：
   - **0DTE 槽（`slot="0dte"`）**：严格匹配 `expiration == session_date_et`；若收盘前上游提前移除当日到期行（实测 `2026-12-14 15:59:55 ET` 帧已无当日行），显式进入 `0dte_source_dropped` 状态并冻结最后有效底仓，**严禁静默偷换为次日到期行**（修正现有单槽逻辑的潜在混淆）。
   - **次到期槽（`slot="next"`，对应规格书 1DTE）**：匹配严格大于 `session_date_et` 的首个到期日 `min(exp > session_date_et)`（兼容周五看下周一 3 日历日的情况，UI 动态显示具体到期日标签如 `1DTE (12-16)`）。
3. **时间与波动率数据源**：
   - 时间参数 $\tau, \Delta t$ 统一采用 **ACT/365 日历年**（`365 * 86400 = 31,536,000` 秒，`525,600` 分钟），与仓库既有 BSM 及夜航社 `implied_vol_pct` 年化分母一致；`0dte` 到期时刻为当日 `16:00:00 ET`，`next` 到期时刻为对应到期日 `16:00:00 ET`（注：月度第三个周五 AM 结算日在 UI 提示 AM/PM 混合结构）。
   - 远期价 $F$ 与分 Strike 隐含波动率 $\sigma_K(\text{slot}, K)$ 由已在跑的 0DTE `chain_snapshot`（默认 180s，`5 units/次`）与 `ws_index_price`（秒级现价 $S$）驱动，**零新增 `1DTE` 期权链轮询（+0 配额）**：
     - `slot="0dte"`：平价反推 $F = S + \text{median}(K + C_{\text{mid}} - P_{\text{mid}} - S)_{|\Delta K|\le 0.0035 S}$（`basis = F - S` 随秒级现价 $S$ 实时平移 $F(t) = S(t) + \text{basis}$；缺省回退 $F=S$）；行权价波动率采用**固定 Sticky-Strike 偏斜残差 + ATM 平移**：$\sigma_K(t) = \text{clamp}(\sigma_{\text{ATM}}(t) + (\sigma_{K,\text{snap}} - \sigma_{\text{ATM},\text{snap}}),\; 0.03,\; 3.0)$。
     - `slot="next"`（次到期）：**Gamma Surface 热图底座直接使用 `heatmap/live` 自带的真实 `next` 到期日全量 GEX 数据精确渲染**；反演 $N_K$ 计算 `Vanna Flip / CEX / 合力` 时，若无独立 `next` 期权链快照（实盘省配额模式及历史归档回放），统一按相对行权价 $m=(K-S)/S$ 复用 0DTE 的偏斜波动率曲线作为代理，并在 HUD 显式标注 `iv_source="0dte_skew_proxy"`（避免污染现有 `CoreEngine` 仅接收 0DTE 链的 `ExpectedMoveTracker` 与 `RndConeTracker`）。
   - **标的覆盖与相对比例网格（工程定夺）**：内部所有空间常数均按参考现价比例参数化（如网格步长 $\Delta y = \text{round\_step}(0.00035 \cdot S_{\text{ref}})$，在 SPX ~7000 点自动对齐为 `2.5` 点，在 `$200~$400` 标的上自动对齐为 `0.10/0.25` 美元；噪点根窗口为 $\pm 0.0022 \cdot S_t$）；**一期实盘与前端开关默认仅对 `SPX` 启用**（切换到非 `SPX` 标的时图层自动休眠隐藏，与 `strike_ladder` 保持一致；未来打开个股期权链与欧/美式校准后即可零重构扩展至 `TSLA`/`SPY`/`QQQ`）。

---

## 3. 方案对比与选型（Approaches）

| 方案 | 采集与计算策略 | 月配额影响 | 优缺点权衡 | 结论 |
| :--- | :--- | :--- | :--- | :--- |
| **方案 A（已选定）** | **自适应事件触发 GEX 轮询 + 停采 VEX + 秒级 `ws_flow` 增量重估**：平时 5m 巡航，SPX 现价位移 $\ge 8$ 点 / 尾盘 60m 自动切 2m/3m（带每日 15 次加速封顶护栏）+ 修复 TSLA 非 0DTE 日跳过；VEX 热图默认停采，由 $\kappa=1.0$ 情景剖面求动态 Vanna Flip | **约 ~28k units/月**（封顶可控，比盲跑双标双指标更稳，守住 `15,000` 预留熔断线） | 变盘与尾盘关键时刻达到 120s 官方全矩阵刷新，5m 内有秒级 `ws_flow` 填补空白；不引入易在早盘误耗尽额度的 `ws_flow` 采集触发器；砍掉冗余 VEX 采集 | **采用** |
| **方案 B** | 固定 15m `heatmap/live(gex)` + 5m `1u` Top-20 `snapshot` 局部覆写 | +0 units/月（甚至可省 ~10k） | 最省配额，实测中位 $R^2 \approx 0.96$，但非 Top-20 的次级行权价条带仍有 15m 刷新间隔 | 作为 `tier_unavailable` / `paused_quota` 时的**自动降级后备** |
| **方案 C** | 全天固定 1m–2m 轮询 `heatmap/live(gex + vex)` | 122k–245k units/月 | 实现简单，但半个月内耗尽全账号 100k 月配额导致主链停摆 | **放弃** |

---

## 4. 模块化架构与核心算法规范

```text
[Dell collector]
  ├── ProPlusPoller (自适应 5m -> 2m/3m 提速 | 非 0DTE 日跳过 | VEX 默认关闭) ──► ThinRelayHub
  ├── IntradayPoller (5m 1u Top-20 fallback + 180s chain_snapshot IV/Parity) ──► ThinRelayHub
  └── DualWsRecorder (秒级 ws_index_price S + 秒级 ws_flow 0DTE 成交流)       ──► ThinRelayHub
                                                                                      │
                                                                                      ▼
[Mac core/engine (Layer-2 编排注入 F, σ_ATM, σ_K, flow_delta, capabilities)]
  │
  ▼  (仅通过 Layer-0 frozen dataclasses 通信，兄弟模块零互引)
[Mac core/greek_surface/ (独立 Layer-1 子包)]
  ├── black76.py        : 纯 stdlib ACT/365 Black-76 (Δ, Γ, Vanna, Charm)
  ├── positions.py      : 0DTE / Next 双槽隔离反演 N_K + Top-20 降级补丁
  ├── gamma_surface.py  : 动态 m=(K-S)/S 质量守恒高斯核平滑 + 390 列增量环形矩阵 + live 预览列
  ├── vanna_flip.py     : Black-76 情景剖面 P_VEX(y) 一维求根 + 噪声门限 + 5 列滚动中位数轨迹
  ├── charm_and_flow.py : 离散 Strike 全量重估 -CEX_Δt + NetHedgeFlow (Gamma/Vanna/Charm/残差)
  └── guards.py         : 20-30s 防抖穿越 + IV 门控分级报警 | 0DTE 尾盘移箱监测 | source_at 鲜度守卫
  │
  ▼  (HTTP 拉取完整 390 列底座；4Hz WS 仅推新增冻结列 + 实时列 + Flip/CEX/HUD 轻量增量)
[Mac web/static/js/ (接入 LayerRegistry，4 个独立可开关前端模块)]
  ├── primitives/gamma_surface.js   (Layer 1: 电光蓝/熔岩金连续热图 + 0DTE/次到期切换 + 过期置灰)
  ├── primitives/vanna_flip_line.js (Layer 2: 常驻高亮 Vanna Flip 轨迹线 + 穿越/脆断标记)
  ├── primitives/cex_overlay.js     (Layer 3: 尾盘 -CEX_Δt 方向压力条 + "估算值"强制标识)
  └── components/hedging_hud.js     (Layer 4: 调仓合力分拆条 + 尾盘移箱状态灯 + source_at 鲜度角标)
```

### 4.1 采集层模块（`collector/` 自适应节奏与配额护栏）
在完全兼容现有 `.env` 的基础上，对 `CollectorConfig` 与 `ProPlusPoller` 做如下模块化增强：
1. **非 0DTE 日全通道智能门控**：在 `poll_heatmap_live_once` 中对非 `SPX` 标的（如 `TSLA`）：首轮先调用 `1 unit` 的 `expiry_breakdown`（或首帧缓存）确认当日是否存在 `0DTE`；若 `is_0dte_eligible_today == False`，当天跳过该标的的所有 `heatmap_live` 请求（发出 0 次 15u 无效调用）。
2. **VEX 轮询独立开关**：新增 `PRO_PLUS_HEATMAP_VEX_ENABLED`（默认 `false`，需要采集研究样本时可设 `true`）。
3. **SPX 事件驱动自适应轮询调度器（`AdaptiveCadenceController`）**：
   - `PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC` 默认调为 `300`（5 分钟巡航）；
   - `PRO_PLUS_HEATMAP_GEX_BURST_INTERVAL_SEC=120`（2 分钟狂暴档冷却下限）；
   - `PRO_PLUS_HEATMAP_GEX_TAIL_INTERVAL_SEC=180`（15:00–16:00 ET 尾盘 60 分钟自动 3 分钟巡航）；
   - `PRO_PLUS_HEATMAP_GEX_SPOT_TRIGGER_PTS=8.0`（`ws_recorder` 收到 `SPX` 现价共享最新值至轻量内存原子状态；距上次成功拉取 `|S - S_last_poll| >= 8.0` 点且距上次拉取 `>= 120s` 时，立即唤醒 `asyncio.Event` 提前拉取，随后维持 2 轮 `120s` 观察期）；
   - `PRO_PLUS_HEATMAP_GEX_DAILY_BURST_CAP=15`（每日最多允许额外提前加速 15 次 = 每日最多多花 `225 units`，彻底锁死配额上限；叠加既有的 `PRO_PLUS_MIN_QUOTA_RESERVE=15000` 全局硬熔断）。

### 4.2 核心计算子模块群（`core/greek_surface/`）

#### 模块 K1：`black76.py`（零依赖 ACT/365 解析核）
- 基于远期价 $F$ 与无风险利率 $r = 0$ 的 Black-76 模型：
  - $d_1 = \frac{\ln(F/K) + 0.5\sigma^2\tau}{\sigma\sqrt{\tau}},\quad d_2 = d_1 - \sigma\sqrt{\tau}$
  - $\Delta_{\text{call}} = \Phi(d_1),\quad \Gamma = \frac{\phi(d_1)}{F\sigma\sqrt{\tau}},\quad \text{Vanna} = -\frac{\phi(d_1) d_2}{\sigma},\quad \text{Charm}_{\text{rate}} = -\frac{d\Delta}{d\tau} = \phi(d_1)\frac{d_2}{2\tau}$
- 注意：因 Put-Call Parity $\Delta_{\text{put}} = \Delta_{\text{call}} - 1$，同一 Strike 同一 $\sigma_K$ 下看涨与看跌的 $\Gamma$、$\text{Vanna}$、$\frac{\partial\Delta}{\partial t}$ 及有限差分 $[\Delta(F', \sigma', \tau') - \Delta(F, \sigma, \tau)]$ **完全相等**，因此反演出的单值净等效合约数 $N_K$ 可精确驱动全部指标而无需获知多空 Call/Put 拆分明细！

#### 模块 K2：`positions.py`（双槽到期日严格隔离与底仓反演）
- 维护两个物理隔离槽位 `slots: dict[Literal["0dte", "next"], ExpiryPositionBook]`，绝不跨槽相加。
- 当 `dealer_heatmap_live_gex` 全矩阵到达时，对每个槽位目标到期日逐离散 Strike 反演等效净合约数：
  $$\tau_{\text{eff}} = \max\!\left(\tau,\; \frac{14}{525600}\right), \qquad N_K = \frac{\text{GEX}_{K, 1\%}}{\Gamma(F, K, \sigma_K, \tau_{\text{eff}}) \cdot F^2}$$
  - **深虚值防爆**：当单张合约美元 Gamma 基数 $\Gamma_K F^2 < 10^{-4} \cdot F$（极端深虚值尾部）时，$N_K$ 标记为 `None`（保留原始离散 $\text{GEX}_K$ 用于静态热图展示，不参与 $\Delta$ 外推防数值发散）。
- **实时 `ws_flow` 增量与 Pro 降级兼容**：
  - 在两次全矩阵快照之间，接收 Layer-2 传入的同到期日单腿净成交流桶 $\Delta\text{GEX}_{\text{flow}, K}$（当新官方锚点 `source_at > bucket_ts` 到达时自动淘汰已吸收的旧桶，零重复计费）；
  - 当 Pro+ 不可用（`tier_unavailable` / `paused_quota`）时，自动退化接收 5m `1u` `dealer_heatmap` Top-20 节点作为稀疏锚点，并在状态中标明 `source_tier="pro_top20"`。

#### 模块 K3：`gamma_surface.py`（动态 Moneyness 网格与质量守恒核平滑）
- **固定相对坐标网格 + 价格轴映射**：
  - 内部定义可配置固定网格 `Y_GRID`：围绕当日开盘/参考中心覆盖现价有效区间（默认取统一固定价格步长 $\Delta y = 2.5$ 点覆盖当日波动区间 $\pm 4\%$，并在内部计算每个网格点相对当刻现价的动态 Moneyness $m = (y - S_t) / S_t$ 用于核带宽缩放，从而既保证跨时间切片二维矩阵行索引 $y_j$ 严格对齐 K 线价格轴、无需每分钟重采样历史列，又保证核平滑带宽随现价 $S_t$ 动态缩放）。
- **适配非均匀 Strike 间距的质量守恒高斯核密度**：
  - SPX 行权价间距 $\Delta K_i = \frac{K_{i+1} - K_{i-1}}{2}$ 从 ATM `5` 点过渡到远端 `25~200` 点；为抑制单点脉冲且不因稀疏间距失真，自适应局部核宽设为 $h_i = \max(h_{\text{rel}} \cdot S_t,\; 0.85 \cdot \Delta K_i)$（默认 $h_{\text{rel}} = 0.0012$，在 SPX 7000 点约 `8.4` 点，完美连接 5 点间距墙体并保留条带层次感）：
    $$g(t, y) = \sum_{i} \text{GEX}_{K_i}(t) \cdot \frac{\Delta y}{\sqrt{2\pi}\, h_i} \exp\!\left(-\frac{(y - K_i)^2}{2 h_i^2}\right)$$
  - 满足离散积分守恒 $\sum_y g(t, y) \approx \sum_i \text{GEX}_{K_i}$，每个像素代表该价格带（$\Delta y$ 宽度）内的净美元 Gamma 敞口。
- **因果列冻结存储（390 列 RTH 矩阵）**：
  - 每满 1 分钟整点冻结一列 `SurfaceColumn`（标注来源 `anchor` 或 `flow_interp`），绝不事后回改历史列；高频行情到达时仅重算最右侧 `live_column`（单列 ~160 个网格点 × ~80 个有效邻域 Strike，纯 Python 耗时 `< 2ms`）。

#### 模块 K4：`vanna_flip.py`（情景剖面求根与轨迹平滑）
- 在候选价格扫描网格 $y \in [S_t(1 - 0.04),\; S_t(1 + 0.04)]$（步长 `2.5` 点，共 ~225 点）上，评估所选到期日底仓 $N_K$ 的**全市场假设情景总 VEX**：
  $$P_{\text{VEX}}(y) = \sum_{K \in \mathcal{K}_{\text{valid}}} N_K \cdot y \cdot \text{Vanna}(y, K, \sigma_K(t), \tau_{\text{eff}})$$
  （同步附带计算 $P_{\text{GEX}}(y) = \sum_K N_K \cdot y^2 \cdot \Gamma(y, K, \sigma_K(t), \tau_{\text{eff}})$ 供可选 Gamma Flip 对照）。
- **主零点提取与防跳变追踪**：
  1. 扫描相邻网格 $P_{\text{VEX}}(y_j) \cdot P_{\text{VEX}}(y_{j+1}) \le 0$ 线性插值求全部候选零交叉根 $\{r_m\}$；
  2. **噪点闭合环剔除**：计算根两侧 $\pm 15$ 点局部峰值幅度 $\max |P_{\text{VEX}}|$，低于全剖面最大幅值 `5%`（且绝对值 `< $1M`）的微小过零点直接剔除；
  3. **跨切片连续性匹配 + 滚动平滑**：优先在距上一时间切片锚点 $\pm 0.4\% \cdot S_t$ 连续窗口内匹配最近根，若无历史锚点或原根彻底消失则选取距当前现价 $S_t$ 最近的有效根；最后施加 **5 个快照窗口（可配 3–5）的滚动中位数滤波**输出主零线价格 `vanna_flip_px`。

#### 模块 K5：`charm_and_flow.py`（离散 CEX 估算与调仓合力分拆）
1. **CEX（Charm 敞口）逐离散 Strike 计算后平滑**：
   - 严格遵循“**先在离散 Strike 计算 CEX，再核平滑投影至价格网格**”顺序；
   - 边界防爆约束：$\tau_{\text{eff}} = \max(\tau,\; 14 / 525600)$，$\Delta t_{\text{eff}} = \min(\Delta t,\; \tau_{\text{eff}})$（支持配置 `30m` 或 `60m`，默认 `30m`）；
   - 同时提供：
     - **精确 Black-76 有限差分（实盘主用，避免尾盘大步长 $\Delta t=30\text{m}$ 曲率失真）**：
       $$\text{CEX}_{K,\Delta t} = N_K \cdot 100 \cdot F \cdot \big[\Delta_{\text{call}}(F, K, \sigma_K, \tau_{\text{eff}} - \Delta t_{\text{eff}}) - \Delta_{\text{call}}(F, K, \sigma_K, \tau_{\text{eff}})\big]$$
     - **规格书解析线性近似式（供小步长校验与解析对照）**：
       $$\text{CEX}_{K,\Delta t}^{\text{analytic}} = 100 \cdot \text{GEX}_{K, 1\%} \cdot \frac{\ln(F/K) - 0.5 \sigma_K^2 \tau_{\text{eff}}}{2 \tau_{\text{eff}}} \cdot \Delta t_{\text{eff}}$$
       *(注：符号已严格对齐——对于 OTM Call $K > F$，$\ln(F/K) < 0$，随时间流逝 $\Delta t > 0$，Call Delta 向 0 衰减即 $\Delta(\tau-\Delta t) - \Delta(\tau) < 0$，两式同为负；前端统一展示做市商预期被动对冲流向 **$-\text{CEX}_{\Delta t}$**，并强制带 `"is_estimate": True` 与静态波动率假设说明)*。
2. **做市商调仓合力引擎（`Dealer Net Hedging Flow`）**：
   - 基于可配置滚动窗口 $w \in \{1\text{m}, 5\text{m}\}$（默认 `5m`）内的真实位移 $\Delta F = F_t - F_{t-w}$、ATM 波动率变化 $\Delta\sigma = \sigma_{\text{ATM}, t} - \sigma_{\text{ATM}, t-w}$（小数计，如 `+0.5 vol pt = +0.005`）与流逝时间 $\Delta t_w = w / 525600$，在现价窗口 $|m_K| \le W_m$（默认 `3%`，可切全链）聚合：
     - **Gamma 对冲流分项**：$\text{Flow}_{\Gamma} = -\sum_K \text{GEX}_{K, 1\%} \cdot \left(\frac{\Delta F / F_{t-w}}{0.01}\right)$
     - **Vanna 对冲流分项**：$\text{Flow}_{\text{Vanna}} = -\sum_K \text{VEX}_{K, 1\text{pt}} \cdot \left(\frac{\Delta\sigma}{0.01}\right)$
     - **Charm 对冲流分项**：$\text{Flow}_{\text{Charm}} = -\sum_K \text{CEX}_{K, \Delta t_w}$
     - **全量重估总合力与高阶残差**：$\text{Flow}_{\text{total}} = -\sum_K N_K \cdot 100 \cdot F_t \cdot [\Delta(F_t, \sigma_K(t), \tau_t) - \Delta(F_{t-w}, \sigma_K(t-w), \tau_{t-w})]$，高阶交叉残差 $\text{Flow}_{\text{cross}} = \text{Flow}_{\text{total}} - (\text{Flow}_{\Gamma} + \text{Flow}_{\text{Vanna}} + \text{Flow}_{\text{Charm}})$，并输出三项绝对贡献占比供 HUD 渲染。

#### 模块 K6：`guards.py`（防抖穿越 + IV 门控、尾盘移箱与数据鲜度）
1. **防抖穿越 + IV 门控分级报警状态机**：
   - **缓冲区**：支持百分比模式（默认 `±0.1%` 现价）或固定指数点数模式（如 `±3.0` 点）；
   - **防抖确认**：标的价格 $S$ 从一侧穿越主 `vanna_flip_px` 并持续维持在另一侧缓冲区外达 **`25s`（可配 20–30s）** 方可确认触发（期间若跌回缓冲区内则重置计时，杜绝零线震荡误报；触发后进入冷却期直到回到另一侧）；
   - **IV 门控分级**：读取确认窗口（如最近 3m/5m）内的 $\Delta\sigma_{\text{ATM}}$：
     - $\Delta\sigma_{\text{ATM}} < +0.005$（`+0.5` 个波动率点，可配）$\rightarrow$ **`REGULAR_CROSS`（常规穿越）**；
     - $\Delta\sigma_{\text{ATM}} \ge +0.005$ $\rightarrow$ **`BRITTLE_BREAK`（脆断预警：现价破位 + 波动率跳升共振）**。
2. **0DTE 尾盘 Color 代理监测（Gamma 移箱监控）**：
   - 当 `0DTE` 剩余时间 $\tau \le 60\text{ 分钟}$（15:00–16:00 ET）自动激活，**仅对比真实官方锚点快照**（避免把纯时间模型外推误报为移箱）：
     - `STABLE`（主正/负峰值行权价未变且环比衰减平缓）；
     - `FAST_DECAY`（现价 $\pm 1.5\%$ 内主 Gamma 峰快照环比衰减速率 $|\Delta\text{GEX}|/\Delta t_{\text{min}}$ 超过前值 `25% / 5min`）；
     - `SHIFTED`（主正或主负 Gamma 峰值行权价发生跳档移位且新峰幅值 $\ge 1.15 \times$ 原行权价当前幅值）；
     - `SOURCE_DROPPED`（尾盘最后几分钟上游帧已移除当日 0DTE 到期行）。
3. **数据鲜度守卫（`FreshnessGuard`）**：
   - 严格以快照内上游时间戳 `source_at`（缺省回退 `generated_at`）计算数据年龄 `age_sec = clock_now - source_at`；
   - 动态超时阈值 `stale_threshold_sec = 2 * active_poll_interval_sec`（例如巡航 5m 时阈值为 10m；尾盘 3m 时自动收紧为 6m；狂暴档 2m 时为 4m；回放模式下按模拟时钟评估）；
   - `age_sec > stale_threshold_sec` 时标记 `is_stale = True`，驱动前端热图置灰、HUD 弹出“底仓数据延迟”并标注合力引擎底仓已过期。

---

## 5. 前后端低带宽增量传输与四层 UI 规范

### 5.1 盘中启动零配额全天追平 + 低带宽增量传输（HTTP 底座 + WS 增量分离）
1. **Live 盘中热启动与断线重连全天历史追平（0 夜航社配额）**：
   - 当 Mac 在盘中任意时刻（如 `11:30 ET`）启动 `RelayLiveFeed` 连接 Dell `ThinRelayHub` 时，除拉取 `/bootstrap/SPX` 外，并发通过局域网 HTTP 拉取 Dell 已落盘的 `GET /today/rest_dealer_heatmap_live_gex`（若为空则回退 `rest_dealer_heatmap`）与 `GET /today/rest_chain_snapshot`（纯局域网读取 Dell 本地 JSONL，**0 上游 API 调用、不膨胀 Dell `<2MB` `RelayBootstrapCache` 内存**），按事件时间戳因果回放构建自 `09:30 ET` 起的完整已冻结 Gamma Surface 历史列与 Vanna Flip 轨迹；
   - 同交易日内发生 WS 闪断重连时，`CoreEngine` 保留同 `session_date_et` 已冻结的 `GreekSurface` 历史列并仅按时间戳去重补齐断线缺口，杜绝屏幕闪烁或历史条带丢失。
2. **解决 390×200 矩阵传输瓶颈（HTTP 底座 + WS 增量分离）**：
   - **关闭态（默认 `include_greek_surface=false`）**：`/api/state` 与 `WS /ws/stream` 行为与现状 100% 字节一致。
   - **开启态**：
     - 前端切换开关或切换 `0dte / next` 到期槽位时，调一次 `GET /api/greek-surface/matrix?ticker=SPX&slot=0dte` 拉取当前已冻结的完整二维底座（`y_grid[]`, `col_times_sec[]`, 紧凑量化二维数组 `gex_cols[][]` 及历史 `vanna_flip_series[]`）；
     - `WS /ws/stream` 的 4Hz 状态帧仅携带极轻量的 `overlays["greek_surface"]` 增量包（`< 3 KB/帧`）：最新冻结列 `latest_frozen_col`（仅当 `col_seq` 递增时前端追加 1 列）、当前秒级预览列 `live_col`、最新 `vanna_flip_point`、尾盘 `cex_slice`、`hedging_hud`（合力分拆 + 尾盘灯 + 鲜度 + IV 来源标记）与最新 `alerts[]`。

### 5.2 前端四层独立渲染与交互规范（`web/static/js/`）
- **Layer 1：单选 Gamma Surface 热图底座（`primitives/gamma_surface.js`）**
  - 作为独立 `ISeriesPrimitive`（`zOrder: "bottom"`）挂在主 K 线图底层；
  - 色彩规范：正值（Long Gamma）采用**电光蓝**渐变，负值（Short Gamma）采用**熔岩金**渐变（带双曲正切/分位数鲁棒色阶映射防止极端单点吃掉全图层次），置灰态自动切为低饱和冷灰半透明；
  - 离屏 Canvas 缓存已冻结历史列（每分钟仅增量画 1 像素宽列），主屏 `drawImage` 硬件双线性插值拉伸对齐 K 线 `timeToCoordinate` 与 `priceToCoordinate`，保证 390 列 × 200 Strike 缩放拖拽 **60 FPS 零掉帧**；
  - 顶栏附带独立到期日单选胶囊 `0DTE` | `次到期 (MM-DD)`，严格隔离切换，禁止叠加。
- **Layer 2：常驻动态 Vanna Flip 参考线（`primitives/vanna_flip_line.js`）**
  - 独立开关（默认随曲面开启），高亮荧光绿/亮白描边轨迹线；
  - 图例与悬浮提示明确标注：**“净 VEX 变号参考线（情景剖面估算，非绝对支撑/阻力）”**；
  - 在穿越确认处渲染常规穿越菱形标或脆断预警高亮闪烁警示标。
- **Layer 3：尾盘 CEX 方向压力叠加层（`primitives/cex_overlay.js`）**
  - 独立快捷开关，**默认日内关闭（Intraday Off）**，尾盘一键开启；
  - 在现价右侧走廊按行权价绘制 $-\text{CEX}_{\Delta t}$ 动态方向压力矢量条（买盘向上青绿 / 卖盘向下琥珀红），强制常驻醒目徽章 **`[估算值 · 静态IV]`**。
- **Layer 4：动态合力与风控 HUD 面板（`components/hedging_hud.js`）**
  - 紧凑暗黑卡片挂载于作战室侧栏/顶栏状态区：
    1. **调仓合力双向条**：实时展示 `NetHedgeFlow` 美元方向与强度（预期被动买/卖），并列拆解 `Gamma` / `Vanna` / `Charm` 三项数值与主导驱动力标签；
    2. **0DTE 尾盘移箱状态灯**：最后 60 分钟自动点亮（`稳定` / `快速衰减` / `已移箱 (K0→K1)` / `0DTE源已归档`）；
    3. **数据鲜度角标**：常驻显示 `最近底仓快照: HH:MM:SS ET (延迟 Xs)`，超时自动标红告警。

---

## 6. 性能与精度验收标准（Verification Matrix）

1. **AST 架构隔离测试**：`core/greek_surface/` 零兄弟 Layer-1 import，零 `numpy`/`scipy` 依赖，Windows/Mac 路径与 UTF-8 编码合规。
2. **数据规模与计算延迟基准**：单次行情 Tick 触发的实时列、Vanna Flip、CEX 与合力重算总耗时 **$\le 25\text{ms}$**（远优于规格书 `50ms` 红线）；全天 390 列 × 200 Strike 前端 Canvas 渲染无掉帧。
3. **数值与符号闭环回归测试**：
   - **VEX 恒等式校验**：在合成与实盘归档切片上验证 $\kappa = 1.0$ 情景剖面与离散 VEX 的一致性（$R^2 \ge 0.98$），且验证当现价两侧 GEX 同号时，密度零点退化贴现价而情景剖面 `Vanna Flip` 保持稳定不漂移；
   - **CEX 精度校验**：在 $|m| \le 2\%$ 且 $\tau > 30\text{m}$、小步长 $\Delta t = 1\text{m}$ 下，解析式与 Black-76 标准 Delta 时间有限差分相对误差 **$< 5\%$**（实盘大步长 $\Delta t = 30\text{m}/60\text{m}$ 直接采用精确有限差分消除曲率误差）；
   - **合力引擎三场景回归**：纯现价上涨、纯 IV 飙升、现价破位下跌+IV 飙升共振三个合成场景下，验证 `Flow_Gamma`、`Flow_Vanna`、`Flow_Charm` 量纲一致且买卖对冲方向符号 100% 正确；
   - **门控、移箱与鲜度测试**：模拟零线 $\pm 0.05\%$ 来回震荡 60s（0 误报）、突破 $>0.1\%$ 持续 25s + IV 平稳（报 `REGULAR_CROSS`）、突破 + $\Delta\sigma \ge +0.5\text{pt}$（升级为 `BRITTLE_BREAK`）、快照 `source_at` 断流超 `2x` 当前间隔（触发 `is_stale=True` 置灰）、以及自适应轮询达到 `DAILY_BURST_CAP` 后自动锁回 5m 巡航。

---

## 7. 留给实现者自行决定的工程细节（Left to the Builder）

- 二维矩阵 HTTP 响应内部采用 float32 Base64 还是保留 1 位小数的百万美元浮点 JSON 数组（以 `< 150 KB` 响应体积与零第三方依赖为准）；
- 电光蓝与熔岩金渐变色阶的具体 RGB 控制点与透明度曲线（确保暗黑背景下 K 线阴阳烛清晰可读）；
- 侧栏/工具栏中 `Gamma曲面`、`Vanna Flip`、`尾盘CEX`、`合力HUD` 开关胶囊与到期日切换器的像素级排版样式。
