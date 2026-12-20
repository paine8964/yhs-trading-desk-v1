# 多平面 Skew 微结构与无套利 eSSVI 信号引擎设计规格书（`skew_micro.v1`）

- **日期**: 2026-12-20
- **分支 / Worktree**: `agy/skew-microstructure` (`.worktrees/agy-skew-microstructure`)
- **状态**: 已批准架构（Phase A：核心数学域 + 五层筛选漏斗 + 两阶段人工调参回测台 + 历史回补器）
- **目标模块**:
  - `core/variance_clock/`（Layer-1 纯 stdlib 独立子包：美东交易日历、日内 U 型密度与 FFF 离线校准、16:00 竞价离散质量、事件跳变方差无模型分离）
  - `core/vol_surface/`（Layer-1 纯 stdlib 独立子包：4 阶盘口清洗与 Hildreth 无套利凸锥投影、Jäckel 双模 IV 反推、序列锚定无套利 eSSVI + SVI-JW 后备、含微笑曲率项的 SSR 正则化影子 Greeks、跨平面纯净耦合因子）
  - `core/quote_microstructure/`（Layer-1 纯 stdlib 独立子包：20 日 ToD Vega 点差 MAD 标准分与冷启动守卫、`ws_l1`/`mid_only` 自适应无造数平价楔形、单腿 OOI 与 `SweepFlowVPIN` 双阈值迟滞锁存）
  - `core/skew_funnel/`（Layer-2 五层过滤筛选漏斗 F0–F4、零硬编码自描述超参协议 `SkewExperimentConfig` + `ParamControlSpec`、`CoreEngine` 按需插件 `skew_micro`、两阶段特征帧缓存与参数扫描回测器）
  - `tools/`（`backfill_multiplane_chains.py` 历史多平面期权链按需回补、`run_skew_sweep.py` 批量网格调参 CLI、`build_skew_tuner_report.py` 零 CDN 单文件交互式网页 Switch/Slider 实时调参台）

---

## 1. 意图与架构原则（Intent & Hard Boundaries）

1. **严守夜航社 API 数据实况，零伪造数据**：
   - **挂单量边界与三级无造数备用方案（Fallback）**：仅 WS `ws.option-quotes`（全账户上限 200 合约）携带 `bid_size` / `ask_size`；REST `options.chain_snapshot`、历史 `options.chain_history`、全部 `7D/30D` 远端平面及个股期权链**均不含挂单量**。当挂单量缺失（或回测指定 `asymmetry_mode="force_mid_fallback"`）时，严禁伪造 `bid_size=1`，而是自动启用**基于真实价格与成交落点的三联备用判据**：
     1. **Cremers-Weinbaum (2010) 中点平价基差楔形（`mid_pcp_wedge_z`）**：以同步现货加滚动平滑基差锚定远期 $F_{basis}(t) = S(t) + \mathrm{EMA}(F_{pcp}-S)$，直接由算术中点计算同执行价平价偏离 $(C_{mid}(K,t)-P_{mid}(K,t)) - DF_\tau(F_{basis}(t)-K)$（等价于 $\sigma_{call}^{mid}(K,t)-\sigma_{put}^{mid}(K,t)$），无需挂单量即可捕捉做市商单边上调 Put Ask / 下调 Call Bid 引发的隐含远期倾斜；
     2. **跨翼点差偏斜与剔除 Delta 后的单边退让度（`spread_asymmetry_z` + `quote_retreat_asym`）**：联合双翼 ToD 点差标准分之差 $Z_{spread,P}^{OTM} - Z_{spread,C}^{OTM}$ 与连续快照间扣除标的位移 $\Delta_{shadow}\Delta F$ 后的单边 Ask 上移占比，直接区分“单边撤单退让”与“事件前双边对称扩点差”；
     3. **`ws.flow` 扫穿顶层盘口渗透率（`nbbo_penetration_share`）**：利用本机 11 天 `ws_flow` 全量自带的 `avg_fill_usd`、`nbbo_bid_usd`、`nbbo_ask_usd` 与 `side`（`above_ask` / `below_bid` 穿价扫单 vs 价内改善单 PIA），旁证顶层挂单薄度已被实质扫穿。
   - **订单流边界**：`ws.flow` / `flow.trades` 为夜航社聚合单流（经 `FlowAggregateDiffer` 增量去重）。单腿流严格过滤 `kind == "order" and leg_count == 1 and not contains_stock_leg`；使用真实字段 `has_sweep=True` 构造 `SweepFlowVPIN`（不冒充底层交易所逐笔 ISO 条件码）；开仓确定性仅在 `size_greater_than_oi` 时赋硬标记，其余用 `contracts / max(open_interest, 1)` 软权重。
   - **利率、分红与事件方差边界**：无风险利率取 `macro.risk_free_rates(symbol="SOFR")`（百分数除 100）；个股分红取 `stocks.dividends`；个股财报取 `fundamentals.stock_earnings`；宏观事件实盘取 `market.economic_calendar` 盘前归档、历史回测读本地版本化宏观时刻表（因上游该接口仅返回未来日历）；单次事件隐含跳变方差 $\hat{V}_m^e$ 统一由事件前后相邻到期切片总方差阶跃 $\max(w_{post} - w_{pre} - \hat{f}_{diff}(\tau_{post}-\tau_{pre}), 0)$ 无模型提取，严禁手填常数。
   - **ToD 基线冷启动与本机归档质量守卫边界**：
     - `TodBaselineStore` 有效历史无事件交易日数 `< min_tod_sessions`（默认最低 5 日，目标 20 日）时直接返回 `z_spread = None`（F2 状态置 `TOD_WARMUP` 不误报）；
     - 针对本机 `data_lake/archive` 实测隐患，F0 加载器必须内置三道防线：① 剔除或回补 `ws_flow` 断流残缺日（如 `2026-12-18` RTH 暴跌 99.3%、`2026-12-15` 残缺），严禁把断流当成零扫单；② 严禁盘中引用当日 `21:20 UTC` 盘后落盘的 `rest_volatility_term`（防未来函数，且 `SPX` 该表不含 `SPXW` 节点）；③ 自动过滤 `ws_option_quotes` 中 `contract_symbol IS NULL` 的脏行并对 `ws_flow` 的 `JSON` 漂移列执行安全类型转换。
2. **跨平台零新增依赖铁律**：
   - `core/` 保持 **100% 纯 Python 3.11+ 标准库**（`math`, `dataclasses`, `datetime`, `zoneinfo`, `statistics`, `hashlib`, `json`），不引入 `numpy` 或 `scipy`，确保 Dell 8G Windows `.venv` 与 Mac 16G 运行结果逐位一致；
   - Stage-1 特征帧持久化与 Stage-2 千组超参批量扫描直接复用仓库已安装的 `duckdb` 与 `pyarrow`。
3. **Layer-1 零互引与现有基线零回归**：
   - `variance_clock`、`vol_surface`、`quote_microstructure` 纳入 AST 单向依赖测试，严禁与任何兄弟 Layer-1 模块（含彼此及 `market_bars`、`options_math`、`flow_pulse`、`darkpool`、`greek_surface`、`ict`）互相 import；
   - `CoreEngine(include_skew_micro=False)` 默认关闭态下，现有 M1 作战室、`SpatialField v1.1`、`GreekSurface v2.1` 输出保持字节级零变化；外部接口继续通过方差守恒恒等式 $\hat{\sigma}_{365} = \sigma_{eff,diff}\sqrt{\tau_{eff,diff}/\tau_{365}}$ 兼容 `ACT/365`。

---

## 2. 六处底层数学修正不变量（固化入单测）

1. **凸锥投影零行权价斜率修正**：引入固定左锚 $(K_0=0, C_0=DF\cdot F)$，约束 $-DF+\epsilon \le s_0 \le s_1 \le \dots \le s_{N-1} \le -\epsilon$ 且 $C_N \ge \epsilon$，等价于正确的看跌原点割线单调不减 $K_{i+1}P_i \le K_i P_{i+1}$（修正参考代码写反为 $\ge$ 导致合法 BSM 虚值 Put 被压成直线的致命 Bug），用纯 stdlib Hildreth 对偶坐标上升求解加权凸 QP。
2. **事件方差与扩散方差时钟分离**：`VarianceClock` 分离返回纯扩散有效年化时间 $\tau_{eff,diff}$ 与区间事件跳变方差 $V_{event}$；净扩散波动率严格定义为 $\tilde{\sigma}_i^{clean} = \sqrt{\max(\theta_i - V_{event,i}, \epsilon_w) / \tau_{eff,diff,i}}$，消除参考代码分子扣 $V_{event}$ 同时分母又加 `event_equiv_days` 的双重扣减错误（精确复现报告图 3 `16.81% -> 15.40% -> 15.32%`）。
3. **物理时间 Charm 符号与流速修正**：随物理时间前进的正则化 Delta 变化率为 $\mathrm{Charm}_{eff} = -\partial_{\tau_{reg}}\Delta_{BS} = +DF\cdot\varphi(d_1)\frac{d_2}{2\tau_{reg}}$（修正参考代码负号颠倒），乘以瞬时流速 $\left|d\tau_{eff,diff}/dt_{min}\right| = \frac{w_{RTH}(1-w_{auc})\lambda_{RTH}(u)}{252\times 390}$ 输出 `charm_per_rth_min` 与 `charm_per_session`。
4. **SSR 影子 Gamma 补齐微笑曲率项**：$\frac{d^2\sigma_{eff}}{dF^2} = \frac{\partial_{kk}\sigma_{eff}(k) - (R_\tau\psi_\tau - \partial_k\sigma_{eff}(k))}{F^2}$，其中 $\partial_{kk}\sigma_{eff}(k)$ 由 eSSVI 总方差一阶、二阶导数闭式求得。
5. **双模反推与 `erfcx` 消抵消**：$\tau_{phys} \le T_{switch}$（默认 15m）采用 Jäckel (2017) 零迭代 Bachelier $\sigma_N$ 及含 $\frac{1}{1920}k^4$ 与分子时间修正项的四阶对数正态桥；$\tau_{phys} > T_{switch}$ 采用纯 stdlib 渐近连分式安全 `erfcx` 表达虚值期权比值 + 三阶 Householder 迭代，尾盘 $|d_N|>12$ 或时间价值低于半个 Tick 直接掩码。
6. **$SoS_{PL}$ 幅度与极性解耦**：拆分为异常陡峭度 $M_{SoS} = \ln(|\psi_{short}| / |\hat{\psi}_{short}^{proj}|)$ 与偏度极性 $P_{skew} = \mathrm{sign}(\psi_{short}) \in \{-1, +1\}$，确保 SPX 左尾急陡（$P_{skew}=-1, M_{SoS}>0$）与个股看涨逼空（$P_{skew}=+1, M_{SoS}>0$）均不被截断。

---

## 3. 五层筛选漏斗（F0–F4）与两阶段调参回测架构

### 3.1 五层漏斗状态流转
- **F0（粗筛与时效门）**：拦截盘前 `09:30:00 ET` 无盘口帧、休市帧、超龄现货/期权链（按 `source_at`/`quoted_at` 判定，非 `_polled_at`）以及到期括号缺失（SPX 需 `0DTE + 7D∈[4,11]d + 30D∈[21,45]d`；个股需 `7D + 30D`）。
- **F1（盘口卫生与静态无套利门）**：4 阶清洗 + Hildreth 凸锥投影 + 序列锚定 eSSVI（0DTE 残差超盘口阈值时切 SVI-JW 后备）；校验单翼有效行权价数 `>= min_strikes_per_wing`、Durrleman $\min_k g(k) \ge -10^{-10}$、日历单调 $w_{i+1}(k) \ge w_i(k)$、翼部斜率 $\psi_i(1+|\rho_i|) < 4$。
- **F2（微观四态剥离门）**：互斥判定 `TOD_WARMUP`、`PRE_EVENT_SYMMETRIC_WITHDRAWAL`（冻结追单）、`TOXIC_ADVERSE_SELECTION`（放行至 F3）、`INVENTORY_QUOTE_FLEX_REVERSAL`（分流至 30–60m 波动率均值回归轨）、`MIDDAY_OR_NORMAL_DIURNAL_FLOW`（静默拦截）。`SweepFlowVPIN` 采用双阈值 Schmitt 迟滞（如 `enter=0.88, exit=0.72`），桶容量按标的日均单腿流自适应缩放。
- **F3（跨期净方差与幂律偏度确认门）**：SPX 核验剥离事件后的 $R^{IV}_{0/7,clean}$、远期凹度 $\mathcal{K}_{fwd}$、幂律 $M_{SoS}$ 与 $\Delta\widetilde{RR}_{25, 0-30}$ / $\Delta\rho_{0-30}$；个股区分看涨偏度倒挂（$\rho_{7D} > \rho_{call\_pos}$ 且 $\rho_{30D} < \rho_{put\_neg}$）与下行负偏恶化。
- **F4（做市商净 Gamma 门控与防抖输出门）**：结合注入的 `NetGEX` 符号与实测粘性比楔形 $\Delta SSR_t$ 施加脆弱性放大或正 Gamma 钉住阻尼，经 `debounce_sec` 时间防抖后发射带完整 `FunnelTrace` 的信号。

### 3.2 面向人工调参与网页实时交互的两阶段缓存架构
- **零魔法常数与自描述外部控件协议（`ParamControlSpec`）**：
  - 引擎内部严禁硬编码阈值、窗口或分支开关；全部显式与潜在可调参数统一收敛至 `SkewExperimentConfig`（含 `ClockParams`、`CleanerParams`、`SurfaceParams`、`MicroGateParams`、`SignalFunnelParams`），支持 `from_overrides(dict)` 外部扁平键值热覆盖与严格边界校验。
  - 每个参数附带机器可读 `ParamControlSpec(path, stage, tier, widget, default, min_val, max_val, step, options, unit, label_zh, why_tunable_zh, overfit_risk)`，由 `get_tunable_param_schema()` 统一导出 JSON Schema，供网页前端自动渲染 `switch`（开关）、`slider`（连续滑块）、`select`（模式下拉）、`range_slider`（双端区间滑块）及“核心参数 (`core`) / 潜在高阶参数 (`latent`)”折叠抽屉。
- **Stage-1 特征帧多轨冗余缓存（最大化网页端毫秒级直滑范围）**：
  - 按 `(session_date, ticker, stage1_hash)` 生成扁平 Parquet 特征帧。除保存各平面 eSSVI 参数外，**同时落盘多轨观测量**：① 原始总方差 $\theta_i$ 与事件方差 $V_{event,i}$、$\tau_{eff,diff}$ 与 $\tau_{365}$；② `25Δ` 主翼与 `10Δ` 深尾双档跨期 $\widetilde{RR}/\widetilde{BF}$ 及双档虚值翼 Vega 点差；③ `"ws_l1"` 微观楔形与 `"mid_only"` 三联备用观测量；④ 先验 SSR 与滚动实测 $\widehat{SSR}_t$；⑤ 含 OI 开仓加权与等权两套单腿流增量。
  - 由此，原本看似涉及底层结构的 5 项高频消融实验（开关事件方差剥离、切换 `25Δ vs 10Δ` 翼部锚点、切换主翼 vs 深尾点差带、切换 L1 vs 无挂单量备用模式、切换先验 vs 实测 SSR 收缩权重）**全部下沉至 Stage-2，无需重跑 eSSVI 即可在网页端毫秒级实时切换**。
- **Stage-2 网页实时滑动（`< 30 ms`）与 CLI 网格扫描**：
  - **CLI 批量扫描（`tools/run_skew_sweep.py`）**：按 `stage1_hash` 自动分组执行笛卡尔网格扫描，严格按因果滚动窗口 `[d-L, d-1]` 计算 ToD 标准分与 VPIN 分位数。
  - **单文件交互式网页调参台（`tools/build_skew_tuner_report.py`）**：延续仓库零外部 CDN 传统，将指定回测区间预计算的 Stage-1 特征帧与 `get_tunable_param_schema()` 打包为独立 HTML；用户在网页上拨动任何 Stage-2 `Switch`（如逐层开关 F2/F3/F4、切换 L1/备用模式、开关 ToD 去季节性、开关各 RTH 时段）或拖动 `Slider`（Z-score、VPIN 迟滞、$M_{SoS}$、GEX 乘数、防抖与冷却期），浏览器前端即时重算并刷新价格信号点位、F0–F4 逐层淘汰漏斗图与 `5m–60m` 收益/MFE/MAE/IV 回归统计表，并支持一键导出当前调优参数 JSON（亦可对接本地 FastAPI `8002` 端口触发 Stage-1 重算）。
