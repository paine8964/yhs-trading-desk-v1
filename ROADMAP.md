# YHS Trading Desk — 全局作战图 (ROADMAP)

> 本文件是整个项目人类视角的**唯一真相源（Single Source of Truth）**。
> 运行 `python tools/build_dev_map.py` 可基于本文件、Git 提交记录与 `docs/` 自动生成交互式全局可视化面板（`data_lake/dev_map.html`）。

## 进度总览（Build 代码完成 vs Learn 认知掌握）

| ID | 阶段 | 模块名称 | 运行宿主 | Build | Learn | 当前版本 | 关键代码路径 |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- | :--- |
| `collector` | Phase 1 | Nightwatch 采集与归档 | Dell 8G | [x] | [ ] | v0.6 | `collector/` |
| `relay` | Phase 1.5 | 哑管道 Data Hub (Thin Relay) | Dell 8G | [x] | [ ] | v0.6 | `collector/relay.py` |
| `core` | Phase 2 | 公共数学与期权结构引擎 | Mac 16G | [x] | [ ] | v1.1 (Spatial Field v1) | `core/` |
| `web` | Phase 3 | 暗黑三栏 SPX 0DTE 作战室 | Mac 16G | [x] | [ ] | v1.0 (M1) | `web/` |
| `apps` | Phase 4 | 0DTE 蝴蝶与个股跳板雷达 | Mac 16G | [ ] | [ ] | planned | `apps/` |
| `intel` | Phase 5A | 低频外部情报采集 (X/官方/日历) | Dell / Mac | [ ] | [ ] | idea | `intel/` |
| `context_simulator` | Phase 5B | 期权+情报融合 LLM 概率路径沙盘 | Mac 16G | [ ] | [ ] | idea | `apps/context_simulator/` |

---

## 模块详情与同步学习单

### `collector` — Nightwatch 采集与归档 (Phase 1)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Dell 8G`
- **数据流向**: `夜航社 WS/REST` -> `collector` -> `data_lake/raw/*.jsonl` -> `DuckDB` -> `data_lake/archive/*.parquet`
- **已完成里程碑**:
  - `47de82c` 初始 Phase 1 采集器（双 WS 录制 + REST 轮询 + 盘后归档）
  - `6cbb7d3` 开启 DuckDB 磁盘溢出并新增 `--convert-only` 模式
  - `d0f4463` 3 阶段哈希分桶去重，解决 Dell 8G 内存 `ws_flow` 归档 OOM
  - `v0.4` 升级单层 `session_date` Hive 分区、Parquet V2 + ZSTD + SBBF、复合排序与 `.env` 硬件可移植参数
  - `402d334` (`v0.5`) 修复 `_meta.next_cursor` 分页，拆分 300s SPX GEX/Heatmap/`SPY` 暗池循环与 60s ATM-first `chain_snapshot` Page-1（`1 unit`）
  - `1412b28` / `44aae30` / `952afb3` / `34ae4d2` (`v0.6`) 新增隔离 `ProPlusPoller`（`SPX,TSLA` 智能 0DTE 门控、`15,000` 配额熔断、`402/403` 独立自停）、`EodArchiver` 1m `dealer_gex_history_1m` 回补与嵌套 Heatmap Parquet V2 归档
- **关联对话**:
  - [00. MCP API Key Strategy Discussion](conversation://90c39a59-5f17-4daf-9843-953e4cdeb8aa)
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
  - [项目全量扫描与 Parquet V2 归档升级](conversation://4e16f1c6-d76e-44ad-ab40-9720e432ce84)
  - [Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
  - [Data Hub Pro+ 双轨隔离升级 (v0.6)](conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438)
- **30 秒原理图解**:
  - `DualWsRecorder` 同时占用夜航社 2 条独立 WS（`flow_url` 推大单，`url` 推指数与成交），收到帧后通过 `JsonlAppender` 缓冲追加落盘，零阻塞。
  - `IntradayPoller` 在 ≤45 RPM / ≤3 并发红线下定时拉取 Pro 快照；旁路 `ProPlusPoller` 独立采集 `dealer-gex/live` 与 `heatmap/live(gex/vex)`，结合当日 `expirations` 跳过非 0DTE 日 `TSLA` 轮询，并在配额 `<15,000` 或 `402/403` 时独立熔断不连累主链。
  - 收盘后 `EodArchiver` 用 DuckDB 流式分桶去重转压缩 Parquet V2（含 1m 官方 Dealer GEX 真值与嵌套二维矩阵），原子重命名同步至 Google Drive。
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么盘中只追加写 `.jsonl` 而不直接写 `.parquet`？
     - **参考答案**: Parquet 是列式压缩格式，不支持高并发逐条安全追加（中途断电/崩溃会毁掉整个文件）；盘中用 `collector/storage.py` 的 `JsonlAppender` 按行缓冲追加 `.jsonl` 既防崩溃又不占内存，收盘后再由 `eod_archiver.py` 批量转为高压缩 `.parquet`。
  2. 为什么不能让 Mac 和 Dell 同时各连一条夜航社 WebSocket？
     - **参考答案**: 夜航社给的 2 条 WS 不是同数据的冗余名额，而是按数据域拆分的 `flow_url`（大单流）和 `url`（指数/成交/报价），`collector/ws_recorder.py` 的 `DualWsRecorder` 已同时占满两条线；若两台机连同一入口会互相踢下线，正确解法是 Dell 独占上游并用 Thin Relay 局域网转发给 Mac。
  3. 为什么 `eod_archiver.py` 在 Dell 上要改用 3 阶段哈希分桶去重，而不是直接 DuckDB 全局去重？
     - **参考答案**: Dell 仅 8G 内存（Windows 自身占约 4G），盘中 `ws_flow.jsonl` 按 `aggregate_id` 会反复推送订单更新；直接全表全局 `ROW_NUMBER()` 去重会打爆内存触发 OOM，改成按哈希分桶写临时文件再逐桶去重（commit `d0f4463`），能把内存峰值稳稳压在安全线内。
  4. 为什么归档目录只按 `session_date` 做单层 Hive 分区，而不按 `(session_date, ticker)` 建两层子目录？
     - **参考答案**: 按标的再拆目录会在几个月内产生数万个碎片小文件，拖垮文件系统元数据遍历与云盘同步；只按交易日做单层分区，再在单个 Parquet V2 文件内按 `(ticker, ..., ts)` 物理排序并开启 Zone Map + SBBF Bloom Filter，既避免小文件灾难，又能跳过 90%+ 无关 Row Group。
  5. 为什么 `ProPlusPoller` 要等首轮 `heatmap_live(gex)` 返回 `expirations` 后再决定是否对 `TSLA` 发 `dealer-gex/live` 请求？
     - **参考答案**: `TSLA` 仅在周一/周三/周五（1/3/5）等特定到期日有 0DTE；通过从 `heatmap_live(gex)` 直接读取当日期权到期集合（缺省回退 `expiry_breakdown` 与当日 404 缓存），周二/周四对 `TSLA` 发出 **0 次**无效 `dealer-gex/live` 与 `history-1m` 请求，既省配额又自动适配交易所新增到期日。
  6. 当 `PRO_PLUS_MODE=auto` 且未来 Pro+ 临时开放期结束（接口返回 `402/403`）或月配额余量跌破 `15,000` 时，为什么不会拖垮现有 `IntradayPoller`？
     - **参考答案**: `ProPlusPoller` 是与 `IntradayPoller` 并行的独立协程，写独立 JSONL 与 Hive 表；配额低于 `PRO_PLUS_MIN_QUOTA_RESERVE` 时仅触发 `paused_quota` 暂停 Pro+ 循环，遇 `402/403` 时单通道标记 `tier_unavailable` 并优雅退出，完全不阻塞 Pro 快照、WS 录制与 MCP 查数。

### `relay` — 哑管道 Data Hub (Phase 1.5)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Dell 8G`
- **数据流向**: `collector` -> `relay (单端口 WS/HTTP 局域网广播)` -> `core` / `web` / `apps`
- **核心目标**: 在 `collector` 旁挂非阻塞内存广播器（`asyncio.Queue` 有界队列），不做任何重计算；下游崩了绝不拖垮 Dell 录盘；Mac 与未来 Mac Mini 通过 `.env` 的 `HUB_URL` 无缝对接。
- **30 秒原理图解**:
  - `ThinRelayHub` 复用已安装的 `websockets>=13`，在单端口（默认 `0.0.0.0:8765`）同时提供 `WS /relay` 实时流与 `GET /health`、`GET /snapshots`、`GET /capabilities`、`GET /today/{stream}` HTTP 接口（**零新增依赖**）。
  - `ws_recorder.py`、`intraday_poller.py` 与 `pro_plus_poller.py` 每次落盘后同步调用 `relay.publish()`（O(1) 非阻塞），先按订阅过滤再 `json.dumps()`；Pro+ 全矩阵快照（`dealer_gex_live`、`dealer_heatmap_live_gex`、`dealer_heatmap_live_vex`）仅保留最新 1 帧于 `_latest_snapshots`，不进入 `<2MB` `RelayBootstrapCache`。
- **已完成里程碑**:
  - `ed287c8` / `b15a15d` (`v0.5`) 预过滤 `publish()`、单调 `seq`、异步 `/today`、`<2MB` `RelayBootstrapCache`（含 30s 活跃 `aggregate_id` LRU 与暗池快照）及 `tools/spike_option_quotes.py`
  - `e94f54d` 跨分钟小乱序流桶回填与 `/today/{stream}` 日期格式校验
  - `4e1088a` (`v0.6`) 隔离注册 3 个 Pro+ 快照频道与 4 张 `/today` 白名单流，新增 `GET /capabilities` 契约聚合账号配额、实时通道枚举与当日 0DTE 资格
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
  - [Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
  - [Data Hub Pro+ 双轨隔离升级 (v0.6)](conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438)
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么 `relay.publish()` 被设计成同步非阻塞 + 每个客户端独立有界队列（满时丢旧帧），而不是直接 `await ws.send()`？
     - **参考答案**: 如果在 `ws_recorder` 收到行情帧时直接 `await ws.send()`，只要 Mac 端 Wi-Fi 卡顿或策略代码阻塞，就会把 Dell 接收夜航社 WebSocket 的主循环卡死甚至导致心跳超时断线；改成同步 `put_nowait()` + 有界队列丢旧帧，能 100% 保证“录盘优先级 > 下游分发”。
  2. 以后把整套系统迁到单机高配 Mac Mini 时，`collector/relay.py` 和下游客户端需要改代码吗？
     - **参考答案**: 一行代码都不用改。只需要把下游 `.env` 里的 `HUB_URL` 从 Dell 局域网 IP（`ws://192.168.x.x:8765/relay`）改成单机回环（`ws://127.0.0.1:8765/relay`）即可无缝切换，且继续保留“重启看板/策略不断流”的隔离优势。
  3. 为什么新增 `dealer_heatmap_live_gex` 与 `dealer_heatmap_live_vex` 后，`RelayBootstrapCache` 明确不缓存它们的历史帧也不塞进 `GET /bootstrap/{ticker}`？
     - **参考答案**: 全期限三维 Heatmap 矩阵体积远大于 0DTE 聚合快照，若写入 `RelayBootstrapCache` 会击穿 Dell `<2MB` 内存预算并拖慢 Mac 重连热启动；将其隔离在 `ThinRelayHub._latest_snapshots`（每标仅保留最新 1 帧）和独立 WS 频道，既保住 `<2MB` 红线，又能让新客户端通过 `/snapshots` 按需获取。
  4. `GET /capabilities` 契约对下游 `core` 与 `web` 双轨切换有什么作用？
     - **参考答案**: 下游可零配额实时读取账号 `monthly_remaining`、`is_unlimited`、4 通道枚举状态（`active`/`paused_quota`/`tier_unavailable`/`disabled`）及 `today_0dte_eligible`，从而自动决定展示 `Pro+` 徽章还是无缝降级回 `Pro` 轨道，无需硬编码或人工改配置。

### `core` — 公共数学与期权结构引擎 (Phase 2)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `relay` / `Parquet` -> `core (Layer 0 -> Layer 1 零互引 -> Layer 2 Runtime)` -> `web` / `apps` / `context_simulator`
- **已完成里程碑**:
  - `0bd4576` Layer-0 契约 `schemas.py`、单调 `CausalClock`、`FlowAggregateDiffer`（10k LRU）与 DuckDB `SessionQualityChecker`
  - `54be5c0` 参数化 RTH 多周期重采样器（`1m..60m`）与 `SPY` 基差抗毛刺 `SPX VWAP` / `0DTE Flow-VWAP`
  - `3edf795` / `44efd76` 纯 stdlib ACT/365 解析 1/2/3 阶 BSM、Dealer/Standard OI GEX 融合、坍缩墙防护、5m `STRUCTURAL_SHIFT` 与双 `±1σ`
  - `c71d814` 参数化 `C净/P净` 滚窗、累计 `NET ASK-BUY BIAS`、0DTE 行权价阶梯、`净Delta` 推力与鲸鱼流
  - `0965388` / `506ba1c` / `d5e303b` `DarkPoolLevelsEngine`、`PluginRegistry`、`CoreEngine`、`RelayLiveFeed`（`seq`+LRU 衔接）、`ParquetReplayFeed`（`2026-12-04` 25.6 万事件 `6.50s` 回放）与 AST 单向依赖守卫
  - `36463e6` / `d56ef34` / `1d18632` / `0b94e4d` / `2e853e1` / `a3d6a1d` (`v1.1` **空间势能场 v1** — Build `[x]` | Learn `[ ]`) 纯 stdlib 加权 PAVA 保凸 Breeden-Litzenberger RND 非对称概率锥、双轨量纲隔离 `HybridGexEngine`（Surface 重估 + O(1) `ws_flow` 流桶 + Orb 权威轨 + $\partial_t G$）、`SpatialFieldEngine` (`spatial_field.v1`)、Pro+ 双轨 `CoreEngine`/`Feeds` 路由与零 CDN 离线诊断报告 `tools/build_spatial_report.py`
  - (`v2.1` **Greek 连续曲面与动态风险引擎** — Build `[x]` | Learn `[ ]`) 纯 stdlib Black-76 `GreekSurfaceEngine`（`erfc` 尾部精度、$\kappa=1.0$ 校准、0DTE `anchor_atm_iv` / 次到期 moneyness $O(\log M)$ 映射、`GammaColumnStore` 1m 冻结列与动态 `y_grid` 扩充）、中值滤波动态 `Vanna Flip` 与 IV 门控告警、做市商调仓合力 HUD（Gamma/Vanna/Charm 拆分）、尾盘 60m 移箱监控与 `-CEX` 估算层
- **关联对话**:
  - [Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
  - [空间势能场 v1 架构设计与落地 (core v1.1)](conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438)
  - [Greek 连续曲面与动态风险引擎 v2.1 设计与落地](conversation://542eb34a-3f04-4cba-9360-863237460d76)
- **30 秒原理图解**:
  - 严格遵守四层单向依赖 DAG：Layer 1 四个独立子域（`market_bars` / `options_math` / `flow_pulse` / `darkpool`）禁止相互 import，仅由 Layer 2 `CoreEngine` 统一编排、注入 `delta_lookup` / `spx_spy_ratio` / `darkpool_levels` 并在独立插件命名空间下输出状态快照。
  - 实盘 `RelayLiveFeed` 与历史 `ParquetReplayFeed` 共用完全一致的 `CoreEngine` 计算管线，所有指标均基于交易所事件时间（UTC -> ET）与 ACT/365 剩余时间计算。
  - **v1.1 空间势能场架构**:
    ```text
    Pro / Pro+ Heatmap + Orb + 0DTE ws_flow ──► HybridGexEngine (Surface $10^9 隔离重估 + O(1) 流桶 | Orb $10^7 权威位 + ∂_t G)
                                                                │
    60s 0DTE chain_snapshot ──► RndConeTracker (加权 PAVA 保凸 BL-RND + τ<5m BSM 回退) ──► SpatialFieldEngine (spatial_field.v1)
                                                                                                    │
                                                                             CoreEngine (默认保留 M1 6 键) / tools/build_spatial_report.py
    ```
  - **v2.1 Greek 连续曲面架构**:
    ```text
    Pro/Pro+ Heatmap + 0DTE Flow + VolSurface ──► GreekSurfaceEngine (Black-76 erfc + 1m GammaColumnStore 动态扩格)
                                                        │
                              ┌─────────────────────────┼─────────────────────────┐
                              ▼                         ▼                         ▼
                     Gamma 连续热力面          动态 Vanna Flip (中值滤波+IV门控)   调仓合力 HUD / 尾盘移箱 / -CEX
    ```
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么 `SPX` 的合成 VWAP 和暗池水位都要从 `SPY` 通过 `EMA(SPX/SPY)` 映射，还要加 60 笔滑动中位数 `±0.5%` 过滤？
     - **参考答案**: 现金指数 `SPX` 本身没有股票成交量和暗池 print，只能借同标的 `SPY` 的 RTH 成交价量与暗池聚簇按实时基差投影；而 `2026-12-04` 实盘归档中 `SPY` 存在 `739.297`（`condition=124`）场外毛刺单，不加 RTH 窗与中位数带过滤会把整天 VWAP 拉偏。
  2. 为什么要求 Layer-1 四个域模块（`market_bars`、`options_math`、`flow_pulse`、`darkpool`）之间零互引，并专门写 AST 单测强制校验？
     - **参考答案**: 随着后续细化数学假设或叠加 M2–M5 策略，兄弟模块互相 import 会形成网状耦合，改一个指标引发连锁 Bug；由 Layer-2 `CoreEngine` 通过闭包/参数注入跨模块数据，能保证任意单域可独立测试和替换。
  3. 为什么 `HybridGexEngine` 要把 `dealer_heatmap`（Surface Track）与 `dealer_gex`（Orb Authority Track）彻底隔离，严禁把 Orb 数值直接减或覆写到 Heatmap 曲面上？
     - **参考答案**: `2026-12-04` 与 `2026-12-07` 实盘归档证实 `dealer_heatmap` 是 `$10^9` 级别的 per-1%-move 美元 Gamma，而 `dealer_gex` 是 `$10^6–$10^7` 级别的 Orb 日内模型且同秒可与 Heatmap 符号相反；两者量纲与口径不同，隔离为双轨并在异号时显式输出 `model_divergence`，才能兼顾同量纲实时流修正与 60s 权威墙位跟踪。
  4. 为什么 `RndConeTracker` 在做 Breeden-Litzenberger 二阶差分前要加权 PAVA 保序投影，且在尾盘 $\tau < 5\text{ min}$ 显式回退 BSM？
     - **参考答案**: 实盘 0DTE 盘口买卖价差与跳价会破坏期权价格曲线的离散凸性，直接二阶差分极易产生负概率密度或分位数逆序；加权 PAVA 在 $O(N)$ 纯 stdlib 内强制离散斜率单调，保证严格非负密度与单调分位数，而尾盘 $\tau < 5\text{ min}$ 有效 OTM 行权价急剧萎缩，显式回退 BSM 可避免数值尖刺或崩溃。
  5. 为什么 `GreekSurfaceEngine` 对 `0dte` 与 `next`（次到期）槽位采用不同的 IV 映射策略，并在现货大涨大跌时动态扩展 `y_grid`？
     - **参考答案**: `0dte` 底仓以当日锚点 `anchor_atm_iv` 平移可保留盘中偏斜形态且避免近到期行权价剧烈漂移；`next` 槽位受跨日现货偏移影响更大，按 moneyness 映射可防止高/低行权价 IV 错配。当现货单边突破初始网格（如 >4%）时，动态扩展 `y_grid` 并对历史冻结列补零，可确保热力面与 Flip 求解不被边界截断。
  6. 为什么 `v2.1` 只输出动态 `Vanna Flip` 参考线而不渲染全屏 2D VEX 热力面，且对 `on_spot_tick` 与 WS 推送做惰性/增量优化？
     - **参考答案**: 全屏 VEX 热力面在盘中对 IV 噪声高度敏感且与 Gamma 热力面视觉重叠，仅计算净 VEX 变号点并配合中值滤波与 IV 门控可提供干净的波动率拐点信号；同时 `on_spot_tick` 跳过空槽位并逆序检索 `vol_history`，服务端按客户端 `last_greek_col_seq` 省略未变冻结列，避免万级回放 tick 卡顿与无效 WS 带宽浪费。

### `web` — 暗黑三栏 SPX 0DTE 作战室 (Phase 3)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `relay` + `core` -> `FastAPI (<=4Hz WS + 单连接 DuckDB)` -> `Lightweight-Charts v5 + Canvas2D LayerRegistry`
- **已完成里程碑**:
  - `b77f0f6` / `acf5e23` FastAPI 服务端（`GET /api/sessions`、`/api/state`、`POST /api/playback`、`WS /ws/stream`、`GET /dev-map`），进程级单 DuckDB 连接共享与 `<= 4 Hz` 合并广播 + 即时 `STRUCTURAL_SHIFT`
  - `0f13b29` / `5fb5cd0` / `f1f4890` 零构建暗黑三栏终端（本地 vendored `lightweight-charts v5.3.0`、13 开关持久化 `LayerRegistry`、`ISeriesPrimitive` Canvas2D GEX/暗池/低干扰 `±1σ` 背景锥、左轴联合锁定 `C净/P净` 虚线、同步底部 `NET ASK-BUY BIAS` 副图、行权价阶梯与鲸鱼流）
  - (`v2.1` **Greek 连续曲面前端图层与 HUD** — Build `[x]` | Learn `[ ]`) 新增 `Gamma曲面`、`Vanna Flip`、`尾盘CEX`（含静态 IV 徽章与 `right_bars` 自动避让）Canvas2D Primitives、`做市商调仓合力 HUD`（含带符号尾盘移箱与快照延迟告警）、`0DTE ↔ 次到期` 槽位切换及 `/api/greek-surface/matrix` + WS `col_seq` 增量去重
- **关联对话**:
  - [Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
  - [Greek 连续曲面与动态风险引擎 v2.1 设计与落地](conversation://542eb34a-3f04-4cba-9360-863237460d76)
- **30 秒原理图解**:
  - 后端 `WarRoomController` 用 250ms 合并推送把高倍回放（`60x`）压到 `<= 4 Hz` 防止浏览器掉帧，同时对 `STRUCTURAL_SHIFT` 事件立即直推；客户端切换周期/窗宽时直接发 WS `subscribe` 消息热切换，无需断连重连。
  - 前端零 Node/打包器依赖，每层图形独立为 `ISeriesPrimitive` 或 `LineSeries` 接入 `LayerRegistry`，K 线倒计时用服务端 `clock_epoch_ms` + `performance.now()` 相对增量推进，完全免疫 Mac 本地时钟偏差。
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么前端关闭 `C净 虚线` 或 `P净 虚线` 其中一条时，左 Y 轴刻度不会重新伸缩跳动？
     - **参考答案**: `web/static/js/primitives/bands_vwap.js` 为 `cNetSeries` 和 `pNetSeries` 绑定了共享的 `autoscaleInfoProvider`（`_combinedCpAutoscaleInfo`），无论单开还是双开，左轴始终按当前可见区间内 `C净 ∪ P净` 的联合极值定标，从而保持视觉基准稳定。
  2. 为什么 `web/server.py` 要把 `SessionQualityChecker` 和 `ParquetReplayFeed` 统一到同一个 DuckDB 连接和 `RLock` 下？
     - **参考答案**: 两者默认都会各自申请 `memory_limit='8GB'` 的内存 DuckDB 实例；在 16G Mac 上若同时打开多个连接容易触发内存争抢，统一为 `WarRoomController` 持有的单连接 + `RLock` 既严守单进程单 DuckDB 铁律，又在 `lifespan` 关闭时干净回收资源。

### `apps` — 0DTE 蝴蝶与个股跳板雷达 (Phase 4)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `core` -> `apps` -> `Webhook / 看板推送`
- **核心目标**: SPX 0DTE 收盘预测与蝴蝶策略推荐、个股跳板/悬崖爆发模拟雷达。

### `intel` — 低频外部情报采集 (Phase 5A)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Dell / Mac`
- **数据流向**: `X 精选大V / 官方文件 / 宏观日历` -> `intel (独立低频进程)` -> `data_lake/intel/`
- **核心目标**: 与盘中高频期权录制彻底进程隔离，统一元数据信封落盘，不污染主数据流。
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)

### `context_simulator` — 期权+情报融合 LLM 概率路径沙盘 (Phase 5B)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `core (期权硬边界)` + `intel (叙事与事件)` -> `LLM 推演` -> `data_lake/simulations/` + `web`
- **核心目标**: 按 Ticker 将期权定价边界（Expected Move / Call & Put Wall / Zero Gamma）与事件叙事融合，输出带触发条件与概率的路径树，并落盘做收盘后概率校准闭环。
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
