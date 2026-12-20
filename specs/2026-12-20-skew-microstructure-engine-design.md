# 多平面 Skew 微结构影子引擎、无污染旁路采集底座与双轨实时 A/B 对照架构设计规格书（`skew_micro.v1`）

- **日期**: 2026-12-20
- **分支 / Worktree**: `agy/skew-microstructure` (`.worktrees/agy-skew-microstructure`)
- **状态**: 待终审（涵盖 Phase 0 无污染旁路 Collector/Relay 底座 + Phase A `skew_micro.v1` 核心引擎与交互调参台 + Phase B Mac 老对照 vs 新影子实时/回放 A/B 比对台）
- **目标模块**:
  - `collector/`（Dell 8G 无污染旁路加固：单一后台异步写盘线程池、单次序列化复用、`ws.option-quotes` 空合约拦截与 `200` 合约三平面 `200ms` 尾沿双策合帧器、`ThinRelayHub` 快照/流双通道隔离与 `?batch=1` 协商微批、`WS[flow]` 断流 REST 自动补洞至旁路表、子频道独立静默看门狗与 `09:25 ET` 预热换约、全量 `DiscordNotifier` 注入与子协程 Supervisor、`limit=600` 宽翼单页双切与配额保护多平面轮询、`09:20 ET` 宏观/分红/财报参考采集）
  - `core/variance_clock/`（Layer-1 纯 stdlib 独立子包：美东交易日历、日内 U 型密度与 BV-FFF 离线校准、16:00 竞价离散质量、事件跳变方差无模型分离）
  - `core/vol_surface/`（Layer-1 纯 stdlib 独立子包：4 阶盘口清洗与 Hildreth 无套利凸锥投影、Jäckel/erfcx 双模 IV 反推、序列锚定无套利 eSSVI + SVI-JW 后备、含微笑曲率项的 SSR 正则化影子 Greeks、跨平面纯净耦合因子）
  - `core/quote_microstructure/`（Layer-1 纯 stdlib 独立子包：20 日 ToD Vega 点差 MAD 标准分与冷启动守卫、`ws_l1`/`mid_only` 自适应无造数三联平价楔形、单腿 OOI 与 `SweepFlowVPIN` 双阈值 Schmitt 迟滞锁存）
  - `core/skew_funnel/`（Layer-2 **100% 纯 stdlib** 五层过滤漏斗 F0–F4、`limit=600` 慢速骨架 + `200ms` L1 快速热覆盖状态机、零硬编码自描述超参协议 `SkewExperimentConfig` + `ParamControlSpec`、`CoreEngine` 时钟隔离按需插件 `skew_micro`、以及纯内存双引擎四维比对计算核 `ab_compare.py`）
  - `core/engine/feeds.py`（`RelayLiveFeed` 零每帧 Task 开销循环、兼容 `_InMemoryWs` 单测桩、单帧与 `batch_mode=True` 微批解包、客户端连续 `client_seq` 丢帧检测、`ParquetReplayFeed(include_shadow_sidecars=True)` 零分块漂移旁路合并与影子扩展订单流列投影）
  - `tools/`（含 DuckDB/Parquet/HTTP I/O 适配层：`skew_backtest_lab.py` 两阶段特征帧缓存与因果扫描、`backfill_multiplane_chains.py` 美东无时区安全 `5m` 多平面回补、`run_skew_sweep.py` 网格扫描 CLI、`build_skew_tuner_report.py` 零 CDN 交互式 Switch/Slider 调参台、`run_shadow_ab.py` 实时/回放双引擎 A/B 对照运行器、`build_shadow_ab_report.py` 新老 Greeks/Skew/信号零 CDN 对照报告生成器、`sync_dell_archive.py` 扩展至 28 天保留窗口）

---

## 1. 意图、目标与反目标（Intent, Goals & Anti-Goals）

### 1.1 核心意图（The Why）
现役系统（M1 作战室、`SpatialField v1.1`、`GreekSurface v2.1`）基于单平面 `SPX 0DTE` 的 `ACT/365` Black-76 计算（次到期槽位借用 `0DTE` IV 近似），未接入 `ws.option-quotes` 实时 L1 挂单量，且上游采集曾发生 `12-17` 空合约脏行膨胀与 `12-18` `WS[flow]` 静默断流。

本次升级旨在：**在不破坏现役任何模块与既有 13 张 Parquet 归档表、不增加 Dell 8G Windows 硬件压力的前提下，构建数据供给拉满的 `skew_micro.v1` 多平面影子引擎，并在 Mac 16G 上让“现役老链路对照组（Control）”与“满血新链路影子组（Shadow）”同吃同一时刻实时流（及历史归档流）**，用实证数据逐项比对：
1. **回归安全性**：新采集旁路与新插件开启前后，现役 M1 / `SpatialField v1.1` / `GreekSurface v2.1` 输出是否 100% 零意外漂移；
2. **Greeks 与曲面精度**：方差时钟 + 无套利三平面 eSSVI + 含曲率项 SSR 影子 Greeks 相比现役 `ACT/365` Black-76 在尾盘奇点抑制、现货急跌对冲与跨期偏度刻画上的真实差异；
3. **信号质量**：F0–F4 五层微结构漏斗信号相比现役结构位移/Vanna Flip 信号在 `5m–60m` 窗口的胜率、MFE/MAE 与误报过滤率，最终由人工依据比对证据决定是否切换主引擎。

### 1.2 目标（Goals）
- **G1（影子引擎数据供给最大化）**：吃满 `200/200` 免费 `ws.option-quotes` 实时名额（`0DTE 110 + 7D 50 + 30D 40`，`200ms` 尾沿无损 L1 挂单量与报价直推 Mac），并将 REST `options.chain_snapshot` 单页宽度提至 `limit=600`（`0` 额外配额，覆盖深至 `5Δ` 远翼），补齐 SPX `7D/30D`、个股括号 `(7D, 30D)`、断流 `flow` 补洞与盘前 `SOFR/分红/财报/宏观日历`。
- **G2（Dell 8G 减负与高可靠自愈）**：消除主事件循环同步磁盘 `write/flush` 与双重序列化，补齐子频道静默看门狗、全量 Discord 告警与子协程 Supervisor，使 Dell 盘中 CPU/I/O 抖动**不升反降**，且每日新增磁盘体积受控（`ws_option_quotes` Parquet `< 80 MB/天`）。
- **G3（同一个 `data_lake/archive/` 同构无损分表）**：公共底表只存一份且 Schema/频率一字不改；新增维度存为同级标准 Hive Parquet V2 分表，老模块按白名单物理隔离读取，不同频率表按交易所真实 UTC 事件时间戳因果对齐，零相互干扰。
- **G4（Mac 16G 同源双引擎 A/B 对照闭环）**：同一 Mac 进程同时驱动 `ControlEngine`（老频道单帧）与 `ShadowEngine`（`?batch=1` + 多平面 + 5Hz L1），实时输出既有模块零回归校验、新老 Greeks/Skew/信号四维比对账本与可视化报告。

### 1.3 非目标（Non-Goals）
- 在人工完成 A/B 验收拍板前，**不替换、不下线**现役 M1 作战室的 `GreekSurface v2.1`、`SpatialField v1.1` 或现有前端默认图层。
- **不在 Dell 8G 上运行**任何 eSSVI 曲面校准、影子 Greeks 计算或双引擎比对任务（Dell 严格保持纯采集 + 哑管道 Relay）。
- 本阶段不涉及券商实盘自动下单接口。

### 1.4 反目标（Anti-Goals —— 即使代码跑通也视为失败的红线）
- **AG1（污染现役 `chain_snapshot` 语义）**：严禁把 `SPX 7D/30D` 期权链混入现役 `"chain_snapshot"` 频道或 `rest_chain_snapshot.jsonl`（现役 `CoreEngine._handle_chain` 固定用当日 0DTE 剩余秒数反推 SPX 期权链，混入远期链会直接算崩 `EM Bands`、标准 OI GEX、`RndConeTracker` 与 `RelayBootstrapCache`）。
- **AG2（破坏老客户端协议或 `EodArchiver` 扁平表）**：严禁对未传 `?batch=1` 的老 Relay 客户端默认发送批量帧；严禁把嵌套 `option_quotes_batch` 对象直接写进 `ws_option_quotes.jsonl` 破坏扁平列复合排序与 Bloom Filter。
- **AG3（违反夜航社连接/限流红线或裁剪全量 `ws_flow` 落盘）**：严禁对同一夜航社 WS 入口发起第 2 条连接（触发 `4409` 互踢）；严禁突破 `<= 45 RPM / <= 3 并发 / flow REST 单并发锁` 或击穿月配额保护线；严禁在上游 WS 落盘层启用 `FLOW_FILTER_TICKERS` 导致全市场历史 `ws_flow` 永久缺失。
- **AG4（违背核心数学与零依赖铁律）**：严禁在 `core/` 引入 `numpy`/`scipy`、严禁 Layer-1 兄弟包互引、严禁在无挂单量时伪造 `bid_size=1`。

---

## 2. 硬性工程约束与架构选型（Constraints & Approaches）

### 2.1 硬件与 API 边界
- **双机分工**：Dell Windows（8G RAM / 512G SSD，原生 `.venv`，禁止 Docker，盘后 DuckDB `memory_limit=1500MB, threads=1`）仅运行单进程 `collector + ThinRelayHub(:8765)`；Mac（16G RAM）运行 `CoreEngine`、双引擎 A/B 对照器、两阶段回测与网页面板（本工作树端口 `8002`）。
- **跨平台规范**：统一 `pathlib.Path`、显式 `encoding="utf-8"`、统一 `zoneinfo.ZoneInfo("America/New_York")`（保留 `tzdata`）。
- **夜航社计费与限流事实（核对至 `2026-12-20`）**：
  - 全账号共享 `100,000 units/月`（Pro）、`60 RPM`、`5` 并发（`flow` REST `1` 并发）；采集器严守 `<= 45 RPM`、`<= 3` 并发、`_flow_lock` 串行锁。
  - `ws.option-quotes` 上限 **`200` 合约**（`0 units`，单连接每日总出口上限 `20 GB`）；`options.chain_snapshot` 单页 `limit` 支持 **`1..1000`**（每成功页固定 **`5 units`**，自动合并 `SPX` + `SPXW` 根代码并返回真实 OCC `contract_symbol`，盘中动态生成故 `304` 命中率近 0，配额预算须按实打实 `5 units/页` 核算）。

### 2.2 架构方案比选（Approaches Considered）
1. **方案 A（已选定）：Dell「单连接双轨旁路无污染底座」+ Mac「双引擎同源实时/历史 A/B 对照台」**
   - Dell 维持单进程单套上游连接，落地异步批量写盘与看门狗/告警加固（降低 Dell 负载）；老频道与 13 张老表保持 100% 原样；新增宽翼多平面链、200 合约 5Hz L1 批次、断流补洞与盘前参考数据全部走独立旁路频道（配合 `/relay?batch=1`）和同级旁路新表。Mac 同时建立老协议 Control 连接与新协议 Shadow 连接，同源实时比对。
2. **方案 B（弃用）：完全不动 Dell 老采集器 + Mac 旁路 `--rest-only` 补拉**
   - 虽首日免更 Dell，但影子引擎拿不到 `200` 合约三平面 `200ms` 尾沿真实 L1 挂单量（只能吃老 60 合约 1s 前沿残缺报价或被迫退化 `mid_only`），无法发挥最高准确率；且 Dell 同步 `flush` 卡顿、单队列挤丢快照与 Poller 漏告警隐患继续存在，双机分拆 REST 还会争抢 45 RPM 限流池。
3. **方案 C（弃用）：本地上游 WS 分流代理 + Dell 双 Collector / 双 Relay 进程**
   - 在 Dell 8G 上双倍写盘、双倍内存与双倍盘后 DuckDB 归档直接违背硬件减负要求，且无法同时跑两套 REST 轮询器而不翻倍消耗月配额。

---

## 3. Phase 0：Dell 无污染旁路 Collector 与 ThinRelay 加固规格

### 3.1 同一个 `data_lake/archive/` 下的同构分表与因果对齐规范
所有原始 JSONL 经 `EodArchiver` 统一转换为单层 Hive 分区 `data_lake/archive/<stream_name>/session_date=YYYY-MM-DD/part-0.parquet`（Parquet V2 + ZSTD + SBBF Bloom Filter）：

| 分组 | 表名（`stream_name`） | Relay 频道 | 写入规则与采样频率 | 消费方 |
| :--- | :--- | :--- | :--- | :--- |
| **公共底表**<br>（Schema 与语义 **100% 零改动**） | `ws_index_price`, `ws_stock_trades`, `ws_flow`（全市场全量保留）, `rest_dealer_gex`, `rest_dealer_heatmap`, `rest_darkpool_levels`, `rest_dealer_gex_live`, `rest_dealer_heatmap_live_gex`, `rest_dealer_heatmap_live_vex`, `rest_dealer_gex_history_1m`, `rest_bars_1m`, `rest_volatility_*` | 原频道名 | 与现役完全一致（仅底层改为后台异步线程批量落盘） | Control + Shadow 共用 |
| **老期权链表**<br>（**100% 保持老契约**） | `rest_chain_snapshot`（仅 SPX `0DTE` **距 `underlying_price_usd` 最近的 `200` 个合约并重排 `strike_usd ASC`**；严禁对按行权价升序排列的 `limit=600` 返回直接做 `contracts[:200]` 切片以免切丢 ATM 合约！）<br>`rest_chain_greeks`（老个股近端 `0–3D` 2 到期，`1800s`） | `chain_snapshot`<br>`chain_greeks` | 保持 `180s` / `1800s` 与原字段不变，保护现役 `_handle_chain` 与 `<2MB` `RelayBootstrapCache` | Control（Shadow 仅在缺旁路表时回退读取） |
| **旁路新表 1**<br>（净化三平面 L1） | `ws_option_quotes`（保持**与历史归档 100% 一致的无 `ticker` 扁平行 Schema**：`contract_symbol, quoted_at, bid_usd, ask_usd, mid_usd, bid_size, ask_size, _received_at`，确保 `EodArchiver` 以 `contract_symbol` 为首层排序键并维持高压缩率） | `option_quotes_batch`（`?batch=1` 5Hz 批次直推） | 剔除空 `contract_symbol` 脏行且仅订 `SPXW` PM 结算根；**Relay 侧 200ms 全量无损直推，磁盘侧价变 200ms 直写 / 纯量变须同时满足 `abs(Δsize)>=10` 且相对跳变 `>=25%` 才 200ms 写，否则 1.0s 合并落盘** | Shadow 专用 |
| **旁路新表 2**<br>（宽翼多平面链） | `rest_chain_snapshot_multiplane`（每行含 `_polled_at, ticker, plane_slot, expiration, dte_calendar, source, data`） | `chain_snapshot_multiplane` | SPX `0DTE`（`180s`, `limit=600` 复用同次请求）+ SPX `7D/30D`（巡航 `600s` / 充裕档 `300s`, `limit=600`）+ 独立配置 `MULTIPLANE_EQUITY_TICKERS=("TSLA","MU","BE")` `7D/30D`（`780s`, `limit=400`，绝不回退至含 ETF 的 7 标的全集） | Shadow 专用 |
| **旁路新表 3**<br>（断流增量补洞） | `rest_flow_gapfill`（每行结构与 `ws_flow` 同构，附 `_gap_window_start, _gap_window_end`，`EodArchiver` 同走 `_convert_flow_chunked` 按 `aggregate_id` 分桶去重） | `flow_gapfill` | 仅在 RTH `WS[flow]` 断线重连且缺口 `>= 5s` 时按 `direction="desc"` 倒序翻页补齐核心标的缺口 | Shadow 专用（经 `aggregate_id` 去重融合） |
| **旁路新表 4**<br>（盘前参考基准） | `rest_macro_reference`（扁平固定列 `_polled_at, session_date, kind, ticker, as_of_utc, payload_json`） | `macro_ref` | 每日 `09:20 ET`（或盘中首次启动缺失时）拉取一次，全天 `< 10 units` | Shadow 专用 |

- **跨频率零干扰时间对齐机制**：磁盘绝不做跨表强行对齐或重采样；老 `ParquetReplayFeed` 继续只读固定 9 张老表白名单；新影子回放/实盘按每条记录自带的上游真实源时间戳（`quoted_at` / `executed_at` / `as_of` / `source_at`）因果归并，内部以**“低频 `limit=600` 全链定三平面骨架 + 高频 `200ms` L1 热更新 `200` 核心合约”**协同推进，F0 按各平面独立核验 `quoted_at` 新鲜度。

### 3.2 P0 防拥堵与保真底座
1. **单一后台异步写盘线程 + 低频同步直刷兼容 + 全局排空栅栏（`collector/storage.py` & `eod_archiver.py`）**：
   - 新增进程级共享 `AsyncDiskFlusher`（1 条后台写盘线程 + 有界缓冲），高频 WS 流（`flush_every > 1`）在主循环仅做 1 次 `json.dumps` 后 `O(1)` 塞入异步缓冲，后台按 **`250ms` 或 `64KB`** 批量 `write()+flush()`；低频 REST 快照写入器（`flush_every == 1`，每 `180s–1800s` 才写 1 行）保持同步即时落盘，既零主循环压力又确保全部既有 Poller 单测落盘即读零竞态。
   - 提供类级 `AsyncDiskFlusher.flush_all()` 全局排空栅栏，在 `EodArchiver.archive_session()` 与 `ThinRelayHub` `/today/{stream}` 读取前强制排空所有活跃异步缓冲；`EodArchiver._build_cleaned_sorted_query` 在时间排序层补齐 `quoted_at` 与 `occurred_at`，并对 `rest_flow_gapfill` 同样启用 `_convert_flow_chunked` 分桶去重。
2. **`ws.option-quotes` 脏帧硬拦截 + `SPXW` PM 根净化 + 三平面 200 合约分配 + 200ms 双策尾沿合帧器（`collector/ws_recorder.py`）**：
   - **OCC 合约硬校验与无 `ticker` 列保序**：归一化 `contract_symbol`（去 `O:` 前缀并大写）后必须匹配 `^[A-Z]{1,6}\d{6}[CP]\d{8}$`，否则直接丢弃；落盘记录严禁新增顶层 `ticker` 列（保持 `contract_symbol` 作为 `EodArchiver` Tier-0 首排序键与历史 Parquet Schema 一致）。
   - **第 3 个周五 `SPX`（AM 结算）与 `SPXW`（PM 16:00 结算）双根碰撞隔离**：实盘 `options.chain_snapshot` 在月度到期周五同时返回 `roots=['SPX','SPXW']`（同一行权价 4 条记录，且 0DTE 当日 `SPX` AM 根带周四死收盘价）。只要切片含 `SPXW` 合约，**200 合约订阅与 eSSVI 清洗一律只取 `SPXW` PM 结算根**；仅当远期切片无 `SPXW` 仅有 `SPX` AM 根时才保留 `SPX` 并显式标注 `settlement="AM_OPEN"` 交 `VarianceClock` 按到期日 `09:30 ET` 计有效时间。
   - **200 合约三平面动态分配（`110 0DTE + 50 7D + 40 30D`）**：
     - 优先使用首轮 `chain_snapshot_multiplane` 返回的真实挂牌 `SPXW` OCC 代码；盘前 `09:25 ET` 首轮快照未到前，**即便 `_latest_spx_spot is None` 也必须先无条件 `unsubscribe` 昨日残留过期合约**，有现货时再预热 `0DTE`，首轮快照到达后先 `unsubscribe` 差集再 `subscribe` 增量集（确保任一瞬时在订数 `<= 200`），且 SPX 偏移 `>= 20.0` 点时重锚 `0DTE`（未启用多平面旁路时保持原 `25.0` 点兼容老单测）：
       - `0DTE (110)`：ATM 附近 `±15` 档成对 `{C, P}`（`60` 个）+ 左尾深虚值 Put `35` 个（至 `~5Δ`）+ 右翼虚值 Call `15` 个（至 `~10Δ`）；
       - `7D (50)`：ATM `±5` 档成对 `{C, P}`（`20` 个）+ 虚值 Put `20` 个 + 虚值 Call `10` 个；
       - `30D (40)`：ATM `±4` 档成对 `{C, P}`（`16` 个）+ 虚值 Put `16` 个 + 虚值 Call `8` 个。
   - **200ms（5 Hz）尾沿双策合帧（防 1 手挂单闪烁膨胀）**：
     - 内存 `latest_bbo[contract_symbol]` 原地覆盖；后台 `200ms` 合帧循环运行时：
       - **Relay 侧（无损精度）**：`200ms` 内任何价格或挂单量更新均打包为 1 帧 `option_quotes_batch`（`<= 5 帧/秒`）推给 `?batch=1` 影子客户端；
       - **磁盘侧（Dell 减负）**：`bid/ask` 价格变化或首次出现立即在 `200ms` 周期展开为扁平行写盘；若价格未变仅挂单量变化，必须**同时满足 `abs(Δsize) >= 10` 且相对变化 `>= 25%`** 才按 `200ms` 写盘（拦截 `1 <-> 2` 手高频闪烁），否则按 `1.0s` 尾沿合并写盘。（未启动异步合帧循环的同步单测调用自动走即时同步回退，100% 兼容既有 `test_ws_option_quotes.py`）。
3. **`ThinRelayHub` 双通道优先级隔离 + 每客户端连续 `client_seq` + `?batch=1` 零重编微批（`relay.py` & `feeds.py`）**：
   - 每个 `_ClientSub` 保留 `.queue` 属性向后兼容老单测，同时新增高优免丢字典 `snapshot_lane[(channel, norm_ticker, subkey)]`（**支持 `norm_ticker == ""` 以缓存 `SOFR`/`economic_calendar` 等市场级 `macro_ref` 快照**）与环形 `stream_lane`；发送协程永远优先排空 `snapshot_lane`。
   - **消除过滤跳号伪丢包告警**：因全局 `_seq` 在按客户端过滤杂票前自增，Relay 为每个客户端维护连续单调 `client_seq` 与 `client_dropped_frames`；下游 `RelayLiveFeed` 仅在 `client_dropped_frames` 增长（真实发生 `stream_lane` 满溢淘汰）时记日志，且因 `snapshot_lane` 免丢无需高频重拉 `/snapshots`（若重连补拉快照则以 `seq=0` 仅应用 `snap_seq > last_seen_snap_seq` 的新快照，避免被 `CoreEngine.last_applied_seq` 误丢）。
   - **`RelayLiveFeed` 零每帧 Task 开销且兼容 `_InMemoryWs` 单测桩**：复用单一常驻 `stop_wait_task`，收到 `relay_batch` 时顺序喂入引擎后**每批只触发 1 次 `on_update`**，对无 `__aiter__`/`close()` 的内存测试假连接无缝兼容。

### 3.3 P1 中断自愈与无死角告警 + P2 精准配额预算门
1. **`WS[flow]` 断流 REST 倒序翻页自动补洞（严格遵循 `/v1/flow/trades` OpenAPI）**：
   - `/v1/flow/trades` **不支持时间起止参数（传未知参数报 HTTP 400）且单页上限 `limit=25`**；因此重连补洞固定传 `session_date=today, tickers="SPX," + ",".join(multiplane_equity_tickers), sort_by="occurredAt", direction="desc", limit=25`，经 `_flow_lock` 从最新成交向后翻页（单次最多 `8` 页 = `8 units`，每日最多 `10` 次），直到页末 `occurred_at < last_ts - 2s` 即停，客户端截取 `[last_ts - 2s, reconnect_ts]` 并反转为时间升序写入 `rest_flow_gapfill.jsonl` 及 `flow_gapfill`。
2. **`WS[market]` 三子频道独立看门狗与 `09:20 / 09:25 ET` 盘前边界守卫**：
   - 分别为 `index-price`（`60s`）、`option-quotes`（`60s`）、`stock-trades`（`120s`）维护 RTH 静默计时器；子频道静默先带内重发 `subscribe`，再静默 `30s` 才换 Token 重连并推 Discord 告警。
   - `09:20 ET` 参考采集：`SOFR` 查询 `[today - 14d, today]` 并取 `date <= session_date` 的最新有效值（防周一空页与未来日期行）；`stocks.dividends` 与 `fundamentals.stock_earnings` **仅对个股标的调用**（严禁传 `SPX/VIX` 触发 404）。
3. **全组件 `DiscordNotifier` 注入与顶层协程 Supervisor（`main.py`）**：`IntradayPoller`、`ProPlusPoller` 与 `ThinRelayHub` 全接入 `notifier`；`main.py` 为 5 个常驻任务包独立指数退避重启 Supervisor，并在顶层异常退出前 `await notifier.send_now(...)`。
4. **独立 `MULTIPLANE_EQUITY_TICKERS` 与月度 `100,000 units` 预算分级巡航**：
   - 现役采集基线约消耗 `~3,670 units/天`（`~80.7k/22交易日`）；为严防 `POLL_EQUITY_TICKERS` 留空回退至全部 7 只 `STOCK_TICKERS` 击穿 100k 月配额，旁路个股单独绑定 `MULTIPLANE_EQUITY_TICKERS`（默认严格为 `("TSLA", "MU", "BE")`）。
   - 鉴于 SPX `7D/30D` 已有 `50+40` 个 `0 配额` 5Hz WS 合约实时覆盖核心网格，旁路 REST 采用**总额度感知的四档巡航**：
     - 无限额度（`is_unlimited`）或月余量 `>= 55,000`：高频档（SPX `7D/30D` `300s`、3 个股 `7D/30D` `720s`）；
     - 常规有限 Pro 巡航档（月余量 `25,000 .. 54,999`）：标准档（SPX `7D/30D` `600s` = `390u/天`、3 个股 `7D/30D` `780s` = `900u/天`，均严格满足 F0 `< 900s` 时效门，22 日总计仍在 100k 红线内）；
     - 省流预警档（月余量 `15,000 .. 24,999`）：SPX `7D/30D` `900s`、3 个股 `900s` + Discord 预警；
     - `< 15,000`：暂停旁路多平面 REST（保留 0 配额 200 合约 WS L1，`/capabilities` 标记 `paused_quota`）。

---

## 4. Phase A：`skew_micro.v1` 核心数学不变量与五层筛选漏斗

### 4.1 严守数据边界与三级无造数备用判据
1. **L1 挂单量与 `mid_only` 三联备用轨**：
   - 当合约具备 `ws.option-quotes` 实时 `bid_size` / `ask_size`（且未强制指定 `asymmetry_mode="force_mid_fallback"`）时，启用 `"ws_l1"` Stoikov 微观价格与同执行价平价楔形 `micro_wedge_zscore`（步长限幅 `0.5 * tick_size`）；
   - 当远翼/个股/历史回测切片无挂单量（`bid_size is None`）时，严禁伪造 `bid_size=1`，自动退化为 `"mid_only"` 算术中点并激活**基于真实价格与成交落点的三联备用判据**：
     1. **Cremers-Weinbaum 中点平价基差楔形（`mid_pcp_wedge_zscore`）**：以同步现货加滚动基差 $F_{basis}(t) = S(t) + \mathrm{EMA}(F_{pcp}-S)$ 锚定远期，检验同执行价中点平价偏离 $(C_{mid}-P_{mid}) - DF_\tau(F_{basis}-K)$；
     2. **跨翼点差偏斜与扣除影子 Delta 后的单边退让度（`spread_asymmetry_z` + `quote_retreat_asym`）**：联合双翼 ToD 点差标准分之差 $Z_{spread,P}^{OTM} - Z_{spread,C}^{OTM}$ 与扣除 $\Delta_{shadow}\Delta F$ 后的单边 Ask 上移占比，区分单边知情逆向选择与事件前双边对称扩点差；
     3. **`ws.flow` 扫穿顶层盘口渗透率（`nbbo_penetration_share`）**：统计单腿 `has_sweep=True` 大单成交于 `above_ask` / `below_bid`（或归一化盘口穿透度 $>0.85$ / $<0.15$）的成交量占比。
2. **单腿流、参考利率与归档质量守卫**：
   - 单腿流合并消费 `ws_flow` + `rest_flow_gapfill`（经 `FlowAggregateDiffer` 按 `aggregate_id` 增量去重），严格过滤 `kind == "order" and leg_count == 1 and not contains_stock_leg`，开仓权重按 `size_greater_than_oi` 硬标记或 `contracts / max(open_interest, 1)` 软加权；
   - 利率取 `SOFR / 100.0`，分红取 `stocks.dividends` 除息现值，事件方差跳变 $\hat{V}_m^e$ 由跨事件相邻到期切片总方差阶跃 $\max(w_{post} - w_{pre} - \hat{f}_{diff}(\tau_{post}-\tau_{pre}), 0)$ 无模型提取；
   - `TodBaselineStore` 有效历史非事件日数 `< min_tod_sessions`（默认 5 日）时返回 `z_spread=None`（置 `TOD_WARMUP`）；回测 `ArchiveSessionQualityGate` 自动拦截 `ws_flow` 残缺日（如未回补前的 `2026-12-18`）、禁止盘中引用 `21:20 UTC` 盘后 `rest_volatility_term`、剔除历史 `ws_option_quotes` 中 `contract_symbol IS NULL` 脏行并安全归一化 `ws_flow` JSON 漂移列。
3. **跨平台零新增依赖与 Layer-1 零互引**：
   - `core/` 100% 纯 Python 3.11+ 标准库；`variance_clock`、`vol_surface`、`quote_microstructure` 纳入 AST 单向依赖守卫，严禁与任何兄弟 Layer-1 模块互引；`CoreEngine(include_skew_micro=False)` 默认态对现役输出字节级零改动。

### 4.2 六处底层数学修正不变量（固化入单测）
1. **Hildreth 凸锥投影零行权价斜率修正**：引入固定左锚 $(K_0=0, C_0=DF\cdot F)$，约束 $-DF+\epsilon \le s_0 \le s_1 \le \dots \le s_{N-1} \le -\epsilon$ 且 $C_N \ge \epsilon$，等价于看跌原点割线单调不减 $K_{i+1}P_i \le K_i P_{i+1}$，确保合法 BSM 虚值 Put 曲线投影误差 `< 1e-10`。
2. **事件方差与扩散方差时钟分离**：`VarianceClock` 分离返回纯扩散 $\tau_{eff,diff}$ 与区间事件方差 $V_{event}$；净扩散波动率 $\tilde{\sigma}_i^{clean} = \sqrt{\max(\theta_i - V_{event,i}, \epsilon_w) / \tau_{eff,diff,i}}$，消除双重扣减（精确复现 `16.81% -> 15.40% -> 15.32%`）。
3. **物理时间 Charm 符号与流速修正**：$\mathrm{Charm}_{eff} = -\partial_{\tau_{reg}}\Delta_{BS} = +DF\cdot\varphi(d_1)\frac{d_2}{2\tau_{reg}}$，乘以瞬时方差流速 $\left|d\tau_{eff,diff}/dt_{min}\right|$ 输出 `charm_per_rth_min` 与 `charm_per_session`。
4. **SSR 影子 Gamma 补齐微笑曲率项**：$\frac{d^2\sigma_{eff}}{dF^2} = \frac{\partial_{kk}\sigma_{eff}(k) - (R_\tau\psi_\tau - \partial_k\sigma_{eff}(k))}{F^2}$，由 eSSVI 闭式一、二阶导数求得。
5. **双模反推与 `erfcx` 消抵消**：$\tau_{phys} \le T_{switch}$（默认 15m）采用 Jäckel (2017) 零迭代 Bachelier $\sigma_N$ + 四阶对数正态桥；$\tau_{phys} > T_{switch}$ 采用连分式安全 `erfcx` 虚值比值 + 三阶 Householder 迭代，$|d_N|>12$ 或时间价值低于半个 Tick 直接掩码。
6. **$SoS_{PL}$ 幅度与极性解耦**：拆分为陡峭度 $M_{SoS} = \ln(|\psi_{short}| / |\hat{\psi}_{short}^{proj}|)$ 与偏度极性 $P_{skew} = \mathrm{sign}(\psi_{short}) \in \{-1, +1\}$，兼顾 SPX 左尾恐慌与个股看涨偏度倒挂逼空。

### 4.3 快慢流融合状态机、五层漏斗（F0–F4）与两阶段交互调参台
- **快慢流融合状态机（`SkewMicroPlugin`）**：
  - 慢流 `chain_snapshot_multiplane` 建立 `(0DTE, 7D, 30D)` 宽翼（`limit=600`）报价与 OI 骨架；快流 `option_quotes_batch`（`200ms`）按 `contract_symbol` 原地热更新最新 `bid/ask/bid_size/ask_size/quoted_at`；
  - 曲面重校准采用**节拍 + 事件双触发**：默认每 `1000ms`（1 Hz，可调至 `200ms`）或收到新单腿 `has_sweep=True` 扫单 / 新全链快照时立即触发一次 F0–F4 完整评估（单次纯 stdlib 三平面求解 `< 2 ms`，Mac CPU 占用 `< 0.5%`）。
- **F0–F4 五层漏斗**：
  - **F0（粗筛与时效门）**：拦截盘前 `09:30:00 ET` 退化帧、休市帧、各平面 `quoted_at` 超龄切片（现货 `<=10s`、0DTE `<=240s`、7D/30D 锚点 `<=900s`）及到期括号缺失（SPX 需 `0DTE + 7D∈[4,11]d + 30D∈[21,45]d`；个股需 `7D + 30D`）。
  - **F1（盘口卫生与静态无套利门）**：4 阶清洗 + SOFR 锚定 Huber IRLS + 美式个股分红/BAW EEP 剥离 + Hildreth 凸锥投影 + 序列锚定 eSSVI（0DTE 残差超限自动切 SVI-JW 后备）；硬验 Durrleman $\min_k g(k) \ge -10^{-10}$、日历单调 $w_{i+1}(k) \ge w_i(k)$、李氏翼部斜率 `< 4`。
  - **F2（微观四态剥离门）**：互斥路由 `TOD_WARMUP`、`PRE_EVENT_SYMMETRIC_WITHDRAWAL`（事件前冻结追单）、`TOXIC_ADVERSE_SELECTION`（放行至 F3）、`INVENTORY_QUOTE_FLEX_REVERSAL`（分流至波动率均值回归轨）、`MIDDAY_OR_NORMAL_DIURNAL_FLOW`（静默拦截）。
  - **F3（跨期净方差与幂律偏度确认门）**：核验剥离事件后的 $R^{IV}_{0/7,clean}$、远期凹度 $\mathcal{K}_{fwd}$、幂律 $M_{SoS}$、$\Delta\widetilde{RR}_{25,0-30}$ / $\Delta\rho_{0-30}$ 及个股 `7D/30D` 看涨偏度倒挂。
  - **F4（做市商净 Gamma 门控与防抖输出门）**：结合 `NetGEX` 符号与实测粘性比楔形 $\Delta SSR_t$ 施加负 Gamma 脆弱性放大或正 Gamma 阻尼，经 `debounce_sec` 持续确认与 `signal_cooldown_sec` 冷却后输出完整 `SkewSignalPacket`（含逐层 `FunnelTrace`）。
- **两阶段特征缓存与单文件零 CDN Switch/Slider 调参台**：
  - 全部显式与潜在超参统一由 `SkewExperimentConfig` + `ParamControlSpec` 自描述导出（拆分 `stage1_hash` 与 `stage2_hash`）；Stage-1 Parquet 冗余缓存双翼（`25Δ/10Δ`）、双时钟（`variance_clock/act365`）、双微观轨（`ws_l1/mid_only`）与事件方差，使浏览器前端可在 `< 30 ms` 内实时拨动任何 Switch/Slider 重算漏斗与收益统计。

---

## 5. Phase B：Mac 双引擎同源实时与历史 A/B 对照台（Control vs Shadow）

### 5.1 同源双轨隔离运行架构（`core/skew_funnel/shadow_ab.py` & `tools/run_shadow_ab.py`）
在 **Mac 16G** 单进程内并列实例化两套物理隔离的引擎与数据源（支持 `--mode live` 直连 Dell `HUB_URL` 实时跑盘，以及 `--mode replay --session-date YYYY-MM-DD` 跑历史归档）：

1. **老链路对照组（`ControlArm`）**：
   - 实时流使用 `RelayLiveFeed(batch_mode=False, channels=DEFAULT_LIVE_CHANNELS)`（不订 `option_quotes_batch`、不订 `chain_snapshot_multiplane`、不订 `flow_gapfill`、不订 `macro_ref`）；回放流只读传统 9 张老表；
   - 驱动 `control_engine = CoreEngine(include_skew_micro=False)`，100% 复刻现役生产表现。
2. **新链路影子组（`ShadowArm`）**：
   - 实时流使用 `RelayLiveFeed(batch_mode=True, channels=SHADOW_LIVE_CHANNELS)`（开启 `?batch=1` 零 Task 微批，完整消费 `option_quotes_batch` 200 合约 5Hz L1、`chain_snapshot_multiplane` `limit=600` 宽翼三平面、`flow_gapfill` 与 `macro_ref`）；回放流读取公共底表 + 4 张旁路新表；
   - 驱动 `shadow_engine = CoreEngine(include_skew_micro=True, skew_config=config)`。

### 5.2 四维实时比对与零回归审计输出（仅写 Mac 本地 `data_lake/shadow_ab/`）
比对器按固定采样节拍（默认每 `1.0s` 快照点 + 任一侧发出信号时立即采样）生成结构化比对记录，写入 Mac 本地 `data_lake/shadow_ab/session_date=YYYY-MM-DD/`（`ab_timeseries.parquet`、`ab_signals.parquet`、`ab_summary.json`）并由 `tools/build_shadow_ab_report.py` 渲染单文件零 CDN 对照报告：

1. **维度一：既有模块零影响回归审计（`regression_guard`）**：
   - 实时比对 `ControlArm` 与 `ShadowArm` 中既有模块输出（`spot`、`vwap`、`gex_walls` 主墙/Flip、`em_bands`、`cp_net_flow`、`greek_surface` 0DTE Gamma/Vanna Flip）；
   - 验证旁路频道与 `SkewMicroPlugin` 挂载后，既有核心状态在同 `seq` 下 **0 异常污染、0 结构回归**（若出现非预期偏差立即标红报警）。
2. **维度二：Greeks 逐秒对照（`greeks_comparison`）**：
   - 同屏对比 SPX `ATM` 及 `25Δ Put / 25Δ Call` 处的：
     - **老对照组**：`ACT/365` Black-76 `atm_iv`、标准 `Delta_B76`、`Gamma_B76`、`Vanna_B76`、`Charm_B76` 及 `GreekSurface v2.1` 调仓合力 HUD；
     - **新影子组**：方差时钟净扩散 `clean_iv_0dte`（及等效 `act365_iv`）、含 SSR 与微笑曲率修正的 `Delta_shadow`、`Gamma_shadow`、物理时间流速修正后的 `Charm_eff`（`charm_per_rth_min`）及滚动实测 `realized_ssr`；
   - 自动量化两项核心指标：① **尾盘 `15:30–16:00 ET` ATM Gamma/Charm 奇点发散比**；② **下一 `1m / 5m` 现货与 ATM IV 真实变动下的局部 Delta+Vega 对冲残差 RMSE**（直接用市场真实走法检验谁的 Greeks 更准！）。
3. **维度三：Skew 与波动率曲面对照（`skew_comparison`）**：
   - 对比老对照组（单平面 `0DTE` `25Δ Put-Call IV` 差、`SpatialField v1.1` RND `asymmetry_ratio`）与新影子组（`0DTE/7D/30D` 三平面 eSSVI `theta/rho/psi`、剥离事件后的 $R^{IV}_{0/7,clean}$、归一化 $\widetilde{RR}_{25}$ 跨期差、幂律 $M_{SoS}$、极性 $P_{skew}$ 以及 `ws_l1` vs `mid_only` 微观楔形 Z-score）。
4. **维度四：信号触发与后验收益归因对照（`signal_attribution`）**：
   - 并列记录老对照组信号（`STRUCTURAL_SHIFT`、`FlipAlertEvent`）与新影子组 F4 信号（`DIRECTIONAL_TAIL_ALERT`、`VOL_MEAN_REVERSION`、`EQUITY_CALL_SKEW_INVERSION`）及 F0–F4 逐层拦截原因统计；
   - 随盘中后续行情推进，自动回填每笔信号触发后 `5m / 10m / 20m / 30m / 60m` 的真实指数位移（bps）、方向命中率、最大有利偏移（MFE）、最大不利偏移（MAE）与 IV 均值回归幅度，为你最终决定“切新引擎还是留老方案”提供直接数据依据。

---

## 6. 实施接口收口决策与留给实施层的自由度（Builder Calls & Freedom）

### 6.1 经独立盲点审计彻底封口的 11 项跨模块边界决策（Audited Boundary Invariants）
1. **`limit=600` 单次请求双切严禁直接 `contracts[:200]`**：因夜航社 `chain_snapshot` 返回列表按 `strike_usd ASC` 升序排列，老表 `rest_chain_snapshot` 切片必须先按 `abs(strike_usd - underlying_price_usd)` 选取距现货最近的 `200` 个合约，再按 `(strike_usd, right, contract_symbol)` 恢复升序并更新 `returned_contracts`，确保 ATM 核心行权价 100% 保留。
2. **第 3 个周五 `SPX` (AM) / `SPXW` (PM) 双根隔离**：凡切片存在 `SPXW` 合约，200 合约 WS 分配与 eSSVI 清洗一律只取 `SPXW` PM 根；仅纯 `SPX` AM 到期日才按到期日 `09:30 ET` 计 `VarianceClock` 时间。
3. **`IntradayPoller -> DualWsRecorder` 200 合约热切防越界**：首轮多平面快照经回调唤醒 `DualWsRecorder`，先 `unsubscribe` 差集再 `subscribe` 增量集（任一瞬时在订数 `<= 200`）；`09:25 ET` 即使 `_latest_spx_spot is None` 也先无条件退订跨日残留旧约。
4. **Relay 每客户端连续 `client_seq` 与空 `ticker` 快照保留**：`_latest_snapshots` 与 `snapshot_lane` 允许 `norm_ticker == ""`（保存 `SOFR`/`economic_calendar`）；用每客户端连续 `client_seq` + `client_dropped_frames` 区分过滤跳号与真实丢包，彻底避免误触发 `/snapshots` 风暴。
5. **`GET /v1/flow/trades` 无时间参数倒序补洞**：严格使用 `session_date=today, tickers="SPX,TSLA,MU,BE", sort_by="occurredAt", direction="desc", limit=25` 向后翻页至 `last_ts - 2s`，客户端裁剪反转后写 `rest_flow_gapfill.jsonl`（盘后同走 `_convert_flow_chunked` 去重）。
6. **`CoreEngine` 旁路时钟隔离与 `GreekSurfaceEngine` 只读 `peek=True`**：4 个旁路频道在 `CoreEngine.on_event` 中直派 `SkewMicroPlugin`，**绝不推进 `CoreEngine.clock` 或触碰老 `_handle_flow`**；`GreekSurfaceEngine.get_realtime_overlay(..., peek=True)` 在 A/B 抽检时不写入 5 点中位数滤波缓冲，配合同 `shared_seq` 水位对比，确保 `ControlArm` 与 `ShadowArm` 的既有模块输出零假阳性漂移。
7. **`ParquetReplayFeed(include_shadow_sidecars=True)` 零分块漂移与影子订单流补列**：回放 15m 分块锚点严格仅由老 RTH 流决定；开启影子旁路时：`ws_option_quotes` 在 `load()` 一次性按 `quoted_at` 预排游标（避免 26 次全文件重扫），同时为 `SkewMicroPlugin` 额外投影全标的/`7D/30D` 订单及 `size_greater_than_oi, open_interest, contains_stock_leg, nbbo_bid_usd, nbbo_ask_usd` 五列（老归档缺列自动补 `NULL`），老 `_handle_flow` 仍只收原过滤行。
8. **`ws_option_quotes` 无 `ticker` 列保序与 1 手闪烁死区**：落盘不加 `ticker` 列以保住 `contract_symbol` 首排序键；纯量变 200ms 写盘须同时满足 `abs(Δsize) >= 10` 且 `>= 25%`。
9. **Mac 盘中热启动与 28 天同步保留**：`tools/sync_dell_archive.py` 默认 `--days` 从 `6` 提至 `28` 以满足 20 个非事件日 `TodBaselineStore` 预热；盘中连入时按标的拉 `/today/ws_flow?ticker=<tk>&tail=20000` 并通过 `FlowAggregateDiffer`（按 `aggregate_id` 而非 `seq`）与实时 WS 无缝去重衔接。
10. **历史回补器美东无时区转换与 `5m` 粒度**：`tools/backfill_multiplane_chains.py` 默认以 `interval="5m"` 拉取（防 `1m` 预算截断至 7 个合约），并将上游返回的无偏移美东时间显式按 `ZoneInfo("America/New_York") -> UTC` 转换。
11. **`core/` 100% 纯 stdlib 物理边界**：`core/variance_clock`、`core/vol_surface`、`core/quote_microstructure` 与 `core/skew_funnel` 保持 100% 纯标准库（零 `duckdb`/`httpx` import）；所有 Parquet 缓存、DuckDB 扫描与双连接实时运行器统一放在 `core/engine/feeds.py` 与 `tools/`。

### 6.2 留给实施层的工程自由度（Left to the Builder）
- 内部私有辅助函数命名、纯 stdlib Hildreth 对偶坐标上升与 Brent 一维搜索的局部变量布局、HTML 调参台与 A/B 对照报告的暗黑 CSS 视觉排版细节（沿用仓库既有暗黑作战室配色风格）。
- `CollectorConfig` 新增 `.env` 可选开关的默认安全值（确保缺省 `.env` 下开箱即用，且可通过单一 `MULTIPLANE_SIDECAR_ENABLED=false` 一键切回纯老采集行为）。
