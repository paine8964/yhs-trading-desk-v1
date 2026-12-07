# Step 0 & Step 1 设计文档：Dell 采集 hub 升级 (`collector v0.5`) 与 Mac SPX 日作战基础引擎 + 看盘骨架 (`core` + `web` M1)

- **日期**：2026-12-07
- **覆盖范围**：整体 6 步路线图中的 **Step 0（Dell `collector v0.5` + WS 探针）** 与 **Step 1（Mac `core/` 底座 + `web/` M1 三栏作战终端）**
- **关联模块**：`collector`、`relay`、`core`、`web`
- **架构前提**：严格保持位置透明（Mac + Dell 双机局域网协同，未来改 `.env` 中 `HUB_URL=ws://127.0.0.1:8765/relay` 即可零代码迁移至单机 Mac Mini / Mac Studio）

---

## 1. 意图与背景（Why）

Phase 1（`collector v0.4` Hive Parquet V2 归档）和 Phase 1.5（`relay v0.1` 局域网广播）已在 Dell Windows 8G 上实盘跑通，且已通过 Mac 端连通测试并拿到真实归档样本（`2026-12-04` 全部 9 张 Parquet V2 表）。

接下来要建设面向 **SPX 0DTE 实盘作战** 的 Mac 端量化引擎与低延迟看盘终端，同时为后续的 `Flow Pulse`（M2）、`ICT-Pro-v10`（M3）、高阶 Greeks/RND 与多域共振剧本（M4）以及 `0DTE Liq/Flex` + 独立 `Skewbot` 服务（M5）打下**统一、无未来函数、实盘与历史回放同源**的底层地基。

通过对现有代码和 `2026-12-04` 真实数据的体检，Step 0 必须在 Step 1 前先消除 4 个实盘隐患：
1. `collector/relay.py` 目前存在同步阻塞读盘（`/today/{stream}` 在主事件循环读大 JSONL）、`tail=20000` 截断早盘、未按订阅过滤即做 `json.dumps()` 浪费 CPU、默认队列 500 开盘易满等问题。
2. `collector/yhs_rest.py` 存在真实分页 Bug（未读取 `_meta.next_cursor`，导致 `2026-12-04` 拉取 `rest_chain_greeks` 停在第 1 页仅存了 Call、漏了全部 Put）；同时 `chain_greeks(order=2)` 不含 `open_interest` 与 `delta/vega`。Step 0 修复通用分页逻辑，并把 SPX 盘中轮询切到 **`options.chain_snapshot` 第 1 页（ATM 优先、Call/Put 成对返回 200 合约，仅扣 `1 unit`）**，自带 `open_interest + bid/ask + iv + 1阶 Greeks`。
3. `2026-12-04` 真实 SPX `rest_dealer_gex` 样本实锤出现了 **墙体坍缩**（`spot=7322.05` 时 `call_wall = put_wall = 7350.0`），证明防坍缩守卫必须前置到 Step 1。
4. 用户在欧洲时区（CET），且并非 24 小时开着 Mac；因此需要 Dell 提供 `<2MB` 的内存级 `/bootstrap/{ticker}` 热恢复（带单调 `seq` 无重不漏衔接），并让 Mac `core/` 第一天即支持 **Live Relay + Parquet 历史倍速回放双模**，盘外/周末随时可用 `2026-12-04` 真数据验证。

---

## 2. 目标、非目标与反目标

### 2.1 本阶段目标（Goals）
- **Step 0（Dell `collector v0.5` & 探针）**：
  1. 修复 `relay.py` 的序列化过滤顺序、异步化 `/today/{stream}`、提高默认队列容量至 `4000`。
  2. 在 `relay.py` 内置 `<2MB` 内存级 `RelayBootstrapCache`（可由 `.env` 一键关闭），提供 `GET /bootstrap/{ticker}`，让 Mac 盘中任意时刻上线都能 `<100ms` 恢复自 `09:30 ET` 起的 1m K 线、SPY VWAP 累加器、当日 GEX 历史与 SPX 0DTE 逐档资金梯。
  3. 拆分 SPX 轮询节奏：`dealer_gex_snapshot` + `dealer_heatmap_snapshot` 保持 5 分钟（`ETag/304=0`），新增 **`options.chain_snapshot` Page 1（`limit=200`，默认 `60s`，每轮 `1 unit` ≈ 8% 月配额）** 落盘 `rest_chain_snapshot.jsonl` 并通过 Relay 实时广播。
  4. 提供独立只读探针脚本 `tools/spike_option_quotes.py`（仅在手动测试时运行），用于摸清夜航社 `option-quotes` WS 通道的真实合约数上限，指导 Step 5 方案。
- **Step 1（Mac `core/` 底座 + `web/` M1 作战终端）**：
  1. 建立 `core/engine` 统一数据契约与 **Live Relay / Parquet Replay 同源因果引擎**（支持 `1x / 5x / 10x / 60x` 倍速回放 `2026-12-04`、暂停/恢复、进度跳转，以及归档断线日质量体检）。
  2. 建立 `core/market_bars`：毫秒级 `1m / 2m / 3m / 5m / 15m` 蜡烛图合成（带收线倒计时）+ **SPY 基差映射 SPX 合成 VWAP**（带 RTH 与离群成交过滤）+ **0DTE 期权成本 `Flow-VWAP`**。
  3. 建立 `core/options_math` 基础层：纯解析 1/2/3 阶 BSM 模块、Dealer GEX + Heatmap + 本地全链 Standard GEX 融合、**墙体防坍缩守卫**、**结构移位检测（Flip / 墙体跳变告警）**、以及 **双口径实时 `±1σ`（日内锚定 `Session ±1σ` + 剩余时间锥 `Remaining Cone ±1σ`）**。
  4. 建立 `core/flow_pulse/ladder.py`：`aggregate_id` 10k 滑动 LRU 增量差分去重、真实 8 枚举 `side` 分类、**SPX 0DTE 逐档资金梯（Call/Put 权利金 + `买%` + 结构标签交错）**、**WS 实时净 Delta 推力柱（去噪）**、以及实时大单流（Whale Tape）。
  5. 建立 `web/` M1 暗黑高对比三栏作战终端（参考图 1–4 视觉风格 + 图 5 三栏布局）：FastAPI + WS 推流 + **`lightweight-charts v5` `ISeriesPrimitive` 原生 Canvas2D 插件层**，支持指标一键开关、主图右侧 `GEX ⇄ 净 Delta 推力` 水平柱切换、右侧双阶梯、结构移位日志与底部大单表，并挂载 `/dev-map`。

### 2.2 非目标（Non-Goals，明确留给后续阶段）
- **不做** File 6 四门 100 分制因果点火/反转打分与 `⚡点火 / ↺反转` 胶囊（留给 **Step 2 / M2**）。
- **不做** File 10 `ICT-Pro-v10`（Macro 框、CISD、FVG/iFVG、Quad-SMT，留给 **Step 3 / M3**）。
- **不做** File 8 的 5m 美元三因子对冲推力条、RND 概率密度与 `Speed Cliff` 情景推演、以及 `core/playbook` 自动 `TP1/TP2/SL1/SL2` 标尺（留给 **Step 4 / M4**；但本阶段在 `core/options_math/bsm.py` 一次性写好解析 1/2/3 阶 BSM 供后续直接复用）。
- **不做** File 7 盘口微结构 `Liq/Flex` 与 File 9 独立 `:39320` Skewbot 服务（留给 **Step 5 / M5**）。
- **严禁** 接入任何实盘下单、券商交易或自动执行接口（全场只读观察）。

### 2.3 反目标（Anti-Goals，出现即视为失败）
- 任何 Mac 客户端重连、调用 `/bootstrap` 或 `/today`，导致 Dell 8G 录盘主循环阻塞 >50ms、内存增幅 >20MB 或触发上游 WS 断线。
- 误调用高权重接口（如 `dealer_heatmap_live` 单次 `10 units`）导致 SPX 轮询月消耗突破 15,000 units。
- Live 模式与 Replay 模式各自维护一套不同的指标计算代码，导致未来函数或口径漂移。
- 照搬上游坍缩墙体（如 `put_wall == call_wall == 7350`）直接画在图上误导交易。
- 违反跨平台铁律（硬编码 `/` 或 `\`、缺 `encoding="utf-8"`、不用 `ZoneInfo("America/New_York")`、引入 Docker）。

---

## 3. 工程与 API 硬性约束

1. **硬件与跨平台**：
   - Dell Windows 8G RAM：原生 `.venv`，禁止 Docker，所有路径用 `pathlib.Path`，文本 I/O 显式 `encoding="utf-8"`，时区统一 `ZoneInfo("America/New_York")`（依赖 `tzdata`）。
   - Mac Intel 16G RAM：DuckDB 查询会话固定单连接、`memory_limit = '8GB'`、`preserve_insertion_order = false`。
2. **夜航社 API 边界**：
   - 账号级共享 `60 RPM`、总并发 `<= 5`（采集器限 `<= 45 RPM` / `<= 3` 并发）、`flow` REST 并发 `= 1`、月配额 `100,000 units`。
   - `options.chain_snapshot` 按 ATM 优先返回，单页 `limit=200` 消耗 `1 unit`；`60s` 轮询约 `390 units/天 ≈ 8,200 units/月`。
   - 同账号仅允许 Dell 占用唯一的夜航社 WS 连接；Mac 开发与运行阶段严禁直连夜航社 WS（`tools/spike_option_quotes.py` 必须在 Dell 暂停或盘后/测试窗口单独运行）。
3. **数据命名与兼容性**：
   - 全链路字段统一 `snake_case`。
   - Mac 端 `ParquetReplayFeed` 必须**同时兼容**：
     - 旧归档表 `rest_chain_greeks`（如 `2026-12-04`，无 `open_interest`，无 `delta/vega`，仅有 `bid_usd, ask_usd, implied_vol, gamma, vanna, charm`）—— 此时仍正常提取 ATM IV 与 `±1σ`，并用 `dealer_heatmap` 0DTE 节点回退补齐 GEX 阶梯；
     - 新归档表 `rest_chain_snapshot`（Step 0 起，带 `open_interest, bid_usd, ask_usd, implied_vol_pct, delta, gamma, vega, theta, charm`）—— 解锁全行权价本地 `Standard GEX`。
4. **实测真数据契约（基于 `2026-12-04` Parquet 核实）**：
   - `ws_index_price`: `ticker, as_of (UTC), index_points, _received_at, session_date`
   - `ws_stock_trades`: `ticker, reported_at (UTC), price_usd, size, condition, _received_at, session_date`（`condition` 含盘后/离群大偏离成交，VWAP 必须过滤 RTH + 价格偏离护栏）
   - `ws_flow`: `aggregate_id, kind ('order'|'package'), occurred_at (UTC), ticker, contract_symbol ('O:...'), expiration, right ('C'|'P'), side ('at_ask'|'above_ask'|'above_mid'|'mid'|'below_mid'|'at_bid'|'below_bid'|'unknown'|null), premium_usd, net_premium_usd, contracts, avg_fill_usd, open_interest, session_volume, nbbo_bid_usd, nbbo_ask_usd, underlying_price_usd, min_strike_usd, max_strike_usd, min_dte, max_dte, min_iv_pct, max_iv_pct, has_sweep, volume_greater_than_oi, leg_count`
   - `rest_dealer_gex`: `data.strikes[]`（Top-5，含 `node_type: 'king'|'gatekeeper'|null`）+ `data.summary`（`total_gex_usd, king_strike_usd, gamma_flip_usd, call_wall_strike_usd, put_wall_strike_usd, major_positive_strike_usd, major_negative_strike_usd`）
   - `rest_dealer_heatmap`: `data.expirations[]` + `data.cells[]`（`strike_usd, expiration, net_dealer_gex_usd`；与 `dealer_gex` 量纲不同，严禁混加）

---

## 4. 方案比选（Approaches）

在敲定本设计前评估了 3 种可行架构：

| 方案 | 做法摘要 | 权衡与取舍 |
| :--- | :--- | :--- |
| **方案 A（已选定）**：Dell 羽量级内存 Bootstrap (`<2MB`) + SPX `chain_snapshot` Page 1 (`60s`) + Mac Live/Replay 双模引擎 + `web/` M1 三栏终端 | Dell 在零重计算前提下维护 `<2MB` O(1) 内存开盘状态并暴露 `/bootstrap/{ticker}`；SPX 期权链改拉 `chain_snapshot` 第 1 页（自带 OI，60s）；Mac 一次交付 Live/Replay 双模 `core` 与 Canvas Primitives 看盘骨架。 | **选用理由**：欧洲时区非 24h 开机场景下，盘中任意时刻连上都能 `<100ms` 恢复自 `09:30 ET` 起的完整 K 线、VWAP、资金梯与结构移位，且不读 2GB JSONL 阻塞 Dell 8G；同时周末即可用 `2026-12-04` 真数据倍速验收 UI 与算法。 |
| **方案 B**：Dell 保持绝对无状态哑管道 + Mac 端常驻后台进程攒状态 | Dell 仅修序列化与异步 `/today`，不存内存累加态；由 Mac 09:30 起挂机自攒。 | **放弃理由**：若 Mac 盘中（如 11:30 ET）才打开或中途重启，会永久丢失早盘 SPX 0DTE 资金梯累计、SPY 逐笔 VWAP 与早盘 GEX 移位轨迹（无法实时扫回 Dell 上 GB 级 `ws_flow.jsonl`）。 |
| **方案 C**：先做纯后端 `core/` + 命令行回放，把 `web/` 推迟到下一步 | 先写完后端数学与测试，不建网页看盘终端。 | **放弃理由**：无法在周末直观核对蜡烛图、右侧水平柱与阶梯视觉效果，前后端 Canvas 图层推送契约问题会延后暴露。 |

---

## 5. 详细设计（已定稿部分）

### 5.1 Step 0：Dell `collector v0.5` 升级

#### A. 配置与轮询拆分（`collector/config.py`, `.env.example`, `collector/yhs_rest.py`, `collector/intraday_poller.py`）
1. 新增 `.env` 配置项（全部提供安全默认值，向后兼容旧 `.env`）：
   - `SPX_CHAIN_POLL_INTERVAL_SEC=60`（独立于 `SPX_POLL_INTERVAL_SEC=300`，避免把 5m 更新的 `dealer_gex`/`heatmap` 也加速到 60s 浪费调用）
   - `SPX_CHAIN_SOURCE=chain_snapshot`（可选 `chain_snapshot` 或 `chain_greeks`，默认 `chain_snapshot`）
   - `SPX_CHAIN_PAGE_LIMIT=200`（仅拉 Page 1，ATM 优先 200 张合约 = `1 unit`）
   - `RELAY_QUEUE_SIZE=4000`（原 500 提升至 4000，防 09:30 开盘爆量丢帧）
   - `RELAY_BOOTSTRAP_ENABLED=true`（一键开关 Dell `<2MB` 内存热恢复缓存）
   - `.env.example` 中 `STOCK_TICKERS` 默认补充为 `TSLA,MU,BE,SPY,QQQ,DIA,IWM`（保持 `POLL_EQUITY_TICKERS=TSLA,MU,BE` 不变）。
2. `YhsRestClient` 修复与增强（`collector/yhs_rest.py`）：
   - **修复通用翻页 Bug**：统一按 `res.data.get("_meta", {}).get("next_cursor") or res.data.get("next_cursor") or data.get("next_cursor")` 读取翻页游标（修复 `get_chain_greeks`、`get_stock_bars` 此前漏翻第 2 页的问题）。
   - 新增 `get_chain_snapshot(ticker, expiration, *, limit=200, max_pages=1)`：请求 `GET /v1/options/chain-snapshot/{ticker}`，参数 `expiration, limit`；`max_pages=1` 时只取第 1 页（不跟 `next_cursor`），保证每次严格只消耗 `1 unit` 并拿到现价附近成对的 200 张 0DTE 合约（含 `open_interest, bid_usd, ask_usd, implied_vol_pct, delta, gamma, vega, theta, charm`）。
3. `IntradayPoller` 拆分为 3 个独立 RTH 协程：
   - `_run_spx_gex_loop`（每 `SPX_POLL_INTERVAL_SEC=300`）：拉 `dealer_gex_snapshot` + `dealer_heatmap_snapshot`（继续走 `ETag/304`）+ **`SPY` `darkpool/volume-price-levels`（仅 `1 unit`，全天约 78 units ≈ 1.6% 月配额）**，写入 `rest_darkpool_levels.jsonl` 并发布 `"darkpool_levels"`；
   - `_run_spx_chain_loop`（每 `SPX_CHAIN_POLL_INTERVAL_SEC=60`）：当 `spx_chain_source == "chain_snapshot"` 时拉 `get_chain_snapshot("SPX", session_date, limit=200, max_pages=1)`，追加写入 `rest_chain_snapshot.jsonl`（由现有 `eod_archiver.py` 自动归档为 Hive Parquet V2！）并发布 `relay.publish("chain_snapshot", record, ticker="SPX")`；若配置为 `chain_greeks` 则走原有路径。
   - `_run_equity_loop`（每 `EQUITY_POLL_INTERVAL_SEC=900`）：保持现有 GEX/Heatmap/Greeks 逻辑，并顺带拉取各轮询个股的 `darkpool/volume-price-levels`（每标仅 `1 unit`）。

#### B. `collector/relay.py` 性能修复、单调 `seq` 衔接与 `<2MB` `RelayBootstrapCache`
1. **全局单调 `seq` 与过滤前置**：
   - 每次 `publish()` 递增一个单调整数 `seq` 并写入每个 WS 信封（`{"seq": int, "channel": ..., "ticker": ..., "ts_utc": ..., "data": ...}`），供 Mac 端衔接 `/bootstrap/{ticker}` 时做精确去重（丢弃 `frame.seq <= bootstrap.last_seq`）。
   - 先筛选匹配 `(channel, ticker)` 的客户端子集；若无匹配客户端，直接跳过 `json.dumps()`，彻底消除全市场无用序列化。
2. **异步非阻塞 HTTP 处理**：
   - 将 `_process_request` 改为 `async def _process_request`（`websockets>=13` 原生支持），把 `/today/{stream}` 的磁盘读放到 `asyncio.to_thread` 中执行，并支持可选 `?ticker=SPX` 过滤，加入 `"rest_chain_snapshot"` 到 `ALLOWED_TODAY_STREAMS` 与 `"chain_snapshot"` 到 `SNAPSHOT_CHANNELS`。
3. **羽量级 `RelayBootstrapCache`（总内存硬上限 `<2MB`，跨美东交易日自动清零）**：
   - 仅在 `publish()` 内部做纯 O(1) 算术更新（严禁复杂数学、严禁 BSM、严禁排序大数组）：
     - **1m K 线环形缓存**：对 `index_price` 与 `stock_trades`（核心订阅池）按分钟桶更新 `open/high/low/close/volume`，每标的上限制 `480` 根；同时为各股票/ETF 维护各自 RTH VWAP 累加器（`sum_pv, sum_v`）；
     - **SPX 合成 VWAP & 1m 日内曲线缓存（`<25 KB`）**：在 `09:30 <= t_et < 16:00` 且 `SPY` 成交价位于滚动中位价 `±0.5%` 内时更新 `spy_sum_pv / spy_sum_v` 与 `spx_spy_ratio_ema`（alpha=0.05），并每分钟记录一个标量点到 `spx_vwap_1m`、`flow_vwap_1m`（附 `flow_sum_up / flow_sum_p`）和 `atm_iv_1m`（从最新 `chain_snapshot` 近 ATM 中位提取），确保 Mac 下午重连也能完整画出从 `09:30` 起的 VWAP 与 `±1σ` 曲线；
     - **GEX 快照轨迹**：按 `ticker` 保留当日最多 `120` 条 `dealer_gex` 紧凑记录（`snapshot_at, spot_usd, summary, strikes`）与最新 `1` 条 `dealer_heatmap` + 最新 `1` 条 `chain_snapshot`（并建立轻量 `(strike, right) -> delta` 查找表供 Delta 推力累加）；
     - **SPX 0DTE 资金梯、净流分钟桶、Delta 推力与大单缓存**：仅针对 `ticker == "SPX"` 且 `min_dte == 0`（或 `expiration == session_date`），用**最大容量 `10,000` 条的 `OrderedDict` LRU** 记录已见 `aggregate_id -> (contracts, premium_usd, last_seen_ts)` 计算增量 `delta_contracts / delta_premium`：
       - 单腿 `order`（`min_strike_usd == max_strike_usd`）：
         - 累加到对应 `strike` 的 Call/Put 权利金、张数、主动买权利金（`side in ('at_ask', 'above_ask', 'above_mid')`）、主动卖权利金（`side in ('at_bid', 'below_bid', 'below_mid')`）；
         - 同步用 `chain_snapshot` 查找表的 `delta`（O(1) 查表乘法，无 BSM）累加单档当日 `net_delta_thrust_usd` 以及最近 15 个分钟桶的滚动 Delta 推力；
         - 累加当日每分钟 `call_buy, call_sell, put_buy, put_sell` 四个浮点数（最多 480 分钟 ≈ 30 KB），让 Mac 断线重连后立即恢复滚动 `10m` `C净 / P净` 虚线和自 `09:30` 起的 `NET ASK-BUY BIAS` 累计面积图！
       - 保留最近 `200` 条 `premium_usd >= 25_000`（或 `has_sweep` 且 `>= 10_000`）的 SPX 大单进 `deque(maxlen=200)`。
   - 暴露 **`GET /bootstrap/{ticker}`**（默认 `SPX`）：返回 `last_seq`、`ts_utc`、上述热恢复数据，以及**仅最近 30 秒内活跃的 `aggregate_id` 状态表**（约 200–500 条 ≈ 20–40 KB，既防切换边界双算，又将整个响应稳控在 `<250 KB`、`<10ms` 返回）。
4. **独立 WS 探针（`tools/spike_option_quotes.py`）**：
   - 手动命令行脚本：换取短期 stream token，连接 `wss://stream.yehangshe.com/v1/stream`，动态构造当下 ATM 附近 `N` 张（默认 `60`，支持 `--count`）`SPXW` 0DTE OCC 代码（无 `O:` 前缀），订阅 `option-quotes` 运行 30 秒，打印服务端 `ack/error`、实际生效合约数、推送频率及完整字段样例，脚本退出自动断连。**显式提示不要与 Dell 正在运行的 WS 采集器同时启动**。

---

### 5.2 Step 1：Mac `core/` 模块化引擎

**严格模块化与单向依赖铁律（防后期越改 Bug 越多）**：
- **单向依赖 DAG（严禁同级模块互相导入）**：
  - 第 0 层（纯数据契约）：`core/engine/schemas.py`（不依赖任何业务模块）
  - 第 1 层（纯计算独立领域模块，各自仅依赖 `schemas.py`，彼此零交叉导入）：
    - `core/market_bars/`（通用 N 分钟 K 线合成 + VWAP）
    - `core/options_math/`（解析 BSM + GEX 融合 + 双口径 `±1σ`）
    - `core/flow_pulse/`（增量去重 + 资金梯 + 任意滚动窗口 `C净/P净` + `NET ASK-BUY BIAS` + 净 Delta 推力）
    - `core/darkpool/`（暗池价格档位聚类、`SPY -> SPX` 基差映射暗池支撑阻力位与个股原生暗池位）
  - 第 2 层（唯一编排层）：`core/engine/runtime.py`（以**命名空间插件注册表**方式调用各领域模块，产出独立的 `overlays[layer_id]` 字典；未来增改 M2/M3/M4/M5 只需增删独立插件文件，绝不牵连既有指标）
  - 第 3 层（薄展示壳）：`web/server.py` + 前端每图层 1 个独立 `primitives/*.js` 文件（通过统一 `LayerRegistry` 独立 Switch On/Off，彻底隔离渲染状态）。

目录结构（严格遵守 `core/` 零 UI 耦合、纯 Python + DuckDB，可被 `web/`、`apps/`、`services/` 任意复用）：

```text
core/
├── __init__.py
├── engine/
│   ├── schemas.py          # 全部标准 snake_case 数据结构
│   ├── clock.py            # CausalClock (Live UTC / Replay 仿真时钟)
│   ├── dedup.py            # FlowAggregateDiffer (10k LRU 增量去重，Live/Replay 共享)
│   ├── quality.py          # SessionQualityChecker (DuckDB 断线日体检)
│   ├── feeds.py            # RelayLiveFeed & ParquetReplayFeed
│   └── runtime.py          # CoreEngine (单入口 on_event + 线程安全状态快照)
├── market_bars/
│   ├── aggregator.py       # 1m 基础合成 + 2m/3m/5m/15m/1h RTH 对齐重采样 + 倒计时
│   └── vwap.py             # SPY 基差 SPX 合成 VWAP + 0DTE Flow-VWAP
├── options_math/
│   ├── bsm.py              # Put-Call Parity F、8步 Newton BS-IV、纯解析 1/2/3 阶 Greeks
│   ├── gex.py              # Dealer GEX + Heatmap + 本地全链 Standard GEX + 墙体防坍缩 + 结构移位检测
│   └── expected_move.py    # 双口径 ±1σ (Session ±1σ + Remaining Cone ±1σ)
└── flow_pulse/
    └── ladder.py           # 逐档 0DTE 资金梯 + 净 Call/Put 曲线 + WS 净 Delta 推力(去噪) + Whale Tape
```

#### 核心计算与因果护栏规范
1. **统一因果推进、热衔接与多标的边界（`CoreEngine.on_event`）**：
   - 所有子引擎严禁调用 `datetime.now()`；所有时间判断一律以当前事件的 `event_ts_utc` 为准，确保 **Live 与 Parquet 回放逐比特一致**。
   - **Live 精确无重衔接（Our Call）**：`RelayLiveFeed` 先建立 WS 缓冲，再请求 `GET /bootstrap/SPX` 完成 `CoreEngine.hydrate_from_bootstrap()`，随后冲刷缓冲并丢弃所有 `seq <= last_seq` 的旧帧，实现断线重连零重复、零缺失。
   - **Step 1 多标的边界（Our Call）**：**SPX** 为全功能主战标的（K 线 + 合成 VWAP + 双口径 `±1σ` + 叠加 `C净/P净` 虚线 + 底部 `NET ASK-BUY BIAS` + GEX/Standard OI/净 Delta 推力柱 + 0DTE 逐档资金梯 + 大单表）；顶部栏切换至 `VIX / SPY / QQQ / DIA / IWM / TSLA / MU / BE` 时，支持查看 **实时多周期蜡烛图 + 个股原生 VWAP +（已轮询个股 `TSLA/MU/BE` 的）15m GEX 墙**，个股多到期日资金梯留到后续阶段。
   - **Replay 拼接与分区策略**：加载某交易日（如 `2026-12-04`）时，一次性加载全部核心标的的 `rest_bars_1m`、`ws_index_price`、`ws_stock_trades`（共 ~10 MB，顶部切标秒出 K 线），并用 DuckDB（单连接、`memory_limit='8GB'`、`preserve_insertion_order=false`）按 `WHERE ticker = 'SPX'` 裁剪 258 MB `ws_flow`（利用 Parquet V2 排序 + SBBF 约 150ms），先用早于首个 WS tick 的 `rest_bars_1m` 做 `09:30` 开盘预热，再按时间戳升序流式归并所有事件。
2. **多周期 K 线与合成 SPX VWAP（`core/market_bars/`）**：
   - `1m` K 线直接从 `ws_index_price` / `ws_stock_trades` 逐笔合成；`resample_bars(bars_1m, interval_min)` 参数化支持任意正整数分钟（默认界面提供 **`1m / 2m / 3m / 5m / 10m / 15m / 30m / 60m`**），严格按美东 `09:30` 对齐边界无损重采样（例如 `3m` 桶为 `09:30, 09:33, 09:36...`、`10m` 桶为 `09:30, 09:40, 09:50...`），返回当前未收盘 K 线的 `bar_end_utc` 给前端做 `00:12` 倒计时。
   - **SPX 合成 VWAP（主线）**：
     - 仅纳入美东 `09:30:00 <= t_et < 16:00:00` 且 `size > 0`、`price_usd` 在过去 60 笔滚动中位价 `±0.5%` 内的 `SPY` 成交（自动屏蔽 `2026-12-04` 实测到的 `condition=1/124` 离群/盘后成交）；
     - 维护 `vwap_spy = sum(p * v) / sum(v)` 与滚动 60s `ratio_ema = EMA(SPX / SPY)`；
     - 输出 `spx_synthetic_vwap = vwap_spy * ratio_ema`（个股/ETF 则直接使用各自过滤后的原生逐笔 VWAP）。
   - **0DTE Flow-VWAP（可选副线）**：对当日 `SPX` `min_dte == 0` 单腿成交（`premium_usd >= 1000` 且 `underlying_price_usd > 0`），按 `delta_premium_usd` 加权计算 `sum(underlying_price_usd * delta_prem) / sum(delta_prem)`。
3. **解析 BSM + GEX 融合 + 墙体防坍缩 + 结构移位 + `±1σ`（`core/options_math/`）**：
   - **统一 ACT/365 年化与 BSM 口径（对齐 File 7、File 8 与夜航社实测）**：
     - 全模块统一使用日历时间 **ACT/365**：`tau_years = max(15.0, seconds_to_1600_et) / (365.0 * 86400.0)`（已在 `2026-12-04` 真数据上验证：夜航社上游 `implied_vol` 严格采用 ACT/365，且与 File 7/8 完全一致，杜绝回退时的 2.3x 跳变）。
     - `bsm.py` 输出原始解析数学偏导（与 File 8 第 2.1 节完全对齐，直接供 M4 复用）：`price, delta, gamma, vega, vanna (dDelta/dSigma), charm_per_year (dDelta/dt), speed (dGamma/dS), zomma (dGamma/dSigma)`。
   - **Parity Forward $F$ 与 ATM IV（含旧纯 Call 归档兜底）**：在 `|strike - spot| <= 25` 的有效双边配对（`bid > 0, ask >= bid, ask - bid <= 25, mid >= 0.10`）上求 $F = \text{median}(K + C_{\text{mid}} - P_{\text{mid}})$；若存在 `>= 2` 组配对且 `|F - spot| > max(25, spot * 0.01)` 标为未同步帧跳过。若历史归档（如 `2026-12-04` 旧 `rest_chain_greeks`）缺失 Put 配对，安全回退 `F = spot` 并从 `|K - spot| <= 15` 的有效合约中位数提取 `atm_iv_0dte`（优先牛顿反解 BS-IV，缺失双边报价时直接取上游 ACT/365 `implied_vol_pct` / `implied_vol`）。
   - **墙体防坍缩守卫与平局规则（Our Call，必开）**：检查 `dealer_gex.summary` 的 `call_wall` 与 `put_wall`：若 `put_wall > spot * 1.002`、`call_wall < spot * 0.998` 或 `(call_wall - put_wall) < spot * 0.001`，按优先级 **`dealer_heatmap` 当日 0DTE 节点 → 本地 `standard_oi_profile`** 自动重新分离：
     - `call_wall` = `strike >= spot` 中正 GEX 最大的行权价；
     - `put_wall` = `strike <= spot` 中绝对值最大的**负 GEX** 行权价（仅当现价下方全为正 GEX 时，才回退取下方最大正支撑行权价）；
     - `gamma_flip` = 若上游 `gamma_flip_usd` 缺失或明显越界，在剖面相邻行权价净 GEX 过零点中取**距 `spot` 最近**的线性插值点；并标记 `walls_repaired: true`。
   - **GEX 权威层级与双剖面融合（Our Call）**：
     - **主图关键位与 `STRUCTURAL_SHIFT` 权威源**：以夜航社 5 分钟 **`dealer_gex` + `dealer_heatmap` 0DTE** 为默认权威（触发频率 5 分钟），当 `call_wall / put_wall / king_strike` 跳变 `>= 5pt` 或 `gamma_flip` 跨过 `spot` 翻转正负 Gamma 时，发射 `STRUCTURAL_SHIFT` 事件；
     - **60s 本地全链 `standard_oi_profile`**：当 `ChainGeneration` 含 `open_interest` 时按 `(+call_oi * gamma_c - put_oi * gamma_p) * 100 * spot^2 * 0.01` 本地全行权价实时算出；
     - **前端右侧水平柱三态切换**：支持一键轮切 **`Dealer GEX`（默认）⇄ `Standard OI (60s)` ⇄ `WS 净 Delta 推力(去噪)`**；并在 `GEX 阶梯` 里对 `Dealer GEX` 与 `Standard OI` 正负号相反的行权价打上 **`⚡背离`** 徽章。
   - **双口径 `±1σ`（均基于 ACT/365 无缝一致）**：
     - **`cone_1sigma`（默认开启，对齐图 3/4 动态曲线）**：`spot ± spot * atm_iv_0dte * sqrt(tau_rem_act365)`（随收盘临近自然收窄，如 10:20 约 ±55pt、午后约 ±15–20pt，精准复刻图 3 `-1σ 7389` 与图 4 `-1σ 7307`）；
     - **`session_1sigma`（可选开关，锚定 `09:30 Open`）**：`open_0930 ± open_0930 * atm_iv_0dte * sqrt(6.5 / 8760.0)`（使用精确 RTH 6.5h ACT/365 折算，确保 `09:30:00 ET` 时刻与 `cone_1sigma` 完美重合无 2.3x 断层）。
4. **SPX 0DTE 资金流曲线、逐档资金梯 & 净 Delta 推力（`core/flow_pulse/ladder.py`）**：
   - 统一通过 `FlowAggregateDiffer`（10k 滑动 LRU）处理 `ws_flow` 增量，确保实盘重推与已去重 Parquet 回放均准确不翻倍。
   - 真实 `side` 枚举映射（顶部常量可配）：`ACTIVE_BUY_SIDES = {'at_ask', 'above_ask', 'above_mid'}`、`ACTIVE_SELL_SIDES = {'at_bid', 'below_bid', 'below_mid'}`；严格剔除 `mid / unknown / package` 进入单腿方向净流计算（`package` 独立统计并展示于大单表带 `PKG` 徽章）。
   - **主图左轴双虚线（用户参考图确认：`C净` 青绿虚线 + `P净` 紫色虚线）**：
     - 按 1 分钟桶维护 `call_buy, call_sell, put_buy, put_sell` 主动权利金，通过通用窗口查询 `compute_cp_net_series(window_min: int | None)` 支持**任意分钟窗口**（界面默认提供 **`1m / 2m / 3m / 5m / 10m(默认) / 15m / 30m / 全天`**）实时计算：
       - **`C净`**（青绿虚线）= `Σ(Call Ask Buy - Call Bid Sell)`
       - **`P净`**（紫色虚线）= `Σ(Put Ask Buy - Put Bid Sell)`（暴跌扫 Put 时紫线冲高，拐头回落即对应空头力竭！）
       - **`差`** = `C净 - P净`
   - **底部同步副图（用户参考图确认：`NET ASK-BUY BIAS` 面积曲线）**：
     - 当日自 `09:30 ET` 起的累计净主动偏向：`NET(t) = Σ_{09:30..t} [(Call Ask Buy - Call Bid Sell) - (Put Ask Buy - Put Bid Sell)]`（剔除 Mid 流量，翡翠绿填充 + 金黄折线 + 日内极值虚线，同时支持一键叠加/切换 1 分钟净方向柱）。
   - **逐档 0DTE 资金梯（图 2 右侧）**：每 5 点行权价累计 `call_prem_usd, call_contracts, call_buy_pct` 与 `put_prem_usd, put_contracts, put_buy_pct`。
   - **WS 实时净 Delta 推力(去噪)**：按单腿主动单累加每档方向净 Delta 美元名义额 `signed_delta_notional = dir_sign * delta_contracts * 100 * |option_delta| * spot`（Call 买/Put 卖为 `+`，Put 买/Call 卖为 `-`；`option_delta` 优先取最新 `ChainGeneration` 合约 delta，旧归档缺 delta 时用 `bsm.py` 实时估算），默认展示 **自 `09:30` 全天累计**（对齐图 2 几亿美元量级）并支持 **`全天 ⇄ 近15m`** 切换。

---

### 5.3 Step 1：`web/` SPX 日作战控制终端（M1 骨架）

1. **后端（`web/server.py`，FastAPI + Uvicorn，默认 `127.0.0.1:8000`）**：
   - 复用同一个 `CoreEngine` 实例；启动时支持 `--mode replay --date 2026-12-04 --speed 10` 或 `--mode live`（读 `.env` 的 `HUB_URL`），也可在网页顶栏实时切换模式。
   - HTTP API：
     - `GET /`：作战面板主页
     - `GET /dev-map`：直接挂载展示 `data_lake/dev_map.html`（若存在）
     - `GET /api/state?ticker=SPX&tf=1m`：一次性返回当前完整视图快照（K 线数组、VWAP 序列、`±1σ` 序列、GEX 关键位与水平剖面、Delta 推力剖面、右侧逐档阶梯、最近 200 笔大单、结构移位事件流、质量体检状态）
     - `GET /api/sessions`：列出本地 Parquet 归档可用日期及 `SessionQualityChecker` 体检结果
     - `POST /api/playback`：切换 `live/replay`、选择日期、调整 `1x/5x/10x/60x`、暂停/恢复、跳转到指定美东时刻（如 `10:30`、`14:00`）
   - WebSocket `WS /ws/stream?ticker=SPX&tf=1m`：以最高 `4 Hz`（每 250ms 合并节流一次）推送增量帧（最新 K 线、倒计时、右侧水平柱、阶梯刷新、新大单、结构移位事件），保证 60x 回放时浏览器绝不卡死。
2. **前端视觉与交互（`web/static/`，零重型构建链，原生 ES Modules + `lightweight-charts v5`）**：
   - **视觉风格**：复刻图 1–4 暗黑金融高对比配色（深炭黑背景 `#0b0e14`、翡翠绿/珊瑚红蜡烛、金色光晕 `CW·MAG` 磁铁线、橙色实线 `FLIP`、紫色菱形虚线 `PW/CW`、淡青虚线 `±1σ`）。
   - **三栏布局（复刻图 5 结构）**：
     - **顶部状态栏**：标的切换条（`SPX` 默认、`VIX`、`SPY`、`QQQ`、`TSLA`、`MU`、`BE`）+ 连接/回放控制胶囊（`LIVE · ~400ms` 或 `REPLAY 2026-12-04 · 10x ⏸` + 时间跳转）+ **结构移位金色预警条**（图 2 顶部）。
   - **次级指标工具条**：多周期按钮（默认提供 **`1m | 2m | 3m | 5m | 10m | 15m | 30m | 60m`**，后端通用参数化重采样支持任意正整数分钟周期）+ `Call/Put净` 滚动窗口下拉（**`1m | 2m | 3m | 5m | 10m(默认) | 15m | 30m | 全天`**）+ **全指标独立 On/Off 开关芯片（状态持久化到 `localStorage`）**：`GEX 墙`、`King/Flip 线`、`暗池 DP 位`、`C净 虚线`、`P净 虚线`、`±1σ 剩余锥`、`±1σ 日内`、`SPX VWAP`、`Flow VWAP`、`右轴柱(开关 + Dealer GEX ⇄ Standard OI ⇄ 净Delta[全天/5m/15m/30m])`、`底部 NET 面积图`、`底部 1m 净方向柱`、`K 线倒计时` + 预留 M2/M3 占位灰显芯片（`⚡脉冲(M2)`、`ICT(M3)`）。
     - **左主区（~62% 宽，上下时间轴同步双图）**：
       - **主图（`lightweight-charts v5` 双 Y 轴）**：右轴为 SPX 现货价格与蜡烛图，**左轴为期权净权利金（`$`）直接叠加青绿虚线 `C净` 与紫色虚线 `P净`**，主图右上角实时显示 `C净 | P净 | 差 | NET` 彩色读数；外加独立 Canvas2D `ISeriesPrimitive` 插件文件：
         - `primitives/gex_profile.js`：绘制发光磁铁墙、菱形虚线墙、`FLIP` 线、右侧价格轴内嵌水平 `Dealer GEX ⇄ Standard OI ⇄ 净 Delta 推力` 柱状图与数值标签、以及 K 线实时收线倒计时；
         - `primitives/bands_vwap.js`：绘制动态 `±1σ` 虚线曲线（带末端标签如 `-1σ 7307`）与 `VWAP` 线。
       - **底部同步副图**：**`NET ASK-BUY BIAS (C净 - P净, 剔除 Mid 流量)`** 翡翠绿半透明填充面积曲线 + 金黄折线 + 日内峰值参考虚线（支持一键叠加 1m 净多空柱）。
     - **右上区（~38% 宽，分两栏）**：
       - **左侧：Strike Ladder（图 2 & 最新截图风格）**：支持 `GEX 阶梯(含⚡背离标) | 逐档资金梯` 页签切换，顶部显示当日总览（如 `C $14.5M · 13.9k | P $16.0M · 18.3k`），中间行权价列自动插入 `CW / PW / FLIP / KING / VWAP / ▼ 现价` 分隔标尺；
       - **右侧：Event / Playbook 栏**：本阶段显示实时 `⚡ 结构移位` 卡片与会话质检提示（M2–M4 直接复用此栏展示点火脉冲与交易剧本卡）。
     - **右下区（横跨右侧 ~38% 宽）**：**Live Flow Tape 实时大单表**（时间、合约、行权价/DTE、方向/买侧标签、`SWEEP / VOL>OI / PKG` 徽章、权利金、张数，支持一键过滤 `全部 / 仅扫单 / >=$50K / 仅0DTE`）。

---

## 6. 留给构建者（Implementer）自行拍板的细节

以下细节不影响系统外部行为与核心口径，由实施计划与编码阶段自行选用最稳方案：
- `requirements.txt` 增量依赖选型（如 `fastapi`, `uvicorn[standard]`, `numpy`, `pytest`；不引入重型 ORM 或前端 Node 构建链）。
- `lightweight-charts v5` 加载方式（优先本地缓存/静态目录打包一份 standalone JS，避免国内/局域网断外网时白屏）。
- 前端 CSS 具体像素间距、字体栈与响应式折叠细节。
- `ParquetReplayFeed` 内部 DuckDB 批读 chunk 大小与异步队列缓冲深度。
- 单元测试夹具（synthetic fixtures）的组织形式与 `pytest` 目录命名。

---

## 7. 验收标准（Verification）

1. **Step 0（Dell `collector v0.5`）**：
   - 单元测试覆盖：`publish()` 过滤前置不触发无效序列化、`RelayBootstrapCache` 跨日清零与 10k LRU 增量去重不翻倍、异步 `/today/{stream}` 不阻塞事件循环、`get_chain_snapshot(..., max_pages=1)` 严格单页请求。
   - 现有 `collector` 测试与语法检查全部通过，`.env` 兼容旧配置不报错。
2. **Step 1（Mac `core/` + `web/`）**：
   - 单元测试覆盖：解析 BSM（1/2/3 阶希腊值与 Parity Forward）、墙体防坍缩守卫（用 `2026-12-04` 真实 `put_wall == call_wall == 7350` 样本实测修复成功）、SPY 合成 SPX VWAP 过滤 `condition=1/124` 离群成交、多周期 RTH 边界重采样（`1m -> 2m/3m/5m/15m`）、`FlowAggregateDiffer` 重复推送不翻倍。
   - **端到端真数据回放验收**：在 Mac 本地启动 `web` 回放 `data_lake/archive/.../session_date=2026-12-04/`（`10x` 速度），核对：
     - `1m/2m/3m/5m/15m` 蜡烛图无缝拼接 `09:30–10:19` 预热与 `10:20–16:00` 实时 tick；
     - `SPX 合成 VWAP` 贴合现价运行，不受盘后 `739.297` 离群成交污染；
     - 右侧 `GEX 阶梯`、`逐档资金梯`、主图 `GEX ⇄ 净 Delta 推力` 水平柱与 `±1σ` 曲线流畅渲染；
     - 切回 `Live` 模式能正常连接 Dell `192.168.178.30:8765` 并读取 `/bootstrap/SPX`。
