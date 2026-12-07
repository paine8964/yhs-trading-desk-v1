---
id: know-06
title: SPX 0DTE 量化口径（ACT/365 + SPY 基差映射）与盘中热启动衔接
date: 2026-12-07
modules: [relay, core, web]
conversations: [298ec489-71eb-41ce-a149-c25e6aa375e3]
---

# 思维卡 06：SPX 0DTE 量化口径、热启动衔接与单 DuckDB 治理

## 1. SPX 0DTE 核心数学口径（`core/`）
- **统一 ACT/365 剩余时间**：`tau_years = max(15s, sec_to_1600_et) / (365 * 86400)`，覆盖纯 stdlib 解析一/二/三阶 BSM（Delta/Gamma/Vega/Theta/Vanna/Charm/Speed/Color/Zomma）、ATM IV 反解与双 `±1σ`（剩余锥 & 日内全天）。
- **无成交量指数的 SPY 基差投影**：现金指数 `SPX` 无股票成交量与暗池 print，`SpxVwapCalculator` 用 `SPY` RTH 成交价量叠加 60 笔滑动中位数 `±0.5%` 过滤毛刺（拦截 `2026-12-04` 场外 `739.297` 异常点），并通过滚动 `EMA(SPX/SPY)` 同时驱动 `SPX 合成 VWAP` 与 `DarkPoolLevelsEngine` 暗池水位映射。
- **资金流 8 档买卖口径**：`SpxFlowLadderEngine` 用 `FlowAggregateDiffer`（10k LRU）将整行重发的 `aggregate_id` 转为真实增量，严格剔除 `mid`/`package` 后生成任意滚窗 `C净 / P净` 与累计 `NET ASK-BUY BIAS`。

## 2. Dell `<2MB` 热启动与 `seq`+LRU 无缝衔接
- Dell 端 `RelayBootstrapCache` 零 BSM 计算、严格 `<2MB` 内存（480 根 1m K 线、120 条 GEX、200 笔鲸鱼、10k `aggregate_id` LRU、最新暗池快照），通过 `GET /bootstrap/{ticker}` 输出。
- Mac 端 `RelayLiveFeed` 先建 WS 缓冲再并发拉 `/bootstrap/SPX`，水合后丢弃 `seq <= last_seq` 并注入 30s 活跃 `aggregate_id` LRU，确保跨重连边界既不漏单也不重复计费。

## 3. Mac 16G 单连接 DuckDB 与前端防闪烁
- `WarRoomController` 维护进程级唯一 DuckDB `:memory:` 连接（`memory_limit='8GB'`，`preserve_insertion_order=false`）与共享 `RLock`，由 `SessionQualityChecker` 与 `ParquetReplayFeed` 复用。
- 前端使用本地 vendored `lightweight-charts v5.3.0`，强制升序去重时间戳、锁定 `C净/P净` 左轴联合缩放，并以 `<= 4 Hz` 合并推送防 `60x` 回放抖动。
- 关联对话：[Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
