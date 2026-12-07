---
id: adr-003
title: Relay 断连无缝衔接、单 DuckDB 共享与 25.6 万事件回放热路径优化
date: 2026-12-07
modules: [relay, core, web]
commits: [ed287c8, b15a15d, 506ba1c, acf5e23, e94f54d, d5e303b]
conversations: [298ec489-71eb-41ce-a149-c25e6aa375e3]
---

# ADR-003: Relay 衔接防丢帧、单 DuckDB 共享与 Replay `<10s` SLA 优化

## 背景与问题
1. **盘中重连与回放并发边界**：`ThinRelayHub._latest_snapshots` 保持首次插入序而非 `seq` 序，`/snapshots` 回退路径直接回放会丢弃低 `seq` 快照；`ParquetReplayFeed.run()` 与 `seek_et()` 并发时存在旧 `next_ts` 覆盖倒带位置的竞态；`web/server.py` 中 `SessionQualityChecker` 与 `ParquetReplayFeed` 曾各自打开独立 `8GB` DuckDB 连接。
2. **回放热路径瓶颈**：真实 `2026-12-04` 归档回放至 `10:45 ET` 含 `256,070` 事件，主机负载下因 18 万笔 `SPY` 成交逐笔调用 `statistics.median` 与 73 万次 `parse_utc_ts` / `astimezone` 导致耗时涨至 `13.69s`，突破 `< 10.0s` 测试 SLA。

## 最终决策
1. **衔接与并发加固（`ed287c8`, `b15a15d`, `506ba1c`, `e94f54d`）**：Relay 预过滤后再 `json.dumps()` 并隔离 `bootstrap.ingest()` 异常；`/snapshots` 回退按 `seq` 升序排列；`ParquetReplayFeed` 引入 `_seek_gen` 锁内代际校验；`RelayLiveFeed` 断连取消挂起 `boot_task` 并防护非 JSON 响应；`RelayBootstrapCache` 支持跨分钟小乱序回填。
2. **单进程单 DuckDB 连接（`acf5e23`）**：`WarRoomController` 统一持有并销毁唯一 `:memory:` DuckDB 连接与 `RLock`，注入 `SessionQualityChecker` 和 `ParquetReplayFeed`。
3. **零行为变更热路径优化（`e94f54d`, `d5e303b`）**：用 stdlib `bisect` 维护等价 60 笔有序滑动中位数、增加 UTC `datetime` 与按日 RTH 边界缓存、跳过内部未消费的 `_copy_bar`，在不放宽 `< 10.0s` 断言前提下将回放耗时压至 `6.50s`（全套 87 测试 `13.67s`）。

## 实践自检
- 为什么选择用 `bisect` + 缓存优化热路径，而不是把测试阈值从 `10s` 改成 `20s`？
  - 放宽阈值会掩盖真实性能退化，且影响用户在浏览器拖拽回放进度条的体感；通过 `cProfile` 消除纯重复开销，既保住数学等价，又让真实 `seek_et` 提速 2 倍以上。
- 关联对话：[Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
