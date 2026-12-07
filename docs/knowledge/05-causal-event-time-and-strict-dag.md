---
id: know-05
title: 严格单向 DAG 模块化、交易所事件时间与参数化开关体系
date: 2026-12-07
modules: [collector, relay, core, web]
conversations: [298ec489-71eb-41ce-a149-c25e6aa375e3]
---

# 思维卡 05：防复杂度失控的单向 DAG、事件时间铁律与全开关设计

## 1. 严格四层单向依赖 DAG（自动化 AST 守卫）
- **Layer 0 契约与基础原语**（`core/engine/{schemas,clock,dedup,quality}.py`）：只定义 `snake_case` 数据结构与无业务依赖原语。
- **Layer 1 独立量化域**（`core/market_bars/`、`core/options_math/`、`core/flow_pulse/`、`core/darkpool/`）：彼此**零兄弟互引**；跨模块所需依赖（如 `delta_lookup`、`spx_spy_ratio`）一律由 Layer 2 注入。
- **Layer 2 编排运行时**（`core/engine/{registry,runtime,feeds}.py`）：通过 `PluginRegistry` 命名空间化输出 `overlays`，统一承接 `RelayLiveFeed` 与 `ParquetReplayFeed`。
- **Layer 3 极薄展示层**（`web/server.py`、`web/static/js/{layer_registry,primitives/,components/}`）：前端 13 项指标独立注册在 `LayerRegistry`（`localStorage` 持久化），任意开关互不影响。
- **工程防退化**：`tests/core/test_replay_and_runtime.py` 用 AST 扫描强制断言 Layer-1 零兄弟互引与 `core/` 零反向依赖 `collector/` / `web/`。

## 2. 交易所事件时间铁律（免疫 Dell / Mac 跨机时钟差）
- 全链路指标一律以交易所事件时间（`as_of` / `reported_at` / `occurred_at` / `snapshot_at`，UTC 转 `America/New_York`）为准；`_received_at` 仅作链路诊断。
- `CausalClock.advance()` 严格单调递增（`max(now, ts)`），防止 5 分钟延迟的 GEX 快照把系统时钟拨回过去。
- 前端 K 线倒计时用服务端 `clock_epoch_ms` / `bar_end_epoch_ms` 锚定浏览器相对时钟 `performance.now()`，彻底免疫 Mac 本地时钟快慢。

## 3. 架构演进启示
- 未来细化单个数学假设（如 GEX 权重、Flow 分类）或新增 M2–M5 指标，只需在对应 Layer-1 文件或新增 `IndicatorPlugin` / Canvas2D Primitive 中增量接入，无需改写主框架。
- 关联对话：[Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
