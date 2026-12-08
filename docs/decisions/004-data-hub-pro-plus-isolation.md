---
id: adr-004
title: Data Hub Pro+ 双轨隔离采集、智能 0DTE 门控与 15k 配额熔断
date: 2026-12-08
modules: [collector, relay]
commits: [1412b28, 44aae30, 952afb3, 34ae4d2, 4e1088a]
conversations: [bad94850-bf6c-454c-a7dc-c53ab4aef438]
---

# ADR-004: Data Hub Pro+ 双轨隔离采集、智能 0DTE 门控与 15k 配额熔断

## 背景与约束
- `/v1/discover` 证实当前账号处于**标准 Pro 月配额（`100,000 units/月`）但临时开放 Pro+ 接口**的窗口期；同时 Dell 8G 录盘与 Mac M1 作战终端已在生产跑稳，不能承受任何回归风险。
- Pro+ 矩阵端点 `heatmap/live` 单次耗 `10 units`，`TSLA` 仅在周一/周三/周五（1/3/5）等特定日期有 0DTE；若盲目轮询或混写现有表/频道，会迅速击穿配额并破坏 Mac `core`/`web` 解析。

## 最终决策（方案 A：完全物理隔离 + 自动熔断）
1. **向后兼容配置与端点探测（`1412b28`, `44aae30`）**：`PRO_PLUS_MODE` 支持 `auto / true / false`；`YhsRestClient` 通过 `/v1/discover` 显式区分 `_discover_loaded` 与 `quota_monthly_limit is None`（仅已加载且为 `None` 才视为无限 Pro+），并为 `heatmap/live?metric=gex|vex` 保留独立 ETag 缓存键。
2. **独立 `ProPlusPoller` 与智能 0DTE 门控（`952afb3`）**：与 `IntradayPoller` 彻底解耦，只写独立 JSONL 与 Hive 表（`rest_dealer_gex_live`、`rest_dealer_heatmap_live_gex`、`rest_dealer_heatmap_live_vex`）。优先从首轮 `heatmap_live(gex)` 提取 `expirations`（缺省回退 `expiry_breakdown` 与当日 404 缓存），在周二/周四等非 0DTE 日对 `TSLA` 发出 **0 次** `dealer-gex/live` 请求。
3. **配额与权限双熔断（`44aae30`, `952afb3`）**：有限月配额剩余 `< 15,000`（`PRO_PLUS_MIN_QUOTA_RESERVE`）时仅暂停 Pro+ 协程（`paused_quota`），无限账号永不误熔断；遇 `402/403` 时单通道优雅退出（`tier_unavailable`），零崩溃、零刷屏。
4. **盘后 1m Ground Truth 与 `/capabilities` 契约（`34ae4d2`, `4e1088a`）**：`EodArchiver` 在预留 `+100` 配额缓冲下补齐当日 0DTE 标的 `dealer-gex/history-1m` 并以 DuckDB Parquet V2 归档嵌套二维矩阵；`ThinRelayHub` 新增 3 个独立快照频道与 `GET /capabilities`（不膨胀 `<2MB` `RelayBootstrapCache`），保持单机 Mac Mini 通过 `HUB_URL` 一行迁移。

## 实践自检
- 为什么选择新建 `ProPlusPoller` 与 4 张独立 Hive 表，而不是复用既有 `rest_dealer_gex` / `dealer_gex` 频道？
  - 隔离表与隔离频道既能保证正在实盘运行的 Mac M1 `core`/`web` 零回归，又能完整沉淀 `pro_only` vs `pro_plus_only` A/B 回测所需的独立真值。
- 关联对话：[Data Hub Pro+ 双轨隔离升级 (v0.6)](conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438)
