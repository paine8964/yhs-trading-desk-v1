---
id: adr-002
title: 修复 _meta.next_cursor 分页、切换 60s chain_snapshot 与 GEX 坍缩墙防护
date: 2026-12-07
modules: [collector, core]
commits: [402d334, 3edf795, 44efd76]
conversations: [298ec489-71eb-41ce-a149-c25e6aa375e3]
---

# ADR-002: 分页 Bug 修复、60s `chain_snapshot` 升级与 GEX 坍缩墙防护

## 背景与实盘数据踩坑（`2026-12-04` 归档）
1. **旧版 `rest_chain_greeks` 缺失全部 Put 与 OI/Delta**：旧 `collector/yhs_rest.py` 读取顶层 `next_cursor` 而忽略 `_meta.next_cursor`，导致仅抓到第 1 页 268 条 Call、0 条 Put，且该接口不返回 `open_interest`。
2. **上游 `rest_dealer_gex` 出现坍缩墙**：`2026-12-04 15:19–15:24Z` 现货 `7322.05` 时，上游同时返回 `call_wall == put_wall == 7350.0`；且稀疏 Top-5 `dealer_gex.strikes` 在 Heatmap 到达前一度误触发 `gamma_flip` 越界改写。

## 最终决策
1. **采集端升级（`402d334`）**：修复 `yhs_rest.py` 读取 `_meta.next_cursor`；将 SPX 300s 低频 GEX/Heatmap/`SPY` 暗池循环与 60s 高频 `options.chain_snapshot` Page-1（ATM-first `limit=200, max_pages=1`，仅耗 `1 unit`）解耦，绝不轮询 `weight=10` 的 `dealer_heatmap_live`。
2. **历史兼容兜底（`3edf795`）**：遇到 Call-only 无 Put/Delta 旧归档时，`bsm.py` 自动回退 `F = spot` 从近值 Call 反解 ATM IV 并用 ACT/365 解析 BSM 补全 0DTE `delta`。
3. **Wall Anti-Collapse Guard 与边界保护（`3edf795`, `44efd76`）**：当上游 `call_wall == put_wall` 或同侧坍缩时，基于 0DTE Heatmap 自动拆分为 `put_wall <= spot <= call_wall`（标记 `walls_repaired=True`）同时保留 `king_strike`；仅在完整 Heatmap 曲面到达后校验 `gamma_flip` 上下界。

## 实践自检
- 为什么 60s 轮询选择 `chain_snapshot` Page-1 (`limit=200`) 而不是拉完整条期权链？
  - 因为它按 ATM 优先返回 Call/Put 成对合约且含 `open_interest` 与完整 Greeks，1 次请求仅耗 `1 unit` 且覆盖全部 0DTE 活跃行权价。
- 关联对话：[Step 0 & Step 1 SPX 0DTE 作战室架构设计与落地](conversation://298ec489-71eb-41ce-a149-c25e6aa375e3)
