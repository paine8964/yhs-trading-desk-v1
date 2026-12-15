---
id: know-07
title: Greek 连续曲面数学边界、动态 Vanna Flip 滤波与低延迟渲染
date: 2026-12-15
modules: [collector, core, web]
conversations: [542eb34a-3f04-4cba-9360-863237460d76]
---

# 思维卡 07：Greek 连续曲面、动态 Vanna Flip 与低延迟渲染

## 1. 数学口径与边界守护（`core/greek_surface/`）
- **$\kappa = 1.0$ 与 `erfc` 尾部精度**：Nightwatch Heatmap 底仓已处于 per-1%-move 美元 Gamma 口径（$\kappa = 1.0$）；正态 CDF 采用 `0.5 * math.erfc(-x / sqrt(2))` 避免 `erf` 在深虚值端有效数字截断导致二阶导数畸变。
- **双槽位 IV 映射分离**：`0dte` 以锚点 `anchor_atm_iv` 做平行移位保留当日偏斜形态，`next`（次到期）按 moneyness 映射避免跨日现货偏移造成行权价错配，查找通过预排序 `bisect_left` 保持 $O(\log M)$。
- **动态 Y 轴扩充**：当现货日内单边突破初始网格（如 >4%）时，`GammaColumnStore.ensure_grid` 自动扩展 `y_grid` 并对历史冻结列补零，防止热力面被截断。

## 2. 为什么只画动态 Vanna Flip 线而不铺全屏 VEX 热力面
- 2D VEX 热力面在盘中对 IV 噪声高度敏感且与 Gamma 热力面视觉冲突；改为仅求解净 VEX 过零点（`vanna_flip`），叠加中值滤波与 IV 门控穿越告警，既保留波动率拐点信号又保持主图清爽。
- 尾盘 `-CEX`（Charm 被动对冲压力）受静态 IV 假设限制，因此默认关闭并强制渲染 `[-CEX ... · 估算值 · 静态IV]` 徽章，且开启 `right_bars` 时自动左移避让。

## 3. 惰性物化与前后端带宽治理
- **热路径减负**：`on_spot_tick` 跳过无底仓槽位并逆序扫描 `vol_history`，避免万级 tick 触发线性扫描；纯空间场回放通过 `CoreEngine(enable_greek_surface=False)` 零开销隔离。
- **WS 增量去重**：服务端按 `_WsClient` 记录 `last_greek_col_seq` / `last_greek_slot`，分钟未翻页时省略 `latest_frozen_col`，只在分钟冻结或切换 `0DTE ↔ 次到期` 时下发增量列。
- 关联对话：[Greek 连续曲面与动态风险引擎 v2.1 设计与落地](conversation://542eb34a-3f04-4cba-9360-863237460d76)
