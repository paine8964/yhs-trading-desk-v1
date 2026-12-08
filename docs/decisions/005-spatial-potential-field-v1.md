---
id: adr-005
title: 空间势能场 v1：双轨量纲隔离 Hybrid GEX 与 PAVA 保凸 RND 概率锥
date: 2026-12-08
modules: [core]
commits: [36463e6, d56ef34, 1d18632, 0b94e4d, 2e853e1, a3d6a1d, 7e1c3fc]
conversations: [bad94850-bf6c-454c-a7dc-c53ab4aef438]
---

# ADR-005: 空间势能场 v1（Hybrid Live GEX 与 PAVA 保凸 RND）

## 背景与实盘实证
- `core v1.0 (M1)` 仅具备 5m 静态 GEX 融合与基于单个 ATM IV 的对称 `±1σ` 锥，无法捕捉快照间隔内的墙体侵蚀速率 $\partial_t G$、左偏肥尾（Crash Skew）以及高正 Gamma 日的双峰/吸盘（Pinning）结构。
- `2026-12-04` 与 `2026-12-07` 实盘归档证实：`rest_dealer_heatmap` 0DTE 切片处于 **`$10^9`（per-1%-move 美元 Gamma）**量纲，而 `rest_dealer_gex`（Orb 模型）处于 **`$10^6–$10^7`** 量纲且同秒可与 Heatmap 异号；直接跨表减算会彻底扭曲地形。

## 最终决策
1. **量纲严格隔离的双通道 `HybridGexEngine`（`d56ef34`, `1d18632`）**：
   - `Surface Track`（统一 per-1%-move 量纲）以 `dealer_heatmap_live_gex` / `dealer_heatmap` 为锚点，在间隔内做 BSM $\Gamma$ 比值存量重估 + `ws_flow` 0DTE 单腿 O(1) 15s 桶半衰期流修正，严禁混入 Orb 数值；
   - `Orb Authority Track` 独立跟踪 `dealer_gex_live` / `dealer_gex` 及防塌缩结构位（Wall Anti-Collapse Guard），显式输出 `model_divergence` 与解耦的 60s/300s $\partial_t G$；支持 `auto / pro_only / pro_plus_only` 三态切换并感知 `/capabilities` 通道失活回落。
2. **纯 stdlib $O(N)$ 加权 PAVA 保凸 RND 概率锥（`36463e6`）**：
   - `RndConeTracker` 基于 60s 0DTE 期权链 OTM 复合价格曲线，通过斜率加权 PAVA 无套利保凸投影 + 保正平滑 + Breeden-Litzenberger 二阶差分输出严格非负密度（0 负概率帧）与非对称分位数（`p05..p95`）、主/次众数峰；尾盘 $\tau < 5\text{ min}$ 或稀疏链显式回退 BSM 对数正态密度。
3. **零回归门面与 Layer-1 单向隔离（`0b94e4d`, `2e853e1`）**：
   - `SpatialFieldEngine` 合成版本化契约 `spatial_field.v1`（含 5 级确定性 `potential_regime` 与 Pinning 共振度）；`CoreEngine` 默认 `enable_spatial_field_overlay=False` 完整保留 M1 6 键 `overlays` 与 `gex.py`/`expected_move.py`/`web/` 零改动，由 Layer-2 注入 `darkpool_levels` 严守 AST 零互引。
4. **零 CDN 离线交互式诊断报告（`a3d6a1d`）**：
   - `tools/build_spatial_report.py` 以纯 stdlib + 单连接 DuckDB 完成全天 RTH 回放与同量纲 EOD 体检（Surface vs Heatmap、Orb vs 1m Truth，兼容扁平与嵌套 `history_1m`），输出自包含暗黑 HTML 报告用于归档验货。

## 关联对话
- [空间势能场 v1 架构设计与落地 (core v1.1)](conversation://bad94850-bf6c-454c-a7dc-c53ab4aef438)
