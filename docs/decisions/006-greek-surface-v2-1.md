---
id: adr-006
title: Greek 连续曲面与动态风险引擎 v2.1（GEX 1m 热力面、动态 Vanna Flip 与做市商调仓合力 HUD）
date: 2026-12-15
modules: [collector, core, web]
conversations: [542eb34a-3f04-4cba-9360-863237460d76]
---

# ADR-006: Greek 连续曲面与动态风险引擎 (`greek_surface.v2.1`)

## 背景与实盘校准
- 静态 5m 快照与单点墙线无法反映日内行权价迁移、现货大幅波动后的 Gamma 地形漂移，以及尾盘 60m 的剧烈移箱与 Charm 对冲压迫。
- 实盘归档校准确认 Nightwatch `dealer_heatmap` 字段与 per-1%-move 美元 Gamma 的缩放因子严格为 $\kappa = 1.0$；且全屏 2D VEX 热力图信噪比低，交易决策只需**动态 Vanna Flip 变号参考线**与做市商净调仓合力拆分。

## 最终决策
1. **纯 stdlib Black-76 连续曲面引擎（`core/greek_surface/`）**：
   - 使用 `math.erfc` 修复深虚/深实值正态尾精度；`resolve_strike_iv` 采用预排序 `bisect_left` $O(\log M)$ 查找，对 `0dte` 按 `anchor_atm_iv` 平移、对 `next` 槽位按 moneyness 映射。
   - `GammaColumnStore` 以 1m 冻结列 + 实时活列驱动连续热力面，并在现货逼近边界时动态扩展 `y_grid` 并对历史列补零。
2. **动态 Vanna Flip、调仓合力 HUD 与尾盘守护**：
   - 仅计算并输出 `vanna_flip` / `gamma_flip` 参考线，经中值滤波 + 滞后穿越守卫 + IV 变动门控抑制伪信号。
   - 聚合 Gamma / Vanna / Charm / 残差构成 `HedgingHudComponent` 双向合力条，叠加 0DTE 尾盘 60m 移箱状态灯（`STABLE / FAST_DECAY / SHIFTED / SOURCE_DROPPED`）与默认关闭的 `-CEX` 静态 IV 估算层。
3. **配额安全自适应采集与热路径隔离**：
   - 采集端遵循共享 `<=45 RPM` / `<=3` 并发预算，结合 ETag `304` 零扣费与尾盘自适应加密轮询（Pro+ 尾盘缩至 `<=180s`），前端实时展示 `最近底仓快照` 延迟告警。
   - `on_spot_tick` 跳过空槽位并逆序检索 `_prior_vol`；`CoreEngine` 提供 `enable_greek_surface` 开关避免离线空间场报告产生无关开销；`web/server.py` 按客户端 `last_greek_col_seq` 省略未变冻结列。

## 关联对话
- [Greek 连续曲面与动态风险引擎 v2.1 设计与落地](conversation://542eb34a-3f04-4cba-9360-863237460d76)
