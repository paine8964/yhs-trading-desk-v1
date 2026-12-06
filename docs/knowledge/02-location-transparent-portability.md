---
id: know-02
title: 位置透明架构：从双机（Dell+Mac）无缝移植到高配 Mac Mini
date: 2026-12-06
modules: [collector, relay, core, web, apps]
conversations: [faba5c09-7d46-47d5-8dc5-28255b68198b]
---

# 思维卡 02：位置透明与零大修可移植性

## 核心认知
- 将“采集转发（Thin Relay）”与“实时计算/看盘（`core`/`web`/`apps`）”拆成独立进程并通过网络协议通信，不是为了迁就 Dell 8G 的权宜之计，而是最抗硬件迁移的标准架构。

## 零代码迁移的 3 条铁律
1. **地址全配置化**：所有下游只读 `.env` 的 `HUB_URL`：
   - 当前双机：`HUB_URL=ws://<Dell内网IP>:8765`
   - 未来高配 Mac Mini 单机：`HUB_URL=ws://127.0.0.1:8765`（0 行代码改动，且盘中重启看盘/策略绝不断流）
   - 远期云端 VPS：`HUB_URL=wss://<域名>/relay`
2. **硬件上限外置到 `.env`**：如 `DUCKDB_MEMORY_LIMIT`、队列长度绝不写死在代码里，换高配机器改配置直接起飞。
3. **标准消息插头**：`collector` 对外广播统一的 `snake_case` 消息信封；未来就算接入 IBKR / Polygon 等新行情源，只要输出同一信封，下游全部即插即用。
