---
id: adr-001
title: Dell 8G 内存下 ws_flow 盘后归档防 OOM（3 阶段哈希分桶去重）
date: 2026-12-06
modules: [collector]
commits: [6cbb7d3, d0f4463]
conversations: [faba5c09-7d46-47d5-8dc5-28255b68198b]
---

# ADR-001: Dell 8G 内存下 `ws_flow` 盘后归档防 OOM

## 背景与踩坑
- Dell Windows 采集机仅 8G 内存（系统常驻占用 3.5~4.5G，可用空间紧绷）。
- 盘中 `ws_flow.jsonl` 持续追加海量期权成交流记录，收盘后若用 DuckDB 直接全表全局 `QUALIFY ROW_NUMBER()` 去重，内存峰值会瞬间打爆触发 OOM。

## 最终决策
1. **开启 DuckDB 磁盘溢出（`6cbb7d3`）**：配置 `temp_directory` 与内存上限，并新增 `--convert-only` 以便 0 配额重试本地转换。
2. **3 阶段哈希分桶去重（`d0f4463`）**：在 `collector/eod_archiver.py` 中先按 `aggregate_id` 哈希分桶落临时文件，再逐桶去重合并为最终压缩 `.parquet`，将内存峰值压平到稳定低位。
3. **未来可移植性约定**：DuckDB 内存上限（如 `DUCKDB_MEMORY_LIMIT`）后续外置到 `.env`，迁移至高配 Mac Mini 时调大即可提速。

## 实践自检
- 为什么 `ws_flow` 需要按 `aggregate_id` 去重？（提示：夜航社 Flow 推送同一笔订单状态更新时会整行重发）
- 如果换了 32G Mac Mini，这套分桶逻辑需要重写吗？（不需要，只需在 `.env` 放宽内存预算）
