---
id: know-04
title: Parquet V2 物理布局、DuckDB 内存治理与未来外置盘防呆
date: 2026-12-06
modules: [collector, core]
conversations: [4e16f1c6-d76e-44ad-ab40-9720e432ce84]
---

# 思维卡 04：Parquet V2 黄金布局与硬件可移植存储治理

## 已落地规范（`collector/eod_archiver.py`）
1. **单层 `session_date` Hive 分区**：统一落盘为 `archive/{stream}/session_date=YYYY-MM-DD/part-0.parquet`，同时在文件内嵌入 `DATE` 类型 `session_date` 列（兼容未来零拷贝接入 DuckLake）。严禁按 `ticker` 建子目录，避免小文件爆炸。
2. **复合字典序物理排序**：按 `(ticker, expiration, strike, option_right, ts)` 升序写出，并在写出前清洗 `NaN -> NULL`（防止破坏 Zone Map 极值裁剪）；写前开启 `preserve_insertion_order = true` 保证有序落盘。
3. **Parquet V2 + ZSTD + SBBF**：启用 `PARQUET_VERSION V2`、`ZSTD Level 3`、`ROW_GROUP_SIZE=122880` 与 `WRITE_BLOOM_FILTER true`（FPP=0.01），DuckDB 按真实基数生成极小 Bloom Filter。
4. **硬件上限外置 `.env`**：`DUCKDB_MEMORY_LIMIT`、`DUCKDB_THREADS`、`DUCKDB_MAX_TEMP_SIZE`、`PARQUET_FLOW_BUCKETS` 默认适配 Dell 8G，迁移至 Mac 16G / Mac Mini 32G+ 改配置即可提速。

## 未来升级规范（Mac 16G `core/` & 高配 Mac Mini 外置盘备忘）
- **DuckDB 统一内存防 OOM**：Mac 上 `memory_limit` 控制在物理内存 50%~60%（16G 机设 `8GB`），查询会话全局 `preserve_insertion_order = false`，单进程仅维护一个 DuckDB 连接。
- **历史 + 盘中统一查询**：`core/` 用 `UNION ALL BY NAME` 将历史 Parquet 与当日盘中实时缓存拼接，纯回测时短路跳过盘中分支。
- **外置 NVMe SSD 防呆**：强制 `PRAGMA mmap_size = 0`（防外置盘断连 `SIGBUS`）、根目录放哨兵文件防挂载漂移、关闭 Spotlight/Time Machine、不把 SQLite 写与 DuckDB `sqlite_scanner` 读放在同一进程；数据破百 GB 引入冷机械盘时再启用 DuckLake 1.1 与动态降 `async_threads`。
