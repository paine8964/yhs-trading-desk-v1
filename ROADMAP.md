# YHS Trading Desk — 全局作战图 (ROADMAP)

> 本文件是整个项目人类视角的**唯一真相源（Single Source of Truth）**。
> 运行 `python tools/build_dev_map.py` 可基于本文件、Git 提交记录与 `docs/` 自动生成交互式全局可视化面板（`data_lake/dev_map.html`）。

## 进度总览（Build 代码完成 vs Learn 认知掌握）

| ID | 阶段 | 模块名称 | 运行宿主 | Build | Learn | 当前版本 | 关键代码路径 |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- | :--- |
| `collector` | Phase 1 | Nightwatch 采集与归档 | Dell 8G | [x] | [ ] | v0.4 | `collector/` |
| `relay` | Phase 1.5 | 哑管道 Data Hub (Thin Relay) | Dell 8G | [x] | [ ] | v0.1 | `collector/relay.py` |
| `core` | Phase 2 | 公共数学与期权结构引擎 | Mac 16G | [ ] | [ ] | planned | `core/` |
| `web` | Phase 3 | 简易 TradingView 看盘终端 | Mac 16G | [ ] | [ ] | planned | `web/` |
| `apps` | Phase 4 | 0DTE 蝴蝶与个股跳板雷达 | Mac 16G | [ ] | [ ] | planned | `apps/` |
| `intel` | Phase 5A | 低频外部情报采集 (X/官方/日历) | Dell / Mac | [ ] | [ ] | idea | `intel/` |
| `context_simulator` | Phase 5B | 期权+情报融合 LLM 概率路径沙盘 | Mac 16G | [ ] | [ ] | idea | `apps/context_simulator/` |

---

## 模块详情与同步学习单

### `collector` — Nightwatch 采集与归档 (Phase 1)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Dell 8G`
- **数据流向**: `夜航社 WS/REST` -> `collector` -> `data_lake/raw/*.jsonl` -> `DuckDB` -> `data_lake/archive/*.parquet`
- **已完成里程碑**:
  - `47de82c` 初始 Phase 1 采集器（双 WS 录制 + REST 轮询 + 盘后归档）
  - `6cbb7d3` 开启 DuckDB 磁盘溢出并新增 `--convert-only` 模式
  - `d0f4463` 3 阶段哈希分桶去重，解决 Dell 8G 内存 `ws_flow` 归档 OOM
  - `v0.4` 升级单层 `session_date` Hive 分区、Parquet V2 + ZSTD + SBBF、复合排序与 `.env` 硬件可移植参数
- **关联对话**:
  - [00. MCP API Key Strategy Discussion](conversation://90c39a59-5f17-4daf-9843-953e4cdeb8aa)
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
  - [项目全量扫描与 Parquet V2 归档升级](conversation://4e16f1c6-d76e-44ad-ab40-9720e432ce84)
- **30 秒原理图解**:
  - `DualWsRecorder` 同时占用夜航社 2 条独立 WS（`flow_url` 推大单，`url` 推指数与成交），收到帧后通过 `JsonlAppender` 缓冲追加落盘，零阻塞。
  - `IntradayPoller` 在 ≤45 RPM / ≤3 并发红线下定时拉取 GEX/期权链快照（带 `ETag/304` 省配额）。
  - 收盘后 `EodArchiver` 用 DuckDB 流式分桶去重转压缩 Parquet，原子重命名同步至 Google Drive。
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么盘中只追加写 `.jsonl` 而不直接写 `.parquet`？
     - **参考答案**: Parquet 是列式压缩格式，不支持高并发逐条安全追加（中途断电/崩溃会毁掉整个文件）；盘中用 `collector/storage.py` 的 `JsonlAppender` 按行缓冲追加 `.jsonl` 既防崩溃又不占内存，收盘后再由 `eod_archiver.py` 批量转为高压缩 `.parquet`。
  2. 为什么不能让 Mac 和 Dell 同时各连一条夜航社 WebSocket？
     - **参考答案**: 夜航社给的 2 条 WS 不是同数据的冗余名额，而是按数据域拆分的 `flow_url`（大单流）和 `url`（指数/成交/报价），`collector/ws_recorder.py` 的 `DualWsRecorder` 已同时占满两条线；若两台机连同一入口会互相踢下线，正确解法是 Dell 独占上游并用 Thin Relay 局域网转发给 Mac。
  3. 为什么 `eod_archiver.py` 在 Dell 上要改用 3 阶段哈希分桶去重，而不是直接 DuckDB 全局去重？
     - **参考答案**: Dell 仅 8G 内存（Windows 自身占约 4G），盘中 `ws_flow.jsonl` 按 `aggregate_id` 会反复推送订单更新；直接全表全局 `ROW_NUMBER()` 去重会打爆内存触发 OOM，改成按哈希分桶写临时文件再逐桶去重（commit `d0f4463`），能把内存峰值稳稳压在安全线内。
  4. 为什么归档目录只按 `session_date` 做单层 Hive 分区，而不按 `(session_date, ticker)` 建两层子目录？
     - **参考答案**: 按标的再拆目录会在几个月内产生数万个碎片小文件，拖垮文件系统元数据遍历与云盘同步；只按交易日做单层分区，再在单个 Parquet V2 文件内按 `(ticker, ..., ts)` 物理排序并开启 Zone Map + SBBF Bloom Filter，既避免小文件灾难，又能跳过 90%+ 无关 Row Group。

### `relay` — 哑管道 Data Hub (Phase 1.5)
- **状态**: Build `[x]` | Learn `[ ]` | 宿主: `Dell 8G`
- **数据流向**: `collector` -> `relay (单端口 WS/HTTP 局域网广播)` -> `core` / `web` / `apps`
- **核心目标**: 在 `collector` 旁挂非阻塞内存广播器（`asyncio.Queue` 有界队列），不做任何重计算；下游崩了绝不拖垮 Dell 录盘；Mac 与未来 Mac Mini 通过 `.env` 的 `HUB_URL` 无缝对接。
- **30 秒原理图解**:
  - `ThinRelayHub` 复用已安装的 `websockets>=13`，在单端口（默认 `0.0.0.0:8765`）同时提供 `WS /relay` 实时流与 `GET /health`、`GET /snapshots`、`GET /today/{stream}` HTTP 接口（**零新增依赖**）。
  - `ws_recorder.py` 与 `intraday_poller.py` 每次落盘后同步调用 `relay.publish()`（O(1) 非阻塞），将标准 `snake_case` 信封放入每个客户端独立的有界队列；队列满时自动丢弃该客户端最旧帧，绝不反压阻塞上游录盘。
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
- **实践自检题（先思考，再展开参考答案核对，答懂后把上方 Learn 改为 `[x]`）**:
  1. 为什么 `relay.publish()` 被设计成同步非阻塞 + 每个客户端独立有界队列（满时丢旧帧），而不是直接 `await ws.send()`？
     - **参考答案**: 如果在 `ws_recorder` 收到行情帧时直接 `await ws.send()`，只要 Mac 端 Wi-Fi 卡顿或策略代码阻塞，就会把 Dell 接收夜航社 WebSocket 的主循环卡死甚至导致心跳超时断线；改成同步 `put_nowait()` + 有界队列丢旧帧，能 100% 保证“录盘优先级 > 下游分发”。
  2. 以后把整套系统迁到单机高配 Mac Mini 时，`collector/relay.py` 和下游客户端需要改代码吗？
     - **参考答案**: 一行代码都不用改。只需要把下游 `.env` 里的 `HUB_URL` 从 Dell 局域网 IP（`ws://192.168.x.x:8765/relay`）改成单机回环（`ws://127.0.0.1:8765/relay`）即可无缝切换，且继续保留“重启看板/策略不断流”的隔离优势。

### `core` — 公共数学与期权结构引擎 (Phase 2)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `relay` / `Parquet` -> `core` -> `web` / `apps` / `context_simulator`
- **核心目标**: 1m 重采样 2m/3m/5m/15m、ICT 结构与 Macro 时间窗、二阶 Greeks (Vanna/Charm) 与 Expected Move 硬边界、公共跨平台工具抽离。

### `web` — 简易 TradingView 看盘终端 (Phase 3)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `relay` + `core` + `context_simulator` -> `FastAPI + Lightweight-Charts`
- **核心目标**: 多标的多周期实时看盘（0 额外夜航社配额）、叠加 GEX 墙与 ICT 标记、挂载 `/dev-map` 全局演进视图。

### `apps` — 0DTE 蝴蝶与个股跳板雷达 (Phase 4)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `core` -> `apps` -> `Webhook / 看板推送`
- **核心目标**: SPX 0DTE 收盘预测与蝴蝶策略推荐、个股跳板/悬崖爆发模拟雷达。

### `intel` — 低频外部情报采集 (Phase 5A)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Dell / Mac`
- **数据流向**: `X 精选大V / 官方文件 / 宏观日历` -> `intel (独立低频进程)` -> `data_lake/intel/`
- **核心目标**: 与盘中高频期权录制彻底进程隔离，统一元数据信封落盘，不污染主数据流。
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)

### `context_simulator` — 期权+情报融合 LLM 概率路径沙盘 (Phase 5B)
- **状态**: Build `[ ]` | Learn `[ ]` | 宿主: `Mac 16G`
- **数据流向**: `core (期权硬边界)` + `intel (叙事与事件)` -> `LLM 推演` -> `data_lake/simulations/` + `web`
- **核心目标**: 按 Ticker 将期权定价边界（Expected Move / Call & Put Wall / Zero Gamma）与事件叙事融合，输出带触发条件与概率的路径树，并落盘做收盘后概率校准闭环。
- **关联对话**:
  - [架构演进、控制塔与 Data Hub 规划](conversation://faba5c09-7d46-47d5-8dc5-28255b68198b)
