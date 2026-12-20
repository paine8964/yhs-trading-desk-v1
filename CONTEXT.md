# YHS Trading Desk — 系统架构总纲 (CONTEXT)

## 1. 项目定位与边界
- 本项目是一个**纯程序端工程仓库**，用于美股期权与大盘（`SPX` 0DTE、`VIX`）及核心个股（`TSLA`、`MU`、`BE` 等）的数据采集、量化分析、简易 TradingView 看盘与策略推送。
- **注意**：个人研究知识库、Deep Research 长报告、截图、PDF 不存放在本代码仓库中；只有提炼定稿后的纯文本策略规格书放入 `specs/` 目录。

## 2. 硬件部署与双机协同架构
- **开发端（Mac Intel / 16G RAM / 256G SSD）**：使用 Antigravity (`agy`) 编写代码、本地测试、推送至 GitHub 私有仓库；盘中通过浏览器访问局域网看板；不长期挂机采集、不囤积海量历史数据。
- **采集运行端（Dell Windows / 8G RAM / 512G SSD）**：作为本地小型采集服务器，从 GitHub 拉取代码，在美股交易时间运行 `collector`；先写入 Dell 本地 `data_lake/`，收盘后整理为 `.parquet` 文件并自动同步至 Google Drive 云盘（供周末在 Google Colab 用 DuckDB 跑大规模回测）。
- **外部移动硬盘**：2020 年前东芝 1TB 外接 SSD 仅作周末冷备份，**严禁在盘中将实时数据库直接挂载写入外接 USB 硬盘**。

## 3. 跨平台开发铁律（Mac 写代码 -> Windows Dell 运行）
1. **禁止使用 Docker**（Dell 仅 8G 内存，需原生 Python `.venv` 轻量化运行）。
2. **路径处理**：所有文件路径严禁硬编码 `/` 或 `\`，必须统一使用 `pathlib.Path`。
3. **文件编码**：所有文件读写（JSON/CSV/日志/配置）必须显式指定 `encoding="utf-8"`（防止 Windows 默认 GBK 报错）。
4. **时区处理**：必须使用标准库 `zoneinfo.ZoneInfo("America/New_York")`，且 `requirements.txt` **必须包含 `tzdata`**（Windows Python 必装，否则报错）。
5. **配置分离与密钥隔离**：API Key、自定义标的池（`INDEX_TICKERS` / `STOCK_TICKERS` / `POLL_EQUITY_TICKERS`）、本机数据目录（`DATA_DIR`）、归档同步目录（`ARCHIVE_DIR`）、推送 Webhook 等一律从 `.env` 读取，`.env` 与 `data_lake/` 必须加入 `.gitignore`，严禁提交至 Git。**强制按用途拆分密钥**：WebSocket 录制使用专用 `YHS_WS_API_KEY`，REST 盘中轮询与盘后补数使用专用 `YHS_REST_API_KEY`，与全局 MCP Key 彻底隔离。
6. **低内存与安全落盘**：盘中实时流与快照仅以追加方式写入本地 `.jsonl`（不覆写单文件）；盘后使用 **DuckDB 流式转换**合并压缩为 `.parquet`（控制 Dell 8G 内存峰值）；同步至 `ARCHIVE_DIR`（Google Drive）时采用先写临时文件再原子重命名，避免同步半截文件。

## 4. 目录结构与四层解耦设计
```text
yhs-trading-desk/
├── AGENTS.md                  # 夜航社 API/MCP 全局工程约束（会话自动加载）
├── CONTEXT.md                 # 本文件：全局架构与开发规范
├── requirements.txt           # 统一依赖 (httpx, websockets, pyarrow, duckdb, tzdata, python-dotenv 等)
├── .env.example               # 环境变量模板
├── .gitignore                 # 屏蔽 .env, .venv/, data_lake/, *.log
├── update_and_run.bat         # Dell 一键 git pull + 更新依赖 + 退避防崩溃重启脚本
├── specs/                     # 已定稿的策略/模块需求文档
├── collector/                 # 【Phase 1】数据采集与归档层 (跑在 Dell)
├── core/                      # 【Phase 2】公共数学工具 (1m重采样2m/3m/5m, Greeks/Vanna/Charm, ICT检测, 两阶移动止盈模拟盘)
├── web/                       # 【Phase 3】简易 TradingView (FastAPI + Lightweight-Charts 多标的多分钟看盘)
├── apps/                      # 【Phase 4】具体策略与推送 (SPX 0DTE 蝴蝶推荐 / 个股跳板悬崖雷达)
└── data_lake/                 # 本地数据存储目录 (不进 Git)
```

## 5. 夜航社 (Nightwatch) API 硬性工程约束
所有 Agent 交互查询优先使用夜航社官方 `yehangshe` MCP，统一遵循 [AGENTS.md](./AGENTS.md)。自动采集仍直接使用 REST 和 WebSocket。
1. **配额与单流限制**：Pro 套餐月配额 100,000 units（账号下所有 Key 共享配额与限流池）；同账号同一时间只允许 1 个活跃 WebSocket 采集端（Dell 用专用 Key，Mac 开发测试支持 `--test-once` 与 `--rest-only` 模式，盘中严禁抢连 WS）。
2. **WebSocket 接入规范（0 配额消耗）**：
   - 先调 `POST /v1/stream/token` 换取 10 分钟短期 token；
   - 握手使用子协议 `Sec-WebSocket-Protocol: dataplus-v1, <token>`，保持 `permessage-deflate` 开启；
   - 收到 `hello` 帧后发送 `subscribe`；收到服务端文本帧 `{"type": "ping"}` 必须立即回复 `{"type": "pong"}`（否则 55 秒断线）；
   - `wss://stream.yehangshe.com/v1/stream` 混订 `index-price` (`SPX`, `VIX`) 与 `stock-trades` (`TSLA`, `MU`, `BE`, `SPY`, `QQQ` 等，单频道上限 20 标的)；
   - `wss://stream.yehangshe.com/v1/flow/stream` 订阅 `flow` 频道（按 `aggregate_id` 合并/更新，剔除无效噪音，留存单腿 `order` 与多腿 `package`）。
3. **REST 请求防限流与容错**：
   - 全局速率控制 ≤ 45 RPM，全局在途并发 ≤ 3；**`flow` 域 REST 请求必须单独加锁保证并发 = 1**（否则报 429）。
   - 遇 `429`、`202` 或 `503 READ_MODEL_UNAVAILABLE` 依据 `Retry-After` / `retry_after_seconds` 退避重试；支持 `ETag / If-None-Match`（304 不扣配额），并监控 `X-RateLimit-Remaining` 与 `X-Quota-Remaining`。
   - `options/chain-greeks/{ticker}`：`SPX`/`VIX` 使用 `model=bs`，个股使用 `model=binomial`；注意 `options` 域合约代码**不可带 `O:` 前缀**，`flow` 域带 `O:` 前缀（以 MCP 实测参数为准）。

## 6. 分阶段研发路线图
- **Phase 1（当前阶段）**：构建并稳定部署 `collector/`（WS 实时录制 + REST 定时快照 + 收盘后 DuckDB 流式整理为干净 `.parquet` 供 DuckDB/Colab 使用）。
- **Phase 2**：构建 `core/`（`1m` 重采样至 `2m/3m/5m/15m`、ICT 结构与 Macro 时间窗、二阶 Greeks 磁铁与两阶移动止盈模拟盘）。
- **Phase 3**：构建 `web/`（Mac 浏览器直连 Dell 的简易 TradingView 看板，支持切换标的、分钟周期、叠加 GEX 墙与 ICT 标记）。
- **Phase 4**：构建 `apps/`（SPX 0DTE 收盘预测与蝴蝶策略推荐推送 + 个股跳板/悬崖爆发模拟雷达）。
