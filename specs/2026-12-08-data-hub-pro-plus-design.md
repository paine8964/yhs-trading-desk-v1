# Data Hub Pro+ 双轨隔离升级设计文档（`collector v0.6` & `relay v0.6`）

- **日期**：2026-12-08
- **关联模块**：`collector`、`relay`（面向 `core` / `web` 提供 `/capabilities` 与独立数据源契约）
- **版本目标**：`collector v0.6` / `relay v0.6`
- **硬件与部署前提**：Dell Windows 8G RAM 原生 `.venv`（无 Docker），Mac 16G 本地开发与测试；严格保持位置透明（`HUB_URL` 一行配置可迁至单机 Mac Mini）

---

## 1. 意图与背景（Why）

当前 Phase 1–3（`collector v0.5`、`relay v0.5`、`core v1.0`、`web M1`）已在 Dell + Mac 联机实盘跑稳。经 `/v1/discover` 核实，当前账号处于**标准 Pro 月配额（`100,000 units/月`）但临时享有 Pro+ 接口权限**的窗口期。

为了给下一阶段的 **Hybrid Live GEX（1m 锚点 + WS 秒级形变速率 $\partial_t G$）**、**官方做市商 Vanna 矩阵（`VEX`）** 以及 **纯 Pro vs 纯 Pro+ A/B 实盘回测验证** 提前沉淀高质量数据，同时做到**“未来升级 Pro+ 零返工复用、不升级 Pro+ 也能无缝降级且保留永久历史真值”**，需要对根部数据 Hub 做一次**零破坏、物理隔离、带配额熔断保护**的模块化升级。

---

## 2. 目标、非目标与反目标

### 2.1 本次目标（Goals）
1. **新增独立可插拔模块 `collector/pro_plus_poller.py`**：与现有 `collector/intraday_poller.py` 彻底解耦，专门采集 Pro+ 专属实时接口：
   - `GET /v1/derived/dealer-gex/{ticker}/live`（`1 unit` + `ETag/304`，默认 60s）
   - `GET /v1/derived/heatmap/{ticker}/live?metric=gex`（`10 units` + `ETag/304`，默认 300s）
   - `GET /v1/derived/heatmap/{ticker}/live?metric=vex`（`10 units` + `ETag/304`，默认 600s）
2. **智能 0DTE 资格门控（消除非 0DTE 日的无效轮询）**：默认 `PRO_PLUS_TICKERS=SPX,TSLA`。因为 `TSLA` 仅在周一/周三/周五（1/3/5）及特定日期有 0DTE，系统必须自动判断当日是否存在 0DTE，在周二/周四或节假日对 `TSLA` 发送 **0 次** `dealer-gex/live` 与 `history-1m` 请求。
3. **盘后 1m 官方历史回补**：在 `EodArchiver` 增加可开关的 `GET /v1/derived/dealer-gex/{ticker}/history-1m` 回补（仅对当日具备 0DTE 资格的标的运行，约 `70 units/标/天`），落独立 Hive Parquet V2 表，作为后续回测 `Hybrid Live GEX` 提前量的官方 1m 真值（Ground Truth）。
4. **严格数据隔离与配额/权限自保机制**：
   - 独立 JSONL 文件、独立 Hive Parquet V2 分区表、独立 Relay 频道名；
   - 启动通过 `/v1/discover` 初始化配额与能力清单；有限月配额低于安全保留线（默认 `15,000 units`）时自动熔断暂停 Pro+ 协程，死保现有 Pro 主采集与日常 MCP 查数；
   - 遇 `HTTP 403 / 402`（未来开放期结束）时静默自停并更新状态，不崩溃、不刷屏、不浪费 60 RPM。
5. **暴露统一能力契约 `GET /capabilities`（及 `/health` 摘要）**：通过 `ThinRelayHub` 向下游 Mac `core/` 与 `web/` 广播账号层级、实时配额、各 Pro+ 通道运行态与当日 0DTE 资格，为下一阶段前端 `Pro / Pro+` 徽章与 `pro_only / pro_plus_only / auto` 双轨切换奠定契约。

### 2.2 非目标（Non-Goals，明确留给后续阶段）
- **不修改**现有 `core/` 数学引擎与 `web/` M1 前端 UI（保证你当前正在稳跑的 Mac 作战终端零回归；`core/` 双轨 Adapter 与 `web/` Pro/Pro+ 徽章留到下一步专门落地）。
- **不轮询** `options.contract_trade_greeks`（单合约毫秒级按成交数计费，仅适合盘后按需研究，不纳入盘中自动采集）。
- **不轮询**盘后 `dealer_heatmap_history_1m`（单日 390 分钟 × 10 units = `3,900 units/标/天`，会迅速击穿 10 万月配额）。
- **不修改**既有 Pro 接口调用路径、旧表名与旧 Relay 频道格式。

### 2.3 反目标（Anti-Goals，出现任一项即视为失败）
- 任何 Pro+ 协程报错（`403`、`402`、`404`、`429`、超时）导致原有 `IntradayPoller`、`DualWsRecorder`、`ThinRelayHub` 或 `EodArchiver` 中断或丢帧。
- 月度配额被 Pro+ 协程耗尽至 `< PRO_PLUS_MIN_QUOTA_RESERVE`（默认 `15,000`），导致 Pro 采集或 MCP 查数饿死。
- 把 Pro+ 数据混写进原有 `rest_dealer_gex` / `rest_dealer_heatmap` 表，或覆盖原有 `dealer_gex` / `dealer_heatmap` Relay 频道导致 Mac M1 终端解析报错。
- 在周二/周四仍对 `TSLA` 反复请求 `dealer-gex/live` 浪费 RPM。
- 破坏 Dell 8G 内存红线（`RelayBootstrapCache` 超 `<2MB` 预算，或 `EodArchiver` 归档嵌套矩阵时 OOM/Schema 崩溃）。

---

## 3. 工程与 API 硬约束

1. **账号限流与配额红线**（所有 Key 共享）：
   - 速率 `<= 60 RPM`（采集器全局限流器锁死 `<= 45 RPM`、`<= 3` 并发）；`flow` REST 仍严格单并发。
   - 当前账号 `monthly_limit = 100,000`；真正付费 Pro+ 时 `monthly_limit = None`（不触发配额熔断）。
2. **Pro+ 接口精确契约（实施前须再用 `GET /v1/openapi.json` 0 配额二次核验路径）**：
   - `GET /v1/derived/dealer-gex/{ticker}/live`：weight `1`，支持 `ETag / If-None-Match`（`304` 计 `0`）。返回字段同 `dealer_gex_snapshot`（Top 5 `strikes[]` + `summary`）。
   - `GET /v1/derived/heatmap/{ticker}/live`：query 参数 `metric=gex` 或 `metric=vex`（**必须显式传入**以区分 `YhsRestClient._etags` 缓存键），weight `10`，支持 `ETag / If-None-Match`（`304` 计 `0`）。返回 `expirations[]`、`strikes_usd[][]`、`net_usd[][]`、`spot_usd`、`generated_at`、`source_at`。
   - `GET /v1/derived/dealer-gex/{ticker}/history-1m`：query 参数**仅允许 `session_date`（`YYYY-MM-DD`）与 `cursor`**（传 `from`/`to`/`limit` 会报 `400 VALIDATION_ERROR`），每页最多 60 分钟（按小时翻页），翻页游标走 `_meta.next_cursor`，非空页 weight `10`、空页 `0`。
3. **月配额预算测算（默认 `PRO_PLUS_TICKERS=SPX,TSLA`，按 21 交易日/月、TSLA 1/3/5 约 13 个 0DTE 日/月，未计 304 节省的最坏上限）**：
   - `dealer_gex_live` (60s, `1 unit`): `SPX` `8,190` + `TSLA` (仅 0DTE 日) `5,070` = `13,260`
   - `heatmap_live(gex)` (300s, `10 units`): `2 × 78 × 10 × 21` = `32,760`
   - `heatmap_live(vex)` (600s, `10 units`): `2 × 39 × 10 × 21` = `16,380`
   - EOD `dealer_gex_history_1m` (`10 units × ~7 页/日`): `SPX` `1,470` + `TSLA` (仅 0DTE 日) `910` = `2,380`
   - **Pro+ 最坏上限合计**：`~64,780 units/月`；叠加既有 Pro 基础采集（`~18,000 units/月`）合计 `~82,780 units/月 < 100,000`，且在 `ETag/304` 缓存与 `15,000` 配额熔断阀双重保护下绝对安全。
4. **跨平台铁律**：禁用 Docker；全部路径用 `pathlib.Path`；所有文件 I/O 显式 `encoding="utf-8"`；时区统一 `ZoneInfo("America/New_York")`；全链路字段 `snake_case`。

---

## 4. 方案比选（Approaches）

| 方案 | 架构做法 | 权衡与取舍 |
| :--- | :--- | :--- |
| **方案 A（已选定）**：独立 `ProPlusPoller` 插件模块 + 隔离表/隔离频道 + 自动探测与配额熔断 | 新建 `collector/pro_plus_poller.py`，零改动现有 `intraday_poller.py`；写入 4 张独立 Hive 表并广播 3 个独立频道；新增 `/capabilities` 契约接口。 | **选用理由**：对现有 Pro 采集与 Mac M1 看板**零回归风险**；天然支持 `pro_only` vs `pro_plus_only` A/B 回测对比；权限收回或配额不足时可完整隔离休眠，未来升级 Pro+ 改 `.env` 频率即可 100% 复用。 |
| **方案 B**：在现有 `IntradayPoller` 内加 `if pro_plus:` 分支替换/复用旧表与旧频道 | 直接在 `intraday_poller.py` 里把 `dealer_gex_snapshot` 切到 `live`，共用 `dealer_gex` 频道与表。 | **放弃理由**：`heatmap_live` 与 `heatmap_snapshot` 结构不同，混写会破坏 DuckDB Schema 与现有 Mac M1 渲染；且 Pro/Pro+ 混在一起无法做 A/B 对比，故障时易牵连主采集。 |

---

## 5. 详细设计

### 5.1 配置扩展（`collector/config.py` & `.env.example`）
新增全量向后兼容 `.env` 配置项（旧 `.env` 缺省时全部使用安全默认值）：

```env
# --- Pro+ Dual-Track Collector (Auto-detect & Quota-Guarded) ---
# auto: enable when /v1/discover confirms Pro+ capability | true: force on | false: disable
PRO_PLUS_MODE=auto
# Tickers for Pro+ live polling (comma-separated, uppercase)
PRO_PLUS_TICKERS=SPX,TSLA
# Polling intervals (seconds)
PRO_PLUS_GEX_LIVE_INTERVAL_SEC=60
PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=300
PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC=600
# Pause Pro+ loops automatically if finite monthly_remaining drops below this reserve
PRO_PLUS_MIN_QUOTA_RESERVE=15000
# EOD 1m official Dealer GEX backfill for A/B backtest ground truth (~70 units/ticker/0DTE-day)
PRO_PLUS_EOD_HISTORY_1M_ENABLED=true
PRO_PLUS_EOD_HISTORY_1M_TICKERS=SPX,TSLA
```

### 5.2 REST 客户端增强（`collector/yhs_rest.py`）
1. **配额与能力态初始化（避免 `None` 语义重载，Our Call）**：
   - 新增独立标志 `_discover_loaded: bool = False`、`quota_monthly_limit: int | None = None`（**仅当 `_discover_loaded=True` 且 `quota_monthly_limit is None` 时，才判定为付费无限配额 Pro+**）以及 `discover_capabilities: dict[str, dict[str, Any]] = {}`。
   - 新增 `seed_from_discover(discover_data: dict[str, Any]) -> None`（在 `discover()` 成功返回后自动调用）：置 `_discover_loaded = True`，解析 `quota.monthly_limit`、初始化 `last_quota_remaining`（仅当尚未收到更新响应头时写入，或以新鲜 discover 刷新）以及按 `command` 索引 `capabilities_detail`。
   - 新增 `is_capability_available(command: str) -> bool`：仅当 `command` 存在于 `discover_capabilities` 且 `bool(entry.get("available")) is True` 时返回 `True`（因此无论未来开放期结束时夜航社将该项从列表移除，还是改为 `available: false`，均能稳定判为不可用）。
   - 确认的 `/v1/discover` 精确 `command` 映射：
     - `dealer_gex_live` $\rightarrow$ `"derived.dealer_gex_live"`
     - `dealer_heatmap_live_gex` & `dealer_heatmap_live_vex` $\rightarrow$ 共用 `"derived.dealer_heatmap_live"`（但运行时各自独立追踪 `402/403` 自停，因为 `vex` 可能按账号单独受限）
     - `dealer_gex_history_1m` $\rightarrow$ `"derived.dealer_gex_history_1m"`
   - 新增 `has_quota_headroom(min_reserve: int) -> bool`：
     - 若 `_discover_loaded and quota_monthly_limit is None`（付费无限 Pro+）$\Rightarrow$ 恒为 `True`；
     - 若 `last_quota_remaining is None` $\Rightarrow$ 保守放行 `True`，待首个 `200` 响应头到达后立即生效；
     - 否则返回 `last_quota_remaining >= min_reserve`。
2. **新增 3 个 Pro+ REST 方法**（复用同一 45 RPM / 3 并发限流器与重试机制）：
   - `get_dealer_gex_live(ticker: str) -> RestResult`：`GET /v1/derived/dealer-gex/{ticker}/live`，`use_etag=True`。
   - `get_dealer_heatmap_live(ticker: str, *, metric: str = "gex") -> RestResult`：校验 `metric in ("gex", "vex")`，请求 `GET /v1/derived/heatmap/{ticker}/live`，**显式传 `params={"metric": metric}`**，`use_etag=True`。
   - `get_dealer_gex_history_1m(ticker: str, session_date: str, *, min_quota_reserve: int | None = None) -> list[dict[str, Any]] | None`：循环请求 `GET /v1/derived/dealer-gex/{ticker}/history-1m`，仅传 `params={"session_date": session_date}`（后续页追加 `"cursor": cursor`），严格从 `_extract_next_cursor(res.data, data)` 翻页；若传入 `min_quota_reserve` 且翻页途中跌破底线，则中断并返回 `None`（丢弃残缺日，避免污染 Ground Truth）。
3. **403 / 402 日志降噪**：在 `request_json` 遇到 `403` / `402` 时仍抛 `httpx.HTTPStatusError` 交由调用方精确处理（避免在底层吞掉权限信号），但由 `ProPlusPoller` 与 `EodArchiver` 捕获后立即熔断、绝不循环重打。

### 5.3 独立模块 `collector/pro_plus_poller.py`（核心新增）
设计为与 `IntradayPoller` 完全平行的独立类 `ProPlusPoller(config, rest_client, relay=None)`：

1. **三态模式与逐通道门控规则（Our Call，彻底消除 `auto/true/false` 歧义）**：
   - `PRO_PLUS_MODE=false`：全部 Pro+ 盘中通道标为 `"disabled"`，不启动任何 Pro+ 协程。
   - `PRO_PLUS_MODE=auto`：**逐通道**校验 `rest.is_capability_available(cmd)`；可用通道标 `"active"` 并启动协程，不可用通道标 `"tier_unavailable"` 不启动（例如 `dealer_gex_live` 可用而 `heatmap_live` 不可用时，仍正常启动 `dealer_gex_live`）。
   - `PRO_PLUS_MODE=true`：**强制开启**，在 `ProPlusPoller` 和 `EodArchiver` 两处统一绕过 `/v1/discover` 能力门控（仍严格受配额熔断阀与运行时 `402/403` 熔断保护）。
2. **三路独立 RTH 协程**：
   - `poll-pro-plus-heatmap-gex`（每 `PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=300s`）：轮询 `PRO_PLUS_TICKERS` 的 `heatmap/live?metric=gex`，落 `rest_dealer_heatmap_live_gex.jsonl`，广播 `dealer_heatmap_live_gex`。
   - `poll-pro-plus-heatmap-vex`（每 `PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC=600s`）：轮询 `PRO_PLUS_TICKERS` 的 `heatmap/live?metric=vex`，落 `rest_dealer_heatmap_live_vex.jsonl`，广播 `dealer_heatmap_live_vex`。
   - `poll-pro-plus-gex-live`（每 `PRO_PLUS_GEX_LIVE_INTERVAL_SEC=60s`）：仅对**当日确认具备 0DTE 资格**的标的轮询 `dealer-gex/live`，落 `rest_dealer_gex_live.jsonl`，广播 `dealer_gex_live`。
3. **智能 0DTE 资格门控（零浪费核心机制）**：
   - 维护当日内存状态 `_session_date: str`、`_expirations_by_ticker: dict[str, set[str]]`、`_gex_live_404_skip: set[str]`、`_initial_probe_done: asyncio.Event`（跨美东交易日自动清零）。
   - **启动顺序保证**：若 `heatmap-gex` 通道处于 `"active"`，首轮 RTH 完成对所有 `PRO_PLUS_TICKERS` 的首帧拉取后，立即从返回体 `expirations` 写入 `_expirations_by_ticker[ticker]` 并 `set()` `_initial_probe_done`（`gex-live` 协程最多等待 25 秒；若 `heatmap-gex` 未启用则直接跳过等待）。
   - **资格判定函数 `is_0dte_eligible_today(ticker, session_date) -> bool`**：
     1. 若 `ticker in _gex_live_404_skip` $\Rightarrow$ `False`（当日已确认 404，直接跳过）；
     2. 若 `ticker` 已有当日 `_expirations_by_ticker` 记录 $\Rightarrow$ 直接返回 `session_date in _expirations_by_ticker[ticker]`！（例如周二/周四 `TSLA` 的 `expirations` 只有周三/周五，返回 `False`，**全天 0 次无效请求**；周一/周三/周五自动返回 `True`；若未来交易所增减到期日，无需改代码自动适配！）；
     3. 若尚未拿到 `expirations`（例如 `heatmap_live` 被禁用或首轮超时）：`SPX` 默认放行 `True`；非 `SPX` 标的在 RTH 当日先查一次 `get_expiry_breakdown(ticker)`（仅 `1 unit/天`）写入 `_expirations_by_ticker`，若仍失败才允许单次试探并依赖 `404` 当日缓存锁死。
4. **三层防线（配额熔断 + 权限自停 + 异常隔离）**：
   - **配额熔断**：每次单标请求前检查 `self._rest.has_quota_headroom(self._config.pro_plus_min_quota_reserve)`。不足时跳过本次请求、将对应通道状态置为 `"paused_quota"` 并仅首次打印 `WARNING`（不刷屏），等待下次循环自动重检；绝不阻塞或影响 Pro 协程。
   - **权限熔断**：捕获 `httpx.HTTPStatusError` 且 `status_code in (402, 403)` 时，立刻将该能力标记为 `"tier_unavailable"` 并优雅退出对应子协程（打印 1 条清晰 `WARNING`），零重启崩溃、零后续 RPM 消耗。
   - **统一记录封装**：所有 Pro+ 落盘记录保持统一信封 `{"_polled_at": polled_at, "ticker": ticker, "metric": ..., "data": payload}`（`dealer_gex_live` 固定 `"metric": "gex"`），每条独立 writer `flush_every=1`。
5. **状态与缓存导出接口**：提供 `get_status() -> dict[str, Any]` 与 `get_session_expirations(session_date: str) -> dict[str, set[str]]`，供 `ThinRelayHub` 与 `EodArchiver` 共享读取。

### 5.4 EOD 归档与 1m 官方历史回补（`collector/eod_archiver.py`）
1. **自动归档 4 张新表与排序键补齐（Our Call）**：
   - 现有 `_convert_raw_to_parquet` 自动扫描 `raw/{session_date}/*.jsonl` 并按 Hive 分区写出 `archive/{stream}/session_date={date}/part-0.parquet`，零冲突兼容：`rest_dealer_gex_live`、`rest_dealer_heatmap_live_gex`、`rest_dealer_heatmap_live_vex`、`rest_dealer_gex_history_1m`。
   - 在 `_build_cleaned_sorted_query` 的时间排序候选列（`sort_tiers`）中补充 `"minute_at"`，确保 `rest_dealer_gex_history_1m` 在 Parquet V2 中按 `(ticker, minute_at)` 严格升序物理落盘。
2. **新增盘后回补 `_backfill_dealer_gex_history_1m(session_date)`（Our Call 修复历史 `--archive-date` 盲区与配额完整性）**：
   - **门控条件**（与 §5.3 完全一致）：`config.pro_plus_eod_history_1m_enabled` 为真且 `config.pro_plus_mode != "false"`；当 `pro_plus_mode == "auto"` 时须满足 `rest.is_capability_available("derived.dealer_gex_history_1m")`（`pro_plus_mode == "true"` 时绕过 discover 门控）。
   - **完整性配额防线（避免写入半截残缺日）**：启动单个标的回补前，要求 `rest.has_quota_headroom(config.pro_plus_min_quota_reserve + 100)`（预留约 70 units 单日整页 + 30 缓冲），翻页过程中以 `min_quota_reserve` 为硬底线；若中途意外跌破底线则直接丢弃该标本次不完整回补，保证落盘到 `rest_dealer_gex_history_1m` 的每一天都是**完整交易日 Ground Truth**。
   - **盘后与历史 `--archive-date` 0DTE 判定（严禁误调无日期参数的 `expiry_breakdown`）**：
     1. 优先读当日运行时 `ProPlusPoller.get_session_expirations(session_date)` 缓存（RTH 盘中捕获的当日到期日，若确认非 0DTE 日直接 0 请求跳过）；
     2. 若是独立 `--archive-date YYYY-MM-DD` 历史补数（无内存缓存），先零成本检查本地 `raw/{session_date}/rest_dealer_heatmap_live_gex.jsonl`（或 `rest_dealer_heatmap.jsonl`）中该标的的 `expirations` 字段；
     3. 若本地亦无记录，直接调用 `history-1m`（夜航社对非 0DTE 日返回 `404` 或空页均为 **0 units**，遇首次 `404` / 空页即静默跳过，绝不会因 `expiry_breakdown` 仅返回未来到期日而漏采历史日期）。
   - 逐分钟写入 `rest_dealer_gex_history_1m.jsonl`（每行附 `ticker`、`session_date`、`_fetched_at`），遇 `403 / 402` 或配额触底时更新自身 `get_pro_plus_status()`（`"tier_unavailable"` / `"paused_quota"`）并安全中止，绝不影响 `rest_bars_1m`、`volatility` 与日内表的归档和云盘同步。

### 5.5 Relay 频道扩展与 `/capabilities` 契约（`collector/relay.py` & `collector/bootstrap_cache.py`）
1. **独立白名单注册（不触碰旧频道）**：
   - `SNAPSHOT_CHANNELS` 新增：`"dealer_gex_live"`, `"dealer_heatmap_live_gex"`, `"dealer_heatmap_live_vex"`。
   - `ALLOWED_TODAY_STREAMS` 新增：`"rest_dealer_gex_live"`, `"rest_dealer_heatmap_live_gex"`, `"rest_dealer_heatmap_live_vex"`, `"rest_dealer_gex_history_1m"`。
2. **严格守护 Dell `<2MB` Bootstrap 内存红线**：
   - `RelayBootstrapCache` **不缓存** `heatmap_live` 多帧历史，也不把大型全矩阵塞进现有的 `GET /bootstrap/{ticker}` 主载荷（避免 Mac 重连拉 `/bootstrap/SPX` 体积暴涨）；全矩阵最新 1 帧保留在 `ThinRelayHub._latest_snapshots`（每标 1 帧），下游新模块可通过 `GET /snapshots` 或实时 WS 频道按需获取。
   - `RelayBootstrapCache` 仅增量忽略未知频道（O(1) 零开销），保证现有 `/bootstrap/SPX` 载荷结构与体量 100% 不变。
3. **新增 HTTP `GET /capabilities` 端点（及 `/health` 挂接摘要，Our Call 锁定严格枚举）**：
   - `pro_plus.channels[*]` 统一使用严格封闭的四值枚举：
     - `"disabled"`（被 `.env` 配置关闭，如 `PRO_PLUS_MODE=false` 或 `PRO_PLUS_EOD_HISTORY_1M_ENABLED=false`）
     - `"active"`（已授权并就绪运行；非 RTH 休市时段仍保持 `"active"`，由顶层 `"is_rth": bool` 区分是否在交易时段）
     - `"paused_quota"`（有限月配额跌破 `PRO_PLUS_MIN_QUOTA_RESERVE` 触发熔断）
     - `"tier_unavailable"`（`auto` 模式下 `/v1/discover` 不可用，或运行时收到 `402/403`）
   - `today_0dte_eligible` 始终包含全部 `PRO_PLUS_TICKERS` 键，在首轮 RTH 探测完成前显式返回 `null`（例如 `{"SPX": null, "TSLA": null}`），探测后变为 `true / false`，便于下游强类型解析。
   - 由 `main.py` 聚合 `ProPlusPoller.get_status()` 与 `EodArchiver.get_pro_plus_status()` 注入 `ThinRelayHub` 的 `capabilities_provider`，确保 `dealer_gex_history_1m` 在 16:20 ET 触发的 `paused_quota` / `tier_unavailable` 也能实时同步到 `/capabilities`：
     ```json
     {
       "session_date": "2026-12-08",
       "is_rth": true,
       "account": {
         "monthly_limit": 100000,
         "monthly_remaining": 94381,
         "is_unlimited": false,
         "pro_plus_min_reserve": 15000
       },
       "pro_plus": {
         "mode": "auto",
         "tickers": ["SPX", "TSLA"],
         "channels": {
           "dealer_gex_live": "active",
           "dealer_heatmap_live_gex": "active",
           "dealer_heatmap_live_vex": "active",
           "dealer_gex_history_1m": "active"
         },
         "today_0dte_eligible": { "SPX": true, "TSLA": false }
       },
       "ts_utc": "2026-12-08T14:35:00.000Z"
     }
     ```

### 5.6 入口编排（`collector/main.py`）
- `_run_production` 中：先 `discover = await rest.discover()`（自动调用 `rest.seed_from_discover(discover)`），创建 `ProPlusPoller` 实例并与 `EodArchiver` 共享当日 0DTE 资格，聚合两者的状态回调注入 `ThinRelayHub`，并以独立 `asyncio.create_task` 运行 `ProPlusPoller.run(stop_event)`。
- `_run_archive_only` 中（当 `not convert_only`）：先调一次 0 配额 `await rest.discover()` 初始化配额与能力状态（Our Call，确保独立命令行回补也能正确执行 `auto` 门控与配额熔断）。
- `_run_test_once` 中：打印 `/v1/discover` 中检测到的 Pro+ 权限与配额状态，并仅对低成本 `1 unit` 的 `SPX` `dealer_gex_live`（若可用）做一次连通验证，绝不白耗 `10 units` 的大矩阵。

---

## 6. 留给实施者（Builder）拍板的细节

- `ProPlusPoller` 内部并发启动同步细节（如首轮 `heatmap_live(gex)` 探测等待超时精确秒数、日志节流时间间隔）。
- `dealer_gex_history_1m` 响应体列表字段兼容解析（依据实施阶段实测 `/v1/openapi.json` 的准确字段名，如 `rows` / `items` / `minutes`）。
- 单元测试夹具（mock HTTP 响应与嵌套数组样例）的具体拆分方式。

---

## 7. 验收标准与 Git/文档规范

1. **接口契约核验**：实施前先用 0 配额校验 `/v1/openapi.json` 确认 `dealer-gex/{ticker}/live`、`heatmap/{ticker}/live`、`dealer-gex/{ticker}/history-1m` 路径、参数与响应结构。
2. **自动化单测覆盖（`tests/collector/test_pro_plus_hub.py`）**：
   - `PRO_PLUS_MODE=auto / true / false` 三态切换与 `/v1/discover` 自动探测；
   - 智能 0DTE 门控：`TSLA` 周二/周四（`session_date not in expirations`）触发 **0 次** `dealer_gex_live` 请求；周一/周三/周五正常拉取；遇到单次 `404` 当日锁死跳过；
   - 配额熔断阀：`monthly_limit=100000` 且余量跌破 `15000` 时 Pro+ 自动暂停并报 `paused_quota`，而 `monthly_limit=None`（无限 Pro+）永不误熔断；
   - 权限回收：`HTTP 403 / 402` 触发优雅自停并报 `tier_unavailable`，不抛未捕获异常、不重试刷屏；
   - `ETag / If-None-Match` 对 `heatmap/live?metric=gex` 与 `metric=vex` 独立缓存且 `304` 不写重复行；
   - `EodArchiver` 对嵌套二维数组（`strikes_usd[][]`、`net_usd[][]`）及 `rest_dealer_gex_history_1m` 的 DuckDB Parquet V2 归档与回读完整通过；
   - `ThinRelayHub` `/capabilities` 与 `/health` 输出准确，且 `RelayBootstrapCache` 不膨胀、既有 Mac 端 `tests/core/` + `tests/web/` 全量零回归。
3. **版本控制与文档沉淀**：
   - 全程按模块分批提交，每条 commit 严格附加 `.agents/rules/tracker.md` trailers（`Agy-Conversation`、`YHS-Module`、`YHS-Intent`）；
   - 验收通过后补充 ADR `docs/decisions/004-data-hub-pro-plus-isolation.md`、更新 `ROADMAP.md`，并运行 `python tools/build_dev_map.py` 刷新研发地图。
