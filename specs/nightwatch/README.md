# 夜航社 API 离线知识库

核对日期为 2026-12-20，API 为 v1，OpenAPI 版本为 0.4.0-operation-ids。

- 双击打开 [离线字段浏览器](index.html)，可以用中文、命令、接口路径或字段反查。筛选 Pro+ 时只显示增量能力。
- [catalog.json](catalog.json) 供助手与程序查询。根节点 entries 以 operationId 或 ws.频道名索引，fields 用完整路径作键，params 保留名称、位置、必填、类型、枚举与限制，examples 配对请求与精简响应。working_sets 保存本次返回的两份标的清单。
- [openapi.json](openapi.json) 保存原始公开规范，可核对原始约束和 HTTP 响应。接口声明、实测结果与使用提示分开维护。项目内所有 Agent 的交互查询优先使用夜航社官方 yehangshe MCP。本快照用于离线查阅和历史示例，不能代表当前权限或行情。

## 权限与覆盖

145 个数据查询中 Pro 共用 131 个，Pro+ 增量 14 个，包括 11 个期货查询、两条 Dealer 分钟历史、单合约逐笔 Greeks。另有 health、openapi、discover 和 stream/token 四条辅助路径。8 个推送频道单独计数。WebSocket 归 Pro+，握手和各频道授权分别判定。

核对所用密钥的 discover 显示 145 个 available=true。该值表示本次权限目录列为可用，无法保证每个参数组合都有数据。普通 Pro 的限时开放范围可能改变，官方特别注明期货仅限 Pro+ 与终身会员。Dealer GEX 和 Heatmap 的 live 已划入 Pro。VEX 还可能受单独授权限制。

MCP 与 REST 使用相同数据命令。tool 为空的 11 个期货查询需直接使用 REST。其他查询可用 dataset_query，专用工具见各条目。默认全读 scope 为 data-api:read。工作集限制标的范围，dealer-heatmap 有 408 个，dealer-heatmap-archive 有 409 个。discover 没有提供 dealer-active 的完整清单，不能据此推导。

## 如何看字段和样本

20 个数据端点有 OpenAPI 业务响应结构。其余 125 个由实测和说明页补充，不能保证覆盖未出现的可选字段。共记录 2,965 条数据路径，按接口分别计数，包含 data、对象、数组及元素。[] 表示数组元素，[][] 表示二维数组元素。中文为查找用释义，原字段名和单位以协议为准。

142 个数据端点取得本次 HTTP 200 样本，包含盘后财报空列表。derived.dealer_gex_live 用 12 月 18 日历史实录，stocks.market_ohlc_today 在 503 后采用官方行样例，futures.snapshot 依 OpenAPI 展示结构示意。九组技术指标的 values 全为空，未确认非空时的内部格式。盘口与行情频道使用历史行或同构 REST 行重组，未连接生产流。未保存密钥、真实令牌或可复用游标。

样例保留首个元素，嵌套数组同样裁剪，长文本省略，计数仍为原响应的统计。字段表汇总样本各行和不同模式，单字段例值可能来自不同记录。实测 integer 仅表示见过整数，null 表示只观察到空值。没有看到 null 不代表必填。必填与允许空值是两个独立约束。

## 查找路线

- 看 SPX 当日关键位可从 derived.dealer_gex_live 的 summary、strikes 入手。回放用 derived.dealer_gex_history_1m，按 minute_at 排序。标准 GEX 与 Dealer GEX 分开处理。
- 需要跨到期矩阵用 derived.dealer_heatmap_live 或 derived.dealer_heatmap_history_1m。用到期日和行权价对齐不同帧。常规 snapshot 与五分钟 history 是节点数据。
- 研究某笔大单先看 flow.trades 和 flow.contract_lookup。查看合约成交用 options.contract_prints，查逐笔 IV 和 Greeks 用 options.contract_trade_greeks。聚合单与原始成交没有一一对应保证。
- 期权回溯先查 options.contracts_on_date 与 options.available_dates，再选报价、K 线、逐笔或 Greeks。截面用 options.chain_snapshot，完整高阶希腊值用 options.chain_greeks 的 order=all。
- 正股盘口看 stocks.quote 或 stocks.nbbo_history，成交看 stocks.prints。现金指数用 stocks.index_price_now 和 stocks.index_price_ticks。期货先用 futures.sessions 核对交易日、主力和归档覆盖，再查指定合约。
- 财报看 fundamentals.financials 或 fundamental_breakdown。机构持仓先查 institutions.institutions 取得原名，再查 holdings。研究披露事件时区分交易日、报告期和实际披露时间。

## 请求、分页与错误

REST 根地址为 https://api.yehangshe.com 。除公开的 health 和 openapi 外，使用 Authorization 请求头，值为 Bearer 后接空格和环境变量中的 API Key。示例均省略鉴权。日期、合约会过期，照用前应调整。参数名严格区分，未知参数可能报 400。路径参数需 URL 编码。

200 常见顶层为 data 与 _meta。_meta.request_id 用于排障，cache_hit 为缓存命中，data_freshness_seconds 为数据年龄，truncated 标记截断，notice 为提示，data_source 为来源，rate_limit_remaining 为请求余量，quota_remaining_pct 为扣费前比例。完整类型和必填条件见 components.schemas 下的 ResponseMeta、ResponseMetaList 和 ResponseMetaPage。

保持原条件，原样传回 _meta.next_cursor 给 cursor，空值或缺失时停止。热力图分钟历史的 resume_cursor 用于接续新归档。Flow 两个 bucket 的 next_cursor 和 truncated 位于 data 内，截断时翻完仍可能不全。游标失效从首页重查。使用 ETag 时按完整 URL 分开缓存，304 没有正文。

202 表示正在准备数据，按 retry_after_seconds 后重试。错误信封 error 可含 code、tags、message、docs_url、request_id、hint、recoverable 与 retry_after_seconds。400 检查条件和游标，401 核对密钥，402 核对订阅，403 区分 scope、tier 和特定产品限制，404 核对覆盖和历史深度，422 核对范围或缩小结果。503 可能是数据暂缺或服务停用，先看 code 与重试提示。

## 计费与限流

本次账户月上限 100,000 units，每账户每分钟 60 次、同时 5 个请求，Flow REST/MCP 同时最多 1 个。公开说明另列每 IP 每分钟 200 次。Pro+ 与终身会员的不限月额度以 discover 的 monthly_limit=null 为准。临时开放 Pro+ 能力不等于月额度变化，多 Key 共享额度。项目自动采集上限 45 RPM、3 并发，快照最多每秒 1 次。

计费按实际响应与各接口规则。cache_hit 仍可能计费，预检可能要求覆盖 limit 或整个日期窗口。202、304 和辅助接口免费，空页是否免费按端点判断。429 RATE_LIMITED 或 IN_FLIGHT_EXCEEDED 按 Retry-After 退避，QUOTA_EXHAUSTED 需等待重置。监控 X-RateLimit-Remaining 和 X-Quota-Remaining。

## 时间、合约与单位

- 美东交易日应使用 America/New_York，处理夏令时。带时区的时间按自身偏移换算。无偏移时间先核对字段语义。逐笔 start_time 含起点，end_time 不含终点。不要默认所有 from 和 to 区间相同。
- 期权合约用实际根代码、YYMMDD、C/P 和行权价乘 1000 补足八位。options 不带 O:，Flow 使用 O: 前缀。SPX 和 SPXW 需区分。Flow 约有 90 天窗口，成交明细和汇总起点可能不同。
- _usd 通常为美元。Flow 的 _pct 为小数比例，利率 rate_pct 为百分数。保留 null 与真实 0 的差别。不同源时间用 quoted_at、traded_at、underlying_at、as_of 等分别判断。
- 期货单月合约覆盖 ES、NQ、YM、RTY、CL、GC。仅 snapshot 和 trades 可用 main。价格为合约报价单位十进制字符串，允许负值，bars.volume 和 statistics.quantity 也为字符串。时间区间左闭右开，点查 at、as_of 包含边界。sessions 和 trades 取美东收盘日，原生 K 线按 UTC，daily 与 curve 按统计参考日。不能仅用 event_at 与 sequence 去重。

## WebSocket 协议

POST /v1/stream/token 返回 token、expires_at、url 和 flow_url。握手子协议依次为 dataplus-v1、短期 token，要求 permessage-deflate，URL 不带凭据。十分钟有效期只限制握手。每个账户每个入口只允许一条连接。多频道入口每日出口上限 20 GB，按美东自然日重置。Flow 入口单独连接。

首帧 hello 有 type、session_id、server_time、heartbeat_interval_seconds。约每 25 秒收到文本 ping 后回发 {"type":"pong"}，55 秒无客户端文本可能断开。请求以 type、id、channel 加选择器组成。订阅回执 subscribed、unsubscribed、subscribe_rejected 可能带选择器和 reason，错误帧有 type、id、code。断线需重新订阅。期货频道休市时可能返回 unavailable。Flow 的 resync 需要按范围回查。

关闭码 1000 为正常结束，1008 检查心跳和压缩，1011、1012、1013 退避重连，4001 换凭据，4003 核对权限，4008 缩小订阅或改善消费速度，4009 等待次日，4409 检查重复连接。推送通常约 50 毫秒一批，每帧最多 200 行。不同频道不保证同时到达。

## 核验来源

[OpenAPI](https://api.yehangshe.com/v1/openapi.json) · [权限目录](https://api.yehangshe.com/v1/discover) · [更新记录](https://docs.yehangshe.com/api/changelog) · [计费](https://docs.yehangshe.com/api/quota-and-rate-limits) · [约定](https://docs.yehangshe.com/api/conventions) · [推送](https://docs.yehangshe.com/api/streaming/overview) · [错误处理](https://docs.yehangshe.com/errors)

更新时重新比对 operationId、capabilities_detail.command、参数、权重及 tier。对没有响应 schema 的端点补采必要样本，单独记录空页与失败，确认无凭据和账户标识后再替换本快照。
