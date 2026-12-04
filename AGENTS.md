# Project Guidelines — YHS Trading Desk

## Nightwatch (夜航社) Data API & MCP

- **REST API**: `https://api.yehangshe.com/v1/*` (`GET /v1/discover` for capabilities/quota; `GET /v1/openapi.json` for OpenAPI 3.1 schema).
- **WebSocket Streams**: `POST /v1/stream/token` (0 units) returns short-lived credentials for:
  - `wss://stream.yehangshe.com/v1/flow/stream` (`flow`)
  - `wss://stream.yehangshe.com/v1/stream` (`option-quotes`, `stock-trades`, `index-price`)
- **MCP Server**: `yehangshe` (`https://mcp.yehangshe.com/mcp`) is configured globally in `~/.gemini/config/mcp_config.json` for interactive AI queries. Automated data collectors must call REST and WebSocket directly rather than MCP.

## Account Limits (Shared Across All 5 API Keys)

All API keys under the same account share one rate-limit and quota pool; multiple keys exist for workload isolation and independent revocation, not throughput multiplication.

- **Rate limit**: `60 RPM` per account (`200 RPM` per IP) → `429 RATE_LIMITED` (includes `Retry-After`).
- **Concurrency**: Max `5` in-flight HTTP requests per account; `flow` REST endpoint allows max `1` in-flight → `429 IN_FLIGHT_EXCEEDED`.
- **Monthly quota**: `100,000 units/month` (Pro). Ordinary `200` responses cost `1 unit` per page; derived history/matrix non-empty pages cost `10 units`.
- **Zero-cost requests**: `GET /v1/discover`, `/v1/health`, `POST /v1/stream/token`, `304 Not Modified`, empty pages, and `202 materializing`.

## Collector Implementation Rules

- **Prefer WebSocket over polling**: Stream intraday `flow`, quotes, trades, and index prices over WebSocket to avoid REST RPM and `flow` 1-concurrency contention.
- **Reserve headroom for interactive MCP**: Cap automated REST collectors at `<= 45 RPM` and `<= 3` concurrent in-flight requests (keep REST `flow` strictly single in-flight), leaving `15–20 RPM` and `2` concurrency slots for interactive chat queries.
- **Snapshot pacing & caching**: Poll snapshots at `<= 1 req/sec`; use conditional requests (`ETag` / `If-None-Match`) so unchanged snapshots return `304` at zero quota cost.
- **Resilient backoff**: On `429`, wait per `Retry-After` (or exponential backoff) and retry rather than dropping records. Monitor `X-RateLimit-Remaining` and `X-Quota-Remaining` to throttle proactively.
- **Schema naming**: Use `snake_case` consistently across API parameters, models, and database columns.

## Secret Hygiene & Key Isolation

- Assign dedicated API keys by workload (e.g. `ws-realtime`, `rest-live-poller`, `rest-backfill`, separate from the global `mcp-ai-client` key; keep 1 of 5 slots free for zero-downtime key rotation).
- Load collector API keys strictly from environment variables or a gitignored `.env` file.
- Never write `sk_live_*` keys into tracked source files, logs, or commit history.
