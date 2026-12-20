# Project Guidelines — YHS Trading Desk

## Multi-Agent Git Worktree & Isolation Rules

Both **Antigravity** and **Codex** collaborate on this repo using isolated `git worktree` checkouts under `.worktrees/`.

### Workspace & Branch Layout

| Directory | Branch | Port | Role |
| :--- | :--- | :--- | :--- |
| Repo root | `main` | `8000` | Stable baseline; no direct feature development |
| `.worktrees/codex` (or `codex-<module>`) | `dev/codex` or `codex/<module>` | `8001` | Codex independent development |
| `.worktrees/antigravity` (or `agy-<module>`) | `dev/antigravity` or `agy/<module>` | `8002` | Antigravity independent development |
| `.worktrees/integration` | `integration` | `8003` | Cross-review, merge, and acceptance testing |

### Ownership & Workflow Discipline

- **Never develop directly on `main`**: Create or switch into your own worktree branched from the latest `main` before editing code. Keep `main` clean.
- **Strict write isolation**: Modify only your own worktree and branches. You may inspect the other agent's commits/diffs read-only (`git diff main...<branch>`, `git diff <branchA> <branchB>`), and never modify, reset, or delete the other agent's worktree, branch, or uncommitted files.
- **Aligned baseline & atomic commits**: Start parallel tasks from the same `main` commit and commit each completed logical unit on your branch before cross-review.
- **Single-writer integration**: Only one user-designated agent writes to `.worktrees/integration` at a time. Merge into `main` only after diff review, passing tests, and explicit user approval.

### Runtime & Shared Resource Isolation

- **Ports, logs, & writable state**: Run each worktree's web server on its assigned port (`8000`–`8003`) and isolate writable databases/logs per worktree. Keep `.env` untracked.
- **Single live collector**: Because all Nightwatch API keys share one account quota/rate limit, never run live collectors concurrently across worktrees. Treat `data_lake/` as read-only in dev worktrees and prefer historical replay data for development and A/B comparison.

## Nightwatch (夜航社) Data API & MCP

- **Offline reference** — For Nightwatch fields, parameters, tiers, costs, and sample responses, consult [the local guide](docs/knowledge/08-nightwatch-api.md) and `specs/nightwatch/catalog.json` first. Use the network for live data, current permissions, or unresolved changes.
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
