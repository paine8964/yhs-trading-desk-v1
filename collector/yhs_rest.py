"""Async Nightwatch REST client with rate limiting, concurrency locks, ETag, and retries."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import httpx

from collector.config import CollectorConfig

if TYPE_CHECKING:
    from collector.notifier import DiscordNotifier

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RestResult:
    """Result envelope returned by YhsRestClient.request_json."""

    data: dict[str, Any] | None
    not_modified: bool = False
    status_code: int = 200


class AsyncRateLimiter:
    """Sliding-window requests-per-minute limiter (<= 45 RPM)."""

    def __init__(self, max_requests: int = 45, window_seconds: float = 60.0) -> None:
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._timestamps: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                while (
                    self._timestamps
                    and (now - self._timestamps[0]) >= self._window_seconds
                ):
                    self._timestamps.popleft()
                if len(self._timestamps) < self._max_requests:
                    self._timestamps.append(now)
                    return
                sleep_for = self._window_seconds - (now - self._timestamps[0]) + 0.05
            await asyncio.sleep(max(0.05, sleep_for))


class YhsRestClient:
    """Nightwatch v1 REST API client obeying account RPM, concurrency, ETag, and backoff rules."""

    def __init__(
        self,
        config: CollectorConfig,
        max_rpm: int = 45,
        max_concurrency: int = 3,
        timeout_sec: float = 30.0,
        notifier: DiscordNotifier | None = None,
    ) -> None:
        self._config = config
        self._notifier = notifier
        self._rate_limiter = AsyncRateLimiter(max_requests=max_rpm, window_seconds=60.0)
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._flow_lock = asyncio.Lock()
        self._client_lock = asyncio.Lock()
        self._etags: dict[tuple[str, tuple[tuple[str, str], ...]], str] = {}
        self._timeout = httpx.Timeout(timeout_sec)
        self._client: httpx.AsyncClient | None = None
        self.last_quota_remaining: int | None = None
        self.last_ratelimit_remaining: int | None = None
        self._discover_loaded: bool = False
        self.quota_monthly_limit: int | None = None
        self.discover_capabilities: dict[str, dict[str, Any]] = {}

    def _build_async_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self._config.api_base_url,
            timeout=self._timeout,
            headers={"Accept": "application/json"},
        )

    async def __aenter__(self) -> YhsRestClient:
        self._client = self._build_async_client()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        async with self._client_lock:
            old_client = self._client
            self._client = None
        if old_client is not None:
            await old_client.aclose()

    async def _reset_client(self, failed_client: httpx.AsyncClient | None) -> bool:
        """Recreate the underlying httpx.AsyncClient once per broken pool instance."""
        async with self._client_lock:
            if self._client is None:
                return False
            if failed_client is not None and self._client is not failed_client:
                return False
            old_client = self._client
            self._client = self._build_async_client()
        try:
            await old_client.aclose()
        except Exception:
            logger.debug("Ignoring error while closing stale httpx.AsyncClient", exc_info=True)
        return True

    @staticmethod
    def _format_transport_error(exc: BaseException) -> str:
        """Format transport exception and its underlying cause chain (never empty)."""
        parts: list[str] = []
        seen: set[int] = set()
        cur: BaseException | None = exc
        while cur is not None and id(cur) not in seen and len(parts) < 4:
            seen.add(id(cur))
            msg = str(cur).strip()
            name = type(cur).__name__
            parts.append(f"{name}({msg})" if msg else name)
            cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
        return " <- ".join(parts)

    def _require_client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("YhsRestClient must be used inside an async context manager.")
        return self._client

    def _update_quota_headers(self, response: httpx.Response) -> None:
        rl = response.headers.get("X-RateLimit-Remaining")
        qr = response.headers.get("X-Quota-Remaining")
        if rl is not None and rl.isdigit():
            self.last_ratelimit_remaining = int(rl)
        if qr is not None and qr.isdigit():
            self.last_quota_remaining = int(qr)

    async def _execute_once(
        self,
        method: str,
        path: str,
        *,
        api_key: str,
        params: dict[str, Any] | None = None,
        use_etag: bool = False,
    ) -> httpx.Response:
        client = self._require_client()
        clean_params = {
            k: str(v) for k, v in (params or {}).items() if v is not None
        }
        cache_key = (path, tuple(sorted(clean_params.items())))

        headers = {"Authorization": f"Bearer {api_key}"}
        if use_etag and cache_key in self._etags:
            headers["If-None-Match"] = self._etags[cache_key]

        is_flow_domain = path.startswith("/v1/flow/")

        async def _send() -> httpx.Response:
            await self._rate_limiter.acquire()
            async with self._semaphore:
                return await client.request(
                    method, path, params=clean_params or None, headers=headers
                )

        if is_flow_domain:
            async with self._flow_lock:
                response = await _send()
        else:
            response = await _send()

        self._update_quota_headers(response)
        if use_etag and response.status_code == 200:
            etag = response.headers.get("ETag")
            if etag:
                self._etags[cache_key] = etag
        return response

    async def request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        use_etag: bool = False,
        use_ws_key: bool = False,
        max_retries: int = 8,
    ) -> RestResult:
        """Perform a resilient JSON request with 304, 202, 429, and 503 backoff."""
        api_key = (
            self._config.ws_api_key if use_ws_key else self._config.rest_api_key
        )
        if not api_key:
            key_name = "YHS_WS_API_KEY" if use_ws_key else "YHS_REST_API_KEY"
            raise ValueError(f"{key_name} is not configured.")

        for attempt in range(1, max_retries + 1):
            client_used = self._client
            try:
                response = await self._execute_once(
                    method,
                    path,
                    api_key=api_key,
                    params=params,
                    use_etag=use_etag,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                wait_sec = min(2.0 * (2 ** (attempt - 1)), 30.0)
                exc_detail = self._format_transport_error(exc)
                logger.warning(
                    "REST transport error on %s %s (attempt %d/%d): %s; retrying in %.1fs",
                    method,
                    path,
                    attempt,
                    max_retries,
                    exc_detail,
                    wait_sec,
                )
                if attempt == max_retries:
                    if self._notifier is not None:
                        self._notifier.alert(
                            f"rest_transport:{path}",
                            "REST 上游网络/超时故障",
                            f"`{method} {path}` 重试 {max_retries} 次仍失败。\n报错原因：`{exc_detail}`",
                            level="error",
                            fields={
                                "接口": f"`{method} {path}`",
                                "剩余配额": str(self.last_quota_remaining),
                            },
                        )
                    raise
                if (
                    isinstance(exc, (httpx.ConnectError, httpx.RemoteProtocolError))
                    and attempt % 2 == 0
                ):
                    if await self._reset_client(client_used):
                        logger.warning(
                            "Reset httpx AsyncClient connection pool after %s on %s %s (attempt %d/%d)",
                            exc_detail,
                            method,
                            path,
                            attempt,
                            max_retries,
                        )
                await asyncio.sleep(wait_sec)
                continue

            status = response.status_code
            if status == 304:
                return RestResult(data=None, not_modified=True, status_code=304)

            if status == 200:
                payload = response.json()
                if (
                    self.last_ratelimit_remaining is not None
                    and self.last_ratelimit_remaining <= 5
                ):
                    logger.warning(
                        "Low rate-limit headroom (%s remaining); throttling 2s",
                        self.last_ratelimit_remaining,
                    )
                    await asyncio.sleep(2.0)
                if (
                    self._notifier is not None
                    and self.last_quota_remaining is not None
                    and not self.is_unlimited_quota()
                    and self._config.discord_quota_warn_threshold > 0
                    and self.last_quota_remaining <= self._config.discord_quota_warn_threshold
                ):
                    self._notifier.alert(
                        "rest_quota_low",
                        "Nightwatch 月度配额告急",
                        (
                            f"当前剩余月度配额为 **{self.last_quota_remaining}** units，"
                            f"已低于预警阈值 {self._config.discord_quota_warn_threshold}。"
                        ),
                        level="warning",
                        fields={"剩余配额": str(self.last_quota_remaining)},
                        cooldown_sec=21600.0,
                    )
                return RestResult(data=payload, not_modified=False, status_code=200)

            if status in (202, 429, 503) or status >= 500:
                wait_sec = self._compute_retry_wait(response, attempt)
                logger.info(
                    "REST %s %s returned %d (attempt %d/%d); waiting %.1fs",
                    method,
                    path,
                    status,
                    attempt,
                    max_retries,
                    wait_sec,
                )
                if attempt == max_retries:
                    if self._notifier is not None:
                        self._notifier.alert(
                            f"rest_http:{status}:{path}",
                            f"REST 上游返回 HTTP {status}（重试耗尽）",
                            f"`{method} {path}` 连续 {max_retries} 次返回 HTTP `{status}`：`{response.text[:250]}`",
                            level="error",
                            fields={
                                "接口": f"`{method} {path}`",
                                "HTTP 状态": str(status),
                                "剩余配额": str(self.last_quota_remaining),
                            },
                        )
                    response.raise_for_status()
                await asyncio.sleep(wait_sec)
                continue

            # Non-recoverable 4xx (e.g. 400, 401, 403, 404)
            body_preview = response.text[:300]
            if status == 400 and (
                "restart pagination" in body_preview.lower()
                or "cursor no longer matches" in body_preview.lower()
            ):
                logger.info(
                    "REST %s %s snapshot cursor rotated (HTTP 400); caller may restart pagination",
                    method,
                    path,
                )
            else:
                logger.error(
                    "REST %s %s failed with HTTP %d: %s",
                    method,
                    path,
                    status,
                    body_preview,
                )
                if status in (401, 403) and self._notifier is not None:
                    self._notifier.alert(
                        f"rest_auth:{status}",
                        f"REST API 鉴权/权限错误 (HTTP {status})",
                        f"`{method} {path}` 返回 HTTP `{status}`：`{body_preview}`",
                        level="error",
                        fields={"接口": f"`{method} {path}`", "HTTP 状态": str(status)},
                    )
            response.raise_for_status()

        raise RuntimeError(f"Exhausted retries for {method} {path}")

    @staticmethod
    def _compute_retry_wait(response: httpx.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(1.0, min(float(retry_after), 60.0))
            except ValueError:
                pass
        try:
            body = response.json()
            for container in (body, body.get("data"), body.get("error"), body.get("_meta")):
                if isinstance(container, dict) and "retry_after_seconds" in container:
                    val = float(container["retry_after_seconds"])
                    return max(1.0, min(val, 60.0))
        except Exception:
            pass
        return min(2.0 * (1.5 ** (attempt - 1)), 30.0)

    # ------------------------------------------------------------------
    # Verified Nightwatch v1 endpoints
    # ------------------------------------------------------------------

    async def fetch_stream_token(self) -> dict[str, Any]:
        """Exchange dedicated YHS_WS_API_KEY for a 10-min WebSocket stream token (0 units)."""
        res = await self.request_json("POST", "/v1/stream/token", use_ws_key=True)
        assert res.data is not None
        return res.data["data"]

    def seed_from_discover(self, discover_data: dict[str, Any]) -> None:
        """Seed quota limits and capability metadata from GET /v1/discover payload."""
        self._discover_loaded = True
        quota = discover_data.get("quota")
        if isinstance(quota, dict):
            monthly_limit = quota.get("monthly_limit")
            if isinstance(monthly_limit, int) and not isinstance(monthly_limit, bool):
                self.quota_monthly_limit = monthly_limit
            else:
                self.quota_monthly_limit = None

            monthly_remaining = quota.get("monthly_remaining")
            if isinstance(monthly_remaining, int) and not isinstance(
                monthly_remaining, bool
            ):
                self.last_quota_remaining = monthly_remaining
            elif monthly_remaining is None and self.quota_monthly_limit is None:
                self.last_quota_remaining = None
        else:
            self.quota_monthly_limit = None

        caps: dict[str, dict[str, Any]] = {}
        detail = discover_data.get("capabilities_detail")
        if isinstance(detail, list):
            for entry in detail:
                if isinstance(entry, dict):
                    cmd = entry.get("command")
                    if isinstance(cmd, str) and cmd:
                        caps[cmd] = dict(entry)
        else:
            simple = discover_data.get("capabilities")
            if isinstance(simple, list):
                for cmd in simple:
                    if isinstance(cmd, str) and cmd:
                        caps[cmd] = {"command": cmd, "available": True}
        self.discover_capabilities = caps

    def is_capability_available(self, command: str) -> bool:
        """Return True only if discover reported this command as available."""
        entry = self.discover_capabilities.get(command)
        return entry is not None and bool(entry.get("available"))

    def is_unlimited_quota(self) -> bool:
        """Return True only after discover confirms no finite monthly quota limit."""
        return self._discover_loaded and self.quota_monthly_limit is None

    def has_quota_headroom(self, min_reserve: int) -> bool:
        """Check whether remaining monthly quota stays at or above min_reserve."""
        if self.is_unlimited_quota():
            return True
        if self.last_quota_remaining is None:
            return True
        return self.last_quota_remaining >= min_reserve

    async def discover(self) -> dict[str, Any]:
        """Call GET /v1/discover (0 units) using REST key."""
        res = await self.request_json("GET", "/v1/discover")
        assert res.data is not None
        data = res.data["data"]
        self.seed_from_discover(data)
        return data

    async def get_dealer_gex_snapshot(self, ticker: str) -> RestResult:
        return await self.request_json(
            "GET",
            f"/v1/derived/dealer-gex/{ticker}/snapshot",
            use_etag=True,
        )

    async def get_dealer_heatmap_snapshot(self, ticker: str) -> RestResult:
        return await self.request_json(
            "GET",
            f"/v1/derived/heatmap/{ticker}/snapshot",
            use_etag=True,
        )

    async def get_dealer_gex_live(self, ticker: str) -> RestResult:
        """Fetch Pro+ live dealer GEX (5 units, 0 on 304)."""
        return await self.request_json(
            "GET",
            f"/v1/derived/dealer-gex/{ticker}/live",
            use_etag=True,
        )

    async def get_dealer_heatmap_live(
        self, ticker: str, *, metric: str = "gex"
    ) -> RestResult:
        """Fetch Pro+ live dealer heatmap for metric 'gex' or 'vex' (15 units, 0 on 304)."""
        if metric not in ("gex", "vex"):
            raise ValueError(f"Unsupported heatmap metric: {metric!r}")
        return await self.request_json(
            "GET",
            f"/v1/derived/heatmap/{ticker}/live",
            params={"metric": metric},
            use_etag=True,
        )

    async def get_dealer_gex_history_1m(
        self,
        ticker: str,
        session_date: str,
        *,
        min_quota_reserve: int | None = None,
    ) -> list[dict[str, Any]] | None:
        """Fetch all 1m dealer GEX history pages for a session_date.

        Returns list of minute rows ([] on 404 non-0DTE day), or None if aborted
        before a page because remaining quota dropped below min_quota_reserve.
        """
        all_rows: list[dict[str, Any]] = []
        cursor: str | None = None

        while True:
            if min_quota_reserve is not None and not self.has_quota_headroom(
                min_quota_reserve
            ):
                return None

            params: dict[str, Any] = {"session_date": session_date}
            if cursor:
                params["cursor"] = cursor

            try:
                res = await self.request_json(
                    "GET",
                    f"/v1/derived/dealer-gex/{ticker}/history-1m",
                    params=params,
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    return []
                raise

            assert res.data is not None
            data = res.data.get("data")
            if isinstance(data, list):
                all_rows.extend(data)
                cursor = self._extract_next_cursor(res.data, {})
            elif isinstance(data, dict):
                raw_rows = (
                    data.get("rows")
                    or data.get("items")
                    or data.get("minutes")
                    or []
                )
                if isinstance(raw_rows, list):
                    all_rows.extend(raw_rows)
                cursor = self._extract_next_cursor(res.data, data)
            else:
                cursor = self._extract_next_cursor(res.data, {})

            if not cursor:
                break

        return all_rows

    @staticmethod
    def _extract_next_cursor(
        payload: dict[str, Any], data: dict[str, Any]
    ) -> str | None:
        meta = payload.get("_meta")
        meta_cursor = meta.get("next_cursor") if isinstance(meta, dict) else None
        cursor = meta_cursor or payload.get("next_cursor") or data.get("next_cursor")
        return str(cursor) if cursor else None

    async def get_expiry_breakdown(self, ticker: str) -> dict[str, Any]:
        res = await self.request_json(
            "GET",
            f"/v1/options/expiry-breakdown/{ticker}",
        )
        assert res.data is not None
        return res.data["data"]

    @staticmethod
    def _is_stale_cursor_error(exc: httpx.HTTPStatusError) -> bool:
        if exc.response.status_code != 400:
            return False
        body = (exc.response.text or "").lower()
        return "restart pagination" in body or "cursor no longer matches" in body

    async def get_chain_greeks(
        self,
        ticker: str,
        expiration: str,
        *,
        model: str = "bs",
        order: int | str = 2,
        limit: int = 400,
        max_pages: int | None = None,
        max_restarts: int = 1,
    ) -> dict[str, Any]:
        """Fetch up to max_pages (or all pages if None) of /v1/options/chain-greeks/{ticker}.

        Each successful page costs 5 units. Automatically restarts from page 1 if Nightwatch
        rotates the live snapshot mid-pagination (HTTP 400 ``cursor no longer matches``) up to
        ``max_restarts`` times.
        """
        for restart in range(max_restarts + 1):
            all_contracts: list[dict[str, Any]] = []
            meta_snapshot: dict[str, Any] = {}
            cursor: str | None = None
            restarted = False
            pages_fetched = 0

            while max_pages is None or pages_fetched < max_pages:
                params: dict[str, Any] = {
                    "expiration": expiration,
                    "model": model,
                    "order": order,
                    "limit": limit,
                }
                if cursor:
                    params["cursor"] = cursor

                try:
                    res = await self.request_json(
                        "GET",
                        f"/v1/options/chain-greeks/{ticker}",
                        params=params,
                    )
                except httpx.HTTPStatusError as exc:
                    if (
                        cursor
                        and self._is_stale_cursor_error(exc)
                        and restart < max_restarts
                    ):
                        logger.info(
                            "chain-greeks %s exp=%s cursor rotated mid-pagination; restarting from page 1 (%d/%d)",
                            ticker,
                            expiration,
                            restart + 1,
                            max_restarts,
                        )
                        restarted = True
                        break
                    raise

                assert res.data is not None
                data = res.data.get("data", {})
                if not meta_snapshot:
                    meta_snapshot = {
                        k: v for k, v in data.items() if k != "contracts"
                    }
                contracts = data.get("contracts") or []
                all_contracts.extend(contracts)
                pages_fetched += 1

                cursor = self._extract_next_cursor(res.data, data)
                if not cursor or (max_pages is not None and pages_fetched >= max_pages):
                    meta_snapshot["contracts"] = all_contracts
                    meta_snapshot["returned_contracts"] = len(all_contracts)
                    return meta_snapshot

            if not restarted:
                break

        raise RuntimeError(
            f"Exhausted pagination restarts for chain-greeks {ticker} {expiration}"
        )

    async def get_chain_snapshot(
        self,
        ticker: str,
        expiration: str,
        *,
        limit: int = 200,
        max_pages: int = 1,
    ) -> dict[str, Any]:
        """Fetch up to max_pages of /v1/options/chain-snapshot/{ticker} (ATM-first with OI)."""
        all_contracts: list[dict[str, Any]] = []
        meta_snapshot: dict[str, Any] = {}
        cursor: str | None = None
        page = 0

        while page < max_pages:
            params: dict[str, Any] = {
                "expiration": expiration,
                "limit": limit,
            }
            if cursor:
                params["cursor"] = cursor

            res = await self.request_json(
                "GET",
                f"/v1/options/chain-snapshot/{ticker}",
                params=params,
            )
            assert res.data is not None
            data = res.data.get("data", {})
            if not meta_snapshot:
                meta_snapshot = {
                    k: v for k, v in data.items() if k != "contracts"
                }
            contracts = data.get("contracts") or []
            all_contracts.extend(contracts)
            page += 1

            cursor = self._extract_next_cursor(res.data, data)
            if not cursor:
                break

        meta_snapshot["contracts"] = all_contracts
        meta_snapshot["returned_contracts"] = len(all_contracts)
        return meta_snapshot

    async def get_stock_bars(
        self,
        ticker: str,
        from_date: str,
        to_date: str,
        *,
        interval: str = "1m",
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        """Fetch all pages of /v1/stocks/bars/{ticker} (supports stocks, ETFs, SPX, VIX)."""
        all_bars: list[dict[str, Any]] = []
        cursor: str | None = None

        while True:
            params: dict[str, Any] = {
                "interval": interval,
                "from": from_date,
                "to": to_date,
                "limit": limit,
            }
            if cursor:
                params["cursor"] = cursor

            res = await self.request_json(
                "GET",
                f"/v1/stocks/bars/{ticker}",
                params=params,
            )
            assert res.data is not None
            data = res.data.get("data", {})
            bars = data.get("bars") or []
            all_bars.extend(bars)

            cursor = self._extract_next_cursor(res.data, data)
            if not cursor:
                break

        return all_bars

    async def get_darkpool_levels(self, ticker: str) -> dict[str, Any]:
        """Fetch dark pool volume-price levels for a ticker."""
        res = await self.request_json(
            "GET", f"/v1/darkpool/volume-price-levels/{ticker}"
        )
        assert res.data is not None
        return res.data.get("data", {})

    async def get_volatility_stats(self, ticker: str) -> dict[str, Any]:
        res = await self.request_json("GET", f"/v1/volatility/stats/{ticker}")
        assert res.data is not None
        return res.data["data"]

    async def get_volatility_term_structure(self, ticker: str) -> dict[str, Any]:
        res = await self.request_json(
            "GET", f"/v1/volatility/term-structure/{ticker}"
        )
        assert res.data is not None
        return res.data["data"]

    @staticmethod
    def _parse_flow_utc(raw: Any) -> datetime | None:
        if not isinstance(raw, str) or not raw.strip():
            return None
        text = raw.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    async def get_flow_trades_window(
        self,
        session_date: str,
        tickers: tuple[str, ...],
        start_utc: datetime,
        end_utc: datetime,
        *,
        max_pages: int = 8,
    ) -> list[dict[str, Any]]:
        """Paginate /v1/flow/trades descending by occurredAt and filter [start_utc, end_utc]."""
        norm_start = (
            start_utc.replace(tzinfo=timezone.utc)
            if start_utc.tzinfo is None
            else start_utc.astimezone(timezone.utc)
        )
        norm_end = (
            end_utc.replace(tzinfo=timezone.utc)
            if end_utc.tzinfo is None
            else end_utc.astimezone(timezone.utc)
        )
        clean_tickers = ",".join(t.strip().upper() for t in tickers if t.strip())
        matched: list[tuple[datetime, int, dict[str, Any]]] = []
        cursor: str | None = None
        pages_fetched = 0
        seq_idx = 0

        while pages_fetched < max(1, max_pages):
            params: dict[str, Any] = {
                "session_date": session_date,
                "kind": "all",
                "sort_by": "occurredAt",
                "direction": "desc",
                "limit": 25,
            }
            if clean_tickers:
                params["tickers"] = clean_tickers
            if cursor:
                params["cursor"] = cursor

            res = await self.request_json("GET", "/v1/flow/trades", params=params)
            if not res.data:
                break

            raw_data = res.data.get("data")
            rows: list[dict[str, Any]] = []
            if isinstance(raw_data, list):
                rows = [r for r in raw_data if isinstance(r, dict)]
            elif isinstance(raw_data, dict):
                for key in ("trades", "rows", "items", "orders"):
                    cand = raw_data.get(key)
                    if isinstance(cand, list):
                        rows = [r for r in cand if isinstance(r, dict)]
                        break

            pages_fetched += 1
            if not rows:
                break

            reached_before_start = False
            for row in rows:
                ts = self._parse_flow_utc(
                    row.get("occurred_at")
                    or row.get("bucket_end_at")
                    or row.get("bucket_start_at")
                )
                if ts is None:
                    continue
                if ts < norm_start:
                    reached_before_start = True
                elif ts <= norm_end:
                    matched.append((ts, seq_idx, row))
                    seq_idx += 1

            next_cursor = self._extract_next_cursor(
                res.data, raw_data if isinstance(raw_data, dict) else {}
            )
            if reached_before_start or not next_cursor:
                break
            cursor = next_cursor

        matched.sort(key=lambda item: (item[0], -item[1]))
        return [item[2] for item in matched]

    async def get_risk_free_rates(
        self, from_date: str, to_date: str, *, symbol: str = "SOFR"
    ) -> dict[str, Any]:
        res = await self.request_json(
            "GET",
            "/v1/macro/risk-free-rates",
            params={"symbol": symbol, "from": from_date, "to": to_date},
        )
        assert res.data is not None
        return res.data.get("data", {})

    async def get_dividends(self, ticker: str) -> dict[str, Any]:
        res = await self.request_json("GET", f"/v1/stocks/dividends/{ticker}")
        assert res.data is not None
        return res.data.get("data", {})

    async def get_stock_earnings(self, ticker: str) -> dict[str, Any]:
        res = await self.request_json(
            "GET", f"/v1/fundamentals/stock-earnings/{ticker}"
        )
        assert res.data is not None
        return res.data.get("data", {})

    async def get_economic_calendar(self) -> dict[str, Any]:
        res = await self.request_json("GET", "/v1/market/economic-calendar")
        assert res.data is not None
        return res.data.get("data", {})
