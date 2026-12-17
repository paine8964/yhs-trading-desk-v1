"""Tests for YhsRestClient transport error diagnostics and connection-pool reset."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from collector.config import load_config
from collector.yhs_rest import YhsRestClient


def _make_client(tmp_path: Path) -> YhsRestClient:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    return YhsRestClient(load_config(env_file))


def test_format_transport_error_preserves_empty_connect_error_cause() -> None:
    root = OSError()
    outer = httpx.ConnectError("")
    outer.__cause__ = root

    formatted = YhsRestClient._format_transport_error(outer)
    assert formatted == "ConnectError <- OSError"


def test_format_transport_error_includes_messages() -> None:
    root = ConnectionResetError("connection reset by peer")
    outer = httpx.ConnectError("")
    outer.__cause__ = root

    formatted = YhsRestClient._format_transport_error(outer)
    assert "ConnectError" in formatted
    assert "ConnectionResetError(connection reset by peer)" in formatted


@pytest.mark.asyncio
async def test_request_json_logs_cause_and_resets_pool_on_repeated_connect_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    rest = _make_client(tmp_path)

    created_clients: list[AsyncMock] = []

    def _fake_build() -> AsyncMock:
        mock_http = AsyncMock(spec=httpx.AsyncClient)
        mock_http.aclose = AsyncMock()
        created_clients.append(mock_http)
        return mock_http

    monkeypatch.setattr(rest, "_build_async_client", _fake_build)

    call_count = 0

    async def _fake_execute_once(
        method: str,
        path: str,
        *,
        api_key: str,
        params=None,
        use_etag: bool = False,
    ) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        if call_count <= 2:
            exc = httpx.ConnectError("")
            exc.__cause__ = ConnectionResetError("proxy reset")
            raise exc
        return httpx.Response(
            200,
            json={"data": {"ok": True}},
            request=httpx.Request(method, f"https://api.yehangshe.com{path}"),
        )

    monkeypatch.setattr(rest, "_execute_once", _fake_execute_once)

    with caplog.at_level(logging.WARNING, logger="collector.yhs_rest"):
        async with rest:
            res = await rest.request_json("GET", "/v1/options/chain-snapshot/SPX", max_retries=4)

    assert res.data == {"data": {"ok": True}}
    assert call_count == 3
    # Pool was created once on __aenter__ and recreated once on attempt 2
    assert len(created_clients) == 2
    created_clients[0].aclose.assert_awaited_once()
    created_clients[1].aclose.assert_awaited_once()  # closed on __aexit__

    warning_text = "\n".join(rec.getMessage() for rec in caplog.records)
    assert "ConnectError <- ConnectionResetError(proxy reset)" in warning_text
    assert "Reset httpx AsyncClient connection pool" in warning_text


@pytest.mark.asyncio
async def test_reset_client_deduplicates_concurrent_callers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rest = _make_client(tmp_path)
    created_clients: list[AsyncMock] = []

    def _fake_build() -> AsyncMock:
        mock_http = AsyncMock(spec=httpx.AsyncClient)
        mock_http.aclose = AsyncMock()
        created_clients.append(mock_http)
        return mock_http

    monkeypatch.setattr(rest, "_build_async_client", _fake_build)

    async with rest:
        initial = rest._client
        r1, r2 = await asyncio.gather(
            rest._reset_client(initial),
            rest._reset_client(initial),
        )
        assert sorted([r1, r2]) == [False, True]
        assert len(created_clients) == 2
        assert rest._client is created_clients[1]
