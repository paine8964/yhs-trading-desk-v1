from pathlib import Path
from unittest.mock import AsyncMock
import httpx
import pytest
from collector.config import load_config
from collector.yhs_rest import RestResult, YhsRestClient


def test_config_pro_plus_defaults_and_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for k in (
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED",
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS",
    ):
        monkeypatch.delenv(k, raising=False)

    env_default = tmp_path / "default.env"
    env_default.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    cfg = load_config(env_default)
    assert cfg.pro_plus_mode == "auto"
    assert cfg.pro_plus_tickers == ("SPX", "TSLA")
    assert cfg.pro_plus_gex_live_interval_sec == 60
    assert cfg.pro_plus_heatmap_gex_interval_sec == 300
    assert cfg.pro_plus_heatmap_vex_interval_sec == 600
    assert cfg.pro_plus_min_quota_reserve == 15000
    assert cfg.pro_plus_eod_history_1m_enabled is True
    assert cfg.pro_plus_eod_history_1m_tickers == ("SPX", "TSLA")

    env_custom = tmp_path / "custom.env"
    env_custom.write_text(
        "YHS_REST_API_KEY=sk_live_r\n"
        "PRO_PLUS_MODE=invalid_val\n"
        "PRO_PLUS_TICKERS=spx, nvda, spx\n"
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC=30\n"
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=180\n"
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC=900\n"
        "PRO_PLUS_MIN_QUOTA_RESERVE=20000\n"
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED=false\n"
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS=SPX\n",
        encoding="utf-8",
    )
    cfg2 = load_config(env_custom)
    assert cfg2.pro_plus_mode == "auto"
    assert cfg2.pro_plus_tickers == ("SPX", "NVDA")
    assert cfg2.pro_plus_gex_live_interval_sec == 30
    assert cfg2.pro_plus_heatmap_gex_interval_sec == 180
    assert cfg2.pro_plus_heatmap_vex_interval_sec == 900
    assert cfg2.pro_plus_min_quota_reserve == 20000
    assert cfg2.pro_plus_eod_history_1m_enabled is False
    assert cfg2.pro_plus_eod_history_1m_tickers == ("SPX",)


def test_config_pro_plus_bounds_and_valid_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = (
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED",
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS",
    )
    for k in keys:
        monkeypatch.delenv(k, raising=False)

    env_bounds = tmp_path / "bounds.env"
    env_bounds.write_text(
        "YHS_REST_API_KEY=sk_live_r\n"
        "PRO_PLUS_MODE=TRUE\n"
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC=2\n"
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC=15\n"
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC=0\n"
        "PRO_PLUS_MIN_QUOTA_RESERVE=-500\n",
        encoding="utf-8",
    )
    cfg = load_config(env_bounds)
    assert cfg.pro_plus_mode == "true"
    assert cfg.pro_plus_gex_live_interval_sec == 10
    assert cfg.pro_plus_heatmap_gex_interval_sec == 60
    assert cfg.pro_plus_heatmap_vex_interval_sec == 60
    assert cfg.pro_plus_min_quota_reserve == 0

    for k in keys:
        monkeypatch.delenv(k, raising=False)
    env_false = tmp_path / "false.env"
    env_false.write_text(
        "YHS_REST_API_KEY=sk_live_r\n"
        "PRO_PLUS_MODE=false\n",
        encoding="utf-8",
    )
    cfg_false = load_config(env_false)
    assert cfg_false.pro_plus_mode == "false"



def _make_rest_client(tmp_path: Path) -> YhsRestClient:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    return YhsRestClient(load_config(env_file))


def test_rest_discover_seeding_and_quota_headroom_sentinel(tmp_path: Path) -> None:
    client = _make_rest_client(tmp_path)

    # Pre-discover: quota_monthly_limit is None, must NOT be treated as unlimited
    assert client._discover_loaded is False
    assert client.quota_monthly_limit is None
    assert client.has_quota_headroom(15000) is True
    client.last_quota_remaining = 5000
    assert client.is_unlimited_quota() is False
    assert client.has_quota_headroom(15000) is False

    # Seed finite Pro quota + capabilities_detail
    client.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": 90000},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": False},
            ],
        }
    )
    assert client._discover_loaded is True
    assert client.quota_monthly_limit == 100000
    assert client.last_quota_remaining == 90000
    assert client.is_unlimited_quota() is False
    assert client.has_quota_headroom(15000) is True
    client.last_quota_remaining = 14999
    assert client.has_quota_headroom(15000) is False
    assert client.is_capability_available("derived.dealer_gex_live") is True
    assert client.is_capability_available("derived.dealer_heatmap_live") is False
    assert client.is_capability_available("derived.missing_cmd") is False

    # Seed unlimited Pro+ quota (monthly_limit=None after discover) + capabilities fallback
    client.seed_from_discover(
        {
            "quota": {"monthly_limit": None, "monthly_remaining": None},
            "capabilities": ["derived.dealer_gex_live"],
        }
    )
    assert client.is_unlimited_quota() is True
    client.last_quota_remaining = 0
    assert client.has_quota_headroom(15000) is True
    assert client.is_capability_available("derived.dealer_gex_live") is True


@pytest.mark.asyncio
async def test_rest_discover_calls_seed_from_discover(tmp_path: Path) -> None:
    client = _make_rest_client(tmp_path)
    client.request_json = AsyncMock(
        return_value=RestResult(
            data={
                "data": {
                    "quota": {"monthly_limit": 100000, "monthly_remaining": 88000},
                    "capabilities_detail": [
                        {"command": "derived.dealer_gex_history_1m", "available": True}
                    ],
                }
            }
        )
    )
    data = await client.discover()
    assert data["quota"]["monthly_remaining"] == 88000
    assert client._discover_loaded is True
    assert client.quota_monthly_limit == 100000
    assert client.last_quota_remaining == 88000
    assert client.is_capability_available("derived.dealer_gex_history_1m") is True


@pytest.mark.asyncio
async def test_rest_pro_plus_live_endpoints_and_distinct_etag_keys(
    tmp_path: Path,
) -> None:
    client = _make_rest_client(tmp_path)
    client.request_json = AsyncMock(
        return_value=RestResult(data={"data": {"ticker": "SPX"}})
    )

    await client.get_dealer_gex_live("SPX")
    assert client.request_json.call_args.args == (
        "GET",
        "/v1/derived/dealer-gex/SPX/live",
    )
    assert client.request_json.call_args.kwargs == {"use_etag": True}

    await client.get_dealer_heatmap_live("SPX", metric="gex")
    assert client.request_json.call_args.args == (
        "GET",
        "/v1/derived/heatmap/SPX/live",
    )
    assert client.request_json.call_args.kwargs == {
        "params": {"metric": "gex"},
        "use_etag": True,
    }

    await client.get_dealer_heatmap_live("SPX", metric="vex")
    assert client.request_json.call_args.args == (
        "GET",
        "/v1/derived/heatmap/SPX/live",
    )
    assert client.request_json.call_args.kwargs == {
        "params": {"metric": "vex"},
        "use_etag": True,
    }

    with pytest.raises(ValueError):
        await client.get_dealer_heatmap_live("SPX", metric="invalid")

    # Verify _etags stores separate keys for metric=gex and metric=vex via _client.request
    env_file = tmp_path / "etag.env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    async with YhsRestClient(load_config(env_file)) as etag_client:
        req_mock = AsyncMock(
            side_effect=[
                httpx.Response(
                    200,
                    json={"data": {"metric": "gex"}},
                    headers={"ETag": '"etag-gex"'},
                ),
                httpx.Response(
                    200,
                    json={"data": {"metric": "vex"}},
                    headers={"ETag": '"etag-vex"'},
                ),
                httpx.Response(304, headers={}),
                httpx.Response(304, headers={}),
            ]
        )
        assert etag_client._client is not None
        etag_client._client.request = req_mock  # type: ignore[method-assign]

        r1 = await etag_client.get_dealer_heatmap_live("SPX", metric="gex")
        r2 = await etag_client.get_dealer_heatmap_live("SPX", metric="vex")
        r3 = await etag_client.get_dealer_heatmap_live("SPX", metric="gex")
        r4 = await etag_client.get_dealer_heatmap_live("SPX", metric="vex")

        assert r1.not_modified is False
        assert r2.not_modified is False
        assert r3.not_modified is True
        assert r4.not_modified is True
        assert len(etag_client._etags) == 2
        assert req_mock.call_args_list[2].kwargs["headers"]["If-None-Match"] == '"etag-gex"'
        assert req_mock.call_args_list[3].kwargs["headers"]["If-None-Match"] == '"etag-vex"'


@pytest.mark.asyncio
async def test_rest_dealer_gex_history_1m_pagination_and_quota_abort(
    tmp_path: Path,
) -> None:
    client = _make_rest_client(tmp_path)
    client.request_json = AsyncMock(
        side_effect=[
            RestResult(
                data={
                    "data": {"rows": [{"minute_at": "2026-12-08T14:30:00Z"}]},
                    "_meta": {"next_cursor": "c2"},
                }
            ),
            RestResult(
                data={
                    "data": {"items": [{"minute_at": "2026-12-08T14:31:00Z"}]},
                    "_meta": {"next_cursor": None},
                }
            ),
        ]
    )
    rows = await client.get_dealer_gex_history_1m("SPX", "2026-12-08")
    assert rows == [
        {"minute_at": "2026-12-08T14:30:00Z"},
        {"minute_at": "2026-12-08T14:31:00Z"},
    ]
    assert client.request_json.call_args_list[0].kwargs["params"] == {
        "session_date": "2026-12-08"
    }
    assert client.request_json.call_args_list[1].kwargs["params"] == {
        "session_date": "2026-12-08",
        "cursor": "c2",
    }

    # Mid-pagination quota abort: drops from 15005 -> 14995 after page 1
    client.seed_from_discover(
        {"quota": {"monthly_limit": 100000, "monthly_remaining": 15005}}
    )

    async def _page_side_effect(*args: object, **kwargs: object) -> RestResult:
        client.last_quota_remaining = 14995
        return RestResult(
            data={
                "data": {"minutes": [{"minute_at": "2026-12-08T14:30:00Z"}]},
                "_meta": {"next_cursor": "c2"},
            }
        )

    client.request_json = AsyncMock(side_effect=_page_side_effect)
    aborted = await client.get_dealer_gex_history_1m(
        "SPX", "2026-12-08", min_quota_reserve=15000
    )
    assert aborted is None
    assert client.request_json.await_count == 1

    # 404 returns [] (non-0DTE day), 402/403 propagate HTTPStatusError
    req = httpx.Request("GET", "https://api.yehangshe.com/v1/derived/dealer-gex/TSLA/history-1m")
    client.request_json = AsyncMock(
        side_effect=httpx.HTTPStatusError(
            "not found", request=req, response=httpx.Response(404, request=req)
        )
    )
    assert await client.get_dealer_gex_history_1m("TSLA", "2026-12-08") == []

    for code in (402, 403):
        client.request_json = AsyncMock(
            side_effect=httpx.HTTPStatusError(
                f"http {code}", request=req, response=httpx.Response(code, request=req)
            )
        )
        with pytest.raises(httpx.HTTPStatusError):
            await client.get_dealer_gex_history_1m("TSLA", "2026-12-08")
