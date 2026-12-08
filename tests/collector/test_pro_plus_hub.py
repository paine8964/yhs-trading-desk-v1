from pathlib import Path
from unittest.mock import AsyncMock
import httpx
import pytest
from collector.config import CollectorConfig, load_config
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


def _make_pro_plus_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str = "auto",
    tickers: str = "SPX,TSLA",
    min_quota_reserve: int = 15000,
) -> CollectorConfig:
    for k in (
        "DATA_DIR",
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
    ):
        monkeypatch.delenv(k, raising=False)

    tmp_path.mkdir(parents=True, exist_ok=True)
    data_dir = tmp_path / "data_lake"
    env_file = tmp_path / f"pro_plus_{mode}.env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={data_dir}\n"
        f"PRO_PLUS_MODE={mode}\n"
        f"PRO_PLUS_TICKERS={tickers}\n"
        f"PRO_PLUS_MIN_QUOTA_RESERVE={min_quota_reserve}\n",
        encoding="utf-8",
    )
    return load_config(env_file)


class _DummyRelay:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict, str]] = []

    def publish(self, channel: str, data: dict, *, ticker: str = "") -> None:
        self.published.append((channel, data, ticker))


def _seed_all_pro_plus_available(
    rest: YhsRestClient, *, remaining: int = 90000
) -> None:
    rest.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": remaining},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": True},
            ],
        }
    )


@pytest.mark.asyncio
async def test_pro_plus_poller_smart_0dte_gate_skips_tsla_tue_thu_and_polls_mwf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="auto")
    rest = YhsRestClient(cfg)
    _seed_all_pro_plus_available(rest)
    relay = _DummyRelay()

    current_day = {"date": "2026-12-08"}  # Tuesday (TSLA has no 0DTE)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: current_day["date"])

    heatmap_calls: list[tuple[str, str]] = []
    gex_live_calls: list[str] = []

    async def _mock_heatmap(ticker: str, *, metric: str = "gex") -> RestResult:
        heatmap_calls.append((ticker, metric))
        if current_day["date"] == "2026-12-08":
            exps = (
                ["2026-12-08", "2026-12-09"]
                if ticker == "SPX"
                else ["2026-12-09", "2026-12-11"]
            )
        else:
            exps = (
                ["2026-12-09", "2026-12-10"]
                if ticker == "SPX"
                else ["2026-12-09", "2026-12-11"]
            )
        return RestResult(
            data={"data": {"ticker": ticker, "expirations": exps, "spot_usd": 6000.0}}
        )

    async def _mock_gex_live(ticker: str) -> RestResult:
        gex_live_calls.append(ticker)
        return RestResult(data={"data": {"ticker": ticker, "net_gex_usd": 12345.0}})

    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_heatmap)  # type: ignore[method-assign]
    rest.get_dealer_gex_live = AsyncMock(side_effect=_mock_gex_live)  # type: ignore[method-assign]

    poller = ProPlusPoller(cfg, rest, relay=relay)  # type: ignore[arg-type]
    try:
        # Before first probe: eligibility unknown (None)
        assert poller.get_status()["today_0dte_eligible"] == {
            "SPX": None,
            "TSLA": None,
        }

        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["today_0dte_eligible"] == {
            "SPX": True,
            "TSLA": False,
        }
        assert poller.get_session_expirations("2026-12-08") == {
            "SPX": {"2026-12-08", "2026-12-09"},
            "TSLA": {"2026-12-09", "2026-12-11"},
        }
        assert poller.get_session_expirations("2026-12-07") == {}

        await poller.poll_gex_live_once()
        assert gex_live_calls == ["SPX"]

        raw_tue = cfg.data_dir / "raw" / "2026-12-08"
        hm_file = raw_tue / "rest_dealer_heatmap_live_gex.jsonl"
        gex_file = raw_tue / "rest_dealer_gex_live.jsonl"
        assert hm_file.exists()
        assert gex_file.exists()
        assert not (raw_tue / "rest_dealer_gex.jsonl").exists()
        assert not (raw_tue / "rest_dealer_heatmap.jsonl").exists()

        hm_records = [json.loads(line) for line in hm_file.read_text(encoding="utf-8").splitlines()]
        gex_records = [json.loads(line) for line in gex_file.read_text(encoding="utf-8").splitlines()]
        assert len(hm_records) == 2
        assert all(r["metric"] == "gex" and "_polled_at" in r for r in hm_records)
        assert len(gex_records) == 1
        assert gex_records[0]["ticker"] == "SPX"
        assert gex_records[0]["metric"] == "gex"
        assert "_polled_at" in gex_records[0]

        published_channels = {ch for ch, _, _ in relay.published}
        assert published_channels == {"dealer_heatmap_live_gex", "dealer_gex_live"}

        # 304 Not Modified must skip JSONL append and Relay publish
        prior_pub_count = len(relay.published)
        rest.get_dealer_gex_live = AsyncMock(  # type: ignore[method-assign]
            return_value=RestResult(data=None, not_modified=True, status_code=304)
        )
        await poller.poll_gex_live_once()
        assert len(gex_file.read_text(encoding="utf-8").splitlines()) == 1
        assert len(relay.published) == prior_pub_count

        # ET rollover to Wednesday 2026-12-09: caches reset, TSLA becomes 0DTE eligible
        current_day["date"] = "2026-12-09"
        assert poller.is_0dte_eligible_today("TSLA", "2026-12-09") is None
        gex_live_calls.clear()
        rest.get_dealer_gex_live = AsyncMock(side_effect=_mock_gex_live)  # type: ignore[method-assign]

        await poller.poll_heatmap_live_once("gex")
        assert poller.get_status()["today_0dte_eligible"] == {
            "SPX": True,
            "TSLA": True,
        }
        await poller.poll_gex_live_once()
        assert gex_live_calls == ["SPX", "TSLA"]
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_pro_plus_poller_404_daily_skip_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="true")
    rest = YhsRestClient(cfg)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")

    gex_calls: list[str] = []

    async def _mock_gex_live(ticker: str) -> RestResult:
        gex_calls.append(ticker)
        if ticker == "TSLA":
            req = httpx.Request(
                "GET", "https://api.yehangshe.com/v1/derived/dealer-gex/TSLA/live"
            )
            raise httpx.HTTPStatusError(
                "not found", request=req, response=httpx.Response(404, request=req)
            )
        return RestResult(data={"data": {"ticker": ticker, "net_gex_usd": 100.0}})

    rest.get_dealer_gex_live = AsyncMock(side_effect=_mock_gex_live)  # type: ignore[method-assign]
    # Simulate expiry breakdown unavailable / empty so single 404 probe is exercised
    rest.get_expiry_breakdown = AsyncMock(return_value={})  # type: ignore[method-assign]

    poller = ProPlusPoller(cfg, rest)
    try:
        await poller.poll_gex_live_once()
        assert gex_calls == ["SPX", "TSLA"]
        assert poller.is_0dte_eligible_today("TSLA", "2026-12-08") is False
        assert poller.get_status()["today_0dte_eligible"]["TSLA"] is False

        # Subsequent cycles on the same session_date make 0 further requests for TSLA
        gex_calls.clear()
        await poller.poll_gex_live_once()
        await poller.poll_gex_live_once()
        assert gex_calls == ["SPX", "SPX"]
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_pro_plus_poller_quota_breaker_pauses_and_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(
        tmp_path, monkeypatch, mode="auto", min_quota_reserve=15000
    )
    rest = YhsRestClient(cfg)
    _seed_all_pro_plus_available(rest, remaining=14000)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")

    rest.get_dealer_gex_live = AsyncMock(  # type: ignore[method-assign]
        return_value=RestResult(data={"data": {"net_gex_usd": 1.0}})
    )
    rest.get_dealer_heatmap_live = AsyncMock(  # type: ignore[method-assign]
        return_value=RestResult(
            data={"data": {"expirations": ["2026-12-08"]}}
        )
    )

    poller = ProPlusPoller(cfg, rest)
    try:
        await poller.poll_gex_live_once()
        await poller.poll_heatmap_live_once("gex")
        assert rest.get_dealer_gex_live.await_count == 0
        assert rest.get_dealer_heatmap_live.await_count == 0
        channels = poller.get_status()["channels"]
        assert channels["dealer_gex_live"] == "paused_quota"
        assert channels["dealer_heatmap_live_gex"] == "paused_quota"

        # Quota recovers -> next cycle resumes and returns status to "active"
        rest.last_quota_remaining = 50000
        await poller.poll_heatmap_live_once("gex")
        await poller.poll_gex_live_once()
        assert rest.get_dealer_heatmap_live.await_count == 2
        assert rest.get_dealer_gex_live.await_count == 2
        channels_after = poller.get_status()["channels"]
        assert channels_after["dealer_gex_live"] == "active"
        assert channels_after["dealer_heatmap_live_gex"] == "active"
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_pro_plus_poller_403_isolates_vex_without_stopping_gex(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="auto")
    rest = YhsRestClient(cfg)
    _seed_all_pro_plus_available(rest)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")

    vex_calls: list[str] = []
    gex_hm_calls: list[str] = []

    async def _mock_heatmap(ticker: str, *, metric: str = "gex") -> RestResult:
        if metric == "vex":
            vex_calls.append(ticker)
            req = httpx.Request(
                "GET",
                f"https://api.yehangshe.com/v1/derived/heatmap/{ticker}/live?metric=vex",
            )
            raise httpx.HTTPStatusError(
                "forbidden", request=req, response=httpx.Response(403, request=req)
            )
        gex_hm_calls.append(ticker)
        return RestResult(
            data={"data": {"ticker": ticker, "expirations": ["2026-12-08"]}}
        )

    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_heatmap)  # type: ignore[method-assign]
    rest.get_dealer_gex_live = AsyncMock(  # type: ignore[method-assign]
        return_value=RestResult(data={"data": {"net_gex_usd": 42.0}})
    )

    poller = ProPlusPoller(cfg, rest)
    try:
        await poller.poll_heatmap_live_once("vex")
        assert vex_calls == ["SPX"]
        status = poller.get_status()["channels"]
        assert status["dealer_heatmap_live_vex"] == "tier_unavailable"
        assert status["dealer_heatmap_live_gex"] == "active"
        assert status["dealer_gex_live"] == "active"

        # Subsequent vex cycles skip with 0 calls
        vex_calls.clear()
        await poller.poll_heatmap_live_once("vex")
        assert vex_calls == []

        # Sibling gex channels continue operating unaffected
        await poller.poll_heatmap_live_once("gex")
        await poller.poll_gex_live_once()
        assert gex_hm_calls == ["SPX", "TSLA"]
        assert rest.get_dealer_gex_live.await_count == 2
        assert poller.get_status()["channels"]["dealer_heatmap_live_gex"] == "active"
        assert poller.get_status()["channels"]["dealer_gex_live"] == "active"
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_pro_plus_poller_mode_auto_true_false_gating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    from collector.pro_plus_poller import ProPlusPoller

    # PRO_PLUS_MODE=false => all 3 channels disabled, run() exits cleanly with 0 tasks
    cfg_false = _make_pro_plus_config(tmp_path / "f", monkeypatch, mode="false")
    rest_false = YhsRestClient(cfg_false)
    _seed_all_pro_plus_available(rest_false)
    poller_false = ProPlusPoller(cfg_false, rest_false)
    assert poller_false.get_status()["channels"] == {
        "dealer_gex_live": "disabled",
        "dealer_heatmap_live_gex": "disabled",
        "dealer_heatmap_live_vex": "disabled",
    }
    stop_event = asyncio.Event()
    # Must return cleanly without waiting on stop_event
    await asyncio.wait_for(poller_false.run(stop_event), timeout=2.0)

    # PRO_PLUS_MODE=auto with only derived.dealer_gex_live available
    cfg_auto = _make_pro_plus_config(tmp_path / "a", monkeypatch, mode="auto")
    rest_auto = YhsRestClient(cfg_auto)
    rest_auto.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": 90000},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": False},
            ],
        }
    )
    poller_auto = ProPlusPoller(cfg_auto, rest_auto)
    try:
        assert poller_auto.get_status()["channels"] == {
            "dealer_gex_live": "active",
            "dealer_heatmap_live_gex": "tier_unavailable",
            "dealer_heatmap_live_vex": "tier_unavailable",
        }
    finally:
        poller_auto.close()

    # PRO_PLUS_MODE=true with empty discover => all 3 channels active
    cfg_true = _make_pro_plus_config(tmp_path / "t", monkeypatch, mode="true")
    rest_true = YhsRestClient(cfg_true)
    poller_true = ProPlusPoller(cfg_true, rest_true)
    try:
        assert poller_true.get_status()["channels"] == {
            "dealer_gex_live": "active",
            "dealer_heatmap_live_gex": "active",
            "dealer_heatmap_live_vex": "active",
        }
    finally:
        poller_true.close()


@pytest.mark.asyncio
async def test_pro_plus_poller_run_initial_probe_ordering_and_403_loop_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="auto")
    rest = YhsRestClient(cfg)
    _seed_all_pro_plus_available(rest)

    monkeypatch.setattr(poller_mod, "is_rth_et", lambda: True)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")

    gex_live_calls: list[str] = []
    stop_event = asyncio.Event()

    async def _mock_heatmap(ticker: str, *, metric: str = "gex") -> RestResult:
        if metric == "vex":
            req = httpx.Request(
                "GET",
                f"https://api.yehangshe.com/v1/derived/heatmap/{ticker}/live?metric=vex",
            )
            raise httpx.HTTPStatusError(
                "forbidden", request=req, response=httpx.Response(403, request=req)
            )
        # Small delay so gex-live task reaches _wait_for_initial_probe first
        await asyncio.sleep(0.02)
        exps = (
            ["2026-12-08", "2026-12-09"]
            if ticker == "SPX"
            else ["2026-12-09", "2026-12-11"]
        )
        return RestResult(data={"data": {"ticker": ticker, "expirations": exps}})

    async def _mock_gex_live(ticker: str) -> RestResult:
        gex_live_calls.append(ticker)
        stop_event.set()
        return RestResult(data={"data": {"ticker": ticker, "net_gex_usd": 500.0}})

    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_heatmap)  # type: ignore[method-assign]
    rest.get_dealer_gex_live = AsyncMock(side_effect=_mock_gex_live)  # type: ignore[method-assign]

    poller = ProPlusPoller(cfg, rest)
    await asyncio.wait_for(poller.run(stop_event), timeout=3.0)

    # gex-live waited for heatmap-gex initial probe, so TSLA was skipped with 0 calls
    assert gex_live_calls == ["SPX"]
    status = poller.get_status()
    assert status["channels"] == {
        "dealer_gex_live": "active",
        "dealer_heatmap_live_gex": "active",
        "dealer_heatmap_live_vex": "tier_unavailable",
    }
    assert status["today_0dte_eligible"] == {"SPX": True, "TSLA": False}
    assert status["last_success_utc"]["dealer_gex_live"] is not None
    assert status["last_success_utc"]["dealer_heatmap_live_gex"] is not None
    assert status["last_success_utc"]["dealer_heatmap_live_vex"] is None
