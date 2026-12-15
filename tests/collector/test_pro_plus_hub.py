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
    assert cfg.pro_plus_gex_live_interval_sec == 180
    assert cfg.pro_plus_heatmap_gex_interval_sec == 300
    assert cfg.pro_plus_heatmap_vex_enabled is False
    assert cfg.pro_plus_heatmap_vex_interval_sec == 1800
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
    assert client.last_quota_remaining is None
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
    vex_enabled: bool = True,
) -> CollectorConfig:
    for k in (
        "DATA_DIR",
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_GEX_LIVE_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC",
        "PRO_PLUS_HEATMAP_VEX_ENABLED",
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
        f"PRO_PLUS_HEATMAP_VEX_ENABLED={'true' if vex_enabled else 'false'}\n"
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


@pytest.mark.asyncio
async def test_pro_plus_poller_external_cancellation_and_fault_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import inspect
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    # Verify default initial-probe timeout exceeds non-RTH 30s sleep stagger
    sig = inspect.signature(ProPlusPoller._wait_for_initial_probe)
    assert sig.parameters["timeout"].default == 35.0

    # 1. External cancellation of run() drains child tasks BEFORE close() and closes writers
    cfg = _make_pro_plus_config(tmp_path / "cancel", monkeypatch, mode="auto")
    rest = YhsRestClient(cfg)
    _seed_all_pro_plus_available(rest)
    monkeypatch.setattr(poller_mod, "is_rth_et", lambda: True)
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")

    started = asyncio.Event()
    events: list[str] = []
    call_count = 0

    async def _mock_heatmap(ticker: str, *, metric: str = "gex") -> RestResult:
        nonlocal call_count
        call_count += 1
        if call_count <= 2:
            return RestResult(
                data={"data": {"ticker": ticker, "expirations": ["2026-12-08"]}}
            )
        started.set()
        try:
            await asyncio.sleep(60.0)
        except asyncio.CancelledError:
            events.append(f"child_cancelled:{metric}")
            raise
        return RestResult(data=None)

    async def _mock_gex_live(ticker: str) -> RestResult:
        started.set()
        return RestResult(data={"data": {"ticker": ticker, "net_gex_usd": 1.0}})

    rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_heatmap)  # type: ignore[method-assign]
    rest.get_dealer_gex_live = AsyncMock(side_effect=_mock_gex_live)  # type: ignore[method-assign]

    poller = ProPlusPoller(cfg, rest)
    orig_close = poller.close

    def _tracked_close() -> None:
        events.append("poller_close")
        orig_close()

    poller.close = _tracked_close  # type: ignore[method-assign]

    stop_event = asyncio.Event()
    run_task = asyncio.create_task(poller.run(stop_event))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await asyncio.sleep(0.05)

    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=2.0)

    # All child tasks must be finished (no lingering poll-pro-plus-* tasks)
    lingering = [
        t for t in asyncio.all_tasks() if t.get_name().startswith("poll-pro-plus-")
    ]
    assert lingering == []
    # Writers closed AFTER child tasks unwound
    assert any(e.startswith("child_cancelled:") for e in events)
    assert events[-1] == "poller_close"
    assert poller._gex_live_writer._fh is None
    assert poller._heatmap_gex_writer._fh is None
    assert poller._heatmap_vex_writer._fh is None

    # 2. Unexpected child exception is isolated (does not crash sibling Pro tasks)
    cfg2 = _make_pro_plus_config(tmp_path / "fault", monkeypatch, mode="auto")
    rest2 = YhsRestClient(cfg2)
    _seed_all_pro_plus_available(rest2)
    poller2 = ProPlusPoller(cfg2, rest2)

    async def _boom_loop(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("synthetic fatal poller bug")

    poller2._run_gex_live_loop = _boom_loop  # type: ignore[method-assign]
    stop_event2 = asyncio.Event()
    await asyncio.wait_for(poller2.run(stop_event2), timeout=2.0)
    lingering2 = [
        t for t in asyncio.all_tasks() if t.get_name().startswith("poll-pro-plus-")
    ]
    assert lingering2 == []
    assert poller2._gex_live_writer._fh is None


@pytest.mark.asyncio
async def test_pro_plus_poller_gex_live_confirms_0dte_without_heatmap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.pro_plus_poller as poller_mod
    from collector.pro_plus_poller import ProPlusPoller

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="auto", tickers="SPX")
    rest = YhsRestClient(cfg)
    rest.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": 90000},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": False},
            ],
        }
    )
    current_day = {"date": "2026-12-08"}
    monkeypatch.setattr(poller_mod, "today_et_str", lambda: current_day["date"])

    rest.get_dealer_gex_live = AsyncMock(  # type: ignore[method-assign]
        return_value=RestResult(
            data={"data": {"ticker": "SPX", "net_gex_usd": 250.0}}, status_code=200
        )
    )

    poller = ProPlusPoller(cfg, rest)
    try:
        assert poller.get_status()["channels"]["dealer_heatmap_live_gex"] == "tier_unavailable"
        assert poller.get_status()["today_0dte_eligible"]["SPX"] is None

        await poller.poll_gex_live_once()
        assert poller.get_status()["today_0dte_eligible"]["SPX"] is True
        # Must NOT pollute get_session_expirations
        assert poller.get_session_expirations("2026-12-08") == {}

        # ET rollover clears _gex_live_confirmed_0dte
        current_day["date"] = "2026-12-09"
        assert poller.get_status()["today_0dte_eligible"]["SPX"] is None

        # 304 Not Modified also confirms 0DTE eligibility
        rest.get_dealer_gex_live = AsyncMock(  # type: ignore[method-assign]
            return_value=RestResult(data=None, not_modified=True, status_code=304)
        )
        await poller.poll_gex_live_once()
        assert poller.get_status()["today_0dte_eligible"]["SPX"] is True
    finally:
        poller.close()


def _make_eod_pro_plus_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str = "auto",
    eod_tickers: str = "SPX,TSLA",
    min_quota_reserve: int = 15000,
    eod_enabled: bool = True,
) -> CollectorConfig:
    for k in (
        "DATA_DIR",
        "ARCHIVE_DIR",
        "PARQUET_LAYOUT",
        "INDEX_TICKERS",
        "STOCK_TICKERS",
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED",
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS",
    ):
        monkeypatch.delenv(k, raising=False)

    tmp_path.mkdir(parents=True, exist_ok=True)
    data_dir = tmp_path / "data_lake"
    env_file = tmp_path / f"eod_{mode}.env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={data_dir}\n"
        f"PARQUET_LAYOUT=hive\n"
        f"INDEX_TICKERS=SPX\n"
        f"STOCK_TICKERS=TSLA\n"
        f"PRO_PLUS_MODE={mode}\n"
        f"PRO_PLUS_TICKERS={eod_tickers}\n"
        f"PRO_PLUS_MIN_QUOTA_RESERVE={min_quota_reserve}\n"
        f"PRO_PLUS_EOD_HISTORY_1M_ENABLED={'true' if eod_enabled else 'false'}\n"
        f"PRO_PLUS_EOD_HISTORY_1M_TICKERS={eod_tickers}\n",
        encoding="utf-8",
    )
    return load_config(env_file)


def _seed_history_1m_available(
    rest: YhsRestClient, *, remaining: int = 90000
) -> None:
    rest.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": remaining},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_history_1m", "available": True},
            ],
        }
    )


@pytest.mark.asyncio
async def test_eod_archiver_backfills_history_1m_respecting_0dte_and_historical_dates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import duckdb
    from collector.eod_archiver import EodArchiver

    # Case 1: expirations_provider says SPX has 0DTE on 2026-12-08, TSLA does not
    cfg1 = _make_eod_pro_plus_config(tmp_path / "case1", monkeypatch, mode="auto")
    rest1 = YhsRestClient(cfg1)
    _seed_history_1m_available(rest1, remaining=90000)

    rest1.get_expiry_breakdown = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("get_expiry_breakdown must never be called by EodArchiver")
    )
    rest1.get_dealer_gex_history_1m = AsyncMock(  # type: ignore[method-assign]
        return_value=[
            {"minute_at": "2026-12-08T14:31:00Z", "net_gex_usd": 1100.0},
            {"minute_at": "2026-12-08T14:30:00Z", "net_gex_usd": 1000.0},
        ]
    )

    archiver1 = EodArchiver(
        cfg1,
        rest1,
        expirations_provider=lambda d: (
            {"SPX": {"2026-12-08"}, "TSLA": {"2026-12-09"}}
            if d == "2026-12-08"
            else {}
        ),
    )
    scan_calls_1 = 0
    orig_scan_1 = archiver1._load_local_heatmap_expirations_map

    def _spy_scan_1(d: str) -> dict[str, set[str]]:
        nonlocal scan_calls_1
        scan_calls_1 += 1
        return orig_scan_1(d)

    archiver1._load_local_heatmap_expirations_map = _spy_scan_1  # type: ignore[method-assign]
    assert archiver1.get_pro_plus_status() == "active"
    await archiver1._backfill_dealer_gex_history_1m("2026-12-08")

    assert scan_calls_1 == 0
    assert rest1.get_expiry_breakdown.await_count == 0
    assert rest1.get_dealer_gex_history_1m.await_count == 1
    assert rest1.get_dealer_gex_history_1m.call_args.args == ("SPX", "2026-12-08")
    assert rest1.get_dealer_gex_history_1m.call_args.kwargs == {
        "min_quota_reserve": 15000
    }

    # Case 2: Standalone historical run (expirations_provider=None, NO local heatmap)
    cfg2 = _make_eod_pro_plus_config(tmp_path / "case2", monkeypatch, mode="auto")
    rest2 = YhsRestClient(cfg2)
    _seed_history_1m_available(rest2, remaining=90000)
    rest2.get_expiry_breakdown = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("get_expiry_breakdown must never be called by EodArchiver")
    )
    rest2.get_stock_bars = AsyncMock(return_value=[])  # type: ignore[method-assign]
    rest2.get_volatility_stats = AsyncMock(return_value={})  # type: ignore[method-assign]
    rest2.get_volatility_term_structure = AsyncMock(return_value={})  # type: ignore[method-assign]

    hist_calls: list[tuple[str, str]] = []

    async def _mock_hist(
        ticker: str, session_date: str, *, min_quota_reserve: int | None = None
    ) -> list[dict]:
        hist_calls.append((ticker, session_date))
        if ticker == "TSLA":
            req = httpx.Request(
                "GET",
                "https://api.yehangshe.com/v1/derived/dealer-gex/TSLA/history-1m",
            )
            raise httpx.HTTPStatusError(
                "not found", request=req, response=httpx.Response(404, request=req)
            )
        # Intentionally out-of-order minute_at to verify ascending sort in Parquet
        return [
            {"minute_at": "2026-11-12T14:32:00Z", "net_gex_usd": 300.0},
            {"minute_at": "2026-11-12T14:30:00Z", "net_gex_usd": 100.0},
            {"minute_at": "2026-11-12T14:31:00Z", "net_gex_usd": 200.0},
        ]

    rest2.get_dealer_gex_history_1m = AsyncMock(side_effect=_mock_hist)  # type: ignore[method-assign]

    archiver2 = EodArchiver(cfg2, rest2)
    await archiver2.archive_session("2026-11-12", skip_backfill=False)

    assert rest2.get_expiry_breakdown.await_count == 0
    assert hist_calls == [("SPX", "2026-11-12"), ("TSLA", "2026-11-12")]
    raw_hist = cfg2.data_dir / "raw" / "2026-11-12" / "rest_dealer_gex_history_1m.jsonl"
    assert raw_hist.exists()
    pq_hist = (
        cfg2.data_dir
        / "archive"
        / "rest_dealer_gex_history_1m"
        / "session_date=2026-11-12"
        / "part-0.parquet"
    )
    assert pq_hist.exists()

    con = duckdb.connect(database=":memory:")
    try:
        rows = con.execute(
            f"SELECT ticker, CAST(minute_at AS VARCHAR), net_gex_usd FROM read_parquet('{pq_hist.as_posix()}')"
        ).fetchall()
    finally:
        con.close()
    assert [r[0] for r in rows] == ["SPX", "SPX", "SPX"]
    assert [r[2] for r in rows] == [100.0, 200.0, 300.0]

    # Case 3: Standalone run WITH local raw/2026-12-08/rest_dealer_heatmap_live_gex.jsonl
    cfg3 = _make_eod_pro_plus_config(tmp_path / "case3", monkeypatch, mode="auto")
    rest3 = YhsRestClient(cfg3)
    _seed_history_1m_available(rest3, remaining=90000)
    rest3.get_expiry_breakdown = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("get_expiry_breakdown must never be called by EodArchiver")
    )

    raw_dir3 = cfg3.raw_dir("2026-12-08")
    hm_path = raw_dir3 / "rest_dealer_heatmap_live_gex.jsonl"
    hm_path.write_text(
        "\n".join(
            [
                "{malformed json line",
                json.dumps(
                    {
                        "ticker": "SPX",
                        "metric": "gex",
                        "data": {"expirations": ["2026-12-08", "2026-12-09"]},
                    }
                ),
                json.dumps(
                    {
                        "ticker": "TSLA",
                        "metric": "gex",
                        "data": {"expirations": ["2026-12-09", "2026-12-11"]},
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    local_calls: list[str] = []

    async def _mock_hist_local(
        ticker: str, session_date: str, *, min_quota_reserve: int | None = None
    ) -> list[dict]:
        local_calls.append(ticker)
        return [{"minute_at": "2026-12-08T14:30:00Z", "net_gex_usd": 500.0}]

    rest3.get_dealer_gex_history_1m = AsyncMock(side_effect=_mock_hist_local)  # type: ignore[method-assign]

    archiver3 = EodArchiver(cfg3, rest3)
    scan_calls_3 = 0
    orig_scan_3 = archiver3._load_local_heatmap_expirations_map

    def _spy_scan_3(d: str) -> dict[str, set[str]]:
        nonlocal scan_calls_3
        scan_calls_3 += 1
        return orig_scan_3(d)

    archiver3._load_local_heatmap_expirations_map = _spy_scan_3  # type: ignore[method-assign]
    await archiver3._backfill_dealer_gex_history_1m("2026-12-08")

    assert scan_calls_3 == 1
    assert rest3.get_expiry_breakdown.await_count == 0
    assert local_calls == ["SPX"]

    # Verify snapshot_at and generated_at sort tiers in _build_cleaned_sorted_query
    con_sort = duckdb.connect(database=":memory:")
    try:
        sql_snap, has_snap = EodArchiver._build_cleaned_sorted_query(
            con_sort,
            "(SELECT 'SPX' AS ticker, '2026-12-08T14:30:00Z' AS snapshot_at)",
            "2026-12-08",
        )
        assert has_snap is True and '"snapshot_at" ASC' in sql_snap
        sql_gen, has_gen = EodArchiver._build_cleaned_sorted_query(
            con_sort,
            "(SELECT 'SPX' AS ticker, '2026-12-08T14:30:00Z' AS generated_at)",
            "2026-12-08",
        )
        assert has_gen is True and '"generated_at" ASC' in sql_gen
    finally:
        con_sort.close()


@pytest.mark.asyncio
async def test_eod_archiver_history_1m_quota_buffer_and_403_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collector.eod_archiver import EodArchiver

    # Sub-case 1: quota below min_reserve + 100 (15050 < 15100) skips backfill & archives bars cleanly
    cfg1 = _make_eod_pro_plus_config(
        tmp_path / "qbuf", monkeypatch, mode="auto", min_quota_reserve=15000
    )
    rest1 = YhsRestClient(cfg1)
    _seed_history_1m_available(rest1, remaining=15050)
    rest1.get_stock_bars = AsyncMock(  # type: ignore[method-assign]
        return_value=[{"t": "2026-12-08T14:30:00Z", "c": 6000.0}]
    )
    rest1.get_volatility_stats = AsyncMock(return_value={"iv": 0.2})  # type: ignore[method-assign]
    rest1.get_volatility_term_structure = AsyncMock(return_value={"curve": []})  # type: ignore[method-assign]
    rest1.get_dealer_gex_history_1m = AsyncMock(  # type: ignore[method-assign]
        return_value=[{"minute_at": "2026-12-08T14:30:00Z", "net_gex_usd": 1.0}]
    )

    archiver1 = EodArchiver(cfg1, rest1)
    archived1 = await archiver1.archive_session("2026-12-08", skip_backfill=False)

    assert rest1.get_dealer_gex_history_1m.await_count == 0
    assert archiver1.get_pro_plus_status() == "paused_quota"
    assert any("rest_bars_1m" in p.as_posix() for p in archived1)
    assert not (
        cfg1.data_dir / "raw" / "2026-12-08" / "rest_dealer_gex_history_1m.jsonl"
    ).exists()

    # Sub-case 2: mid-pagination quota abort returns None => 0 lines written, paused_quota
    cfg2 = _make_eod_pro_plus_config(
        tmp_path / "midabort", monkeypatch, mode="auto", min_quota_reserve=15000
    )
    rest2 = YhsRestClient(cfg2)
    _seed_history_1m_available(rest2, remaining=90000)
    rest2.get_dealer_gex_history_1m = AsyncMock(return_value=None)  # type: ignore[method-assign]

    archiver2 = EodArchiver(cfg2, rest2)
    await archiver2._backfill_dealer_gex_history_1m("2026-12-08")

    assert rest2.get_dealer_gex_history_1m.await_count == 1
    assert archiver2.get_pro_plus_status() == "paused_quota"
    hist_file2 = (
        cfg2.data_dir / "raw" / "2026-12-08" / "rest_dealer_gex_history_1m.jsonl"
    )
    assert not hist_file2.exists() or hist_file2.read_text(encoding="utf-8") == ""

    # Sub-case 3: HTTP 403 latches tier_unavailable without breaking archive_session()
    cfg3 = _make_eod_pro_plus_config(
        tmp_path / "http403", monkeypatch, mode="true", min_quota_reserve=15000
    )
    rest3 = YhsRestClient(cfg3)
    _seed_history_1m_available(rest3, remaining=90000)
    rest3.get_stock_bars = AsyncMock(  # type: ignore[method-assign]
        return_value=[{"t": "2026-12-08T14:30:00Z", "c": 6000.0}]
    )
    rest3.get_volatility_stats = AsyncMock(return_value={"iv": 0.2})  # type: ignore[method-assign]
    rest3.get_volatility_term_structure = AsyncMock(return_value={"curve": []})  # type: ignore[method-assign]
    req = httpx.Request(
        "GET", "https://api.yehangshe.com/v1/derived/dealer-gex/SPX/history-1m"
    )
    rest3.get_dealer_gex_history_1m = AsyncMock(  # type: ignore[method-assign]
        side_effect=httpx.HTTPStatusError(
            "forbidden", request=req, response=httpx.Response(403, request=req)
        )
    )

    archiver3 = EodArchiver(cfg3, rest3)
    archived3 = await archiver3.archive_session("2026-12-08", skip_backfill=False)

    assert archiver3.get_pro_plus_status() == "tier_unavailable"
    assert rest3.get_dealer_gex_history_1m.await_count == 1
    assert any("rest_bars_1m" in p.as_posix() for p in archived3)

    # Subsequent backfill call makes 0 requests once latched tier_unavailable
    await archiver3._backfill_dealer_gex_history_1m("2026-12-08")
    assert rest3.get_dealer_gex_history_1m.await_count == 1

    # Sub-case 4: Overnight quota-pause recovery on a new ET date
    import collector.eod_archiver as eod_mod

    current_et = {"date": "2026-12-08"}
    monkeypatch.setattr(eod_mod, "today_et_str", lambda: current_et["date"])

    cfg4 = _make_eod_pro_plus_config(
        tmp_path / "overnight", monkeypatch, mode="auto", min_quota_reserve=15000
    )
    rest4 = YhsRestClient(cfg4)
    _seed_history_1m_available(rest4, remaining=90000)
    rest4.get_dealer_gex_history_1m = AsyncMock(return_value=None)  # type: ignore[method-assign]

    archiver4 = EodArchiver(cfg4, rest4)
    await archiver4._backfill_dealer_gex_history_1m("2026-12-08")
    assert archiver4.get_pro_plus_status() == "paused_quota"

    # Same ET date: remains paused_quota
    assert archiver4.get_pro_plus_status() == "paused_quota"

    # Next ET date, but quota still below reserve + 100: remains paused_quota
    current_et["date"] = "2026-12-09"
    rest4.last_quota_remaining = 15050
    assert archiver4.get_pro_plus_status() == "paused_quota"

    # Next ET date with restored headroom >= reserve + 100: clears latch -> active
    rest4.last_quota_remaining = 50000
    assert archiver4.get_pro_plus_status() == "active"
    assert archiver4._history_1m_quota_paused is False
    assert archiver4._history_1m_quota_paused_date is None


@pytest.mark.asyncio
async def test_eod_archiver_converts_nested_heatmap_live_matrices_to_parquet_v2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import duckdb
    from collector.eod_archiver import EodArchiver

    cfg = _make_eod_pro_plus_config(tmp_path, monkeypatch, mode="auto")
    rest = YhsRestClient(cfg)
    raw_dir = cfg.raw_dir("2026-12-08")

    spx_payload = {
        "spot_usd": 6050.25,
        "expirations": ["2026-12-08", "2026-12-09", "2026-12-11"],
        "strikes_usd": [
            [6000.0, 6050.0, 6100.0],
            [6000.0, 6050.0],
            [5950.0, 6050.0, 6150.0],
        ],
        "net_usd": [
            [-1200000.5, 4500000.0, 900000.25],
            [-500000.0, 2100000.0],
            [-300000.0, 1200000.0, 400000.0],
        ],
    }
    tsla_payload = {
        "spot_usd": 385.5,
        "expirations": ["2026-12-09", "2026-12-11"],
        "strikes_usd": [
            [380.0, 385.0, 390.0],
            [375.0, 385.0],
        ],
        "net_usd": [
            [-250000.0, 800000.0, 150000.0],
            [-100000.0, 450000.0],
        ],
    }

    for metric in ("gex", "vex"):
        path = raw_dir / f"rest_dealer_heatmap_live_{metric}.jsonl"
        records = [
            {
                "_polled_at": "2026-12-08T14:35:00.000+00:00",
                "ticker": "TSLA",
                "metric": metric,
                "data": tsla_payload,
            },
            {
                "_polled_at": "2026-12-08T14:35:00.000+00:00",
                "ticker": "SPX",
                "metric": metric,
                "data": spx_payload,
            },
        ]
        path.write_text(
            "\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8"
        )

    gex_live_path = raw_dir / "rest_dealer_gex_live.jsonl"
    gex_live_path.write_text(
        json.dumps(
            {
                "_polled_at": "2026-12-08T14:35:00.000+00:00",
                "ticker": "SPX",
                "metric": "gex",
                "data": {"spot_usd": 6050.25, "net_gex_usd": 4200000.0},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    archiver = EodArchiver(cfg, rest)
    await archiver.archive_session("2026-12-08", skip_backfill=True)

    for stream in (
        "rest_dealer_heatmap_live_gex",
        "rest_dealer_heatmap_live_vex",
        "rest_dealer_gex_live",
    ):
        pq_path = (
            cfg.data_dir
            / "archive"
            / stream
            / "session_date=2026-12-08"
            / "part-0.parquet"
        )
        assert pq_path.exists(), f"Missing archived parquet for {stream}"

    con = duckdb.connect(database=":memory:")
    try:
        for metric in ("gex", "vex"):
            pq_path = (
                cfg.data_dir
                / "archive"
                / f"rest_dealer_heatmap_live_{metric}"
                / "session_date=2026-12-08"
                / "part-0.parquet"
            )
            rows = con.execute(
                f"SELECT ticker, metric, data.expirations, data.strikes_usd, data.net_usd "
                f"FROM read_parquet('{pq_path.as_posix()}') ORDER BY ticker ASC"
            ).fetchall()
            assert len(rows) == 2
            spx_row, tsla_row = rows
            assert spx_row[0] == "SPX"
            assert spx_row[1] == metric
            assert [str(d) for d in spx_row[2]] == spx_payload["expirations"]
            assert spx_row[3] == spx_payload["strikes_usd"]
            assert spx_row[4] == spx_payload["net_usd"]

            assert tsla_row[0] == "TSLA"
            assert tsla_row[1] == metric
            assert [str(d) for d in tsla_row[2]] == tsla_payload["expirations"]
            assert tsla_row[3] == tsla_payload["strikes_usd"]
            assert tsla_row[4] == tsla_payload["net_usd"]
    finally:
        con.close()


@pytest.mark.asyncio
async def test_relay_pro_plus_channels_snapshots_today_and_bootstrap_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    from websockets.datastructures import Headers
    from websockets.http11 import Request
    from collector.config import today_et_str
    from collector.relay import ThinRelayHub

    for k in ("DATA_DIR", "RELAY_TOKEN", "RELAY_BOOTSTRAP_ENABLED", "PRO_PLUS_MODE", "PRO_PLUS_TICKERS"):
        monkeypatch.delenv(k, raising=False)

    env_file = tmp_path / "relay.env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n"
        f"RELAY_BOOTSTRAP_ENABLED=true\n"
        f"PRO_PLUS_MODE=auto\n"
        f"PRO_PLUS_TICKERS=SPX,TSLA\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    session_date = today_et_str()
    raw_dir = tmp_path / "raw" / session_date
    raw_dir.mkdir(parents=True, exist_ok=True)

    pro_plus_streams = (
        "rest_dealer_gex_live",
        "rest_dealer_heatmap_live_gex",
        "rest_dealer_heatmap_live_vex",
        "rest_dealer_gex_history_1m",
    )
    for stream in pro_plus_streams:
        (raw_dir / f"{stream}.jsonl").write_text(
            json.dumps({"ticker": "SPX", "stream": stream}) + "\n", encoding="utf-8"
        )

    hub = ThinRelayHub(cfg)

    r_boot_before = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/bootstrap/SPX", headers=Headers()),
    )
    assert r_boot_before is not None and r_boot_before.status_code == 200
    boot_before_keys = set(json.loads(r_boot_before.body.decode("utf-8")).keys())

    # Publish all 3 Pro+ live channels, including large nested heatmap matrices
    hub.publish(
        "dealer_gex_live",
        {"ticker": "SPX", "metric": "gex", "data": {"net_gex_usd": 4_200_000.0}},
        ticker="SPX",
    )
    hub.publish(
        "dealer_heatmap_live_gex",
        {
            "ticker": "SPX",
            "metric": "gex",
            "data": {
                "sentinel": "HEAVY_HEATMAP_GEX_MATRIX",
                "expirations": [session_date],
                "strikes_usd": [[6000.0 + i for i in range(100)]],
                "net_usd": [[float(i) for i in range(100)]],
            },
        },
        ticker="SPX",
    )
    hub.publish(
        "dealer_heatmap_live_vex",
        {
            "ticker": "SPX",
            "metric": "vex",
            "data": {
                "sentinel": "HEAVY_HEATMAP_VEX_MATRIX",
                "expirations": [session_date],
                "strikes_usd": [[6000.0 + i for i in range(100)]],
                "net_usd": [[float(i) for i in range(100)]],
            },
        },
        ticker="SPX",
    )

    # All 3 Pro+ channels appear in GET /snapshots
    r_snaps = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/snapshots", headers=Headers()),
    )
    assert r_snaps is not None and r_snaps.status_code == 200
    snaps_body = json.loads(r_snaps.body.decode("utf-8"))
    snap_channels = {item["channel"] for item in snaps_body["snapshots"]}
    assert {
        "dealer_gex_live",
        "dealer_heatmap_live_gex",
        "dealer_heatmap_live_vex",
    }.issubset(snap_channels)

    # All 4 new Pro+ streams are accepted by GET /today/{stream}
    for stream in pro_plus_streams:
        r_today = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path=f"/today/{stream}?tail=5", headers=Headers()),
        )
        assert r_today is not None
        assert r_today.status_code == 200, f"Expected 200 for /today/{stream}"
        assert stream in r_today.body.decode("utf-8")

    # GET /bootstrap/SPX payload remains untouched and isolated (<2MB invariant)
    r_boot_after = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/bootstrap/SPX", headers=Headers()),
    )
    assert r_boot_after is not None and r_boot_after.status_code == 200
    boot_after_raw = r_boot_after.body.decode("utf-8")
    boot_after = json.loads(boot_after_raw)
    assert set(boot_after.keys()) == boot_before_keys
    assert boot_after["latest_heatmap"] is None
    assert boot_after["dealer_gex_history"] == []
    assert "HEAVY_HEATMAP_GEX_MATRIX" not in boot_after_raw
    assert "HEAVY_HEATMAP_VEX_MATRIX" not in boot_after_raw

    # Default /capabilities fallback when capabilities_provider is None
    r_caps_default = await hub._process_request(
        None,  # type: ignore[arg-type]
        Request(path="/capabilities", headers=Headers()),
    )
    assert r_caps_default is not None and r_caps_default.status_code == 200
    caps_default = json.loads(r_caps_default.body.decode("utf-8"))
    assert caps_default["pro_plus"]["channels"] == {
        "dealer_gex_live": "disabled",
        "dealer_heatmap_live_gex": "disabled",
        "dealer_heatmap_live_vex": "disabled",
        "dealer_gex_history_1m": "disabled",
    }
    assert caps_default["pro_plus"]["today_0dte_eligible"] == {
        "SPX": None,
        "TSLA": None,
    }


@pytest.mark.asyncio
async def test_relay_capabilities_and_health_endpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    from websockets.datastructures import Headers
    from websockets.http11 import Request
    import collector.pro_plus_poller as poller_mod
    from collector.eod_archiver import EodArchiver
    from collector.main import build_capabilities_snapshot
    from collector.pro_plus_poller import ProPlusPoller
    from collector.relay import ThinRelayHub

    for k in (
        "DATA_DIR",
        "RELAY_TOKEN",
        "PRO_PLUS_MODE",
        "PRO_PLUS_TICKERS",
        "PRO_PLUS_MIN_QUOTA_RESERVE",
        "PRO_PLUS_EOD_HISTORY_1M_ENABLED",
        "PRO_PLUS_EOD_HISTORY_1M_TICKERS",
    ):
        monkeypatch.delenv(k, raising=False)

    env_file = tmp_path / "caps.env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n"
        f"DATA_DIR={tmp_path.as_posix()}\n"
        f"RELAY_TOKEN=secret-tok\n"
        f"PRO_PLUS_MODE=auto\n"
        f"PRO_PLUS_TICKERS=SPX,TSLA\n"
        f"PRO_PLUS_HEATMAP_VEX_ENABLED=true\n"
        f"PRO_PLUS_MIN_QUOTA_RESERVE=15000\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    rest = YhsRestClient(cfg)
    rest.seed_from_discover(
        {
            "quota": {"monthly_limit": 100000, "monthly_remaining": 94381},
            "capabilities_detail": [
                {"command": "derived.dealer_gex_live", "available": True},
                {"command": "derived.dealer_heatmap_live", "available": True},
                {"command": "derived.dealer_gex_history_1m", "available": True},
            ],
        }
    )

    monkeypatch.setattr(poller_mod, "today_et_str", lambda: "2026-12-08")
    poller = ProPlusPoller(cfg, rest)
    archiver = EodArchiver(
        cfg, rest, expirations_provider=poller.get_session_expirations
    )
    hub = ThinRelayHub(
        cfg,
        capabilities_provider=lambda: build_capabilities_snapshot(
            cfg, rest, poller, archiver
        ),
    )

    try:
        # Enforce RELAY_TOKEN auth on /capabilities (HTTP 401 without / wrong token)
        r_unauth = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/capabilities", headers=Headers()),
        )
        assert r_unauth is not None and r_unauth.status_code == 401

        r_wrong = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(
                path="/capabilities",
                headers=Headers([("Authorization", "Bearer wrong-tok")]),
            ),
        )
        assert r_wrong is not None and r_wrong.status_code == 401

        # Before first probe: today_0dte_eligible entries are explicitly None
        auth_headers = Headers([("Authorization", "Bearer secret-tok")])
        r_caps_pre = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/capabilities", headers=auth_headers),
        )
        assert r_caps_pre is not None and r_caps_pre.status_code == 200
        caps_pre = json.loads(r_caps_pre.body.decode("utf-8"))
        assert caps_pre["pro_plus"]["today_0dte_eligible"] == {
            "SPX": None,
            "TSLA": None,
        }

        # Populate expirations via a heatmap probe: SPX has 0DTE, TSLA does not
        async def _mock_hm(ticker: str, *, metric: str = "gex") -> RestResult:
            exps = ["2026-12-08", "2026-12-09"] if ticker == "SPX" else ["2026-12-09"]
            return RestResult(data={"data": {"ticker": ticker, "expirations": exps}})

        rest.get_dealer_heatmap_live = AsyncMock(side_effect=_mock_hm)  # type: ignore[method-assign]
        await poller.poll_heatmap_live_once("gex")

        r_caps = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/capabilities", headers=auth_headers),
        )
        assert r_caps is not None and r_caps.status_code == 200
        caps = json.loads(r_caps.body.decode("utf-8"))

        assert set(caps.keys()) == {
            "session_date",
            "is_rth",
            "account",
            "pro_plus",
            "ts_utc",
        }
        assert isinstance(caps["session_date"], str)
        assert isinstance(caps["is_rth"], bool)
        assert isinstance(caps["ts_utc"], str) and caps["ts_utc"].endswith("Z")
        assert caps["account"] == {
            "monthly_limit": 100000,
            "monthly_remaining": 94381,
            "is_unlimited": False,
            "pro_plus_min_reserve": 15000,
        }
        assert set(caps["pro_plus"].keys()) >= {
            "mode",
            "tickers",
            "channels",
            "today_0dte_eligible",
            "active_heatmap_gex_interval_sec",
            "daily_bursts_used",
        }
        assert caps["pro_plus"]["mode"] == "auto"
        assert caps["pro_plus"]["tickers"] == ["SPX", "TSLA"]
        allowed_states = {"disabled", "active", "paused_quota", "tier_unavailable"}
        channels = caps["pro_plus"]["channels"]
        assert set(channels.keys()) == {
            "dealer_gex_live",
            "dealer_heatmap_live_gex",
            "dealer_heatmap_live_vex",
            "dealer_gex_history_1m",
        }
        assert all(v in allowed_states for v in channels.values())
        assert channels == {
            "dealer_gex_live": "active",
            "dealer_heatmap_live_gex": "active",
            "dealer_heatmap_live_vex": "active",
            "dealer_gex_history_1m": "active",
        }
        assert caps["pro_plus"]["today_0dte_eligible"] == {
            "SPX": True,
            "TSLA": False,
        }

        # GET /health preserves all existing fields AND adds pro_plus_channels
        r_health = await hub._process_request(
            None,  # type: ignore[arg-type]
            Request(path="/health?token=secret-tok", headers=Headers()),
        )
        assert r_health is not None and r_health.status_code == 200
        health = json.loads(r_health.body.decode("utf-8"))
        for key in (
            "status",
            "session_date",
            "seq",
            "clients",
            "published_counts",
            "dropped_frames",
            "snapshots_cached",
            "bootstrap_enabled",
            "ts_utc",
        ):
            assert key in health
        assert health["status"] == "ok"
        assert health["pro_plus_channels"] == channels
    finally:
        poller.close()


@pytest.mark.asyncio
async def test_main_archive_only_seeds_discover_when_not_convert_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import collector.main as main_mod

    cfg = _make_eod_pro_plus_config(tmp_path, monkeypatch, mode="auto")
    events: list[str] = []

    class _FakeRest:
        def __init__(self, _cfg: CollectorConfig) -> None:
            self.discover = AsyncMock(side_effect=self._do_discover)

        async def _do_discover(self) -> dict:
            events.append("discover")
            return {}

        async def __aenter__(self) -> "_FakeRest":
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

    class _FakeArchiver:
        def __init__(self, _cfg: CollectorConfig, _rest: object) -> None:
            self.archive_session = AsyncMock(side_effect=self._do_archive)

        async def _do_archive(
            self, target_date: str, *, skip_backfill: bool = False
        ) -> list[Path]:
            events.append(f"archive:{target_date}:skip={skip_backfill}")
            return []

    created_rests: list[_FakeRest] = []

    def _rest_factory(c: CollectorConfig) -> _FakeRest:
        r = _FakeRest(c)
        created_rests.append(r)
        return r

    monkeypatch.setattr(main_mod, "YhsRestClient", _rest_factory)
    monkeypatch.setattr(main_mod, "EodArchiver", _FakeArchiver)

    # convert_only=False => discover() MUST be awaited once BEFORE archive_session()
    await main_mod._run_archive_only(cfg, "2026-12-08", convert_only=False)
    assert created_rests[0].discover.await_count == 1
    assert events == ["discover", "archive:2026-12-08:skip=False"]

    # convert_only=True => discover() MUST NOT be called
    events.clear()
    await main_mod._run_archive_only(cfg, "2026-12-08", convert_only=True)
    assert created_rests[1].discover.await_count == 0
    assert events == ["archive:2026-12-08:skip=True"]


@pytest.mark.asyncio
async def test_main_production_and_test_once_wiring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import collector.main as main_mod

    cfg = _make_pro_plus_config(tmp_path, monkeypatch, mode="auto")

    # 1. _run_production: discover() runs BEFORE ProPlusPoller & EodArchiver;
    #    expirations_provider & capabilities_provider are wired; pro-plus-poller runs.
    order: list[str] = []
    captured: dict[str, object] = {}

    class _ProdRest:
        def __init__(self, _cfg: CollectorConfig) -> None:
            self.quota_monthly_limit = 100000
            self.last_quota_remaining = 95000

        async def __aenter__(self) -> "_ProdRest":
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def discover(self) -> dict:
            order.append("discover")
            return {"quota": {"monthly_limit": 100000, "monthly_remaining": 95000}}

        def is_capability_available(self, _cmd: str) -> bool:
            return True

        def is_unlimited_quota(self) -> bool:
            return False

    class _ProdRelay:
        def __init__(self, _cfg: CollectorConfig, *, capabilities_provider=None) -> None:
            captured["capabilities_provider"] = capabilities_provider

        async def run(self, stop_event: asyncio.Event) -> None:
            order.append("relay.run")
            await stop_event.wait()

    class _ProdIntradayPoller:
        def __init__(self, _cfg: CollectorConfig, _rest: object, relay=None) -> None:
            pass

        async def run(self, stop_event: asyncio.Event) -> None:
            order.append("intraday.run")
            stop_event.set()

    class _ProdProPlusPoller:
        def __init__(self, _cfg: CollectorConfig, _rest: object, relay=None) -> None:
            order.append("pro_plus.__init__")
            captured["pro_plus_relay"] = relay

        def get_session_expirations(self, _d: str) -> dict[str, set[str]]:
            return {"SPX": {"2026-12-08"}}

        def get_status(self) -> dict:
            return {
                "mode": "auto",
                "tickers": ["SPX", "TSLA"],
                "channels": {
                    "dealer_gex_live": "active",
                    "dealer_heatmap_live_gex": "active",
                    "dealer_heatmap_live_vex": "active",
                },
                "today_0dte_eligible": {"SPX": True, "TSLA": False},
            }

        async def run(self, stop_event: asyncio.Event) -> None:
            order.append("pro_plus.run")
            await stop_event.wait()

    class _ProdArchiver:
        def __init__(
            self, _cfg: CollectorConfig, _rest: object, *, expirations_provider=None
        ) -> None:
            order.append("archiver.__init__")
            captured["expirations_provider"] = expirations_provider

        def get_pro_plus_status(self) -> str:
            return "active"

        async def run_scheduler(self, stop_event: asyncio.Event) -> None:
            order.append("archiver.run")
            await stop_event.wait()

    monkeypatch.setattr(main_mod, "_install_signal_handlers", lambda _ev: None)
    monkeypatch.setattr(main_mod, "YhsRestClient", _ProdRest)
    monkeypatch.setattr(main_mod, "ThinRelayHub", _ProdRelay)
    monkeypatch.setattr(main_mod, "IntradayPoller", _ProdIntradayPoller)
    monkeypatch.setattr(main_mod, "ProPlusPoller", _ProdProPlusPoller)
    monkeypatch.setattr(main_mod, "EodArchiver", _ProdArchiver)

    await main_mod._run_production(cfg, rest_only=True, no_relay=False)

    assert order.index("discover") < order.index("pro_plus.__init__")
    assert order.index("discover") < order.index("archiver.__init__")
    assert "pro_plus.run" in order
    assert callable(captured["expirations_provider"])
    assert captured["expirations_provider"]("2026-12-08") == {"SPX": {"2026-12-08"}}
    assert callable(captured["capabilities_provider"])
    caps = captured["capabilities_provider"]()
    assert caps["pro_plus"]["channels"]["dealer_gex_history_1m"] == "active"
    assert caps["account"]["monthly_remaining"] == 95000

    # 2. _run_test_once: runs 1-unit get_dealer_gex_live("SPX"), never 10-unit heatmap
    test_once_calls: list[str] = []

    class _TestOnceRest:
        def __init__(self, _cfg: CollectorConfig) -> None:
            pass

        async def __aenter__(self) -> "_TestOnceRest":
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def discover(self) -> dict:
            return {"quota": {"monthly_limit": 100000, "monthly_remaining": 95000, "rpm_limit": 60}}

        def is_capability_available(self, cmd: str) -> bool:
            return cmd == "derived.dealer_gex_live"

        def is_unlimited_quota(self) -> bool:
            return False

        async def get_dealer_gex_live(self, ticker: str) -> RestResult:
            test_once_calls.append(f"gex_live:{ticker}")
            return RestResult(data={"data": {"ticker": ticker}}, status_code=200)

        async def get_dealer_heatmap_live(self, *args: object, **kwargs: object) -> RestResult:
            raise AssertionError("heatmap live must never be called in --test-once")

    class _TestOncePoller:
        def __init__(self, _cfg: CollectorConfig, _rest: object) -> None:
            pass

        async def _poll_dealer_gex(self, ticker: str, _d: str, _src: str) -> None:
            test_once_calls.append(f"pro_gex:{ticker}")

        def close(self) -> None:
            pass

    monkeypatch.setattr(main_mod, "YhsRestClient", _TestOnceRest)
    monkeypatch.setattr(main_mod, "IntradayPoller", _TestOncePoller)

    await main_mod._run_test_once(cfg, rest_only=True)
    assert test_once_calls == ["pro_gex:SPX", "gex_live:SPX"]



