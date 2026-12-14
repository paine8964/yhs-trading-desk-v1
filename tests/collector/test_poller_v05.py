from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
import httpx
import pytest

from collector.config import load_config, today_et_str
from collector.intraday_poller import IntradayPoller
from collector.yhs_rest import RestResult, YhsRestClient


def test_config_v05_defaults(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_WS_API_KEY=sk_live_w\nYHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    for k in (
        "SPX_CHAIN_POLL_INTERVAL_SEC",
        "SPX_CHAIN_SOURCE",
        "SPX_CHAIN_PAGE_LIMIT",
        "RELAY_QUEUE_SIZE",
        "RELAY_BOOTSTRAP_ENABLED",
        "STOCK_TICKERS",
    ):
        monkeypatch.delenv(k, raising=False)
    cfg = load_config(env_file)
    assert cfg.spx_chain_poll_interval_sec == 180
    assert cfg.spx_chain_source == "chain_snapshot"
    assert cfg.spx_chain_page_limit == 200
    assert cfg.relay_queue_size == 4000
    assert cfg.relay_bootstrap_enabled is True
    assert "DIA" in cfg.stock_tickers
    assert "IWM" in cfg.stock_tickers


@pytest.mark.asyncio
async def test_pagination_reads_meta_next_cursor(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(
        side_effect=[
            RestResult(data={"data": {"contracts": [{"right": "C"}]}, "_meta": {"next_cursor": "c2"}}),
            RestResult(data={"data": {"contracts": [{"right": "P"}]}, "_meta": {"next_cursor": None}}),
        ]
    )
    res = await client.get_chain_greeks("SPX", "2026-12-07")
    assert [c["right"] for c in res["contracts"]] == ["C", "P"]
    assert client.request_json.await_count == 2


@pytest.mark.asyncio
async def test_stock_bars_pagination_reads_meta_next_cursor(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(
        side_effect=[
            RestResult(data={"data": {"bars": [{"c": 100.0}]}, "_meta": {"next_cursor": "b2"}}),
            RestResult(data={"data": {"bars": [{"c": 101.0}]}, "_meta": {"next_cursor": None}}),
        ]
    )
    bars = await client.get_stock_bars("SPY", "2026-12-07", "2026-12-07")
    assert [b["c"] for b in bars] == [100.0, 101.0]
    assert client.request_json.await_count == 2


@pytest.mark.asyncio
async def test_chain_snapshot_stops_at_max_pages_one(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(
        return_value=RestResult(
            data={
                "data": {"ticker": "SPX", "contracts": [{"right": "C", "open_interest": 500}]},
                "_meta": {"next_cursor": "more"},
            }
        )
    )
    snap = await client.get_chain_snapshot("SPX", "2026-12-07", limit=200, max_pages=1)
    assert snap["returned_contracts"] == 1
    assert client.request_json.await_count == 1
    assert client.request_json.call_args.args[1] == "/v1/options/chain-snapshot/SPX"


@pytest.mark.asyncio
async def test_get_darkpool_levels_endpoint(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(
        return_value=RestResult(
            data={"data": {"ticker": "SPY", "levels": [{"price_usd": 600.0, "volume": 120000}]}}
        )
    )
    dp = await client.get_darkpool_levels("SPY")
    assert dp["ticker"] == "SPY"
    assert client.request_json.call_args.args == ("GET", "/v1/darkpool/volume-price-levels/SPY")


@pytest.mark.asyncio
async def test_poller_spx_chain_writes_and_publishes_snapshot(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\n", encoding="utf-8")
    cfg = load_config(env_file)
    rest = AsyncMock()
    rest.get_chain_snapshot.return_value = {
        "ticker": "SPX",
        "contracts": [{"strike_usd": 7300, "open_interest": 100}],
    }
    published: list = []
    relay = MagicMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_spx_chain_once()
    finally:
        poller.close()
    assert len(published) == 1
    assert published[0][0][0] == "chain_snapshot"
    assert published[0][1]["ticker"] == "SPX"
    assert list((tmp_path / "raw").rglob("rest_chain_snapshot.jsonl"))


@pytest.mark.asyncio
async def test_poller_spx_chain_fallback_to_chain_greeks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\nSPX_CHAIN_SOURCE=chain_greeks\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("SPX_CHAIN_SOURCE", raising=False)
    cfg = load_config(env_file)
    assert cfg.spx_chain_source == "chain_greeks"
    rest = AsyncMock()
    rest.get_chain_greeks.return_value = {"ticker": "SPX", "contracts": [{"strike_usd": 7300}]}
    published: list = []
    relay = MagicMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_spx_chain_once()
    finally:
        poller.close()
    rest.get_chain_greeks.assert_awaited_once()
    rest.get_chain_snapshot.assert_not_awaited()
    assert published[0][0][0] == "chain_greeks"


@pytest.mark.asyncio
async def test_poller_spx_gex_once_writes_and_publishes_spy_darkpool_levels(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\n", encoding="utf-8")
    cfg = load_config(env_file)
    rest = AsyncMock()
    rest.get_dealer_gex_snapshot.return_value = RestResult(
        data={"data": {"ticker": "SPX", "spot_usd": 6050.0}}
    )
    rest.get_dealer_heatmap_snapshot.return_value = RestResult(
        data={"data": {"ticker": "SPX", "expirations": ["2099-12-07"]}}
    )
    rest.get_darkpool_levels.return_value = {
        "ticker": "SPY",
        "levels": [{"price_usd": 605.0, "total_volume": 250000}],
    }
    published: list = []
    relay = MagicMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_spx_gex_once()
    finally:
        poller.close()

    rest.get_darkpool_levels.assert_awaited_once_with("SPY")
    assert [p[0][0] for p in published] == [
        "dealer_heatmap",
        "dealer_gex",
        "darkpool_levels",
    ]
    dp_events = [p for p in published if p[0][0] == "darkpool_levels"]
    assert len(dp_events) == 1
    assert dp_events[0][1]["ticker"] == "SPY"
    assert list((tmp_path / "raw").rglob("rest_darkpool_levels.jsonl"))


@pytest.mark.asyncio
async def test_poller_spx_once_calls_both_gex_and_chain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\n", encoding="utf-8")
    monkeypatch.delenv("SPX_CHAIN_SOURCE", raising=False)
    cfg = load_config(env_file)
    rest = AsyncMock()
    rest.get_dealer_gex_snapshot.return_value = RestResult(data={"data": {"ticker": "SPX"}})
    rest.get_dealer_heatmap_snapshot.return_value = RestResult(data={"data": {"ticker": "SPX"}})
    rest.get_darkpool_levels.return_value = {"ticker": "SPY", "levels": [{"price_usd": 600.0}]}
    rest.get_chain_snapshot.return_value = {"ticker": "SPX", "contracts": []}
    poller = IntradayPoller(cfg, rest)
    try:
        await poller.poll_spx_once()
    finally:
        poller.close()
    rest.get_dealer_gex_snapshot.assert_awaited_once_with("SPX")
    rest.get_dealer_heatmap_snapshot.assert_awaited_once_with("SPX")
    rest.get_darkpool_levels.assert_awaited_once_with("SPY")
    rest.get_chain_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_poller_darkpool_handles_404_gracefully(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\nPOLL_EQUITY_TICKERS=TSLA\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    rest = AsyncMock()
    rest.get_dealer_gex_snapshot.return_value = RestResult(data=None, not_modified=True, status_code=304)
    rest.get_dealer_heatmap_snapshot.return_value = RestResult(
        data={"data": {"expirations": ["2099-12-07", "2099-12-14"]}}
    )
    rest.get_chain_greeks.return_value = {"contracts": []}
    req = httpx.Request("GET", "https://api.yehangshe.com/v1/darkpool/volume-price-levels/TSLA")
    resp = httpx.Response(404, request=req)
    rest.get_darkpool_levels.side_effect = httpx.HTTPStatusError("404", request=req, response=resp)

    published: list = []
    relay = MagicMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))
    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_equities_once()
    finally:
        poller.close()

    rest.get_darkpool_levels.assert_awaited_once_with("TSLA")
    assert not any(p[0][0] == "darkpool_levels" for p in published)


@pytest.mark.asyncio
async def test_spx_chain_greeks_sidecar_isolated_storage_and_no_relay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        (
            f"YHS_REST_API_KEY=sk_live_r\n"
            f"DATA_DIR={tmp_path.as_posix()}\n"
            f"SPX_CHAIN_GREEKS_SIDECAR_ENABLED=true\n"
            f"SPX_CHAIN_GREEKS_INTERVAL_SEC=60\n"
            f"SPX_CHAIN_GREEKS_ORDER=all\n"
            f"SPX_CHAIN_GREEKS_EXPIRIES=2\n"
            f"SPX_CHAIN_GREEKS_PAGE_LIMIT=1000\n"
        ),
        encoding="utf-8",
    )
    for k in (
        "SPX_CHAIN_GREEKS_SIDECAR_ENABLED",
        "SPX_CHAIN_GREEKS_INTERVAL_SEC",
        "SPX_CHAIN_GREEKS_ORDER",
        "SPX_CHAIN_GREEKS_EXPIRIES",
        "SPX_CHAIN_GREEKS_PAGE_LIMIT",
    ):
        monkeypatch.delenv(k, raising=False)
    cfg = load_config(env_file)
    assert cfg.spx_chain_greeks_sidecar_enabled is True
    assert cfg.spx_chain_greeks_interval_sec == 60
    assert cfg.spx_chain_greeks_order == "all"
    assert cfg.spx_chain_greeks_expiries == 2
    assert cfg.spx_chain_greeks_page_limit == 1000

    rest = AsyncMock()
    rest.get_expiry_breakdown.return_value = {
        "expiries": [
            {"expiry": "2099-12-09"},
            {"expiry": "2099-12-10"},
            {"expiry": "2099-12-11"},
        ]
    }
    rest.get_chain_greeks.return_value = {
        "ticker": "SPX",
        "order": "all",
        "contracts": [{"strike_usd": 7240, "vanna": 0.0186, "speed": 0.0}],
    }

    published: list = []
    relay = MagicMock()
    relay.publish = lambda *a, **kw: published.append((a, kw))

    poller = IntradayPoller(cfg, rest, relay=relay)
    try:
        await poller.poll_spx_chain_greeks_sidecar_once()
    finally:
        poller.close()

    assert rest.get_chain_greeks.await_count == 2
    calls = rest.get_chain_greeks.await_args_list
    assert calls[0].args == ("SPX", today_et_str())
    assert calls[0].kwargs == {
        "model": "bs",
        "order": "all",
        "limit": 1000,
        "max_restarts": 0,
    }
    assert calls[1].args == ("SPX", "2099-12-09")
    assert calls[1].kwargs == {
        "model": "bs",
        "order": "all",
        "limit": 1000,
        "max_restarts": 0,
    }
    assert published == []
    assert list((tmp_path / "raw").rglob("rest_spx_chain_greeks.jsonl"))
    assert not list((tmp_path / "raw").rglob("rest_chain_greeks.jsonl"))
    assert not list((tmp_path / "raw").rglob("rest_chain_snapshot.jsonl"))


@pytest.mark.asyncio
async def test_get_chain_greeks_restarts_pagination_on_stale_cursor(tmp_path: Path):
    """HTTP 400 stale-snapshot cursor must cleanly restart pagination from page 1."""
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_REST_API_KEY=sk_live_r\nDATA_DIR={tmp_path.as_posix()}\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    client = YhsRestClient(cfg)

    req = httpx.Request("GET", "https://api.yehangshe.com/v1/options/chain-greeks/SPX")
    stale_resp = httpx.Response(
        400,
        request=req,
        json={
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "cursor no longer matches the current snapshot; restart pagination",
            }
        },
    )
    stale_exc = httpx.HTTPStatusError("400 Bad Request", request=req, response=stale_resp)

    seen_params: list[dict] = []
    call_idx = 0

    async def fake_request_json(method, path, *, params=None, **kwargs):
        nonlocal call_idx
        call_idx += 1
        seen_params.append(dict(params or {}))
        if call_idx == 1:
            return RestResult(
                data={
                    "data": {"ticker": "SPX", "contracts": [{"strike_usd": 7000}]},
                    "_meta": {"next_cursor": "cur_snap1_p2"},
                },
                not_modified=False,
                status_code=200,
            )
        if call_idx == 2:
            raise stale_exc
        if call_idx == 3:
            return RestResult(
                data={
                    "data": {"ticker": "SPX", "contracts": [{"strike_usd": 7005}]},
                    "_meta": {"next_cursor": "cur_snap2_p2"},
                },
                not_modified=False,
                status_code=200,
            )
        return RestResult(
            data={
                "data": {"ticker": "SPX", "contracts": [{"strike_usd": 7010}]},
                "_meta": {"next_cursor": None},
            },
            not_modified=False,
            status_code=200,
        )

    client.request_json = fake_request_json  # type: ignore[method-assign]
    result = await client.get_chain_greeks("SPX", "2026-12-11", model="bs", order="all", limit=1000)

    assert len(seen_params) == 4
    assert "cursor" not in seen_params[0]
    assert seen_params[1]["cursor"] == "cur_snap1_p2"
    assert "cursor" not in seen_params[2]
    assert seen_params[3]["cursor"] == "cur_snap2_p2"
    assert [c["strike_usd"] for c in result["contracts"]] == [7005, 7010]
    assert result["returned_contracts"] == 2


@pytest.mark.asyncio
async def test_get_chain_greeks_respects_max_pages(tmp_path: Path) -> None:
    """get_chain_greeks must stop at max_pages to cap 5-unit/page quota burn."""
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_REST_API_KEY=sk_live_r\n", encoding="utf-8")
    client = YhsRestClient(load_config(env_file))
    client.request_json = AsyncMock(
        side_effect=[
            RestResult(data={"data": {"contracts": [{"strike_usd": 7000}]}, "_meta": {"next_cursor": "c2"}}),
            RestResult(data={"data": {"contracts": [{"strike_usd": 7005}]}, "_meta": {"next_cursor": "c3"}}),
            RestResult(data={"data": {"contracts": [{"strike_usd": 7010}]}, "_meta": {"next_cursor": None}}),
        ]
    )
    res = await client.get_chain_greeks("SPX", "2026-12-14", max_pages=2)
    assert client.request_json.await_count == 2
    assert [c["strike_usd"] for c in res["contracts"]] == [7000, 7005]
    assert res["returned_contracts"] == 2
