from __future__ import annotations

import asyncio
import json
import re
import subprocess
from pathlib import Path
from unittest.mock import patch

import duckdb
import httpx
import pytest

from core.engine.feeds import ParquetReplayFeed, RelayLiveFeed
from core.engine.runtime import CoreEngine
from core.engine.schemas import EventEnvelope, parse_utc_ts
from core.options_math.bsm import bsm_greeks, tau_years_act365


class _InMemoryWs:
    """Async WebSocket double delivering queued JSON frames without TCP sockets."""

    def __init__(self, frames: asyncio.Queue[str]) -> None:
        self._frames = frames

    async def __aenter__(self) -> _InMemoryWs:
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None

    async def recv(self) -> str:
        return await self._frames.get()


def _synthetic_chain_contracts(
    spot: float = 6000.0,
    sigma: float = 0.22,
    seconds_to_close: float = 4.0 * 3600.0,
    expiration: str = "2026-12-08",
) -> list[dict]:
    tau = tau_years_act365(seconds_to_close)
    contracts: list[dict] = []
    for k in range(int(spot) - 100, int(spot) + 105, 5):
        kf = float(k)
        for right in ("C", "P"):
            g = bsm_greeks(spot, kf, tau, sigma, right)
            px = g["price"]
            spread = max(0.10, min(0.40, px * 0.01))
            bid = max(0.05, px - 0.5 * spread)
            ask = bid + spread
            contracts.append(
                {
                    "contract_symbol": f"SPXW261208{right}{int(kf * 1000):08d}",
                    "strike_usd": kf,
                    "right": right,
                    "bid_usd": round(bid, 2),
                    "ask_usd": round(ask, 2),
                    "open_interest": 1000 if abs(kf - spot) <= 50 else 300,
                    "implied_vol_pct": sigma,
                    "delta": g["delta"],
                    "gamma": g["gamma"],
                    "underlying_price_usd": spot,
                    "expiration": expiration,
                }
            )
    return contracts


def test_core_engine_default_keeps_6_overlays_and_exposes_get_spatial_field() -> None:
    expected_m1_keys = {
        "gex_walls",
        "em_bands",
        "vwap",
        "cp_net_flow",
        "right_profile",
        "darkpool_levels",
    }

    default_engine = CoreEngine()
    assert set(default_engine.get_state("SPX")["overlays"].keys()) == expected_m1_keys

    overlay_engine = CoreEngine(enable_spatial_field_overlay=True)
    overlay_state = overlay_engine.get_state("SPX")
    assert set(overlay_state["overlays"].keys()) == expected_m1_keys | {"spatial_field"}
    assert overlay_state["overlays"]["spatial_field"]["schema_version"] == "spatial_field.v1"

    # Populate spot, SPY ratio, and SPY darkpool levels on both engines and verify nearest_darkpool_usd
    events = [
        EventEnvelope(
            seq=1,
            channel="index_price",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-08T14:30:05Z"),
            data={"index_points": 6000.0, "as_of": "2026-12-08T14:30:05Z"},
        ),
        EventEnvelope(
            seq=2,
            channel="stock_trades",
            ticker="SPY",
            ts_utc=parse_utc_ts("2026-12-08T14:30:06Z"),
            data={"price_usd": 600.0, "size": 500, "reported_at": "2026-12-08T14:30:06Z"},
        ),
        EventEnvelope(
            seq=3,
            channel="darkpool_levels",
            ticker="SPY",
            ts_utc=parse_utc_ts("2026-12-08T14:30:10Z"),
            data={
                "ticker": "SPY",
                "data": {
                    "as_of": "2026-12-08T14:30:10Z",
                    "levels": [
                        {"price_usd": 600.4, "off_volume": 300_000, "lit_volume": 20_000},
                        {"price_usd": 602.0, "off_volume": 200_000, "lit_volume": 10_000},
                    ],
                },
            },
        ),
    ]
    for eng in (default_engine, overlay_engine):
        eng.on_events(events)
        sf = eng.get_spatial_field("SPX")
        assert sf["schema_version"] == "spatial_field.v1"
        assert sf["spot_usd"] == pytest.approx(6000.0)
        assert sf["synthesis"]["nearest_darkpool_usd"] == pytest.approx(6004.0)

    # Also verify overlay mode matches get_spatial_field and reset() clears both engines
    assert overlay_engine.get_state("SPX")["overlays"]["spatial_field"]["synthesis"][
        "nearest_darkpool_usd"
    ] == pytest.approx(6004.0)

    default_engine.reset()
    overlay_engine.reset()
    assert default_engine.get_spatial_field("SPX")["spot_usd"] is None
    assert overlay_engine.get_spatial_field("SPX")["spot_usd"] is None


def test_core_engine_routes_pro_plus_matrix_and_live_gex_without_polluting_m1_gex() -> None:
    engine = CoreEngine(spatial_track_mode="auto")

    # 1. Seed spot + Pro dealer_heatmap + Pro dealer_gex
    engine.on_events(
        [
            EventEnvelope(
                seq=1,
                channel="index_price",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:30:00Z"),
                data={"index_points": 6000.0, "as_of": "2026-12-08T14:30:00Z"},
            ),
            EventEnvelope(
                seq=2,
                channel="dealer_heatmap",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:31:00Z"),
                data={
                    "ticker": "SPX",
                    "data": {
                        "generated_at": "2026-12-08T14:31:00Z",
                        "spot_usd": 6000.0,
                        "expirations": ["2026-12-08"],
                        "cells": [
                            {"strike_usd": 5975.0, "expiration": "2026-12-08", "net_dealer_gex_usd": -100_000_000.0},
                            {"strike_usd": 6000.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 120_000_000.0},
                            {"strike_usd": 6025.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 150_000_000.0},
                        ],
                    },
                },
            ),
            EventEnvelope(
                seq=3,
                channel="dealer_gex",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:31:05Z"),
                data={
                    "ticker": "SPX",
                    "data": {
                        "snapshot_at": "2026-12-08T14:31:05Z",
                        "spot_usd": 6000.0,
                        "summary": {
                            "total_gex_usd": 50_000_000.0,
                            "king_strike_usd": 6000.0,
                            "gamma_flip_usd": 5990.0,
                            "call_wall_strike_usd": 6025.0,
                            "put_wall_strike_usd": 5975.0,
                        },
                    },
                },
            ),
        ]
    )

    m1_before = engine.gex.latest("SPX")
    assert m1_before is not None
    assert m1_before.total_gex_usd == pytest.approx(50_000_000.0)
    assert m1_before.call_wall == pytest.approx(6025.0)
    assert m1_before.put_wall == pytest.approx(5975.0)
    assert m1_before.king_strike == pytest.approx(6000.0)
    assert engine.get_spatial_field("SPX")["active_track"] == "pro"

    # 2. Feed Pro+ capabilities, 2D matrix dealer_heatmap_live_gex, dealer_gex_live, and vex (no-op)
    engine.on_events(
        [
            EventEnvelope(
                seq=0,
                channel="capabilities",
                ticker="",
                ts_utc=parse_utc_ts("2026-12-08T14:32:00Z"),
                data={
                    "pro_plus": {
                        "channels": {
                            "dealer_gex_live": "active",
                            "dealer_heatmap_live_gex": "active",
                            "dealer_heatmap_live_vex": "tier_unavailable",
                        }
                    }
                },
            ),
            EventEnvelope(
                seq=4,
                channel="dealer_heatmap_live_gex",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:32:00Z"),
                data={
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "generated_at": "2026-12-08T14:32:00Z",
                        "spot_usd": 6010.0,
                        "expirations": ["2026-12-08", "2026-12-09"],
                        "strikes_usd": [
                            [5960.0, 6010.0, 6060.0],
                            [5950.0, 6050.0],
                        ],
                        "net_usd": [
                            [-220_000_000.0, 310_000_000.0, 420_000_000.0],
                            [-50_000_000.0, 90_000_000.0],
                        ],
                    },
                },
            ),
            EventEnvelope(
                seq=5,
                channel="dealer_gex_live",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:32:05Z"),
                data={
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "snapshot_at": "2026-12-08T14:32:05Z",
                        "spot_usd": 6010.0,
                        "summary": {
                            "total_gex_usd": 88_000_000.0,
                            "king_strike_usd": 6010.0,
                            "gamma_flip_usd": 5985.0,
                            "call_wall_strike_usd": 6060.0,
                            "put_wall_strike_usd": 5960.0,
                        },
                    },
                },
            ),
            EventEnvelope(
                seq=6,
                channel="dealer_heatmap_live_vex",
                ticker="SPX",
                ts_utc=parse_utc_ts("2026-12-08T14:32:06Z"),
                data={
                    "ticker": "SPX",
                    "metric": "vex",
                    "data": {
                        "generated_at": "2026-12-08T14:32:06Z",
                        "spot_usd": 6010.0,
                        "expirations": ["2026-12-08"],
                        "strikes_usd": [[5900.0, 6100.0]],
                        "net_usd": [[-999_000_000.0, 999_000_000.0]],
                    },
                },
            ),
        ]
    )

    # M1 GexFusionEngine MUST remain completely untouched (only Pro values)
    m1_after = engine.gex.latest("SPX")
    assert m1_after is not None
    assert m1_after.total_gex_usd == pytest.approx(50_000_000.0)
    assert m1_after.call_wall == pytest.approx(6025.0)
    assert m1_after.put_wall == pytest.approx(5975.0)
    assert m1_after.king_strike == pytest.approx(6000.0)
    assert set(m1_after.dealer_profile.keys()) == {5975.0, 6000.0, 6025.0}

    # SpatialFieldEngine reflects Pro+ 2D matrix & live GEX
    sf = engine.get_spatial_field("SPX")
    assert sf["active_track"] == "pro_plus"
    assert sf["capabilities"]["dealer_gex_live"] == "active"
    assert sf["capabilities"]["dealer_heatmap_live_gex"] == "active"
    hg = sf["hybrid_gex"]
    assert hg is not None
    assert hg["orb_total_gex_usd"] == pytest.approx(88_000_000.0)
    assert hg["call_wall"] == pytest.approx(6060.0)
    assert hg["put_wall"] == pytest.approx(5960.0)
    assert set(hg["hybrid_profile"].keys()) == {"5960.0", "6010.0", "6060.0"}
    assert hg["hybrid_profile"]["5960.0"] == pytest.approx(-220_000_000.0, rel=1e-3)
    assert hg["hybrid_profile"]["6060.0"] == pytest.approx(420_000_000.0, rel=1e-3)

    # 3. Also test flat cells[] fallback on dealer_heatmap_live_gex
    engine.on_event(
        EventEnvelope(
            seq=7,
            channel="dealer_heatmap_live_gex",
            ticker="SPX",
            ts_utc=parse_utc_ts("2026-12-08T14:33:00Z"),
            data={
                "ticker": "SPX",
                "data": {
                    "generated_at": "2026-12-08T14:33:00Z",
                    "spot_usd": 6010.0,
                    "expirations": ["2026-12-08"],
                    "cells": [
                        {"strike_usd": 5955.0, "expiration": "2026-12-08", "net_dealer_gex_usd": -300_000_000.0},
                        {"strike_usd": 6065.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 500_000_000.0},
                    ],
                },
            },
        )
    )
    sf_flat = engine.get_spatial_field("SPX")
    assert set(sf_flat["hybrid_gex"]["hybrid_profile"].keys()) == {"5955.0", "6065.0"}
    assert sf_flat["hybrid_gex"]["hybrid_profile"]["6065.0"] == pytest.approx(500_000_000.0)
    assert set(engine.gex.latest("SPX").dealer_profile.keys()) == {5975.0, 6000.0, 6025.0}


def test_core_engine_bootstrap_hydrates_spatial_field() -> None:
    engine = CoreEngine()
    contracts = _synthetic_chain_contracts(
        spot=6000.0,
        sigma=0.22,
        seconds_to_close=4.0 * 3600.0,
        expiration="2026-12-08",
    )
    engine.hydrate_from_bootstrap(
        {
            "session_date": "2026-12-08",
            "ticker": "SPX",
            "last_seq": 42,
            "ts_utc": "2026-12-08T17:00:00Z",
            "bars_1m": {
                "SPX": [
                    {
                        "bar_start_utc": "2026-12-08T16:59:00Z",
                        "bar_end_utc": "2026-12-08T17:00:00Z",
                        "open": 5998.0,
                        "high": 6002.0,
                        "low": 5997.0,
                        "close": 6000.0,
                        "volume": 0,
                    }
                ]
            },
            "latest_chain_snapshot": {
                "expiration": "2026-12-08",
                "data": {
                    "underlying_price_usd": 6000.0,
                    "quote_as_of": "2026-12-08T17:00:00Z",
                    "contracts": contracts,
                },
            },
            "latest_heatmap": {
                "ticker": "SPX",
                "data": {
                    "generated_at": "2026-12-08T17:00:00Z",
                    "spot_usd": 6000.0,
                    "expirations": ["2026-12-08"],
                    "cells": [
                        {"strike_usd": 5970.0, "expiration": "2026-12-08", "net_dealer_gex_usd": -180_000_000.0},
                        {"strike_usd": 6000.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 220_000_000.0},
                        {"strike_usd": 6030.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 250_000_000.0},
                    ],
                },
            },
            "dealer_gex_history": [
                {
                    "ticker": "SPX",
                    "data": {
                        "snapshot_at": "2026-12-08T17:00:00Z",
                        "spot_usd": 6000.0,
                        "summary": {
                            "total_gex_usd": 65_000_000.0,
                            "king_strike_usd": 6000.0,
                            "gamma_flip_usd": 5985.0,
                            "call_wall_strike_usd": 6030.0,
                            "put_wall_strike_usd": 5970.0,
                        },
                    },
                }
            ],
        }
    )

    sf = engine.get_spatial_field("SPX")
    assert sf["schema_version"] == "spatial_field.v1"
    assert sf["active_track"] == "pro"
    assert sf["hybrid_gex"] is not None
    assert sf["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(65_000_000.0)
    assert sf["hybrid_gex"]["call_wall"] == pytest.approx(6030.0)
    assert sf["hybrid_gex"]["put_wall"] == pytest.approx(5970.0)
    assert sf["rnd_cone"]["latest"] is not None
    assert 5980.0 <= sf["rnd_cone"]["latest"]["mode_strike"] <= 6020.0
    assert sf["synthesis"]["spot_rnd_percentile"] is not None


def _write_json_table_to_parquet(
    con: duckdb.DuckDBPyConnection,
    tmp_json: Path,
    parquet_path: Path,
    records: list[dict],
) -> None:
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_json.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    con.execute(
        f"""
        COPY (
            SELECT * FROM read_json_auto('{tmp_json.as_posix()}', format='newline_delimited')
        ) TO '{parquet_path.as_posix()}' (FORMAT PARQUET)
        """
    )


def test_parquet_replay_feed_optional_pro_plus_tables(tmp_path: Path) -> None:
    session_date = "2026-12-08"
    archive_with_pp = tmp_path / "archive_with_pp"
    archive_pro_only = tmp_path / "archive_pro_only"
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    con = duckdb.connect(":memory:")
    try:
        for base in (archive_with_pp, archive_pro_only):
            idx_dir = base / "ws_index_price" / f"session_date={session_date}"
            idx_dir.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""
                COPY (
                    SELECT 'SPX' AS ticker, TIMESTAMP '2026-12-08 14:30:05' AS as_of, 6000.0 AS index_points
                    UNION ALL
                    SELECT 'SPX' AS ticker, TIMESTAMP '2026-12-08 14:32:00' AS as_of, 6005.0 AS index_points
                ) TO '{(idx_dir / "part-0.parquet").as_posix()}' (FORMAT PARQUET)
                """
            )
            _write_json_table_to_parquet(
                con,
                scratch / f"{base.name}_hm.jsonl",
                base / "rest_dealer_heatmap" / f"session_date={session_date}" / "part-0.parquet",
                [
                    {
                        "_polled_at": "2026-12-08T14:31:00Z",
                        "ticker": "SPX",
                        "data": {
                            "generated_at": "2026-12-08T14:31:00Z",
                            "spot_usd": 6000.0,
                            "expirations": ["2026-12-08"],
                            "cells": [
                                {"strike_usd": 5975.0, "expiration": "2026-12-08", "net_dealer_gex_usd": -100_000_000.0},
                                {"strike_usd": 6025.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 140_000_000.0},
                            ],
                        },
                    }
                ],
            )
            _write_json_table_to_parquet(
                con,
                scratch / f"{base.name}_gex.jsonl",
                base / "rest_dealer_gex" / f"session_date={session_date}" / "part-0.parquet",
                [
                    {
                        "_polled_at": "2026-12-08T14:31:00Z",
                        "ticker": "SPX",
                        "data": {
                            "snapshot_at": "2026-12-08T14:31:00Z",
                            "spot_usd": 6000.0,
                            "summary": {
                                "total_gex_usd": 45_000_000.0,
                                "king_strike_usd": 6000.0,
                                "gamma_flip_usd": 5990.0,
                                "call_wall_strike_usd": 6025.0,
                                "put_wall_strike_usd": 5975.0,
                            },
                        },
                    }
                ],
            )

        # Add Pro+ tables ONLY to archive_with_pp
        _write_json_table_to_parquet(
            con,
            scratch / "pp_hm.jsonl",
            archive_with_pp / "rest_dealer_heatmap_live_gex" / f"session_date={session_date}" / "part-0.parquet",
            [
                {
                    "_polled_at": "2026-12-08T14:32:00Z",
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "generated_at": "2026-12-08T14:32:00Z",
                        "spot_usd": 6005.0,
                        "expirations": ["2026-12-08", "2026-12-09"],
                        "strikes_usd": [[5960.0, 6005.0, 6050.0], [5950.0, 6050.0]],
                        "net_usd": [[-200_000_000.0, 260_000_000.0, 350_000_000.0], [-40_000_000.0, 80_000_000.0]],
                    },
                }
            ],
        )
        _write_json_table_to_parquet(
            con,
            scratch / "pp_gex.jsonl",
            archive_with_pp / "rest_dealer_gex_live" / f"session_date={session_date}" / "part-0.parquet",
            [
                {
                    "_polled_at": "2026-12-08T14:32:00Z",
                    "ticker": "SPX",
                    "metric": "gex",
                    "data": {
                        "snapshot_at": "2026-12-08T14:32:00Z",
                        "spot_usd": 6005.0,
                        "summary": {
                            "total_gex_usd": 77_000_000.0,
                            "king_strike_usd": 6005.0,
                            "gamma_flip_usd": 5980.0,
                            "call_wall_strike_usd": 6050.0,
                            "put_wall_strike_usd": 5960.0,
                        },
                    },
                }
            ],
        )
    finally:
        con.close()

    # Case 1: Pro+ tables present + include_pro_plus=True -> pro_plus
    eng1 = CoreEngine()
    with ParquetReplayFeed(
        archive_with_pp, eng1, session_date=session_date, tickers=("SPX",), include_pro_plus=True
    ) as feed1:
        feed1.step_until(parse_utc_ts("2026-12-08T14:33:00Z"))
    sf1 = eng1.get_spatial_field("SPX")
    assert sf1["active_track"] == "pro_plus"
    assert sf1["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(77_000_000.0)
    assert eng1.gex.latest("SPX").total_gex_usd == pytest.approx(45_000_000.0)

    # Case 2: Pro+ tables absent + include_pro_plus=True -> degrades cleanly to pro
    eng2 = CoreEngine()
    with ParquetReplayFeed(
        archive_pro_only, eng2, session_date=session_date, tickers=("SPX",), include_pro_plus=True
    ) as feed2:
        feed2.step_until(parse_utc_ts("2026-12-08T14:33:00Z"))
    sf2 = eng2.get_spatial_field("SPX")
    assert sf2["active_track"] == "pro"
    assert sf2["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(45_000_000.0)

    # Case 3: Pro+ tables present + include_pro_plus=False -> skips Pro+ tables
    eng3 = CoreEngine()
    with ParquetReplayFeed(
        archive_with_pp, eng3, session_date=session_date, tickers=("SPX",), include_pro_plus=False
    ) as feed3:
        feed3.step_until(parse_utc_ts("2026-12-08T14:33:00Z"))
    sf3 = eng3.get_spatial_field("SPX")
    assert sf3["active_track"] == "pro"
    assert sf3["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(45_000_000.0)


@pytest.mark.asyncio
async def test_relay_live_feed_capabilities_and_pro_plus_snapshot_warmup_tolerant_to_404() -> None:
    bootstrap_payload = {
        "enabled": True,
        "session_date": "2026-12-08",
        "ticker": "SPX",
        "last_seq": 50,
        "ts_utc": "2026-12-08T14:31:00Z",
        "bars_1m": {
            "SPX": [
                {
                    "bar_start_utc": "2026-12-08T14:30:00Z",
                    "bar_end_utc": "2026-12-08T14:31:00Z",
                    "open": 6000.0,
                    "high": 6004.0,
                    "low": 5999.0,
                    "close": 6002.0,
                    "volume": 0,
                }
            ]
        },
        "latest_heatmap": {
            "ticker": "SPX",
            "data": {
                "generated_at": "2026-12-08T14:31:00Z",
                "spot_usd": 6002.0,
                "expirations": ["2026-12-08"],
                "cells": [
                    {"strike_usd": 5975.0, "expiration": "2026-12-08", "net_dealer_gex_usd": -100_000_000.0},
                    {"strike_usd": 6025.0, "expiration": "2026-12-08", "net_dealer_gex_usd": 140_000_000.0},
                ],
            },
        },
        "dealer_gex_history": [
            {
                "ticker": "SPX",
                "data": {
                    "snapshot_at": "2026-12-08T14:31:00Z",
                    "spot_usd": 6002.0,
                    "summary": {
                        "total_gex_usd": 40_000_000.0,
                        "king_strike_usd": 6000.0,
                        "gamma_flip_usd": 5990.0,
                        "call_wall_strike_usd": 6025.0,
                        "put_wall_strike_usd": 5975.0,
                    },
                },
            }
        ],
    }
    capabilities_payload = {
        "pro_plus": {
            "channels": {
                "dealer_gex_live": "active",
                "dealer_heatmap_live_gex": "active",
                "dealer_heatmap_live_vex": "disabled",
            }
        }
    }
    snapshots_payload = {
        "snapshots": [
            {
                "seq": 99,  # Must be applied with seq=0 so bootstrap last_applied_seq=50 is untouched!
                "channel": "dealer_gex_live",
                "ticker": "SPX",
                "ts_utc": "2026-12-08T14:31:10Z",
                "data": {
                    "ticker": "SPX",
                    "data": {
                        "snapshot_at": "2026-12-08T14:31:10Z",
                        "spot_usd": 6002.0,
                        "summary": {
                            "total_gex_usd": 92_000_000.0,
                            "king_strike_usd": 6005.0,
                            "gamma_flip_usd": 5985.0,
                            "call_wall_strike_usd": 6050.0,
                            "put_wall_strike_usd": 5960.0,
                        },
                    },
                },
            },
            {
                "seq": 98,
                "channel": "dealer_heatmap_live_gex",
                "ticker": "SPX",
                "ts_utc": "2026-12-08T14:31:09Z",
                "data": {
                    "ticker": "SPX",
                    "data": {
                        "generated_at": "2026-12-08T14:31:09Z",
                        "spot_usd": 6002.0,
                        "expirations": ["2026-12-08"],
                        "strikes_usd": [[5960.0, 6005.0, 6050.0]],
                        "net_usd": [[-190_000_000.0, 270_000_000.0, 380_000_000.0]],
                    },
                },
            },
            {
                "seq": 100,
                "channel": "dealer_gex",  # Non-Pro+ channel in /snapshots MUST NOT re-apply during bootstrap warmup
                "ticker": "SPX",
                "ts_utc": "2026-12-08T14:31:15Z",
                "data": {
                    "ticker": "SPX",
                    "data": {
                        "snapshot_at": "2026-12-08T14:31:15Z",
                        "spot_usd": 6002.0,
                        "summary": {"total_gex_usd": 999_000_000.0},
                    },
                },
            },
        ]
    }

    real_async_client = httpx.AsyncClient

    # Subcase A: 200 for /bootstrap/SPX, /capabilities, /snapshots
    async def _handler_200(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/bootstrap/SPX":
            return httpx.Response(200, json=bootstrap_payload)
        if path == "/capabilities":
            return httpx.Response(200, json=capabilities_payload)
        if path == "/snapshots":
            return httpx.Response(200, json=snapshots_payload)
        return httpx.Response(404)

    ws_frames_a: asyncio.Queue[str] = asyncio.Queue()
    await ws_frames_a.put(
        json.dumps(
            {
                "seq": 51,
                "channel": "index_price",
                "ticker": "SPX",
                "ts_utc": "2026-12-08T14:31:20Z",
                "data": {"index_points": 6006.0, "as_of": "2026-12-08T14:31:20Z"},
            }
        )
    )

    eng_a = CoreEngine()
    feed_a = RelayLiveFeed("ws://127.0.0.1:8765/relay", eng_a, tickers=("SPX",))
    done_a = asyncio.Event()

    async def _on_upd_a(_sigs: list) -> None:
        if eng_a.last_applied_seq >= 51:
            done_a.set()

    transport_a = httpx.MockTransport(_handler_200)

    def _client_a(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport_a
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    stop_a = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames_a)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_a),
    ):
        task_a = asyncio.create_task(feed_a.run(stop_a, on_update=_on_upd_a))
        try:
            await asyncio.wait_for(done_a.wait(), timeout=2.0)
            assert eng_a.last_applied_seq == 51
            # Non-Pro+ /snapshots dealer_gex (999M) was skipped; M1 still has bootstrap 40M
            assert eng_a.gex.latest("SPX").total_gex_usd == pytest.approx(40_000_000.0)
            sf_a = eng_a.get_spatial_field("SPX")
            assert sf_a["active_track"] == "pro_plus"
            assert sf_a["capabilities"]["dealer_gex_live"] == "active"
            assert sf_a["capabilities"]["dealer_heatmap_live_gex"] == "active"
            assert sf_a["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(92_000_000.0)
            assert sf_a["spot_usd"] == pytest.approx(6006.0)
        finally:
            stop_a.set()
            await asyncio.wait_for(task_a, timeout=2.0)

    # Subcase B: 404 for /capabilities and /snapshots -> silent degradation, bootstrap cutover intact
    async def _handler_404(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/bootstrap/SPX":
            return httpx.Response(200, json=bootstrap_payload)
        return httpx.Response(404)

    ws_frames_b: asyncio.Queue[str] = asyncio.Queue()
    await ws_frames_b.put(
        json.dumps(
            {
                "seq": 51,
                "channel": "index_price",
                "ticker": "SPX",
                "ts_utc": "2026-12-08T14:31:20Z",
                "data": {"index_points": 6008.0, "as_of": "2026-12-08T14:31:20Z"},
            }
        )
    )

    eng_b = CoreEngine()
    feed_b = RelayLiveFeed("ws://127.0.0.1:8765/relay", eng_b, tickers=("SPX",))
    done_b = asyncio.Event()

    async def _on_upd_b(_sigs: list) -> None:
        if eng_b.last_applied_seq >= 51:
            done_b.set()

    transport_b = httpx.MockTransport(_handler_404)

    def _client_b(*args: object, **kwargs: object) -> httpx.AsyncClient:
        kwargs["transport"] = transport_b
        return real_async_client(*args, **kwargs)  # type: ignore[arg-type]

    stop_b = asyncio.Event()
    with (
        patch("core.engine.feeds.websockets.connect", return_value=_InMemoryWs(ws_frames_b)),
        patch("core.engine.feeds.httpx.AsyncClient", side_effect=_client_b),
    ):
        task_b = asyncio.create_task(feed_b.run(stop_b, on_update=_on_upd_b))
        try:
            await asyncio.wait_for(done_b.wait(), timeout=2.0)
            assert eng_b.last_applied_seq == 51
            sf_b = eng_b.get_spatial_field("SPX")
            assert sf_b["active_track"] == "pro"
            assert sf_b["capabilities"]["dealer_gex_live"] == "unknown"
            assert sf_b["hybrid_gex"]["orb_total_gex_usd"] == pytest.approx(40_000_000.0)
            assert sf_b["spot_usd"] == pytest.approx(6008.0)
        finally:
            stop_b.set()
            await asyncio.wait_for(task_b, timeout=2.0)


def _resolve_real_archive_root(session_date: str) -> Path | None:
    """Locate data_lake/archive containing `session_date`, supporting linked git worktrees."""
    candidates: list[Path] = [Path("data_lake/archive")]
    repo_root = Path(__file__).resolve().parents[2]
    candidates.append(repo_root / "data_lake" / "archive")
    try:
        raw_common = subprocess.check_output(
            ["git", "rev-parse", "--git-common-dir"],
            cwd=repo_root,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        if raw_common:
            common_path = Path(raw_common)
            if not common_path.is_absolute():
                common_path = (repo_root / common_path).resolve()
            else:
                common_path = common_path.resolve()
            candidates.append(common_path.parent / "data_lake" / "archive")
    except (OSError, subprocess.CalledProcessError):
        pass

    seen: set[Path] = set()
    for cand in candidates:
        resolved = cand.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        if (resolved / "ws_index_price" / f"session_date={session_date}").exists():
            return resolved
    return None


def test_real_archive_2026_12_07_spatial_replay_zero_negative_density() -> None:
    archive_root = _resolve_real_archive_root("2026-12-07")
    if archive_root is None:
        pytest.skip("Local 2026-12-07 archive not present")

    from tools.build_spatial_report import render_spatial_report_html, run_spatial_replay

    report_data = run_spatial_replay(archive_root, "2026-12-07", ticker="SPX", track_mode="auto")
    metrics = report_data["metrics"]

    assert len(report_data["slices"]) >= 350
    assert metrics["negative_pdf_frames"] == 0
    assert metrics["pava_bl_ratio"] is not None
    assert metrics["pava_bl_ratio"] >= 0.90
    assert metrics["replay_elapsed_sec"] < 45.0

    html = render_spatial_report_html(report_data)
    assert "<!DOCTYPE html>" in html
    assert "spatial_field_report.v1" in html
    assert "2026-12-07" in html
    assert not re.search(r"<(?:script|link)\b[^>]+https?://", html, flags=re.IGNORECASE)

