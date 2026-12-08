from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import duckdb
import pytest

from core.options_math.bsm import bsm_greeks, tau_years_act365


def _write_json_table_to_parquet(
    con: duckdb.DuckDBPyConnection,
    jsonl_path: Path,
    parquet_path: Path,
    rows: list[dict],
) -> None:
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    jsonl_path.write_text(
        "\n".join(json.dumps(r) for r in rows) + "\n",
        encoding="utf-8",
    )
    con.execute(
        f"""
        COPY (
            SELECT * FROM read_json_auto('{jsonl_path.as_posix()}', maximum_object_size=67108864)
        ) TO '{parquet_path.as_posix()}' (FORMAT PARQUET)
        """
    )


def _synthetic_chain_contracts(
    spot: float,
    sigma: float = 0.20,
    seconds_to_close: float = 6.0 * 3600.0,
    expiration: str = "2026-12-08",
) -> list[dict]:
    tau = tau_years_act365(seconds_to_close)
    contracts: list[dict] = []
    center = int(round(spot / 5.0) * 5)
    for k in range(center - 100, center + 105, 5):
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
                    "open_interest": 1200 if abs(kf - spot) <= 50 else 300,
                    "implied_vol_pct": sigma,
                    "delta": g["delta"],
                    "gamma": g["gamma"],
                    "underlying_price_usd": spot,
                    "expiration": expiration,
                }
            )
    return contracts


def _build_synthetic_archive(
    archive_root: Path,
    scratch_dir: Path,
    session_date: str = "2026-12-08",
    *,
    include_history_1m: bool = True,
    include_1559_bar: bool = True,
    nested_history_1m: bool = False,
) -> None:
    con = duckdb.connect(database=":memory:")
    try:
        # 10 minutes of RTH index prices: 09:30..09:39 ET (14:30..14:39 UTC)
        index_rows: list[dict] = []
        bar_rows: list[dict] = []
        for m in range(10):
            spot = 6000.0 + float(m)
            ts_tick = f"{session_date}T14:{30 + m:02d}:15Z"
            ts_bar = f"{session_date}T14:{30 + m:02d}:00Z"
            index_rows.append(
                {"ticker": "SPX", "as_of": ts_tick, "index_points": spot}
            )
            bar_rows.append(
                {
                    "ticker": "SPX",
                    "bar_at": ts_bar,
                    "open_usd": spot - 0.5,
                    "high_usd": spot + 1.0,
                    "low_usd": spot - 1.0,
                    "close_usd": spot,
                    "volume_shares": 0,
                }
            )
        if include_1559_bar:
            bar_rows.append(
                {
                    "ticker": "SPX",
                    "bar_at": f"{session_date}T20:59:00Z",
                    "open_usd": 6011.0,
                    "high_usd": 6013.0,
                    "low_usd": 6010.5,
                    "close_usd": 6012.5,
                    "volume_shares": 0,
                }
            )

        # Write ws_index_price with proper TIMESTAMP type
        idx_jsonl = scratch_dir / "idx.jsonl"
        idx_jsonl.write_text("\n".join(json.dumps(r) for r in index_rows) + "\n", encoding="utf-8")
        idx_pq = archive_root / "ws_index_price" / f"session_date={session_date}" / "part-0.parquet"
        idx_pq.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT ticker::VARCHAR AS ticker, CAST(as_of AS TIMESTAMP) AS as_of, index_points::DOUBLE AS index_points
                FROM read_json_auto('{idx_jsonl.as_posix()}')
            ) TO '{idx_pq.as_posix()}' (FORMAT PARQUET)
            """
        )

        # Write rest_bars_1m
        bars_jsonl = scratch_dir / "bars.jsonl"
        bars_jsonl.write_text("\n".join(json.dumps(r) for r in bar_rows) + "\n", encoding="utf-8")
        bars_pq = archive_root / "rest_bars_1m" / f"session_date={session_date}" / "part-0.parquet"
        bars_pq.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT
                    ticker::VARCHAR AS ticker,
                    CAST(bar_at AS TIMESTAMP) AS bar_at,
                    open_usd::DOUBLE AS open_usd,
                    high_usd::DOUBLE AS high_usd,
                    low_usd::DOUBLE AS low_usd,
                    close_usd::DOUBLE AS close_usd,
                    volume_shares::BIGINT AS volume_shares
                FROM read_json_auto('{bars_jsonl.as_posix()}')
            ) TO '{bars_pq.as_posix()}' (FORMAT PARQUET)
            """
        )

        # Write rest_chain_snapshot at 09:30, 09:33, 09:36, 09:39 ET
        chain_rows: list[dict] = []
        for m in (0, 3, 6, 9):
            spot = 6000.0 + float(m)
            ts_str = f"{session_date}T14:{30 + m:02d}:20Z"
            sec_rem = (6.5 * 3600.0) - m * 60.0
            chain_rows.append(
                {
                    "_polled_at": ts_str,
                    "ticker": "SPX",
                    "expiration": session_date,
                    "data": {
                        "quote_as_of": ts_str,
                        "spot_usd": spot,
                        "expiration": session_date,
                        "contracts": _synthetic_chain_contracts(
                            spot=spot,
                            sigma=0.20,
                            seconds_to_close=sec_rem,
                            expiration=session_date,
                        ),
                    },
                }
            )
        _write_json_table_to_parquet(
            con,
            scratch_dir / "chain.jsonl",
            archive_root / "rest_chain_snapshot" / f"session_date={session_date}" / "part-0.parquet",
            chain_rows,
        )

        # Write rest_dealer_heatmap (per-1%-move $10^9 scale) at 09:31 and 09:36 ET
        hm_rows = [
            {
                "_polled_at": f"{session_date}T14:31:00Z",
                "ticker": "SPX",
                "data": {
                    "generated_at": f"{session_date}T14:31:00Z",
                    "spot_usd": 6001.0,
                    "expirations": [session_date, "2026-12-09"],
                    "cells": [
                        {"strike_usd": 5975.0, "expiration": session_date, "net_dealer_gex_usd": -250_000_000.0},
                        {"strike_usd": 6000.0, "expiration": session_date, "net_dealer_gex_usd": 550_000_000.0},
                        {"strike_usd": 6025.0, "expiration": session_date, "net_dealer_gex_usd": 700_000_000.0},
                        {"strike_usd": 6050.0, "expiration": "2026-12-09", "net_dealer_gex_usd": 999_000_000.0},
                    ],
                },
            },
            {
                "_polled_at": f"{session_date}T14:36:00Z",
                "ticker": "SPX",
                "data": {
                    "generated_at": f"{session_date}T14:36:00Z",
                    "spot_usd": 6006.0,
                    "expirations": [session_date, "2026-12-09"],
                    "cells": [
                        {"strike_usd": 5975.0, "expiration": session_date, "net_dealer_gex_usd": -220_000_000.0},
                        {"strike_usd": 6000.0, "expiration": session_date, "net_dealer_gex_usd": 600_000_000.0},
                        {"strike_usd": 6025.0, "expiration": session_date, "net_dealer_gex_usd": 770_000_000.0},
                        {"strike_usd": 6050.0, "expiration": "2026-12-09", "net_dealer_gex_usd": 999_000_000.0},
                    ],
                },
            },
        ]
        _write_json_table_to_parquet(
            con,
            scratch_dir / "hm.jsonl",
            archive_root / "rest_dealer_heatmap" / f"session_date={session_date}" / "part-0.parquet",
            hm_rows,
        )

        # Write rest_dealer_gex (Orb $10^7 scale) at 09:31 and 09:36 ET
        gex_rows = [
            {
                "_polled_at": f"{session_date}T14:31:00Z",
                "ticker": "SPX",
                "data": {
                    "snapshot_at": f"{session_date}T14:31:00Z",
                    "spot_usd": 6001.0,
                    "summary": {
                        "total_gex_usd": 45_000_000.0,
                        "king_strike_usd": 6000.0,
                        "gamma_flip_usd": 5990.0,
                        "call_wall_strike_usd": 6025.0,
                        "put_wall_strike_usd": 5975.0,
                    },
                },
            },
            {
                "_polled_at": f"{session_date}T14:36:00Z",
                "ticker": "SPX",
                "data": {
                    "snapshot_at": f"{session_date}T14:36:00Z",
                    "spot_usd": 6006.0,
                    "summary": {
                        "total_gex_usd": 52_000_000.0,
                        "king_strike_usd": 6005.0,
                        "gamma_flip_usd": 5992.0,
                        "call_wall_strike_usd": 6025.0,
                        "put_wall_strike_usd": 5975.0,
                    },
                },
            },
        ]
        _write_json_table_to_parquet(
            con,
            scratch_dir / "gex.jsonl",
            archive_root / "rest_dealer_gex" / f"session_date={session_date}" / "part-0.parquet",
            gex_rows,
        )

        # Write ws_flow (0DTE single-leg SPX flow at 09:32..09:35 ET)
        flow_rows = [
            {
                "aggregate_id": f"agg-{i}",
                "kind": "order",
                "occurred_at": f"{session_date}T14:{32 + i:02d}:10Z",
                "bucket_end_at": f"{session_date}T14:{32 + i:02d}:15Z",
                "bucket_start_at": f"{session_date}T14:{32 + i:02d}:00Z",
                "_received_at": f"{session_date}T14:{32 + i:02d}:11Z",
                "ticker": "SPX",
                "contract_symbol": "SPXW261208C06025000",
                "expiration": session_date,
                "right": "C",
                "side": "at_bid",
                "premium_usd": 120_000.0,
                "contracts": 300,
                "avg_fill_usd": 4.0,
                "underlying_price_usd": 6002.0 + float(i),
                "min_strike_usd": 6025.0,
                "max_strike_usd": 6025.0,
                "min_dte": 0,
                "has_sweep": True,
                "volume_greater_than_oi": True,
                "leg_count": 1,
            }
            for i in range(4)
        ]
        flow_jsonl = scratch_dir / "flow.jsonl"
        flow_jsonl.write_text("\n".join(json.dumps(r) for r in flow_rows) + "\n", encoding="utf-8")
        flow_pq = archive_root / "ws_flow" / f"session_date={session_date}" / "part-0.parquet"
        flow_pq.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT
                    aggregate_id::VARCHAR AS aggregate_id,
                    kind::VARCHAR AS kind,
                    CAST(occurred_at AS TIMESTAMP) AS occurred_at,
                    CAST(bucket_end_at AS TIMESTAMP) AS bucket_end_at,
                    CAST(bucket_start_at AS TIMESTAMP) AS bucket_start_at,
                    CAST(_received_at AS TIMESTAMP) AS _received_at,
                    ticker::VARCHAR AS ticker,
                    contract_symbol::VARCHAR AS contract_symbol,
                    expiration::VARCHAR AS expiration,
                    "right"::VARCHAR AS "right",
                    side::VARCHAR AS side,
                    premium_usd::DOUBLE AS premium_usd,
                    contracts::BIGINT AS contracts,
                    avg_fill_usd::DOUBLE AS avg_fill_usd,
                    underlying_price_usd::DOUBLE AS underlying_price_usd,
                    min_strike_usd::DOUBLE AS min_strike_usd,
                    max_strike_usd::DOUBLE AS max_strike_usd,
                    min_dte::INTEGER AS min_dte,
                    has_sweep::BOOLEAN AS has_sweep,
                    volume_greater_than_oi::BOOLEAN AS volume_greater_than_oi,
                    leg_count::INTEGER AS leg_count
                FROM read_json_auto('{flow_jsonl.as_posix()}')
            ) TO '{flow_pq.as_posix()}' (FORMAT PARQUET)
            """
        )

        # Optional rest_dealer_gex_history_1m (flat top-level per collector/eod_archiver.py:464-471)
        if include_history_1m:
            hist_rows: list[dict] = []
            for m in range(1, 10):
                body = {
                    "minute_at": f"{session_date}T14:{30 + m:02d}:00Z",
                    "spot_usd": 6000.0 + float(m),
                    "summary": {
                        "total_gex_usd": 45_000_000.0 + m * 1_000_000.0,
                        "call_wall_strike_usd": 6025.0,
                        "put_wall_strike_usd": 5975.0,
                        "king_strike_usd": 6000.0 if m < 6 else 6005.0,
                        "gamma_flip_usd": 5990.0 if m < 6 else 5992.0,
                    },
                    "strikes": [
                        {"strike_usd": 6000.0, "net_gex_usd": 20_000_000.0},
                        {"strike_usd": 6025.0, "net_gex_usd": 25_000_000.0},
                    ],
                }
                if nested_history_1m:
                    hist_rows.append(
                        {
                            "ticker": "SPX",
                            "session_date": session_date,
                            "_fetched_at": f"{session_date}T21:15:00Z",
                            "data": body,
                        }
                    )
                else:
                    row = dict(body)
                    row["ticker"] = "SPX"
                    row["session_date"] = session_date
                    row["_fetched_at"] = f"{session_date}T21:15:00Z"
                    hist_rows.append(row)

            _write_json_table_to_parquet(
                con,
                scratch_dir / "hist1m.jsonl",
                archive_root / "rest_dealer_gex_history_1m" / f"session_date={session_date}" / "part-0.parquet",
                hist_rows,
            )
    finally:
        con.close()


def test_load_history_1m_flat_and_nested_truth_and_like_for_like_metrics(tmp_path: Path) -> None:
    from tools.build_spatial_report import (
        load_history_1m_truth,
        render_spatial_report_html,
        run_spatial_replay,
    )

    session_date = "2026-12-08"
    flat_archive = tmp_path / "archive_flat"
    nested_archive = tmp_path / "archive_nested"
    scratch_flat = tmp_path / "scratch_flat"
    scratch_nested = tmp_path / "scratch_nested"
    scratch_flat.mkdir()
    scratch_nested.mkdir()

    _build_synthetic_archive(
        flat_archive,
        scratch_flat,
        session_date=session_date,
        include_history_1m=True,
        include_1559_bar=True,
        nested_history_1m=False,
    )
    _build_synthetic_archive(
        nested_archive,
        scratch_nested,
        session_date=session_date,
        include_history_1m=True,
        include_1559_bar=True,
        nested_history_1m=True,
    )

    # Verify flat and nested rest_dealer_gex_history_1m parse identically
    con = duckdb.connect(database=":memory:")
    try:
        flat_truth = load_history_1m_truth(con, flat_archive, session_date, "SPX")
        nested_truth = load_history_1m_truth(con, nested_archive, session_date, "SPX")
    finally:
        con.close()

    assert len(flat_truth) == 9
    assert len(nested_truth) == 9
    for f_row, n_row in zip(flat_truth, nested_truth):
        assert f_row["minute_ep"] == n_row["minute_ep"]
        assert f_row["total_gex_usd"] == pytest.approx(n_row["total_gex_usd"])
        assert f_row["call_wall"] == pytest.approx(n_row["call_wall"])
        assert f_row["put_wall"] == pytest.approx(n_row["put_wall"])
        assert f_row["king_strike"] == pytest.approx(n_row["king_strike"])
        assert f_row["gamma_flip"] == pytest.approx(n_row["gamma_flip"])

    report_data = run_spatial_replay(flat_archive, session_date, ticker="SPX", track_mode="auto")

    assert report_data["session_date"] == session_date
    assert report_data["ticker"] == "SPX"
    assert report_data["close_1600_usd"] == pytest.approx(6012.5)
    assert report_data["close_1600_source"] == "rest_bars_1m_1559"

    metrics = report_data["metrics"]
    assert metrics["negative_pdf_frames"] == 0
    assert metrics["pava_bl_frames"] > 0
    assert metrics["rnd_frames"] > 0

    # Strict like-for-like Surface eval ($10^9 per-1%-move scale; NEVER Orb $10^7)
    surf = metrics["surface_eval"]
    assert surf["unit_scale"] == "per_1pct_move_1e9"
    assert surf["sample_count"] == 1
    # Heatmap t1 total = -250M + 550M + 700M = 1,000M; Heatmap t2 total = -220M + 600M + 770M = 1,150M
    # Static anchor baseline RMSE must equal exact |1,150M - 1,000M| = 150M (proving it never mixed with Orb 45M/52M!)
    assert surf["baseline_total_gex_rmse_usd"] == pytest.approx(150_000_000.0, rel=1e-6)
    assert surf["total_gex_rmse_usd"] is not None
    assert surf["strike_profile_rmse_usd"] is not None
    assert surf["direction_trials"] == 1

    # Strict like-for-like Orb Authority eval ($10^7 scale + structural levels + history_1m)
    orb = metrics["orb_eval"]
    assert orb["unit_scale"] == "orb_1e7"
    assert orb["history_1m_available"] is True
    assert orb["history_1m_rows"] == 9
    assert orb["history_1m_sample_count"] > 0
    assert orb["history_1m_orb_total_gex_rmse_usd"] is not None
    # Orb error is on the ~10^6..10^7 scale (never contaminated by $10^9 heatmap)
    assert orb["history_1m_orb_total_gex_rmse_usd"] < 10_000_000.0
    assert orb["history_1m_call_wall_mae_pts"] == pytest.approx(0.0)
    assert orb["history_1m_put_wall_mae_pts"] == pytest.approx(0.0)
    assert orb["snapshot_sample_count"] == 1
    assert orb["snapshot_orb_total_gex_rmse_usd"] == pytest.approx(7_000_000.0, rel=1e-6)
    assert orb["model_divergence_rate"] is not None
    assert 0.0 <= orb["model_divergence_rate"] <= 1.0

    # Render self-contained dark-mode HTML with zero external links
    html = render_spatial_report_html(report_data)
    assert html.lstrip().startswith("<!DOCTYPE html>")
    assert "http://" not in html.lower()
    assert "https://" not in html.lower()
    assert 'type="range"' in html
    assert "spatial-report-data" in html
    assert "RND" in html
    assert "Hybrid" in html and "GEX" in html

    # Embedded JSON payload must parse cleanly
    m = re.search(
        r'<script[^>]*id="spatial-report-data"[^>]*>(.*?)</script>',
        html,
        flags=re.DOTALL,
    )
    assert m is not None
    embedded = json.loads(m.group(1).replace("<\\/", "</"))
    assert embedded["session_date"] == session_date
    assert embedded["close_1600_usd"] == pytest.approx(6012.5)
    assert len(embedded["slices"]) == len(report_data["slices"])


def test_build_spatial_report_handles_missing_pro_plus_gracefully(tmp_path: Path) -> None:
    from tools.build_spatial_report import build_spatial_report

    session_date = "2026-12-08"
    archive_root = tmp_path / "archive_pro_only"
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    _build_synthetic_archive(
        archive_root,
        scratch,
        session_date=session_date,
        include_history_1m=False,
        include_1559_bar=False,
    )

    out_path = tmp_path / "reports" / f"spatial_field_report_{session_date}.html"
    written_path, report_data = build_spatial_report(
        archive_root=archive_root,
        session_date=session_date,
        ticker="SPX",
        track_mode="auto",
        out_path=out_path,
    )

    assert written_path == out_path
    assert out_path.is_file()
    html = out_path.read_text(encoding="utf-8")
    assert html.lstrip().startswith("<!DOCTYPE html>")
    assert "http://" not in html.lower()
    assert "https://" not in html.lower()

    # Fallback 16:00 close resolves to last RTH ws_index_price (6009.0)
    assert report_data["close_1600_usd"] == pytest.approx(6009.0)
    assert report_data["close_1600_source"] == "ws_index_price_last_rth"
    assert report_data["metrics"]["negative_pdf_frames"] == 0
    assert report_data["metrics"]["orb_eval"]["history_1m_available"] is False
    assert report_data["metrics"]["orb_eval"]["history_1m_rows"] == 0


def test_build_spatial_report_uses_pure_stdlib_and_duckdb_only() -> None:
    src_path = Path(__file__).resolve().parents[2] / "tools" / "build_spatial_report.py"
    tree = ast.parse(src_path.read_text(encoding="utf-8"))
    forbidden = {"numpy", "scipy", "pandas"}
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    assert imported.isdisjoint(forbidden), f"Forbidden imports found: {imported & forbidden}"
