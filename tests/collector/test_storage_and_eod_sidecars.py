"""Tests for Task 1: AsyncDiskFlusher, multiplane sidecar configs, EOD sort/dedup guards, and 28-day sync retention."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest

from collector.config import load_config
from collector.eod_archiver import EodArchiver
from collector.storage import AsyncDiskFlusher, JsonlAppender, serialize_jsonl_record
from tools.sync_dell_archive import build_parser


def test_async_disk_flusher_batches_ws_writes_and_flush_all_barrier_makes_rows_visible(
    tmp_path: Path,
) -> None:
    ws_writer = JsonlAppender(tmp_path, "ws_option_quotes", flush_every=25)
    rest_writer = JsonlAppender(tmp_path, "rest_chain_snapshot", flush_every=1)
    try:
        # Low-frequency REST writer (flush_every == 1) writes synchronously immediately
        rest_writer.append({"ticker": "SPX", "seq": 1}, session_date="2026-12-17")
        rest_file = tmp_path / "raw" / "2026-12-17" / "rest_chain_snapshot.jsonl"
        assert rest_file.is_file()
        assert len(rest_file.read_text(encoding="utf-8").splitlines()) == 1

        # High-frequency WS writer batches via AsyncDiskFlusher across ET date rollover
        for idx in range(120):
            line = serialize_jsonl_record(
                {"contract_symbol": f"SPXW261217P07000000", "i": idx}
            )
            ws_writer.append_serialized(line, session_date="2026-12-17")
        for idx in range(80):
            ws_writer.append(
                {"contract_symbol": f"SPXW261218P07000000", "i": idx},
                session_date="2026-12-18",
            )

        AsyncDiskFlusher.flush_all()

        f17 = tmp_path / "raw" / "2026-12-17" / "ws_option_quotes.jsonl"
        f18 = tmp_path / "raw" / "2026-12-18" / "ws_option_quotes.jsonl"
        lines17 = [json.loads(x) for x in f17.read_text(encoding="utf-8").splitlines()]
        lines18 = [json.loads(x) for x in f18.read_text(encoding="utf-8").splitlines()]
        assert [r["i"] for r in lines17] == list(range(120))
        assert [r["i"] for r in lines18] == list(range(80))
        assert ws_writer.records_written == 200
    finally:
        ws_writer.close()
        rest_writer.close()


def test_eod_archiver_sorts_ws_option_quotes_by_contract_symbol_and_quoted_at_and_dedups_flow_gapfill(
    tmp_path: Path,
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"YHS_WS_API_KEY=sk_w\nYHS_REST_API_KEY=sk_r\nDATA_DIR={tmp_path.as_posix()}\n",
        encoding="utf-8",
    )
    cfg = load_config(env_file)
    session_date = "2026-12-18"

    # 1. Out-of-order ws_option_quotes WITHOUT a top-level ticker column
    oq_writer = JsonlAppender(tmp_path, "ws_option_quotes", flush_every=25)
    oq_rows = [
        {
            "contract_symbol": "SPXW261218P07200000",
            "quoted_at": "2026-12-18T15:00:02.000Z",
            "bid_usd": 11.2,
            "ask_usd": 11.4,
            "bid_size": 25,
            "ask_size": 10,
            "_received_at": "2026-12-18T15:00:02.050Z",
        },
        {
            "contract_symbol": "SPXW261218C07150000",
            "quoted_at": "2026-12-18T15:00:03.000Z",
            "bid_usd": 48.0,
            "ask_usd": 48.5,
            "bid_size": 12,
            "ask_size": 15,
            "_received_at": "2026-12-18T15:00:03.010Z",
        },
        {
            "contract_symbol": "SPXW261218C07150000",
            "quoted_at": "2026-12-18T15:00:01.000Z",
            "bid_usd": 47.5,
            "ask_usd": 48.0,
            "bid_size": 18,
            "ask_size": 14,
            "_received_at": "2026-12-18T15:00:03.500Z",
        },
    ]
    for r in oq_rows:
        oq_writer.append(r, session_date=session_date)

    # 2. Overlapping rest_flow_gapfill rows with duplicate aggregate_id
    gf_writer = JsonlAppender(tmp_path, "rest_flow_gapfill", flush_every=1)
    gf_writer.append(
        {
            "aggregate_id": "agg-gap-1",
            "ticker": "SPX",
            "contracts": 20,
            "premium_usd": 25000.0,
            "occurred_at": "2026-12-18T15:10:02.000Z",
            "_received_at": "2026-12-18T15:11:00.000Z",
        },
        session_date=session_date,
    )
    gf_writer.append(
        {
            "aggregate_id": "agg-gap-1",
            "ticker": "SPX",
            "contracts": 35,
            "premium_usd": 43750.0,
            "occurred_at": "2026-12-18T15:10:02.000Z",
            "_received_at": "2026-12-18T15:11:05.000Z",
        },
        session_date=session_date,
    )

    # 3. Heterogeneous rest_macro_reference using flat payload_json
    ref_writer = JsonlAppender(tmp_path, "rest_macro_reference", flush_every=1)
    ref_writer.append(
        {
            "_polled_at": "2026-12-18T14:20:00.000Z",
            "session_date": session_date,
            "kind": "sofr",
            "ticker": "",
            "as_of_utc": "2026-12-18T14:20:00.000Z",
            "payload_json": json.dumps({"rate_pct": 4.31}),
        },
        session_date=session_date,
    )
    ref_writer.append(
        {
            "_polled_at": "2026-12-18T14:20:01.000Z",
            "session_date": session_date,
            "kind": "dividends",
            "ticker": "TSLA",
            "as_of_utc": "2026-12-18T14:20:01.000Z",
            "payload_json": json.dumps({"dividends": []}),
        },
        session_date=session_date,
    )

    try:
        # Notice we intentionally do NOT close oq_writer yet to prove EodArchiver triggers flush_all()!
        archiver = EodArchiver(cfg, MagicMock())
        produced = dict(archiver._convert_raw_to_parquet(session_date))
    finally:
        oq_writer.close()
        gf_writer.close()
        ref_writer.close()

    con = duckdb.connect()
    try:
        oq_sorted = con.execute(
            "SELECT contract_symbol, EXTRACT(SECOND FROM quoted_at)::INT FROM read_parquet(?)",
            [str(produced["ws_option_quotes"])],
        ).fetchall()
        assert oq_sorted == [
            ("SPXW261218C07150000", 1),
            ("SPXW261218C07150000", 3),
            ("SPXW261218P07200000", 2),
        ]

        gf_rows = con.execute(
            "SELECT aggregate_id, contracts FROM read_parquet(?)",
            [str(produced["rest_flow_gapfill"])],
        ).fetchall()
        assert gf_rows == [("agg-gap-1", 35)]

        ref_rows = con.execute(
            "SELECT kind, ticker, payload_json FROM read_parquet(?) ORDER BY kind",
            [str(produced["rest_macro_reference"])],
        ).fetchall()
        assert len(ref_rows) == 2
        assert ref_rows[0][0] == "dividends"
        assert json.loads(ref_rows[1][2])["rate_pct"] == pytest.approx(4.31)
    finally:
        con.close()


def test_multiplane_equity_tickers_defaults_to_tsla_mu_be_even_when_poll_equity_blank(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("YHS_WS_API_KEY=sk_w\nYHS_REST_API_KEY=sk_r\n", encoding="utf-8")
    for key in (
        "POLL_EQUITY_TICKERS",
        "MULTIPLANE_EQUITY_TICKERS",
        "MULTIPLANE_SIDECAR_ENABLED",
        "SPX_MULTIPLANE_PAGE_LIMIT",
        "OPTION_QUOTES_3PLANE_COUNTS",
        "OPTION_QUOTES_COALESCE_MS",
    ):
        monkeypatch.delenv(key, raising=False)

    cfg = load_config(env_file)
    assert len(cfg.poll_equity_tickers) == 7  # legacy fallback unchanged
    assert cfg.multiplane_equity_tickers == ("TSLA", "MU", "BE")
    assert cfg.multiplane_sidecar_enabled is True
    assert cfg.spx_multiplane_page_limit == 600
    assert cfg.option_quotes_3plane_counts == (110, 50, 40)
    assert cfg.option_quotes_coalesce_ms == 200

    args = build_parser().parse_args([])
    assert args.days == 28
