"""Offline single-file interactive HTML diagnostic report generator for Spatial Potential Field v1.

Pure Python stdlib + DuckDB (no numpy/scipy/pandas). Zero external CDN dependencies.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

# Ensure repository root is importable when run directly as a script.
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.engine.clock import ET_ZONE
from core.engine.feeds import ParquetReplayFeed
from core.engine.runtime import CoreEngine
from core.engine.schemas import parse_utc_ts

VALID_TRACK_MODES = frozenset({"auto", "pro_only", "pro_plus_only"})
_MAX_HTML_STRIKES = 36


def _finite_float(val: Any) -> float | None:
    t = type(val)
    if t is float:
        return val if math.isfinite(val) else None
    if t is int:
        return float(val)
    if val is None or t is bool:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _finite_pos(val: Any) -> float | None:
    num = _finite_float(val)
    return num if (num is not None and num > 0.0) else None


def _round_opt(val: Any, ndigits: int = 2) -> float | None:
    num = _finite_float(val)
    if num is None:
        return None
    return round(num, ndigits)


def _safe_parse_ts(val: Any) -> datetime | None:
    if val is None or val == "":
        return None
    if type(val) is datetime:
        if val.tzinfo is timezone.utc:
            return val
        return (
            val.replace(tzinfo=timezone.utc)
            if val.tzinfo is None
            else val.astimezone(timezone.utc)
        )
    if isinstance(val, datetime):
        return (
            val.replace(tzinfo=timezone.utc)
            if val.tzinfo is None
            else val.astimezone(timezone.utc)
        )
    try:
        return parse_utc_ts(val)
    except ValueError:
        return None


def _parse_maybe_json_dict(val: Any) -> dict[str, Any] | None:
    if isinstance(val, dict):
        return val
    if isinstance(val, str) and val.strip().startswith("{"):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, dict) else None
        except json.JSONDecodeError:
            return None
    return None


def _stream_glob(archive_root: Path, stream: str, session_date: str) -> str | None:
    session_dir = archive_root / stream / f"session_date={session_date}"
    if not session_dir.is_dir() or not any(session_dir.glob("*.parquet")):
        return None
    return (session_dir / "*.parquet").as_posix()


def _extract_0dte_heatmap_profile(
    data: dict[str, Any],
    session_date: str,
) -> dict[float, float]:
    """Extract 0DTE (nearest upcoming expiration >= session_date) per-1%-move profile."""
    try:
        session_d = date.fromisoformat(session_date)
    except ValueError:
        return {}

    valid_cells: list[tuple[date, float, float]] = []

    def _parse_exp(raw: Any) -> date | None:
        if isinstance(raw, datetime):
            return raw.date()
        if isinstance(raw, date):
            return raw
        if isinstance(raw, str) and raw.strip():
            try:
                return date.fromisoformat(raw.strip()[:10])
            except ValueError:
                return None
        return None

    raw_cells = data.get("cells")
    if isinstance(raw_cells, list) and raw_cells:
        for cell in raw_cells:
            if not isinstance(cell, dict):
                continue
            exp_d = _parse_exp(cell.get("expiration"))
            k_val = _finite_pos(cell.get("strike_usd", cell.get("strike")))
            gex_val = _finite_float(
                cell.get("net_dealer_gex_usd", cell.get("net_gex_usd", cell.get("net_usd")))
            )
            if exp_d is None or k_val is None or gex_val is None:
                continue
            valid_cells.append((exp_d, round(k_val, 4), gex_val))
    else:
        exps = data.get("expirations")
        strikes_raw = data.get("strikes_usd", data.get("strikes"))
        net_raw = data.get("net_usd", data.get("net_dealer_gex_usd", data.get("values")))
        if isinstance(exps, list) and isinstance(strikes_raw, list) and isinstance(net_raw, list):
            is_2d_strikes = bool(strikes_raw and isinstance(strikes_raw[0], list))
            for i, exp_item in enumerate(exps):
                exp_d = _parse_exp(exp_item)
                if exp_d is None or i >= len(net_raw):
                    continue
                row_net = net_raw[i]
                if not isinstance(row_net, list):
                    continue
                row_strikes = strikes_raw[i] if (is_2d_strikes and i < len(strikes_raw)) else strikes_raw
                if not isinstance(row_strikes, list):
                    continue
                for k_raw, g_raw in zip(row_strikes, row_net):
                    k_val = _finite_pos(k_raw)
                    g_val = _finite_float(g_raw)
                    if k_val is None or g_val is None:
                        continue
                    valid_cells.append((exp_d, round(k_val, 4), g_val))

    if not valid_cells:
        return {}

    cell_exps = {exp for exp, _, _ in valid_cells}
    upcoming = [exp for exp in cell_exps if exp >= session_d]
    target_exp = min(upcoming) if upcoming else max(cell_exps)

    profile: dict[float, float] = {}
    for exp, k_val, g_val in valid_cells:
        if exp == target_exp:
            profile[k_val] = profile.get(k_val, 0.0) + g_val
    return dict(sorted(profile.items()))


def _extract_orb_summary(inner: dict[str, Any]) -> dict[str, float | None]:
    summary = _parse_maybe_json_dict(inner.get("summary")) or {}

    def _pick(*keys: str) -> float | None:
        for k in keys:
            val = _finite_float(summary.get(k))
            if val is not None:
                return val
            val = _finite_float(inner.get(k))
            if val is not None:
                return val
        return None

    return {
        "total_gex_usd": _pick("total_gex_usd", "net_gex_usd"),
        "call_wall": _pick("call_wall_strike_usd", "call_wall_usd", "call_wall"),
        "put_wall": _pick("put_wall_strike_usd", "put_wall_usd", "put_wall"),
        "king_strike": _pick("king_strike_usd", "king_strike"),
        "gamma_flip": _pick("gamma_flip_usd", "gamma_flip", "zero_gamma_usd"),
    }


def load_history_1m_truth(
    con: duckdb.DuckDBPyConnection,
    archive_root: Path | str,
    session_date: str,
    ticker: str = "SPX",
) -> list[dict[str, Any]]:
    """Load optional `rest_dealer_gex_history_1m` supporting flat top-level AND optional nested `data`."""
    root = Path(archive_root)
    glob_path = _stream_glob(root, "rest_dealer_gex_history_1m", session_date)
    if not glob_path:
        return []

    norm_ticker = ticker.strip().upper() or "SPX"
    cur = con.execute("SELECT * FROM read_parquet(?)", [glob_path])
    col_names = [desc[0] for desc in (cur.description or [])]
    rows = cur.fetchall()
    if not col_names or not rows:
        return []

    by_minute: dict[int, dict[str, Any]] = {}
    for raw_tuple in rows:
        row = dict(zip(col_names, raw_tuple))
        nested = _parse_maybe_json_dict(row.get("data"))

        raw_tk = row.get("ticker")
        if raw_tk is None and nested is not None:
            raw_tk = nested.get("ticker")
        if raw_tk is not None and str(raw_tk).strip().upper() != norm_ticker:
            continue

        # Merge defensively: flat top-level fields take precedence; nested `data` fills missing keys.
        merged: dict[str, Any] = {}
        if nested is not None:
            merged.update(nested)
        for k, v in row.items():
            if k == "data":
                continue
            if v is not None or k not in merged:
                merged[k] = v

        raw_ts = (
            merged.get("minute_at")
            or merged.get("snapshot_at")
            or merged.get("as_of")
            or merged.get("ts_utc")
        )
        minute_ts = _safe_parse_ts(raw_ts)
        if minute_ts is None:
            continue

        orb = _extract_orb_summary(merged)
        minute_ep = (int(minute_ts.timestamp()) // 60) * 60
        minute_et = minute_ts.astimezone(ET_ZONE).strftime("%H:%M")

        by_minute[minute_ep] = {
            "minute_ts_utc": minute_ts,
            "minute_ep": minute_ep,
            "minute_et": minute_et,
            "spot_usd": _finite_pos(merged.get("spot_usd")),
            "total_gex_usd": orb["total_gex_usd"],
            "call_wall": orb["call_wall"],
            "put_wall": orb["put_wall"],
            "king_strike": orb["king_strike"],
            "gamma_flip": orb["gamma_flip"],
        }

    return [by_minute[ep] for ep in sorted(by_minute)]


def _load_official_heatmap_frames(
    con: duckdb.DuckDBPyConnection,
    archive_root: Path,
    session_date: str,
    ticker: str,
    track_mode: str,
) -> list[dict[str, Any]]:
    streams: list[tuple[str, str]] = []
    if track_mode != "pro_plus_only":
        streams.append(("rest_dealer_heatmap", "pro_heatmap"))
    if track_mode != "pro_only":
        streams.append(("rest_dealer_heatmap_live_gex", "pro_plus_heatmap"))

    frames: list[dict[str, Any]] = []
    for stream_name, source_label in streams:
        glob_path = _stream_glob(archive_root, stream_name, session_date)
        if not glob_path:
            continue
        rows = con.execute(
            "SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE UPPER(TRIM(CAST(ticker AS VARCHAR))) = ?",
            [glob_path, ticker],
        ).fetchall()
        for _tk, polled_at, data in rows:
            inner = _parse_maybe_json_dict(data)
            if inner is None:
                continue
            ingest_ts = _safe_parse_ts(polled_at or inner.get("generated_at"))
            gen_ts = _safe_parse_ts(inner.get("generated_at") or polled_at)
            if ingest_ts is None or gen_ts is None:
                continue
            profile = _extract_0dte_heatmap_profile(inner, session_date)
            if not profile:
                continue
            frames.append(
                {
                    "source": source_label,
                    "ingest_ts_utc": ingest_ts,
                    "generated_ts_utc": gen_ts,
                    "profile": profile,
                    "total_gex_usd": sum(profile.values()),
                }
            )
    frames.sort(key=lambda f: (f["ingest_ts_utc"], f["generated_ts_utc"], f["source"]))
    return frames


def _load_official_orb_frames(
    con: duckdb.DuckDBPyConnection,
    archive_root: Path,
    session_date: str,
    ticker: str,
    track_mode: str,
) -> list[dict[str, Any]]:
    streams: list[tuple[str, str]] = []
    if track_mode != "pro_plus_only":
        streams.append(("rest_dealer_gex", "pro_gex"))
    if track_mode != "pro_only":
        streams.append(("rest_dealer_gex_live", "pro_plus_gex"))

    frames: list[dict[str, Any]] = []
    for stream_name, source_label in streams:
        glob_path = _stream_glob(archive_root, stream_name, session_date)
        if not glob_path:
            continue
        rows = con.execute(
            "SELECT ticker, _polled_at, data FROM read_parquet(?) WHERE UPPER(TRIM(CAST(ticker AS VARCHAR))) = ?",
            [glob_path, ticker],
        ).fetchall()
        for _tk, polled_at, data in rows:
            inner = _parse_maybe_json_dict(data)
            if inner is None:
                continue
            ingest_ts = _safe_parse_ts(polled_at or inner.get("snapshot_at"))
            snap_ts = _safe_parse_ts(inner.get("snapshot_at") or polled_at)
            if ingest_ts is None or snap_ts is None:
                continue
            orb = _extract_orb_summary(inner)
            if orb["total_gex_usd"] is None and orb["king_strike"] is None:
                continue
            frames.append(
                {
                    "source": source_label,
                    "ingest_ts_utc": ingest_ts,
                    "snapshot_ts_utc": snap_ts,
                    **orb,
                }
            )
    frames.sort(key=lambda f: (f["ingest_ts_utc"], f["snapshot_ts_utc"], f["source"]))
    return frames


def _resolve_close_1600(
    con: duckdb.DuckDBPyConnection,
    archive_root: Path,
    session_date: str,
    ticker: str,
    slices: list[dict[str, Any]],
) -> tuple[float | None, str]:
    """Resolve actual 16:00 ET close: prefer rest_bars_1m 15:59 bar close, then last RTH ws_index_price."""
    sess_d = date.fromisoformat(session_date)
    rth_open_utc = datetime(sess_d.year, sess_d.month, sess_d.day, 9, 30, 0, tzinfo=ET_ZONE).astimezone(timezone.utc)
    rth_close_utc = datetime(sess_d.year, sess_d.month, sess_d.day, 16, 0, 5, tzinfo=ET_ZONE).astimezone(timezone.utc)
    bar_1559_utc = datetime(sess_d.year, sess_d.month, sess_d.day, 15, 59, 0, tzinfo=ET_ZONE).astimezone(timezone.utc)

    bars_glob = _stream_glob(archive_root, "rest_bars_1m", session_date)
    last_rth_bar_close: float | None = None
    if bars_glob:
        rows = con.execute(
            """
            SELECT bar_at, close_usd
            FROM read_parquet(?)
            WHERE UPPER(TRIM(CAST(ticker AS VARCHAR))) = ?
            ORDER BY bar_at ASC
            """,
            [bars_glob, ticker],
        ).fetchall()
        for bar_at, close_usd in rows:
            ts_utc = _safe_parse_ts(bar_at)
            px = _finite_pos(close_usd)
            if ts_utc is None or px is None:
                continue
            if abs((ts_utc - bar_1559_utc).total_seconds()) <= 5.0:
                return px, "rest_bars_1m_1559"
            if rth_open_utc <= ts_utc < rth_close_utc:
                last_rth_bar_close = px

    idx_glob = _stream_glob(archive_root, "ws_index_price", session_date)
    if idx_glob:
        rows = con.execute(
            """
            SELECT as_of, index_points
            FROM read_parquet(?)
            WHERE UPPER(TRIM(CAST(ticker AS VARCHAR))) = ?
            ORDER BY as_of DESC
            """,
            [idx_glob, ticker],
        ).fetchall()
        for as_of, px_raw in rows:
            ts_utc = _safe_parse_ts(as_of)
            px = _finite_pos(px_raw)
            if ts_utc is None or px is None:
                continue
            if rth_open_utc <= ts_utc <= rth_close_utc:
                return px, "ws_index_price_last_rth"

    if last_rth_bar_close is not None:
        return last_rth_bar_close, "rest_bars_1m_last_rth"

    for sl in reversed(slices):
        px = _finite_pos(sl.get("spot"))
        if px is not None:
            return px, "replay_last_spot"

    return None, "unavailable"


def _parse_str_profile(raw: Any) -> dict[float, float]:
    if not isinstance(raw, dict):
        return {}
    out: dict[float, float] = {}
    for k_raw, v_raw in raw.items():
        k_val = _finite_pos(k_raw)
        v_val = _finite_float(v_raw)
        if k_val is not None and v_val is not None:
            out[round(k_val, 4)] = v_val
    return out


def _compact_strikes_for_html(
    spot: float | None,
    hybrid_profile: dict[float, float],
    anchor_profile: dict[float, float],
    dg_dt_60s: dict[float, float],
    max_strikes: int = _MAX_HTML_STRIKES,
) -> list[list[float]]:
    all_keys = sorted(set(hybrid_profile) | set(anchor_profile) | set(dg_dt_60s))
    if not all_keys:
        return []
    if len(all_keys) > max_strikes:
        scored: list[tuple[float, float]] = []
        max_mag = max(
            (max(abs(hybrid_profile.get(k, 0.0)), abs(anchor_profile.get(k, 0.0))) for k in all_keys),
            default=1.0,
        ) or 1.0
        for k in all_keys:
            mag = max(abs(hybrid_profile.get(k, 0.0)), abs(anchor_profile.get(k, 0.0))) / max_mag
            prox = 0.0
            if spot is not None and spot > 0.0:
                prox = max(0.0, 1.0 - abs(k - spot) / max(50.0, spot * 0.02))
            scored.append((mag + 0.65 * prox, k))
        scored.sort(key=lambda item: (-item[0], item[1]))
        all_keys = sorted(k for _, k in scored[:max_strikes])

    return [
        [
            round(k, 2),
            round(hybrid_profile.get(k, 0.0), 0),
            round(anchor_profile.get(k, 0.0), 0),
            round(dg_dt_60s.get(k, 0.0), 0),
        ]
        for k in all_keys
    ]


def _rmse(sq_errors: list[float]) -> float | None:
    if not sq_errors:
        return None
    return math.sqrt(sum(sq_errors) / len(sq_errors))


def _mae(abs_errors: list[float]) -> float | None:
    if not abs_errors:
        return None
    return sum(abs_errors) / len(abs_errors)


def _improvement_pct(baseline: float | None, candidate: float | None) -> float | None:
    if baseline is None or candidate is None or baseline <= 1e-12:
        return None
    return round(((baseline - candidate) / baseline) * 100.0, 4)


def _evaluate_surface_track(
    eval_frames: list[dict[str, Any]],
    official_heatmaps: list[dict[str, Any]],
) -> dict[str, Any]:
    """Strictly like-for-like evaluation on per-1%-move ($10^9) surface scale (never Orb $10^7)."""
    total_sq_hybrid: list[float] = []
    total_sq_base: list[float] = []
    strike_sq_hybrid: list[float] = []
    strike_sq_base: list[float] = []
    direction_trials = 0
    direction_hits = 0
    used_sources: set[str] = set()

    for nxt in official_heatmaps:
        nxt_ingest = nxt["ingest_ts_utc"]
        nxt_gen = nxt["generated_ts_utc"]
        nxt_source = nxt["source"]
        nxt_profile: dict[float, float] = nxt["profile"]
        nxt_total: float = nxt["total_gex_usd"]

        # Causal lookup: latest replayed slice strictly before nxt arrived & anchored on an earlier frame of same source.
        pred_frame: dict[str, Any] | None = None
        for fr in reversed(eval_frames):
            if fr["ts_utc"] >= nxt_ingest:
                continue
            if fr["anchor_source"] != nxt_source:
                continue
            anchor_ts = fr["surface_anchor_ts_utc"]
            if anchor_ts is not None and anchor_ts >= nxt_gen:
                continue
            if fr["hybrid_profile"] and fr["anchor_profile"]:
                pred_frame = fr
                break

        if pred_frame is None:
            continue

        used_sources.add(nxt_source)
        hyb_prof: dict[float, float] = pred_frame["hybrid_profile"]
        anc_prof: dict[float, float] = pred_frame["anchor_profile"]

        pred_total = sum(hyb_prof.values())
        base_total = sum(anc_prof.values())

        total_sq_hybrid.append((pred_total - nxt_total) ** 2)
        total_sq_base.append((base_total - nxt_total) ** 2)

        actual_delta = nxt_total - base_total
        pred_delta = pred_total - base_total
        if abs(actual_delta) > 1e-6:
            direction_trials += 1
            if (pred_delta > 0.0 and actual_delta > 0.0) or (
                pred_delta < 0.0 and actual_delta < 0.0
            ):
                direction_hits += 1

        max_abs_actual = max((abs(v) for v in nxt_profile.values()), default=0.0)
        threshold = 0.01 * max_abs_actual
        union_strikes = set(nxt_profile) | set(hyb_prof) | set(anc_prof)
        sig_strikes = [
            k
            for k in union_strikes
            if max(
                abs(nxt_profile.get(k, 0.0)),
                abs(hyb_prof.get(k, 0.0)),
                abs(anc_prof.get(k, 0.0)),
            )
            >= threshold
        ]
        for k in sig_strikes:
            actual_k = nxt_profile.get(k, 0.0)
            strike_sq_hybrid.append((hyb_prof.get(k, 0.0) - actual_k) ** 2)
            strike_sq_base.append((anc_prof.get(k, 0.0) - actual_k) ** 2)

    tot_rmse = _rmse(total_sq_hybrid)
    base_tot_rmse = _rmse(total_sq_base)
    st_rmse = _rmse(strike_sq_hybrid)
    base_st_rmse = _rmse(strike_sq_base)

    return {
        "unit_scale": "per_1pct_move_1e9",
        "truth_sources": sorted(used_sources),
        "sample_count": len(total_sq_hybrid),
        "total_gex_rmse_usd": _round_opt(tot_rmse, 2),
        "baseline_total_gex_rmse_usd": _round_opt(base_tot_rmse, 2),
        "total_gex_rmse_improvement_pct": _improvement_pct(base_tot_rmse, tot_rmse),
        "strike_profile_rmse_usd": _round_opt(st_rmse, 2),
        "baseline_strike_profile_rmse_usd": _round_opt(base_st_rmse, 2),
        "strike_profile_rmse_improvement_pct": _improvement_pct(base_st_rmse, st_rmse),
        "direction_trials": direction_trials,
        "direction_hits": direction_hits,
        "direction_hit_rate": (
            round(direction_hits / direction_trials, 4) if direction_trials > 0 else None
        ),
    }


def _evaluate_orb_track(
    eval_frames: list[dict[str, Any]],
    official_orbs: list[dict[str, Any]],
    history_1m_truth: list[dict[str, Any]],
) -> dict[str, Any]:
    """Strictly like-for-like evaluation on Orb Authority ($10^7 + structural levels) channel."""
    hybrid_frames = [fr for fr in eval_frames if fr["has_hybrid"]]
    div_frames = sum(1 for fr in hybrid_frames if fr["model_divergence"])
    div_rate = round(div_frames / len(hybrid_frames), 4) if hybrid_frames else None

    # 1. Next official dealer_gex / dealer_gex_live snapshot evaluation
    snap_sq: list[float] = []
    snap_cw: list[float] = []
    snap_pw: list[float] = []
    snap_king: list[float] = []
    snap_flip: list[float] = []

    for nxt in official_orbs:
        nxt_ingest = nxt["ingest_ts_utc"]
        nxt_snap_ts = nxt["snapshot_ts_utc"]
        nxt_source = nxt["source"]

        pred_frame: dict[str, Any] | None = None
        for fr in reversed(hybrid_frames):
            if fr["ts_utc"] >= nxt_ingest:
                continue
            if fr["orb_source"] != nxt_source:
                continue
            orb_ts = fr["orb_anchor_ts_utc"]
            if orb_ts is not None and orb_ts >= nxt_snap_ts:
                continue
            pred_frame = fr
            break

        if pred_frame is None:
            continue

        if pred_frame["orb_total_gex_usd"] is not None and nxt["total_gex_usd"] is not None:
            snap_sq.append((pred_frame["orb_total_gex_usd"] - nxt["total_gex_usd"]) ** 2)
        if pred_frame["call_wall"] is not None and nxt["call_wall"] is not None:
            snap_cw.append(abs(pred_frame["call_wall"] - nxt["call_wall"]))
        if pred_frame["put_wall"] is not None and nxt["put_wall"] is not None:
            snap_pw.append(abs(pred_frame["put_wall"] - nxt["put_wall"]))
        if pred_frame["king_strike"] is not None and nxt["king_strike"] is not None:
            snap_king.append(abs(pred_frame["king_strike"] - nxt["king_strike"]))
        if pred_frame["gamma_flip"] is not None and nxt["gamma_flip"] is not None:
            snap_flip.append(abs(pred_frame["gamma_flip"] - nxt["gamma_flip"]))

    # 2. Optional 1m official history truth evaluation (rest_dealer_gex_history_1m)
    frames_by_min = {fr["minute_ep"]: fr for fr in hybrid_frames}
    h1m_sq: list[float] = []
    h1m_abs: list[float] = []
    h1m_cw: list[float] = []
    h1m_pw: list[float] = []
    h1m_king: list[float] = []
    h1m_flip: list[float] = []
    h1m_matched = 0

    for truth in history_1m_truth:
        fr = frames_by_min.get(truth["minute_ep"])
        if fr is None:
            continue
        h1m_matched += 1
        if fr["orb_total_gex_usd"] is not None and truth["total_gex_usd"] is not None:
            diff = fr["orb_total_gex_usd"] - truth["total_gex_usd"]
            h1m_sq.append(diff * diff)
            h1m_abs.append(abs(diff))
        if fr["call_wall"] is not None and truth["call_wall"] is not None:
            h1m_cw.append(abs(fr["call_wall"] - truth["call_wall"]))
        if fr["put_wall"] is not None and truth["put_wall"] is not None:
            h1m_pw.append(abs(fr["put_wall"] - truth["put_wall"]))
        if fr["king_strike"] is not None and truth["king_strike"] is not None:
            h1m_king.append(abs(fr["king_strike"] - truth["king_strike"]))
        if fr["gamma_flip"] is not None and truth["gamma_flip"] is not None:
            h1m_flip.append(abs(fr["gamma_flip"] - truth["gamma_flip"]))

    snap_rmse = _round_opt(_rmse(snap_sq), 2)
    h1m_rmse = _round_opt(_rmse(h1m_sq), 2)
    use_h1m = h1m_matched > 0

    return {
        "unit_scale": "orb_1e7",
        "total_hybrid_frames": len(hybrid_frames),
        "model_divergence_frames": div_frames,
        "model_divergence_rate": div_rate,
        "snapshot_sample_count": len(snap_sq),
        "snapshot_orb_total_gex_rmse_usd": snap_rmse,
        "snapshot_call_wall_mae_pts": _round_opt(_mae(snap_cw), 3),
        "snapshot_put_wall_mae_pts": _round_opt(_mae(snap_pw), 3),
        "snapshot_king_strike_mae_pts": _round_opt(_mae(snap_king), 3),
        "snapshot_gamma_flip_mae_pts": _round_opt(_mae(snap_flip), 3),
        "history_1m_available": bool(history_1m_truth),
        "history_1m_rows": len(history_1m_truth),
        "history_1m_sample_count": h1m_matched,
        "history_1m_orb_total_gex_rmse_usd": h1m_rmse,
        "history_1m_orb_total_gex_mae_usd": _round_opt(_mae(h1m_abs), 2),
        "history_1m_call_wall_mae_pts": _round_opt(_mae(h1m_cw), 3),
        "history_1m_put_wall_mae_pts": _round_opt(_mae(h1m_pw), 3),
        "history_1m_king_strike_mae_pts": _round_opt(_mae(h1m_king), 3),
        "history_1m_gamma_flip_mae_pts": _round_opt(_mae(h1m_flip), 3),
        "orb_total_gex_rmse_usd": h1m_rmse if use_h1m else snap_rmse,
        "call_wall_mae_pts": _round_opt(_mae(h1m_cw if use_h1m else snap_cw), 3),
        "put_wall_mae_pts": _round_opt(_mae(h1m_pw if use_h1m else snap_pw), 3),
        "king_strike_mae_pts": _round_opt(_mae(h1m_king if use_h1m else snap_king), 3),
        "gamma_flip_mae_pts": _round_opt(_mae(h1m_flip if use_h1m else snap_flip), 3),
    }


def run_spatial_replay(
    archive_root: Path | str,
    session_date: str,
    ticker: str = "SPX",
    track_mode: str = "auto",
) -> dict[str, Any]:
    """Run causal single-connection DuckDB RTH replay and compute like-for-like EOD diagnostics."""
    norm_mode = track_mode.strip().lower()
    if norm_mode not in VALID_TRACK_MODES:
        raise ValueError(f"Unsupported track_mode {track_mode!r}; expected one of {sorted(VALID_TRACK_MODES)}")

    norm_ticker = ticker.strip().upper() or "SPX"
    root = Path(archive_root)
    sess_d = date.fromisoformat(session_date.strip())

    rth_open_utc = datetime(sess_d.year, sess_d.month, sess_d.day, 9, 30, 0, tzinfo=ET_ZONE).astimezone(timezone.utc)
    rth_close_utc = datetime(sess_d.year, sess_d.month, sess_d.day, 16, 0, 0, tzinfo=ET_ZONE).astimezone(timezone.utc)

    t0 = time.perf_counter()
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET memory_limit='8GB'")
        con.execute("SET preserve_insertion_order=false")

        tickers = (norm_ticker, "SPY") if norm_ticker == "SPX" else (norm_ticker,)
        engine = CoreEngine(
            spatial_track_mode=norm_mode,
            enable_flow_ladder=False,
            enable_greek_surface=False,
        )
        feed = ParquetReplayFeed(
            root,
            engine,
            session_date=session_date.strip(),
            tickers=tickers,
            con=con,
            chunk_minutes=480,
            include_pro_plus=(norm_mode != "pro_only"),
        )
        feed.load()

        slices: list[dict[str, Any]] = []
        eval_frames: list[dict[str, Any]] = []
        negative_pdf_frames = 0
        active_tracks_seen: set[str] = set()

        em_plugin = engine.registry.get("em_bands")

        if feed.last_event_ts is not None and feed.last_event_ts >= rth_open_utc:
            # Round last_event_ts up to the next whole minute, clamped to 16:00 ET.
            last_ts = feed.last_event_ts.astimezone(timezone.utc)
            if last_ts.second > 0 or last_ts.microsecond > 0:
                last_min = last_ts.replace(second=0, microsecond=0) + timedelta(minutes=1)
            else:
                last_min = last_ts.replace(second=0, microsecond=0)
            end_utc = min(rth_close_utc, max(rth_open_utc, last_min))

            slice_targets: list[datetime] = []
            cur_utc = rth_open_utc
            while cur_utc <= end_utc:
                slice_targets.append(cur_utc)
                cur_utc += timedelta(minutes=1)

            def _capture_slice(cur_utc: datetime) -> None:
                nonlocal negative_pdf_frames
                sf = engine.get_spatial_field(norm_ticker)
                rnd_latest = (sf.get("rnd_cone") or {}).get("latest")
                hyb = sf.get("hybrid_gex")
                spot = _finite_pos(sf.get("spot_usd"))

                if spot is not None or rnd_latest is not None or hyb is not None:
                    et_dt = cur_utc.astimezone(ET_ZONE)
                    ts_et = et_dt.strftime("%H:%M")
                    minute_ep = (int(cur_utc.timestamp()) // 60) * 60

                    em_up: float | None = None
                    em_down: float | None = None
                    if em_plugin is not None:
                        em_latest = (em_plugin.snapshot(norm_ticker, {}) or {}).get("latest")
                        if isinstance(em_latest, dict):
                            em_up = _finite_pos(em_latest.get("cone_up"))
                            em_down = _finite_pos(em_latest.get("cone_down"))

                    rnd_compact: dict[str, Any] | None = None
                    if isinstance(rnd_latest, dict):
                        raw_curve = rnd_latest.get("density_curve") or []
                        has_neg = False
                        curve_compact: list[list[float]] = []
                        for pt in raw_curve:
                            if not isinstance(pt, dict):
                                continue
                            k_v = _finite_pos(pt.get("strike"))
                            pdf_v = _finite_float(pt.get("pdf"))
                            cdf_v = _finite_float(pt.get("cdf"))
                            if k_v is None or pdf_v is None or cdf_v is None:
                                continue
                            if pdf_v < -1e-12:
                                has_neg = True
                            curve_compact.append(
                                [round(k_v, 2), round(max(0.0, pdf_v), 7), round(cdf_v, 5)]
                            )
                        if has_neg:
                            negative_pdf_frames += 1

                        rnd_compact = {
                            "method": rnd_latest.get("method"),
                            "p05": _round_opt(rnd_latest.get("p05"), 2),
                            "p16": _round_opt(rnd_latest.get("p16"), 2),
                            "p25": _round_opt(rnd_latest.get("p25"), 2),
                            "p50": _round_opt(rnd_latest.get("p50"), 2),
                            "p75": _round_opt(rnd_latest.get("p75"), 2),
                            "p84": _round_opt(rnd_latest.get("p84"), 2),
                            "p95": _round_opt(rnd_latest.get("p95"), 2),
                            "mode_strike": _round_opt(rnd_latest.get("mode_strike"), 2),
                            "is_bimodal": bool(rnd_latest.get("is_bimodal")),
                            "secondary_mode_strike": _round_opt(
                                rnd_latest.get("secondary_mode_strike"), 2
                            ),
                            "tail_asymmetry_pts": _round_opt(
                                rnd_latest.get("tail_asymmetry_pts"), 2
                            ),
                            "interior_mass": _round_opt(rnd_latest.get("interior_mass"), 4),
                            "atm_iv": _round_opt(rnd_latest.get("atm_iv"), 4),
                            "density_curve": curve_compact,
                        }

                    hyb_compact: dict[str, Any] | None = None
                    hyb_prof: dict[float, float] = {}
                    anc_prof: dict[float, float] = {}
                    if isinstance(hyb, dict):
                        hyb_prof = _parse_str_profile(hyb.get("hybrid_profile"))
                        anc_prof = _parse_str_profile(hyb.get("anchor_profile"))
                        dg_60 = _parse_str_profile(hyb.get("dg_dt_60s"))
                        active_tr = str(hyb.get("active_track") or sf.get("active_track") or "warmup")
                        active_tracks_seen.add(active_tr)
                        hyb_compact = {
                            "active_track": active_tr,
                            "anchor_source": hyb.get("anchor_source"),
                            "orb_source": hyb.get("orb_source"),
                            "surface_anchor_as_of_utc": hyb.get("surface_anchor_as_of_utc"),
                            "orb_anchor_as_of_utc": hyb.get("orb_anchor_as_of_utc"),
                            "total_gex_usd": _round_opt(hyb.get("total_gex_usd"), 0),
                            "orb_total_gex_usd": _round_opt(hyb.get("orb_total_gex_usd"), 0),
                            "total_gex_dg_dt_60s": _round_opt(hyb.get("total_gex_dg_dt_60s"), 0),
                            "orb_total_gex_dg_dt_60s": _round_opt(
                                hyb.get("orb_total_gex_dg_dt_60s"), 0
                            ),
                            "call_wall": _round_opt(hyb.get("call_wall"), 2),
                            "put_wall": _round_opt(hyb.get("put_wall"), 2),
                            "king_strike": _round_opt(hyb.get("king_strike"), 2),
                            "gamma_flip": _round_opt(hyb.get("gamma_flip"), 2),
                            "walls_repaired": bool(hyb.get("walls_repaired")),
                            "surface_call_wall": _round_opt(hyb.get("surface_call_wall"), 2),
                            "surface_put_wall": _round_opt(hyb.get("surface_put_wall"), 2),
                            "surface_gamma_flip": _round_opt(hyb.get("surface_gamma_flip"), 2),
                            "regime": hyb.get("regime"),
                            "orb_regime": hyb.get("orb_regime"),
                            "model_divergence": bool(hyb.get("model_divergence")),
                            "wall_erosion_flags": list(hyb.get("wall_erosion_flags") or []),
                            "strikes": _compact_strikes_for_html(spot, hyb_prof, anc_prof, dg_60),
                        }
                    else:
                        active_tracks_seen.add(str(sf.get("active_track") or "warmup"))

                    raw_syn = sf.get("synthesis") or {}
                    syn_compact = {
                        "potential_regime": raw_syn.get("potential_regime", "neutral"),
                        "spot_rnd_percentile": _round_opt(raw_syn.get("spot_rnd_percentile"), 4),
                        "pinning_alignment_pts": _round_opt(
                            raw_syn.get("pinning_alignment_pts"), 2
                        ),
                        "pinning_resonance": raw_syn.get("pinning_resonance", "unknown"),
                        "dist_to_call_wall_pts": _round_opt(
                            raw_syn.get("dist_to_call_wall_pts"), 2
                        ),
                        "dist_to_put_wall_pts": _round_opt(raw_syn.get("dist_to_put_wall_pts"), 2),
                        "dist_to_flip_pts": _round_opt(raw_syn.get("dist_to_flip_pts"), 2),
                        "asymmetry_ratio": _round_opt(raw_syn.get("asymmetry_ratio"), 3),
                        "nearest_darkpool_usd": _round_opt(raw_syn.get("nearest_darkpool_usd"), 2),
                    }

                    slices.append(
                        {
                            "ts_utc": cur_utc.isoformat().replace("+00:00", "Z"),
                            "ts_et": ts_et,
                            "minute_ep": minute_ep,
                            "spot": _round_opt(spot, 2),
                            "em_cone_up": _round_opt(em_up, 2),
                            "em_cone_down": _round_opt(em_down, 2),
                            "active_track": sf.get("active_track", "warmup"),
                            "rnd": rnd_compact,
                            "hybrid_gex": hyb_compact,
                            "synthesis": syn_compact,
                        }
                    )

                    eval_frames.append(
                        {
                            "ts_utc": cur_utc,
                            "ts_et": ts_et,
                            "minute_ep": minute_ep,
                            "has_hybrid": isinstance(hyb, dict),
                            "anchor_source": hyb.get("anchor_source") if isinstance(hyb, dict) else None,
                            "orb_source": hyb.get("orb_source") if isinstance(hyb, dict) else None,
                            "surface_anchor_ts_utc": (
                                _safe_parse_ts(hyb.get("surface_anchor_as_of_utc"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "orb_anchor_ts_utc": (
                                _safe_parse_ts(hyb.get("orb_anchor_as_of_utc"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "hybrid_profile": hyb_prof,
                            "anchor_profile": anc_prof,
                            "orb_total_gex_usd": (
                                _finite_float(hyb.get("orb_total_gex_usd"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "call_wall": (
                                _finite_float(hyb.get("call_wall"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "put_wall": (
                                _finite_float(hyb.get("put_wall"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "king_strike": (
                                _finite_float(hyb.get("king_strike"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "gamma_flip": (
                                _finite_float(hyb.get("gamma_flip"))
                                if isinstance(hyb, dict)
                                else None
                            ),
                            "model_divergence": (
                                bool(hyb.get("model_divergence"))
                                if isinstance(hyb, dict)
                                else False
                            ),
                        }
                    )

            feed.replay_slices(slice_targets, _capture_slice)

        replay_elapsed_sec = round(time.perf_counter() - t0, 3)

        close_1600_usd, close_1600_source = _resolve_close_1600(
            con, root, session_date.strip(), norm_ticker, slices
        )
        official_heatmaps = _load_official_heatmap_frames(
            con, root, session_date.strip(), norm_ticker, norm_mode
        )
        official_orbs = _load_official_orb_frames(
            con, root, session_date.strip(), norm_ticker, norm_mode
        )
        history_1m_truth = load_history_1m_truth(
            con, root, session_date.strip(), norm_ticker
        )
    finally:
        con.close()

    # RND & Pinning EOD calibration KPIs
    rnd_frames = 0
    pava_bl_frames = 0
    bsm_fallback_frames = 0
    rnd_in_1s = 0
    rnd_in_90 = 0
    rnd_widths_1s: list[float] = []
    rnd_widths_90: list[float] = []

    em_frames = 0
    em_in_1s = 0
    em_widths_1s: list[float] = []

    pin_window_slices = 0
    pin_mode_errs: list[float] = []
    pin_king_errs: list[float] = []

    for sl in slices:
        rnd = sl["rnd"]
        if isinstance(rnd, dict):
            rnd_frames += 1
            if rnd.get("method") == "pava_bl":
                pava_bl_frames += 1
            else:
                bsm_fallback_frames += 1

            p05 = _finite_float(rnd.get("p05"))
            p16 = _finite_float(rnd.get("p16"))
            p84 = _finite_float(rnd.get("p84"))
            p95 = _finite_float(rnd.get("p95"))
            if p16 is not None and p84 is not None:
                rnd_widths_1s.append(p84 - p16)
                if close_1600_usd is not None and p16 <= close_1600_usd <= p84:
                    rnd_in_1s += 1
            if p05 is not None and p95 is not None:
                rnd_widths_90.append(p95 - p05)
                if close_1600_usd is not None and p05 <= close_1600_usd <= p95:
                    rnd_in_90 += 1

        em_dn = _finite_float(sl.get("em_cone_down"))
        em_up = _finite_float(sl.get("em_cone_up"))
        if em_dn is not None and em_up is not None:
            em_frames += 1
            em_widths_1s.append(em_up - em_dn)
            if close_1600_usd is not None and em_dn <= close_1600_usd <= em_up:
                em_in_1s += 1

        if "14:00" <= sl["ts_et"] <= "15:45":
            pin_window_slices += 1
            if close_1600_usd is not None:
                if isinstance(rnd, dict):
                    mode_k = _finite_float(rnd.get("mode_strike"))
                    if mode_k is not None:
                        pin_mode_errs.append(abs(mode_k - close_1600_usd))
                hyb_s = sl["hybrid_gex"]
                if isinstance(hyb_s, dict):
                    king_k = _finite_float(hyb_s.get("king_strike"))
                    if king_k is not None:
                        pin_king_errs.append(abs(king_k - close_1600_usd))

    surface_eval = _evaluate_surface_track(eval_frames, official_heatmaps)
    orb_eval = _evaluate_orb_track(eval_frames, official_orbs, history_1m_truth)

    if "pro_plus" in active_tracks_seen:
        dominant_track = "pro_plus"
    elif "pro" in active_tracks_seen:
        dominant_track = "pro"
    else:
        dominant_track = "warmup"

    metrics: dict[str, Any] = {
        "total_slices": len(slices),
        "rnd_frames": rnd_frames,
        "pava_bl_frames": pava_bl_frames,
        "bsm_fallback_frames": bsm_fallback_frames,
        "pava_bl_ratio": round(pava_bl_frames / rnd_frames, 4) if rnd_frames > 0 else None,
        "negative_pdf_frames": negative_pdf_frames,
        "rnd_p16_p84_capture_rate": (
            round(rnd_in_1s / rnd_frames, 4)
            if (rnd_frames > 0 and close_1600_usd is not None)
            else None
        ),
        "rnd_p05_p95_capture_rate": (
            round(rnd_in_90 / rnd_frames, 4)
            if (rnd_frames > 0 and close_1600_usd is not None)
            else None
        ),
        "em_1sigma_capture_rate": (
            round(em_in_1s / em_frames, 4)
            if (em_frames > 0 and close_1600_usd is not None)
            else None
        ),
        "rnd_avg_width_1s_pts": _round_opt(_mae(rnd_widths_1s), 2),
        "rnd_avg_width_90_pts": _round_opt(_mae(rnd_widths_90), 2),
        "em_avg_width_1s_pts": _round_opt(_mae(em_widths_1s), 2),
        "pinning_window_slices": pin_window_slices,
        "pinning_mode_mae_pts": _round_opt(_mae(pin_mode_errs), 2),
        "pinning_king_mae_pts": _round_opt(_mae(pin_king_errs), 2),
        "replay_elapsed_sec": replay_elapsed_sec,
        "surface_eval": surface_eval,
        "orb_eval": orb_eval,
    }

    return {
        "schema_version": "spatial_field_report.v1",
        "session_date": session_date.strip(),
        "ticker": norm_ticker,
        "track_mode": norm_mode,
        "active_track": dominant_track,
        "close_1600_usd": _round_opt(close_1600_usd, 2),
        "close_1600_source": close_1600_source,
        "metrics": metrics,
        "slices": slices,
    }


def _safe_embed_json(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return raw.replace("</", "<\\/")


def render_spatial_report_html(report_data: dict[str, Any]) -> str:
    """Render a zero-CDN, dark-theme, single-file interactive HTML diagnostic report."""
    session_date = str(report_data.get("session_date") or "")
    ticker = str(report_data.get("ticker") or "SPX")
    embedded_json = _safe_embed_json(report_data)

    html = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Spatial Potential Field v1 — {ticker} {session_date}</title>
<style>
  :root {{
    --bg: #0b0f17;
    --panel: #111827;
    --panel-2: #161f30;
    --border: #243047;
    --text: #e5edf8;
    --muted: #8fa1bc;
    --cyan: #38bdf8;
    --amber: #f59e0b;
    --emerald: #10b981;
    --rose: #f43f5e;
    --violet: #a78bfa;
    --slate: #64748b;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    padding: 16px;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "SF Mono", Menlo, monospace;
    font-size: 13px;
    line-height: 1.45;
  }}
  .wrap {{ max-width: 1480px; margin: 0 auto; }}
  header {{
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: baseline;
    gap: 12px;
    margin-bottom: 12px;
    padding-bottom: 10px;
    border-bottom: 1px solid var(--border);
  }}
  h1 {{ margin: 0; font-size: 18px; font-weight: 700; letter-spacing: 0.3px; }}
  .sub {{ color: var(--muted); font-size: 12px; }}
  .kpi-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 10px;
    margin-bottom: 14px;
  }}
  .kpi {{
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px 12px;
  }}
  .kpi .label {{ color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.4px; }}
  .kpi .val {{ font-size: 17px; font-weight: 700; margin-top: 3px; }}
  .kpi .hint {{ color: var(--muted); font-size: 11px; margin-top: 2px; }}
  .card {{
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
    margin-bottom: 14px;
  }}
  .card-head {{
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    margin-bottom: 8px;
  }}
  .card-title {{ font-size: 13px; font-weight: 700; color: var(--text); }}
  .legend {{ display: flex; flex-wrap: wrap; gap: 12px; font-size: 11px; color: var(--muted); align-items: center; }}
  .dot {{ display: inline-block; width: 9px; height: 9px; border-radius: 2px; margin-right: 4px; vertical-align: middle; }}
  label.toggle {{ display: inline-flex; align-items: center; gap: 5px; cursor: pointer; color: var(--text); }}
  canvas {{ width: 100%; display: block; border-radius: 6px; background: #0d1320; }}
  #day-canvas {{ height: 320px; cursor: crosshair; }}
  .scrubber {{
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px;
    background: var(--panel-2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px 12px;
    margin-bottom: 14px;
  }}
  .scrubber button {{
    background: #1f2b40;
    color: var(--text);
    border: 1px solid #324361;
    border-radius: 6px;
    padding: 5px 11px;
    font-size: 12px;
    cursor: pointer;
  }}
  .scrubber button:hover {{ background: #2a3954; }}
  .scrubber input[type="range"] {{ flex: 1 1 300px; accent-color: var(--cyan); cursor: pointer; }}
  .time-readout {{ font-weight: 700; color: var(--cyan); min-width: 110px; text-align: center; }}
  .split {{
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 14px;
    margin-bottom: 14px;
  }}
  @media (max-width: 960px) {{ .split {{ grid-template-columns: 1fr; }} }}
  #rnd-canvas, #gex-canvas {{ height: 340px; }}
  .syn-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
    gap: 10px;
    margin-bottom: 14px;
  }}
  .badge {{
    display: inline-block;
    padding: 2px 7px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 700;
    border: 1px solid transparent;
  }}
  .b-ok {{ background: rgba(16,185,129,0.16); color: var(--emerald); border-color: rgba(16,185,129,0.4); }}
  .b-warn {{ background: rgba(245,158,11,0.16); color: var(--amber); border-color: rgba(245,158,11,0.4); }}
  .b-bad {{ background: rgba(244,63,94,0.16); color: var(--rose); border-color: rgba(244,63,94,0.4); }}
  .b-info {{ background: rgba(56,189,248,0.16); color: var(--cyan); border-color: rgba(56,189,248,0.4); }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12px; }}
  th, td {{ padding: 6px 8px; border-bottom: 1px solid var(--border); text-align: left; }}
  th {{ color: var(--muted); font-weight: 600; }}
  .mono {{ font-variant-numeric: tabular-nums; }}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>Spatial Potential Field v1 — Offline Diagnostic Report</h1>
      <div class="sub" id="hdr-meta"></div>
    </div>
    <div class="sub">Zero-CDN Single-File Report · Strict Same-Dimension Evaluation (Surface $10^9 vs Orb $10^7)</div>
  </header>

  <section class="kpi-grid" id="kpi-grid"></section>

  <section class="card">
    <div class="card-head">
      <div class="card-title">Intraday RTH Trajectory &amp; Model-Free RND Cone (click chart to jump)</div>
      <div class="legend">
        <span><i class="dot" style="background:#e5edf8"></i>Spot</span>
        <span><i class="dot" style="background:rgba(56,189,248,0.22)"></i>RND P05–P95</span>
        <span><i class="dot" style="background:rgba(56,189,248,0.45)"></i>RND P16–P84</span>
        <span><i class="dot" style="background:#38bdf8"></i>P50</span>
        <span><i class="dot" style="background:#f59e0b"></i>Mode</span>
        <span><i class="dot" style="background:#f43f5e"></i>16:00 Close</span>
        <label class="toggle"><input type="checkbox" id="toggle-em" checked />M1 Symmetric &plusmn;1&sigma; Cone</label>
      </div>
    </div>
    <canvas id="day-canvas"></canvas>
  </section>

  <section class="scrubber">
    <button id="btn-prev" title="Previous minute (Left Arrow)">-1m</button>
    <button id="btn-play" title="Play / Pause (Space)">Play</button>
    <button id="btn-next" title="Next minute (Right Arrow)">+1m</button>
    <input type="range" id="time-slider" min="0" max="0" value="0" />
    <div class="time-readout mono" id="time-readout">--:-- ET</div>
    <span class="sub" id="slice-badges"></span>
  </section>

  <section class="split">
    <div class="card" style="margin-bottom:0">
      <div class="card-head">
        <div class="card-title">Model-Free RND Density f_Q(S_T)</div>
        <div class="legend" id="rnd-head-meta"></div>
      </div>
      <canvas id="rnd-canvas"></canvas>
    </div>
    <div class="card" style="margin-bottom:0">
      <div class="card-head">
        <div class="card-title">Hybrid Live GEX vs Anchor GEX + &part;G/&part;t (60s)</div>
        <div class="legend" id="gex-head-meta"></div>
      </div>
      <canvas id="gex-canvas"></canvas>
    </div>
  </section>

  <section class="syn-grid" id="syn-grid"></section>

  <section class="card">
    <div class="card-head">
      <div class="card-title">Like-for-Like Evaluation Breakdown (Zero Cross-Unit Mixing)</div>
      <div class="sub">Surface Channel ($10^9/1%) evaluated strictly vs Official Heatmap 0DTE · Orb Channel ($10^7) evaluated strictly vs Official Dealer GEX / 1m History</div>
    </div>
    <table class="mono" id="eval-table"></table>
  </section>
</div>

<script id="spatial-report-data" type="application/json">{embedded_json}</script>
<script>
(function() {{
  const dataEl = document.getElementById("spatial-report-data");
  const REPORT = JSON.parse(dataEl.textContent);
  const SLICES = REPORT.slices || [];
  const METRICS = REPORT.metrics || {{}};
  const SURF = METRICS.surface_eval || {{}};
  const ORB = METRICS.orb_eval || {{}};

  let curIdx = SLICES.length ? SLICES.length - 1 : 0;
  let playing = false;
  let timerId = null;

  const fmtNum = (v, d = 2) => (v === null || v === undefined || !Number.isFinite(v)) ? "--" : Number(v).toFixed(d);
  const fmtPct = (v, d = 1) => (v === null || v === undefined || !Number.isFinite(v)) ? "--" : (Number(v) * 100).toFixed(d) + "%";
  const fmtUsd = (v) => {{
    if (v === null || v === undefined || !Number.isFinite(v)) return "--";
    const a = Math.abs(v);
    if (a >= 1e9) return (v / 1e9).toFixed(2) + "B";
    if (a >= 1e6) return (v / 1e6).toFixed(1) + "M";
    if (a >= 1e3) return (v / 1e3).toFixed(0) + "K";
    return Number(v).toFixed(0);
  }};

  document.getElementById("hdr-meta").textContent =
    `${{REPORT.ticker}} · Date ${{REPORT.session_date}} · Mode ${{REPORT.track_mode}} · Active Track ${{REPORT.active_track}} · 16:00 Close ${{fmtNum(REPORT.close_1600_usd)}} (${{REPORT.close_1600_source}})`;

  const kpis = [
    {{ label: "Track / Slices", val: `${{REPORT.active_track}} (${{METRICS.total_slices || 0}}m)`, hint: `Mode: ${{REPORT.track_mode}} · Replay ${{fmtNum(METRICS.replay_elapsed_sec, 2)}}s` }},
    {{ label: "Valid PAVA-BL RND", val: fmtPct(METRICS.pava_bl_ratio, 1), hint: `${{METRICS.pava_bl_frames || 0}}/${{METRICS.rnd_frames || 0}} · Neg PDF: ${{METRICS.negative_pdf_frames ?? 0}}` }},
    {{ label: "RND [P16,P84] vs M1 ±1σ", val: `${{fmtPct(METRICS.rnd_p16_p84_capture_rate, 1)}} vs ${{fmtPct(METRICS.em_1sigma_capture_rate, 1)}}`, hint: `P05–P95: ${{fmtPct(METRICS.rnd_p05_p95_capture_rate, 1)}} · Avg W: ${{fmtNum(METRICS.rnd_avg_width_1s_pts, 1)}} pts` }},
    {{ label: "Pinning MAE (14:00–15:45)", val: `Mode ${{fmtNum(METRICS.pinning_mode_mae_pts, 1)}} · King ${{fmtNum(METRICS.pinning_king_mae_pts, 1)}}`, hint: `Window slices: ${{METRICS.pinning_window_slices || 0}}` }},
    {{ label: "Surface RMSE Δ ($10⁹)", val: SURF.total_gex_rmse_improvement_pct !== null && SURF.total_gex_rmse_improvement_pct !== undefined ? `${{fmtNum(SURF.total_gex_rmse_improvement_pct, 1)}}%` : "--", hint: `RMSE $${{fmtUsd(SURF.total_gex_rmse_usd)}} · Dir Hit ${{fmtPct(SURF.direction_hit_rate, 1)}} (n=${{SURF.sample_count || 0}})` }},
    {{ label: "Orb Eval ($10⁷) / Div", val: `$${{fmtUsd(ORB.orb_total_gex_rmse_usd)}}`, hint: `Div Rate: ${{fmtPct(ORB.model_divergence_rate, 1)}} · 1m Truth: ${{ORB.history_1m_available ? ORB.history_1m_sample_count + "m" : "none"}}` }},
  ];
  document.getElementById("kpi-grid").innerHTML = kpis.map(k =>
    `<div class="kpi"><div class="label">${{k.label}}</div><div class="val mono">${{k.val}}</div><div class="hint">${{k.hint}}</div></div>`
  ).join("");

  document.getElementById("eval-table").innerHTML = `
    <thead><tr><th>Channel</th><th>Unit Scale</th><th>Samples</th><th>Total GEX RMSE</th><th>Baseline / Detail</th><th>Structural / Direction</th></tr></thead>
    <tbody>
      <tr>
        <td>Surface Track (Hybrid Profile vs Next Heatmap 0DTE)</td>
        <td>${{SURF.unit_scale || "--"}}</td>
        <td>${{SURF.sample_count || 0}}</td>
        <td>$${{fmtUsd(SURF.total_gex_rmse_usd)}} (Strike $${{fmtUsd(SURF.strike_profile_rmse_usd)}})</td>
        <td>Static Baseline $${{fmtUsd(SURF.baseline_total_gex_rmse_usd)}} (Δ ${{fmtNum(SURF.total_gex_rmse_improvement_pct, 2)}}%)</td>
        <td>Dir Hit ${{fmtPct(SURF.direction_hit_rate, 1)}} (${{SURF.direction_hits || 0}}/${{SURF.direction_trials || 0}})</td>
      </tr>
      <tr>
        <td>Orb Authority vs Next Dealer GEX Snapshot</td>
        <td>${{ORB.unit_scale || "--"}}</td>
        <td>${{ORB.snapshot_sample_count || 0}}</td>
        <td>$${{fmtUsd(ORB.snapshot_orb_total_gex_rmse_usd)}}</td>
        <td>Model Divergence ${{fmtPct(ORB.model_divergence_rate, 1)}} (${{ORB.model_divergence_frames || 0}}/${{ORB.total_hybrid_frames || 0}})</td>
        <td>CW ${{fmtNum(ORB.snapshot_call_wall_mae_pts, 1)}} · PW ${{fmtNum(ORB.snapshot_put_wall_mae_pts, 1)}} · King ${{fmtNum(ORB.snapshot_king_strike_mae_pts, 1)}} · Flip ${{fmtNum(ORB.snapshot_gamma_flip_mae_pts, 1)}} pts</td>
      </tr>
      <tr>
        <td>Orb Authority vs Official 1m History Archive</td>
        <td>${{ORB.unit_scale || "--"}}</td>
        <td>${{ORB.history_1m_sample_count || 0}} / ${{ORB.history_1m_rows || 0}}</td>
        <td>$${{fmtUsd(ORB.history_1m_orb_total_gex_rmse_usd)}}</td>
        <td>MAE $${{fmtUsd(ORB.history_1m_orb_total_gex_mae_usd)}} · Available: ${{ORB.history_1m_available ? "yes" : "no"}}</td>
        <td>CW ${{fmtNum(ORB.history_1m_call_wall_mae_pts, 1)}} · PW ${{fmtNum(ORB.history_1m_put_wall_mae_pts, 1)}} · King ${{fmtNum(ORB.history_1m_king_strike_mae_pts, 1)}} · Flip ${{fmtNum(ORB.history_1m_gamma_flip_mae_pts, 1)}} pts</td>
      </tr>
    </tbody>
  `;

  const slider = document.getElementById("time-slider");
  slider.max = Math.max(0, SLICES.length - 1);
  slider.value = curIdx;

  function setupCanvas(canvas) {{
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const w = Math.max(300, Math.round(rect.width));
    const h = Math.max(220, Math.round(rect.height));
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    return {{ ctx, w, h }};
  }}

  const dayCanvas = document.getElementById("day-canvas");
  const rndCanvas = document.getElementById("rnd-canvas");
  const gexCanvas = document.getElementById("gex-canvas");
  const toggleEm = document.getElementById("toggle-em");

  function drawDayChart() {{
    const {{ ctx, w, h }} = setupCanvas(dayCanvas);
    if (!SLICES.length) {{
      ctx.fillStyle = "#8fa1bc";
      ctx.fillText("No RTH replay slices available.", 20, 40);
      return;
    }}
    const pad = {{ l: 58, r: 22, t: 16, b: 28 }};
    const pw = w - pad.l - pad.r;
    const ph = h - pad.t - pad.b;

    const showEm = toggleEm.checked;
    let yMin = Infinity, yMax = -Infinity;
    const pushY = (v) => {{ if (v !== null && v !== undefined && Number.isFinite(v)) {{ yMin = Math.min(yMin, v); yMax = Math.max(yMax, v); }} }};
    SLICES.forEach(s => {{
      pushY(s.spot);
      if (s.rnd) {{ pushY(s.rnd.p05); pushY(s.rnd.p95); pushY(s.rnd.mode_strike); }}
      if (showEm) {{ pushY(s.em_cone_down); pushY(s.em_cone_up); }}
    }});
    pushY(REPORT.close_1600_usd);
    if (!Number.isFinite(yMin)) {{ yMin = 0; yMax = 100; }}
    const span = Math.max(10, yMax - yMin);
    yMin -= span * 0.06;
    yMax += span * 0.06;

    const xOf = (i) => pad.l + (SLICES.length <= 1 ? pw * 0.5 : (i / (SLICES.length - 1)) * pw);
    const yOf = (v) => pad.t + ((yMax - v) / (yMax - yMin)) * ph;

    // Grid
    ctx.strokeStyle = "#1c2638";
    ctx.lineWidth = 1;
    ctx.fillStyle = "#8fa1bc";
    ctx.font = "11px monospace";
    for (let g = 0; g <= 5; g++) {{
      const val = yMin + (g / 5) * (yMax - yMin);
      const y = yOf(val);
      ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(w - pad.r, y); ctx.stroke();
      ctx.fillText(val.toFixed(0), 8, y + 4);
    }}
    const step = Math.max(1, Math.floor(SLICES.length / 8));
    for (let i = 0; i < SLICES.length; i += step) {{
      const x = xOf(i);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, h - pad.b); ctx.stroke();
      ctx.fillText(SLICES[i].ts_et, x - 16, h - 8);
    }}

    function drawBand(getLo, getHi, color) {{
      const pts = [];
      for (let i = 0; i < SLICES.length; i++) {{
        const lo = getLo(SLICES[i]), hi = getHi(SLICES[i]);
        if (lo !== null && hi !== null && Number.isFinite(lo) && Number.isFinite(hi)) {{
          pts.push([xOf(i), yOf(lo), yOf(hi)]);
        }}
      }}
      if (pts.length < 2) return;
      ctx.fillStyle = color;
      ctx.beginPath();
      ctx.moveTo(pts[0][0], pts[0][2]);
      for (let i = 1; i < pts.length; i++) ctx.lineTo(pts[i][0], pts[i][2]);
      for (let i = pts.length - 1; i >= 0; i--) ctx.lineTo(pts[i][0], pts[i][1]);
      ctx.closePath();
      ctx.fill();
    }}

    function drawLine(getVal, color, width, dash) {{
      ctx.save();
      ctx.strokeStyle = color;
      ctx.lineWidth = width;
      if (dash) ctx.setLineDash(dash);
      ctx.beginPath();
      let started = false;
      for (let i = 0; i < SLICES.length; i++) {{
        const v = getVal(SLICES[i]);
        if (v === null || v === undefined || !Number.isFinite(v)) {{ started = false; continue; }}
        const x = xOf(i), y = yOf(v);
        if (!started) {{ ctx.moveTo(x, y); started = true; }} else ctx.lineTo(x, y);
      }}
      ctx.stroke();
      ctx.restore();
    }}

    drawBand(s => s.rnd ? s.rnd.p05 : null, s => s.rnd ? s.rnd.p95 : null, "rgba(56,189,248,0.14)");
    drawBand(s => s.rnd ? s.rnd.p16 : null, s => s.rnd ? s.rnd.p84 : null, "rgba(56,189,248,0.28)");
    if (showEm) {{
      drawLine(s => s.em_cone_up, "rgba(167,139,250,0.85)", 1.3, [4, 4]);
      drawLine(s => s.em_cone_down, "rgba(167,139,250,0.85)", 1.3, [4, 4]);
    }}
    drawLine(s => s.rnd ? s.rnd.p50 : null, "#38bdf8", 1.5);
    drawLine(s => s.rnd ? s.rnd.mode_strike : null, "#f59e0b", 1.4);
    drawLine(s => s.spot, "#e5edf8", 2.0);

    if (REPORT.close_1600_usd !== null && Number.isFinite(REPORT.close_1600_usd)) {{
      const yc = yOf(REPORT.close_1600_usd);
      ctx.save();
      ctx.strokeStyle = "#f43f5e";
      ctx.setLineDash([6, 4]);
      ctx.lineWidth = 1.4;
      ctx.beginPath(); ctx.moveTo(pad.l, yc); ctx.lineTo(w - pad.r, yc); ctx.stroke();
      ctx.restore();
    }}

    // Active minute cursor
    const cx = xOf(curIdx);
    ctx.strokeStyle = "rgba(245,158,11,0.9)";
    ctx.lineWidth = 1.5;
    ctx.beginPath(); ctx.moveTo(cx, pad.t); ctx.lineTo(cx, h - pad.b); ctx.stroke();
  }}

  function drawRndPanel(slice) {{
    const {{ ctx, w, h }} = setupCanvas(rndCanvas);
    const metaEl = document.getElementById("rnd-head-meta");
    const rnd = slice ? slice.rnd : null;
    if (!rnd || !rnd.density_curve || rnd.density_curve.length < 2) {{
      metaEl.textContent = "No RND curve";
      ctx.fillStyle = "#8fa1bc";
      ctx.fillText("No RND density available at this minute.", 20, 40);
      return;
    }}
    metaEl.innerHTML = `<span class="badge b-info">${{rnd.method || "unknown"}}</span>`
      + (rnd.is_bimodal ? `<span class="badge b-warn">BIMODAL (${{fmtNum(rnd.secondary_mode_strike, 0)}})</span>` : "")
      + `<span>IV ${{fmtPct(rnd.atm_iv, 1)}} · Mass ${{fmtPct(rnd.interior_mass, 1)}}</span>`;

    const pad = {{ l: 50, r: 18, t: 20, b: 30 }};
    const pw = w - pad.l - pad.r;
    const ph = h - pad.t - pad.b;
    const curve = rnd.density_curve;
    const kMin = curve[0][0], kMax = curve[curve.length - 1][0];
    const pdfMax = Math.max(1e-6, ...curve.map(p => p[1])) * 1.12;

    const xOf = (k) => pad.l + ((k - kMin) / Math.max(1e-6, kMax - kMin)) * pw;
    const yOf = (p) => pad.t + ((pdfMax - p) / pdfMax) * ph;

    // Grid
    ctx.strokeStyle = "#1c2638";
    ctx.fillStyle = "#8fa1bc";
    ctx.font = "11px monospace";
    for (let g = 0; g <= 4; g++) {{
      const k = kMin + (g / 4) * (kMax - kMin);
      const x = xOf(k);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, h - pad.b); ctx.stroke();
      ctx.fillText(k.toFixed(0), x - 14, h - 8);
    }}

    // Shaded P16-P84 region
    if (rnd.p16 !== null && rnd.p84 !== null) {{
      ctx.fillStyle = "rgba(56,189,248,0.22)";
      ctx.beginPath();
      const sub = curve.filter(p => p[0] >= rnd.p16 && p[0] <= rnd.p84);
      if (sub.length >= 2) {{
        ctx.moveTo(xOf(sub[0][0]), h - pad.b);
        sub.forEach(p => ctx.lineTo(xOf(p[0]), yOf(p[1])));
        ctx.lineTo(xOf(sub[sub.length - 1][0]), h - pad.b);
        ctx.closePath();
        ctx.fill();
      }}
    }}

    // PDF curve
    ctx.strokeStyle = "#38bdf8";
    ctx.lineWidth = 2;
    ctx.beginPath();
    curve.forEach((p, idx) => {{
      const x = xOf(p[0]), y = yOf(p[1]);
      if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }});
    ctx.stroke();

    function vLine(k, color, label, dash) {{
      if (k === null || k === undefined || !Number.isFinite(k) || k < kMin || k > kMax) return;
      const x = xOf(k);
      ctx.save();
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.6;
      if (dash) ctx.setLineDash(dash);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, h - pad.b); ctx.stroke();
      ctx.fillStyle = color;
      ctx.fillText(label, Math.min(w - 64, x + 3), pad.t + 12);
      ctx.restore();
    }}

    vLine(slice.spot, "#e5edf8", `Spot ${{fmtNum(slice.spot, 0)}}`);
    vLine(rnd.mode_strike, "#f59e0b", `Mode ${{fmtNum(rnd.mode_strike, 0)}}`, [3, 3]);
    vLine(REPORT.close_1600_usd, "#f43f5e", `16:00`, [6, 4]);
  }}

  function drawGexPanel(slice) {{
    const {{ ctx, w, h }} = setupCanvas(gexCanvas);
    const metaEl = document.getElementById("gex-head-meta");
    const hyb = slice ? slice.hybrid_gex : null;
    if (!hyb || !hyb.strikes || !hyb.strikes.length) {{
      metaEl.textContent = "No Hybrid GEX surface";
      ctx.fillStyle = "#8fa1bc";
      ctx.fillText("No Hybrid GEX strikes available at this minute.", 20, 40);
      return;
    }}
    metaEl.innerHTML = `<span class="badge b-info">Surf $${{fmtUsd(hyb.total_gex_usd)}}</span>`
      + `<span class="badge b-ok">Orb $${{fmtUsd(hyb.orb_total_gex_usd)}}</span>`
      + (hyb.model_divergence ? `<span class="badge b-bad">DIVERGENCE</span>` : "");

    const pad = {{ l: 56, r: 22, t: 18, b: 26 }};
    const pw = w - pad.l - pad.r;
    const ph = h - pad.t - pad.b;
    const rows = hyb.strikes.slice().sort((a, b) => b[0] - a[0]);
    const maxMag = Math.max(1, ...rows.map(r => Math.max(Math.abs(r[1]), Math.abs(r[2]), Math.abs(r[3]))));
    const midX = pad.l + pw * 0.5;
    const halfW = pw * 0.46;
    const rowH = ph / Math.max(1, rows.length);

    // Zero axis
    ctx.strokeStyle = "#334155";
    ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(midX, pad.t); ctx.lineTo(midX, h - pad.b); ctx.stroke();

    ctx.font = "10px monospace";
    rows.forEach((r, idx) => {{
      const [k, hybV, ancV, dgV] = r;
      const y = pad.t + idx * rowH;
      const bh = Math.max(2, rowH * 0.65);

      // Anchor ghost bar
      const aw = (ancV / maxMag) * halfW;
      ctx.strokeStyle = "rgba(148,163,184,0.55)";
      ctx.lineWidth = 1;
      ctx.strokeRect(aw >= 0 ? midX : midX + aw, y + (rowH - bh) * 0.5, Math.abs(aw), bh);

      // Hybrid filled bar
      const hw = (hybV / maxMag) * halfW;
      ctx.fillStyle = hybV >= 0 ? "rgba(16,185,129,0.75)" : "rgba(244,63,94,0.75)";
      ctx.fillRect(hw >= 0 ? midX : midX + hw, y + (rowH - bh) * 0.5, Math.abs(hw), bh);

      // 60s dg/dt overlay marker
      if (Math.abs(dgV) > 0) {{
        const dx = midX + (dgV / maxMag) * halfW;
        ctx.fillStyle = "#f59e0b";
        ctx.fillRect(dx - 2, y + (rowH - bh) * 0.5, 4, bh);
      }}

      if (idx % Math.max(1, Math.ceil(rows.length / 16)) === 0) {{
        ctx.fillStyle = "#8fa1bc";
        ctx.fillText(k.toFixed(0), 6, y + rowH * 0.72);
      }}

      // Structural tags
      const tags = [];
      if (hyb.call_wall !== null && Math.abs(k - hyb.call_wall) < 1e-3) tags.push("CW");
      if (hyb.put_wall !== null && Math.abs(k - hyb.put_wall) < 1e-3) tags.push("PW");
      if (hyb.king_strike !== null && Math.abs(k - hyb.king_strike) < 1e-3) tags.push("KING");
      if (hyb.gamma_flip !== null && Math.abs(k - hyb.gamma_flip) <= 2.5) tags.push("FLIP");
      if (tags.length) {{
        ctx.fillStyle = "#fbbf24";
        ctx.fillText(tags.join("/"), w - 58, y + rowH * 0.72);
      }}
    }});
  }}

  function renderSynthesis(slice) {{
    const syn = (slice && slice.synthesis) || {{}};
    const hyb = (slice && slice.hybrid_gex) || {{}};
    const rnd = (slice && slice.rnd) || {{}};
    const erosion = (hyb.wall_erosion_flags || []).join(", ") || "none";
    const cards = [
      {{ label: "Potential Regime", val: syn.potential_regime || "neutral", hint: `GEX Regime: ${{hyb.regime || "--"}}` }},
      {{ label: "Spot RND Percentile", val: fmtPct(syn.spot_rnd_percentile, 1), hint: `Spot: ${{fmtNum(slice ? slice.spot : null)}}` }},
      {{ label: "Pinning Resonance", val: syn.pinning_resonance || "unknown", hint: `|Mode - King|: ${{fmtNum(syn.pinning_alignment_pts, 1)}} pts` }},
      {{ label: "Tail Asymmetry", val: `${{fmtNum(rnd.tail_asymmetry_pts, 1)}} pts`, hint: `L/R Wing Ratio: ${{fmtNum(syn.asymmetry_ratio, 2)}}` }},
      {{ label: "Model Divergence", val: hyb.model_divergence ? "YES" : "NO", hint: `Surf ${{hyb.regime || "--"}} vs Orb ${{hyb.orb_regime || "--"}}` }},
      {{ label: "Wall Erosion Flags", val: erosion, hint: `dCW ${{fmtNum(syn.dist_to_call_wall_pts, 1)}} · dPW ${{fmtNum(syn.dist_to_put_wall_pts, 1)}}` }},
    ];
    document.getElementById("syn-grid").innerHTML = cards.map(c =>
      `<div class="kpi"><div class="label">${{c.label}}</div><div class="val mono">${{c.val}}</div><div class="hint">${{c.hint}}</div></div>`
    ).join("");
  }}

  function renderAll() {{
    const sl = SLICES[curIdx] || null;
    slider.value = curIdx;
    document.getElementById("time-readout").textContent = sl ? `${{sl.ts_et}} ET` : "--:-- ET";
    document.getElementById("slice-badges").textContent = sl
      ? `Spot ${{fmtNum(sl.spot)}} · Track ${{sl.active_track}}`
      : "";
    drawDayChart();
    drawRndPanel(sl);
    drawGexPanel(sl);
    renderSynthesis(sl);
  }}

  slider.addEventListener("input", () => {{ curIdx = Number(slider.value); renderAll(); }});
  toggleEm.addEventListener("change", renderAll);
  document.getElementById("btn-prev").addEventListener("click", () => {{ curIdx = Math.max(0, curIdx - 1); renderAll(); }});
  document.getElementById("btn-next").addEventListener("click", () => {{ curIdx = Math.min(Math.max(0, SLICES.length - 1), curIdx + 1); renderAll(); }});
  document.getElementById("btn-play").addEventListener("click", () => {{
    playing = !playing;
    document.getElementById("btn-play").textContent = playing ? "Pause" : "Play";
    if (playing) {{
      if (curIdx >= SLICES.length - 1) curIdx = 0;
      timerId = setInterval(() => {{
        if (curIdx < SLICES.length - 1) {{ curIdx += 1; renderAll(); }}
        else {{ playing = false; clearInterval(timerId); document.getElementById("btn-play").textContent = "Play"; }}
      }}, 180);
    }} else if (timerId) {{
      clearInterval(timerId);
    }}
  }});
  dayCanvas.addEventListener("click", (ev) => {{
    if (!SLICES.length) return;
    const rect = dayCanvas.getBoundingClientRect();
    const x = ev.clientX - rect.left;
    const padL = 58, padR = 22;
    const frac = Math.min(1, Math.max(0, (x - padL) / Math.max(1, rect.width - padL - padR)));
    curIdx = Math.round(frac * (SLICES.length - 1));
    renderAll();
  }});
  window.addEventListener("keydown", (ev) => {{
    if (ev.key === "ArrowLeft") {{ curIdx = Math.max(0, curIdx - 1); renderAll(); }}
    else if (ev.key === "ArrowRight") {{ curIdx = Math.min(Math.max(0, SLICES.length - 1), curIdx + 1); renderAll(); }}
    else if (ev.key === " ") {{ ev.preventDefault(); document.getElementById("btn-play").click(); }}
  }});
  window.addEventListener("resize", renderAll);
  renderAll();
}})();
</script>
</body>
</html>
"""
    return html


def build_spatial_report(
    archive_root: Path | str,
    session_date: str,
    ticker: str = "SPX",
    track_mode: str = "auto",
    out_path: Path | str | None = None,
) -> tuple[Path, dict[str, Any]]:
    """Replay session, render zero-CDN HTML diagnostic report, and write UTF-8 file."""
    report_data = run_spatial_replay(
        archive_root=archive_root,
        session_date=session_date,
        ticker=ticker,
        track_mode=track_mode,
    )
    html = render_spatial_report_html(report_data)
    target = (
        Path(out_path)
        if out_path is not None
        else Path("data_lake") / f"spatial_field_report_{session_date.strip()}.html"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(html, encoding="utf-8")
    return target, report_data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build offline interactive HTML diagnostic report for Spatial Potential Field v1."
    )
    parser.add_argument("--date", required=True, help="Session date in YYYY-MM-DD (ET).")
    parser.add_argument("--ticker", default="SPX", help="Underlying ticker (default: SPX).")
    parser.add_argument(
        "--track-mode",
        default="auto",
        choices=sorted(VALID_TRACK_MODES),
        help="Hybrid GEX track mode (default: auto).",
    )
    parser.add_argument(
        "--archive-root",
        default="data_lake/archive",
        help="Parquet archive root directory (default: data_lake/archive).",
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Output HTML path (default: data_lake/spatial_field_report_<date>.html).",
    )
    args = parser.parse_args(argv)

    out_path, report_data = build_spatial_report(
        archive_root=Path(args.archive_root),
        session_date=args.date,
        ticker=args.ticker,
        track_mode=args.track_mode,
        out_path=Path(args.out) if args.out else None,
    )
    m = report_data["metrics"]
    print(
        f"Wrote {out_path} ({out_path.stat().st_size / 1024:.1f} KB) | "
        f"slices={m['total_slices']} | pava_bl={m['pava_bl_frames']}/{m['rnd_frames']} | "
        f"close={report_data['close_1600_usd']} ({report_data['close_1600_source']}) | "
        f"elapsed={m['replay_elapsed_sec']}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
