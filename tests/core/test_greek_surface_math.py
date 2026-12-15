"""Tests for core/greek_surface AST sibling isolation, Black-76 analytical identities, and heatmap source_at preservation."""

from __future__ import annotations

import ast
import math
from datetime import datetime, timezone
from pathlib import Path

import pytest

from core.engine.runtime import CoreEngine


def test_greek_surface_ast_zero_sibling_imports() -> None:
    """Enforce zero imports of sibling Layer-1 modules, collector, web, numpy, or scipy inside core/greek_surface."""
    gs_dir = Path("core") / "greek_surface"
    assert gs_dir.exists(), "core/greek_surface directory must exist"
    py_files = sorted(gs_dir.glob("*.py"))
    assert py_files, "core/greek_surface must contain Python modules"

    forbidden_prefixes = (
        "core.market_bars",
        "core.options_math",
        "core.flow_pulse",
        "core.darkpool",
        "core.ict",
        "collector",
        "web",
        "numpy",
        "scipy",
    )

    for py in py_files:
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for forbidden in forbidden_prefixes:
                    assert not (
                        node.module == forbidden or node.module.startswith(forbidden + ".")
                    ), f"{py} illegally imports {node.module}"
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in forbidden_prefixes:
                        assert not (
                            alias.name == forbidden or alias.name.startswith(forbidden + ".")
                        ), f"{py} illegally imports {alias.name}"


def test_b76_vanna_gamma_identity_kappa_one() -> None:
    from core.greek_surface.black76 import b76_gamma_vanna_charm

    forward = 7000.0
    sigma = 0.16
    tau = 180.0 / 525_600.0

    for strike in (6850.0, 7000.0, 7150.0):
        gamma, vanna, _ = b76_gamma_vanna_charm(forward, strike, tau, sigma)
        assert gamma > 0.0
        expected_ratio = (math.log(strike / forward) + 0.5 * sigma * sigma * tau) / sigma
        assert (vanna / (gamma * forward)) == pytest.approx(expected_ratio, rel=1e-12)


def test_b76_charm_matches_finite_difference_under_5pct() -> None:
    from core.greek_surface.black76 import (
        ACT365_MINUTES,
        b76_delta_diff,
        b76_gamma_vanna_charm,
        effective_tau_years,
    )

    assert effective_tau_years(0.0) == pytest.approx(14.0 / ACT365_MINUTES)
    assert effective_tau_years(-5.0) == pytest.approx(14.0 / ACT365_MINUTES)

    forward = 7000.0
    sigma = 0.20
    tau = 360.0 / ACT365_MINUTES  # Full 6h session (> 30 min)
    dt = 1.0 / ACT365_MINUTES  # 1 minute step
    net_contracts = 250.0

    for strike in (6860.0, 6950.0, 7050.0, 7140.0):  # |m| <= 2%
        gamma, _, charm_rate = b76_gamma_vanna_charm(forward, strike, tau, sigma)
        gex_1pct = net_contracts * gamma * forward * forward

        analytic_cex = (
            100.0
            * gex_1pct
            * ((math.log(forward / strike) - 0.5 * sigma * sigma * tau) / (2.0 * tau))
            * dt
        )
        rate_cex = net_contracts * 100.0 * forward * charm_rate * dt
        fd_cex = (
            net_contracts
            * 100.0
            * forward
            * b76_delta_diff(forward, strike, tau - dt, sigma, forward, tau, sigma)
        )
        assert analytic_cex == pytest.approx(rate_cex, rel=1e-12)
        rel_err = abs(analytic_cex - fd_cex) / max(1e-9, abs(fd_cex))
        assert rel_err < 0.05  # Spec §6.3: < 5% relative error across |m| <= 2%, tau > 30m


def test_heatmap_snapshot_preserves_source_at_utc() -> None:
    engine = CoreEngine()
    polled_ts = datetime(2026, 12, 14, 20, 58, 0, tzinfo=timezone.utc)
    payload = {
        "_polled_at": "2026-12-14T20:58:00Z",
        "ticker": "SPX",
        "metric": "gex",
        "data": {
            "ticker": "SPX",
            "spot_usd": 6985.65,
            "generated_at": "2026-12-14T20:55:02Z",
            "source_at": "2026-12-14T20:55:00Z",
            "expirations": ["2026-12-14", "2026-12-15"],
            "strikes_usd": [[6980.0, 6985.0], [7000.0]],
            "net_usd": [[-12_000_000.0, 25_000_000.0], [18_000_000.0]],
        },
    }
    snap = engine._parse_dealer_heatmap_snapshot("SPX", payload, polled_ts)
    assert snap is not None
    assert snap.source_at_utc == datetime(2026, 12, 14, 20, 55, 0, tzinfo=timezone.utc)
    assert snap.is_full_matrix is True

    top20_payload = {
        "ticker": "SPX",
        "spot_usd": 6985.65,
        "generated_at": "2026-12-14T20:55:00Z",
        "expirations": ["2026-12-14"],
        "cells": [
            {"strike_usd": 6985.0, "expiration": "2026-12-14", "net_dealer_gex_usd": 25_000_000.0}
        ],
    }
    snap_top20 = engine._parse_dealer_heatmap_snapshot("SPX", top20_payload, polled_ts)
    assert snap_top20 is not None
    assert snap_top20.source_at_utc == datetime(2026, 12, 14, 20, 55, 0, tzinfo=timezone.utc)
    assert snap_top20.is_full_matrix is False
