from pathlib import Path
import pytest
from collector.config import load_config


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
