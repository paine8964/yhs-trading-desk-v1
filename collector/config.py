"""Configuration management for YHS Trading Desk collector."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

ET_TZ = ZoneInfo("America/New_York")
MAX_STOCK_TRADES_TICKERS = 20

RTH_START = time(9, 30)
RTH_END = time(16, 0)
EOD_ARCHIVE_TIME = time(16, 20)

DEFAULT_INDEX_TICKERS = ("SPX", "VIX")
DEFAULT_STOCK_TICKERS = ("TSLA", "MU", "BE", "SPY", "QQQ", "DIA", "IWM")
DEFAULT_POLL_EQUITY_TICKERS = ("TSLA", "MU", "BE")
DEFAULT_MULTIPLANE_EQUITY_TICKERS = ("TSLA", "MU", "BE")
DEFAULT_PRO_PLUS_TICKERS = ("SPX", "TSLA")
DEFAULT_OPTION_QUOTES_3PLANE_COUNTS = (110, 50, 40)


def _parse_ticker_list(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return default
    seen: set[str] = set()
    result: list[str] = []
    for item in raw.split(","):
        ticker = item.strip().upper()
        if ticker and ticker not in seen:
            seen.add(ticker)
            result.append(ticker)
    return tuple(result)


def _parse_optional_ticker_set(raw: str | None) -> frozenset[str]:
    if raw is None or not raw.strip():
        return frozenset()
    return frozenset(item.strip().upper() for item in raw.split(",") if item.strip())


def _parse_int(raw: str | None, default: int, minimum: int = 1) -> int:
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
        return max(val, minimum)
    except ValueError:
        return default


def _parse_float(raw: str | None, default: float, minimum: float = 0.0) -> float:
    if raw is None or not raw.strip():
        return default
    try:
        val = float(raw.strip())
        return max(val, minimum)
    except ValueError:
        return default


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _clean_key(raw: str | None) -> str:
    if not raw:
        return ""
    val = raw.strip()
    if val.startswith("sk_live_replace_"):
        return ""
    return val


def _parse_3plane_counts(
    raw: str | None,
    default: tuple[int, int, int] = DEFAULT_OPTION_QUOTES_3PLANE_COUNTS,
) -> tuple[int, int, int]:
    if raw is None or not raw.strip():
        return default
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) != 3:
        return default
    try:
        vals = (int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError:
        return default
    if any(v < 0 for v in vals) or sum(vals) <= 0 or sum(vals) > 200:
        return default
    return vals


@dataclass(frozen=True)
class CollectorConfig:
    """Immutable runtime configuration loaded from .env."""

    ws_api_key: str
    rest_api_key: str
    index_tickers: tuple[str, ...]
    stock_tickers: tuple[str, ...]
    poll_equity_tickers: tuple[str, ...]
    flow_filter_tickers: frozenset[str]
    spx_poll_interval_sec: int
    equity_poll_interval_sec: int
    data_dir: Path
    archive_dir: Path | None
    log_level: str
    relay_enabled: bool = True
    relay_host: str = "0.0.0.0"
    relay_port: int = 8765
    relay_queue_size: int = 4000
    relay_bootstrap_enabled: bool = True
    relay_token: str = ""
    spx_chain_poll_interval_sec: int = 180
    spx_chain_source: str = "chain_snapshot"
    spx_chain_page_limit: int = 200
    spx_chain_greeks_sidecar_enabled: bool = False
    spx_chain_greeks_interval_sec: int = 300
    spx_chain_greeks_order: str = "all"
    spx_chain_greeks_expiries: int = 1
    spx_chain_greeks_page_limit: int = 1000
    duckdb_memory_limit: str = "1500MB"
    duckdb_threads: int = 1
    duckdb_max_temp_size: str = "8GB"
    duckdb_temp_dir: Path | None = None
    parquet_layout: str = "hive"
    parquet_row_group_size: int = 122880
    parquet_compression_level: int = 3
    parquet_flow_buckets: int = 8
    api_base_url: str = "https://api.yehangshe.com"
    default_ws_url: str = "wss://stream.yehangshe.com/v1/stream"
    default_flow_ws_url: str = "wss://stream.yehangshe.com/v1/flow/stream"
    pro_plus_mode: str = "auto"
    pro_plus_tickers: tuple[str, ...] = DEFAULT_PRO_PLUS_TICKERS
    pro_plus_gex_live_interval_sec: int = 180
    pro_plus_heatmap_gex_interval_sec: int = 300
    pro_plus_heatmap_gex_tail_interval_sec: int = 180
    pro_plus_heatmap_gex_burst_interval_sec: int = 120
    pro_plus_heatmap_gex_spot_trigger_pts: float = 8.0
    pro_plus_heatmap_gex_daily_burst_cap: int = 15
    pro_plus_heatmap_vex_enabled: bool = False
    pro_plus_heatmap_vex_interval_sec: int = 1800
    pro_plus_min_quota_reserve: int = 15000
    pro_plus_eod_history_1m_enabled: bool = True
    pro_plus_eod_history_1m_tickers: tuple[str, ...] = DEFAULT_PRO_PLUS_TICKERS
    option_quotes_enabled: bool = True
    option_quotes_atm_count: int = 60
    option_quotes_recenter_pts: float = 25.0
    option_quotes_strike_step: float = 5.0
    # [Change 2026-12-17] Per-contract option-quotes throttle & RTH index-price silence watchdog.
    # Reason: Raw 60-contract 0DTE SPXW quotes burst to ~15k frames/s (~80M rows / 25+ GB JSONL in 2h),
    # risking Dell disk/DuckDB EOD OOM; also upstream market WS can silently stop index-price while
    # stock-trades stays alive. Set either to 0 to disable.
    option_quotes_min_interval_sec: float = 1.0
    index_price_silence_timeout_sec: float = 60.0
    # [Change 2026-12-19] RTH flow silence watchdog (mirrors index-price watchdog).
    # Reason: On 2026-12-18 07:38 ET, upstream WS[flow] silently stopped delivering frames
    # without closing the socket, leaving 0 SPX flow rows for the entire RTH session.
    # Set FLOW_SILENCE_TIMEOUT_SEC=0 to disable.
    flow_silence_timeout_sec: float = 60.0
    # Discord Webhook proactive alerting (empty URL disables notifications).
    discord_webhook_url: str = ""
    discord_alert_cooldown_sec: float = 900.0
    discord_quota_warn_threshold: int = 10000
    discord_error_mention: str = "@everyone"
    # Multi-plane sidecar, 3-plane 5Hz L1 coalescer, subchannel watchdogs & flow gap-fill.
    multiplane_sidecar_enabled: bool = True
    multiplane_equity_tickers: tuple[str, ...] = DEFAULT_MULTIPLANE_EQUITY_TICKERS
    spx_multiplane_page_limit: int = 600
    equity_multiplane_page_limit: int = 400
    spx_multiplane_high_quota_sec: int = 300
    spx_multiplane_cruise_sec: int = 600
    spx_multiplane_eco_sec: int = 900
    equity_multiplane_high_quota_sec: int = 720
    equity_multiplane_cruise_sec: int = 780
    equity_multiplane_eco_sec: int = 900
    multiplane_high_quota_threshold: int = 55000
    multiplane_eco_quota_threshold: int = 25000
    multiplane_min_quota_reserve: int = 15000
    option_quotes_3plane_counts: tuple[int, int, int] = DEFAULT_OPTION_QUOTES_3PLANE_COUNTS
    option_quotes_coalesce_ms: int = 200
    option_quotes_3plane_recenter_pts: float = 20.0
    option_quotes_silence_timeout_sec: float = 60.0
    stock_trades_silence_timeout_sec: float = 120.0
    flow_gapfill_enabled: bool = True
    flow_gapfill_max_daily_runs: int = 10
    flow_gapfill_max_pages: int = 8

    @property
    def all_tickers(self) -> tuple[str, ...]:
        seen: set[str] = set()
        merged: list[str] = []
        for t in (*self.index_tickers, *self.stock_tickers):
            if t not in seen:
                seen.add(t)
                merged.append(t)
        return tuple(merged)

    def raw_dir(self, session_date: str) -> Path:
        path = self.data_dir / "raw" / session_date
        path.mkdir(parents=True, exist_ok=True)
        return path

    def local_archive_dir(self, session_date: str) -> Path:
        path = self.data_dir / "archive" / session_date
        path.mkdir(parents=True, exist_ok=True)
        return path

    def local_archive_file(self, stream_name: str, session_date: str) -> Path:
        if self.parquet_layout == "flat":
            out_dir = self.local_archive_dir(session_date)
            return out_dir / f"{stream_name}.parquet"
        out_dir = self.data_dir / "archive" / stream_name / f"session_date={session_date}"
        out_dir.mkdir(parents=True, exist_ok=True)
        return out_dir / "part-0.parquet"

    def sync_archive_dir(self, session_date: str) -> Path | None:
        if self.archive_dir is None:
            return None
        path = self.archive_dir / session_date
        path.mkdir(parents=True, exist_ok=True)
        return path

    def sync_archive_file(self, stream_name: str, session_date: str) -> Path | None:
        if self.archive_dir is None:
            return None
        if self.parquet_layout == "flat":
            out_dir = self.sync_archive_dir(session_date)
            assert out_dir is not None
            return out_dir / f"{stream_name}.parquet"
        out_dir = self.archive_dir / stream_name / f"session_date={session_date}"
        out_dir.mkdir(parents=True, exist_ok=True)
        return out_dir / "part-0.parquet"

    def validate(self, require_ws: bool = True, require_rest: bool = True) -> None:
        if require_ws and not self.ws_api_key:
            raise ValueError(
                "Missing YHS_WS_API_KEY in .env (dedicated WebSocket key required)."
            )
        if require_rest and not self.rest_api_key:
            raise ValueError(
                "Missing YHS_REST_API_KEY in .env (dedicated REST key required)."
            )
        if len(self.stock_tickers) > MAX_STOCK_TRADES_TICKERS:
            raise ValueError(
                f"STOCK_TICKERS has {len(self.stock_tickers)} tickers, exceeding "
                f"Nightwatch stock-trades channel limit of {MAX_STOCK_TRADES_TICKERS}."
            )
        if require_ws and require_rest and self.ws_api_key == self.rest_api_key:
            logging.getLogger(__name__).warning(
                "YHS_WS_API_KEY and YHS_REST_API_KEY are identical. "
                "Using separate workload keys is recommended for isolation and revocation."
            )


def load_config(env_path: Path | None = None) -> CollectorConfig:
    """Load configuration from .env and environment variables."""
    if env_path is not None:
        load_dotenv(dotenv_path=env_path, encoding="utf-8")
    else:
        load_dotenv(encoding="utf-8")

    fallback_key = _clean_key(os.getenv("YHS_API_KEY"))
    ws_key = _clean_key(os.getenv("YHS_WS_API_KEY")) or fallback_key
    rest_key = _clean_key(os.getenv("YHS_REST_API_KEY")) or fallback_key

    index_tickers = _parse_ticker_list(
        os.getenv("INDEX_TICKERS"), DEFAULT_INDEX_TICKERS
    )
    stock_tickers = _parse_ticker_list(
        os.getenv("STOCK_TICKERS"), DEFAULT_STOCK_TICKERS
    )

    raw_poll_equity = os.getenv("POLL_EQUITY_TICKERS")
    if raw_poll_equity is not None and raw_poll_equity.strip():
        poll_equity_tickers = _parse_ticker_list(
            raw_poll_equity, DEFAULT_POLL_EQUITY_TICKERS
        )
    else:
        poll_equity_tickers = stock_tickers

    flow_filter_tickers = _parse_optional_ticker_set(os.getenv("FLOW_FILTER_TICKERS"))

    data_dir = Path(os.getenv("DATA_DIR", "./data_lake")).expanduser().resolve()
    archive_raw = os.getenv("ARCHIVE_DIR", "").strip()
    archive_dir = Path(archive_raw).expanduser().resolve() if archive_raw else None
    duckdb_temp_raw = os.getenv("DUCKDB_TEMP_DIR", "").strip()
    duckdb_temp_dir = (
        Path(duckdb_temp_raw).expanduser().resolve() if duckdb_temp_raw else None
    )
    parquet_layout = os.getenv("PARQUET_LAYOUT", "hive").strip().lower()
    if parquet_layout not in ("hive", "flat"):
        parquet_layout = "hive"

    spx_chain_source = os.getenv("SPX_CHAIN_SOURCE", "chain_snapshot").strip().lower()
    if spx_chain_source not in ("chain_snapshot", "chain_greeks"):
        spx_chain_source = "chain_snapshot"

    spx_chain_greeks_order = os.getenv("SPX_CHAIN_GREEKS_ORDER", "all").strip().lower()
    if spx_chain_greeks_order not in ("1", "2", "3", "all"):
        spx_chain_greeks_order = "all"

    pro_plus_mode = os.getenv("PRO_PLUS_MODE", "auto").strip().lower()
    if pro_plus_mode not in ("auto", "true", "false"):
        pro_plus_mode = "auto"

    return CollectorConfig(
        ws_api_key=ws_key,
        rest_api_key=rest_key,
        index_tickers=index_tickers,
        stock_tickers=stock_tickers,
        poll_equity_tickers=poll_equity_tickers,
        flow_filter_tickers=flow_filter_tickers,
        spx_poll_interval_sec=_parse_int(os.getenv("SPX_POLL_INTERVAL_SEC"), 300, 60),
        spx_chain_poll_interval_sec=_parse_int(
            os.getenv("SPX_CHAIN_POLL_INTERVAL_SEC"), 180, 10
        ),
        spx_chain_source=spx_chain_source,
        spx_chain_page_limit=_parse_int(
            os.getenv("SPX_CHAIN_PAGE_LIMIT"), 200, 1
        ),
        spx_chain_greeks_sidecar_enabled=_parse_bool(
            os.getenv("SPX_CHAIN_GREEKS_SIDECAR_ENABLED"), False
        ),
        spx_chain_greeks_interval_sec=_parse_int(
            os.getenv("SPX_CHAIN_GREEKS_INTERVAL_SEC"), 300, 10
        ),
        spx_chain_greeks_order=spx_chain_greeks_order,
        spx_chain_greeks_expiries=min(
            _parse_int(os.getenv("SPX_CHAIN_GREEKS_EXPIRIES"), 1, 1), 5
        ),
        spx_chain_greeks_page_limit=min(
            _parse_int(os.getenv("SPX_CHAIN_GREEKS_PAGE_LIMIT"), 1000, 1), 1000
        ),
        equity_poll_interval_sec=_parse_int(
            os.getenv("EQUITY_POLL_INTERVAL_SEC"), 1800, 60
        ),
        data_dir=data_dir,
        archive_dir=archive_dir,
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO",
        relay_enabled=_parse_bool(os.getenv("RELAY_ENABLED"), True),
        relay_host=os.getenv("RELAY_HOST", "0.0.0.0").strip() or "0.0.0.0",
        relay_port=_parse_int(os.getenv("RELAY_PORT"), 8765, 1),
        relay_queue_size=_parse_int(os.getenv("RELAY_QUEUE_SIZE"), 4000, 10),
        relay_bootstrap_enabled=_parse_bool(
            os.getenv("RELAY_BOOTSTRAP_ENABLED"), True
        ),
        relay_token=os.getenv("RELAY_TOKEN", "").strip(),
        duckdb_memory_limit=os.getenv("DUCKDB_MEMORY_LIMIT", "1500MB").strip()
        or "1500MB",
        duckdb_threads=_parse_int(os.getenv("DUCKDB_THREADS"), 1, 1),
        duckdb_max_temp_size=os.getenv("DUCKDB_MAX_TEMP_SIZE", "8GB").strip() or "8GB",
        duckdb_temp_dir=duckdb_temp_dir,
        parquet_layout=parquet_layout,
        parquet_row_group_size=_parse_int(
            os.getenv("PARQUET_ROW_GROUP_SIZE"), 122880, 1024
        ),
        parquet_compression_level=min(
            _parse_int(os.getenv("PARQUET_COMPRESSION_LEVEL"), 3, 1), 22
        ),
        parquet_flow_buckets=_parse_int(os.getenv("PARQUET_FLOW_BUCKETS"), 8, 1),
        pro_plus_mode=pro_plus_mode,
        pro_plus_tickers=_parse_ticker_list(
            os.getenv("PRO_PLUS_TICKERS"), DEFAULT_PRO_PLUS_TICKERS
        ),
        pro_plus_gex_live_interval_sec=_parse_int(
            os.getenv("PRO_PLUS_GEX_LIVE_INTERVAL_SEC"), 180, 10
        ),
        pro_plus_heatmap_gex_interval_sec=_parse_int(
            os.getenv("PRO_PLUS_HEATMAP_GEX_INTERVAL_SEC"), 300, 60
        ),
        pro_plus_heatmap_gex_tail_interval_sec=_parse_int(
            os.getenv("PRO_PLUS_HEATMAP_GEX_TAIL_INTERVAL_SEC"), 180, 30
        ),
        pro_plus_heatmap_gex_burst_interval_sec=_parse_int(
            os.getenv("PRO_PLUS_HEATMAP_GEX_BURST_INTERVAL_SEC"), 120, 30
        ),
        pro_plus_heatmap_gex_spot_trigger_pts=_parse_float(
            os.getenv("PRO_PLUS_HEATMAP_GEX_SPOT_TRIGGER_PTS"), 8.0, 0.5
        ),
        pro_plus_heatmap_gex_daily_burst_cap=_parse_int(
            os.getenv("PRO_PLUS_HEATMAP_GEX_DAILY_BURST_CAP"), 15, 0
        ),
        pro_plus_heatmap_vex_enabled=_parse_bool(
            os.getenv("PRO_PLUS_HEATMAP_VEX_ENABLED"), False
        ),
        pro_plus_heatmap_vex_interval_sec=_parse_int(
            os.getenv("PRO_PLUS_HEATMAP_VEX_INTERVAL_SEC"), 1800, 60
        ),
        pro_plus_min_quota_reserve=_parse_int(
            os.getenv("PRO_PLUS_MIN_QUOTA_RESERVE"), 15000, 0
        ),
        pro_plus_eod_history_1m_enabled=_parse_bool(
            os.getenv("PRO_PLUS_EOD_HISTORY_1M_ENABLED"), True
        ),
        pro_plus_eod_history_1m_tickers=_parse_ticker_list(
            os.getenv("PRO_PLUS_EOD_HISTORY_1M_TICKERS"), DEFAULT_PRO_PLUS_TICKERS
        ),
        option_quotes_enabled=_parse_bool(os.getenv("OPTION_QUOTES_ENABLED"), True),
        option_quotes_atm_count=_parse_int(
            os.getenv("OPTION_QUOTES_ATM_COUNT"), 60, 2
        ),
        option_quotes_recenter_pts=_parse_float(
            os.getenv("OPTION_QUOTES_RECENTER_PTS"), 25.0, 5.0
        ),
        option_quotes_strike_step=_parse_float(
            os.getenv("OPTION_QUOTES_STRIKE_STEP"), 5.0, 0.5
        ),
        option_quotes_min_interval_sec=_parse_float(
            os.getenv("OPTION_QUOTES_MIN_INTERVAL_SEC"), 1.0, 0.0
        ),
        index_price_silence_timeout_sec=_parse_float(
            os.getenv("INDEX_PRICE_SILENCE_TIMEOUT_SEC"), 60.0, 0.0
        ),
        flow_silence_timeout_sec=_parse_float(
            os.getenv("FLOW_SILENCE_TIMEOUT_SEC"), 60.0, 0.0
        ),
        discord_webhook_url=os.getenv("DISCORD_WEBHOOK_URL", "").strip(),
        discord_alert_cooldown_sec=_parse_float(
            os.getenv("DISCORD_ALERT_COOLDOWN_SEC"), 900.0, 0.0
        ),
        discord_quota_warn_threshold=_parse_int(
            os.getenv("DISCORD_QUOTA_WARN_THRESHOLD"), 10000, 0
        ),
        discord_error_mention=os.getenv("DISCORD_ERROR_MENTION", "@everyone").strip(),
        multiplane_sidecar_enabled=_parse_bool(
            os.getenv("MULTIPLANE_SIDECAR_ENABLED"), True
        ),
        multiplane_equity_tickers=_parse_ticker_list(
            os.getenv("MULTIPLANE_EQUITY_TICKERS"),
            DEFAULT_MULTIPLANE_EQUITY_TICKERS,
        ),
        spx_multiplane_page_limit=min(
            _parse_int(os.getenv("SPX_MULTIPLANE_PAGE_LIMIT"), 600, 1), 1000
        ),
        equity_multiplane_page_limit=min(
            _parse_int(os.getenv("EQUITY_MULTIPLANE_PAGE_LIMIT"), 400, 1), 1000
        ),
        spx_multiplane_high_quota_sec=_parse_int(
            os.getenv("SPX_MULTIPLANE_HIGH_QUOTA_SEC"), 300, 30
        ),
        spx_multiplane_cruise_sec=_parse_int(
            os.getenv("SPX_MULTIPLANE_CRUISE_SEC"), 600, 30
        ),
        spx_multiplane_eco_sec=_parse_int(
            os.getenv("SPX_MULTIPLANE_ECO_SEC"), 900, 60
        ),
        equity_multiplane_high_quota_sec=_parse_int(
            os.getenv("EQUITY_MULTIPLANE_HIGH_QUOTA_SEC"), 720, 60
        ),
        equity_multiplane_cruise_sec=_parse_int(
            os.getenv("EQUITY_MULTIPLANE_CRUISE_SEC"), 780, 60
        ),
        equity_multiplane_eco_sec=_parse_int(
            os.getenv("EQUITY_MULTIPLANE_ECO_SEC"), 900, 60
        ),
        multiplane_high_quota_threshold=_parse_int(
            os.getenv("MULTIPLANE_HIGH_QUOTA_THRESHOLD"), 55000, 0
        ),
        multiplane_eco_quota_threshold=_parse_int(
            os.getenv("MULTIPLANE_ECO_QUOTA_THRESHOLD"), 25000, 0
        ),
        multiplane_min_quota_reserve=_parse_int(
            os.getenv("MULTIPLANE_MIN_QUOTA_RESERVE"), 15000, 0
        ),
        option_quotes_3plane_counts=_parse_3plane_counts(
            os.getenv("OPTION_QUOTES_3PLANE_COUNTS"),
            DEFAULT_OPTION_QUOTES_3PLANE_COUNTS,
        ),
        option_quotes_coalesce_ms=_parse_int(
            os.getenv("OPTION_QUOTES_COALESCE_MS"), 200, 0
        ),
        option_quotes_3plane_recenter_pts=_parse_float(
            os.getenv("OPTION_QUOTES_3PLANE_RECENTER_PTS"), 20.0, 5.0
        ),
        option_quotes_silence_timeout_sec=_parse_float(
            os.getenv("OPTION_QUOTES_SILENCE_TIMEOUT_SEC"), 60.0, 0.0
        ),
        stock_trades_silence_timeout_sec=_parse_float(
            os.getenv("STOCK_TRADES_SILENCE_TIMEOUT_SEC"), 120.0, 0.0
        ),
        flow_gapfill_enabled=_parse_bool(os.getenv("FLOW_GAPFILL_ENABLED"), True),
        flow_gapfill_max_daily_runs=_parse_int(
            os.getenv("FLOW_GAPFILL_MAX_DAILY_RUNS"), 10, 0
        ),
        flow_gapfill_max_pages=_parse_int(
            os.getenv("FLOW_GAPFILL_MAX_PAGES"), 8, 1
        ),
    )


def now_et() -> datetime:
    """Return current timezone-aware US Eastern datetime."""
    return datetime.now(ET_TZ)


def today_et_str() -> str:
    """Return current US Eastern date as YYYY-MM-DD."""
    return now_et().strftime("%Y-%m-%d")


def is_weekday_et(dt: datetime | None = None) -> bool:
    current = dt or now_et()
    return current.weekday() < 5


def is_rth_et(dt: datetime | None = None) -> bool:
    """Return True during regular US equity trading hours (09:30-16:00 ET Mon-Fri)."""
    current = dt or now_et()
    if not is_weekday_et(current):
        return False
    t = current.time()
    return RTH_START <= t <= RTH_END


def setup_logging(level_name: str, data_dir: Path) -> None:
    """Configure UTF-8 console and rotating-by-day file logging."""
    level = getattr(logging, level_name.upper(), logging.INFO)
    log_dir = data_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"collector_{today_et_str()}.log"

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    root.addHandler(console_handler)

    file_handler = logging.FileHandler(log_file, mode="a", encoding="utf-8")
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)

    # Reduce noisy HTTP client logs
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
