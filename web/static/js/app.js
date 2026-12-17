import { LayerRegistry } from "./layer_registry.js";
import { GexProfilePrimitive } from "./primitives/gex_profile.js";
import { DarkPoolLevelsPrimitive } from "./primitives/darkpool_levels.js";
import {
  IctSuitePrimitive,
  ICT_SUBLAYER_DEFS,
  loadIctSubFlags,
  saveIctSubFlags,
} from "./primitives/ict_suite.js";
import {
  BandsVwapManager,
  formatCompactUsd,
  sanitizeCandles,
  sanitizeTimeSeries,
} from "./primitives/bands_vwap.js";
import { StrikeLadderComponent } from "./components/strike_ladder.js";
import { EventLogComponent } from "./components/event_log.js";
import { FlowTapeComponent } from "./components/flow_tape.js";
import { GammaSurfacePrimitive } from "./primitives/gamma_surface.js";
import { VannaFlipLinePrimitive } from "./primitives/vanna_flip_line.js";
import { CexOverlayPrimitive } from "./primitives/cex_overlay.js";
import { HedgingHudComponent } from "./components/hedging_hud.js";
import { ThemeStudioPopover, hexRgba } from "./theme_studio.js";

const RIGHT_BAR_MODE_KEY = "yhs_war_room_right_bar_mode_v1";
const GREEK_SLOT_KEY = "yhs_war_room_greek_slot_v1";

const _etClockFmt = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

const _etHmFmt = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
});

function timeValToUnixSec(timeVal) {
  if (typeof timeVal === "number" && Number.isFinite(timeVal)) {
    return timeVal;
  }
  if (timeVal && typeof timeVal === "object" && "year" in timeVal) {
    return Math.floor(Date.UTC(timeVal.year, timeVal.month - 1, timeVal.day) / 1000);
  }
  return null;
}

function formatEtHm(timeVal) {
  const sec = timeValToUnixSec(timeVal);
  if (sec === null) return "";
  const d = new Date(sec * 1000);
  return Number.isNaN(d.getTime()) ? "" : _etHmFmt.format(d);
}

function formatEtClockFromIso(isoOrMs) {
  if (!isoOrMs) return "--:--:-- ET";
  const d = typeof isoOrMs === "number" ? new Date(isoOrMs) : new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return "--:--:-- ET";
  return `${_etClockFmt.format(d)} ET`;
}

function toFiniteNum(val) {
  if (val === null || val === undefined || typeof val === "boolean" || val === "") return null;
  const n = Number(val);
  return Number.isFinite(n) ? n : null;
}

function toFinitePos(val) {
  const n = toFiniteNum(val);
  return n !== null && n > 0 ? n : null;
}

function fmtPx(val, ticker = "SPX") {
  if (!Number.isFinite(val)) return "--";
  return val >= 1000 || ticker === "SPX" ? val.toFixed(2) : val.toFixed(2);
}

function formatMmSs(totalSec) {
  const s = Math.max(0, Math.floor(totalSec));
  const mins = Math.floor(s / 60);
  const secs = s % 60;
  return `${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
}

/**
 * Pad 1m bias / histogram series with Leading/Trailing Lightweight-Charts whitespace points
 * covering [candleStart .. candleEnd] so bottom timeline aligns pixel-for-pixel even when
 * warmup candles start at 09:30 and ws_flow starts later (e.g., 10:20).
 */
function buildAlignedBiasSeries(cpSeries, sanitizedCandles) {
  const netBiasPts = sanitizeTimeSeries(cpSeries, "net_bias");
  const barNetPts = sanitizeTimeSeries(cpSeries, "bar_net");

  if (!Array.isArray(sanitizedCandles) || sanitizedCandles.length === 0) {
    const hist = barNetPts.map((pt) => ({
      time: pt.time,
      value: pt.value,
      color: pt.value >= 0 ? "rgba(16, 185, 129, 0.72)" : "rgba(244, 63, 94, 0.72)",
    }));
    return { areaData: netBiasPts, barData: hist, times: netBiasPts.map((p) => p.time) };
  }

  const startSec = sanitizedCandles[0].time;
  const endSec = sanitizedCandles[sanitizedCandles.length - 1].time;

  const areaByTime = new Map();
  const barByTime = new Map();

  for (const pt of netBiasPts) areaByTime.set(pt.time, pt.value);
  for (const pt of barNetPts) barByTime.set(pt.time, pt.value);

  const firstDataTime = netBiasPts.length > 0 ? netBiasPts[0].time : endSec + 60;
  const padStart = Math.max(startSec, firstDataTime - 86400);
  for (let t = padStart; t < firstDataTime; t += 60) {
    if (!areaByTime.has(t)) areaByTime.set(t, null);
    if (!barByTime.has(t)) barByTime.set(t, null);
  }

  const lastDataTime = netBiasPts.length > 0 ? netBiasPts[netBiasPts.length - 1].time : startSec - 60;
  const padEnd = Math.min(endSec, Math.max(startSec, lastDataTime) + 86400);
  for (let t = Math.max(startSec, lastDataTime + 60); t <= padEnd; t += 60) {
    if (!areaByTime.has(t)) areaByTime.set(t, null);
    if (!barByTime.has(t)) barByTime.set(t, null);
  }

  const allTimes = Array.from(areaByTime.keys()).sort((a, b) => a - b);
  const areaData = allTimes.map((t) => {
    const v = areaByTime.get(t);
    return v === null ? { time: t } : { time: t, value: v };
  });

  const barData = allTimes.map((t) => {
    const v = barByTime.get(t);
    if (v === null || v === undefined) return { time: t };
    return {
      time: t,
      value: v,
      color: v >= 0 ? "rgba(16, 185, 129, 0.72)" : "rgba(244, 63, 94, 0.72)",
    };
  });

  return { areaData, barData, times: allTimes };
}

function indexToTime(idx, times, stepSec) {
  if (!times || times.length === 0) return null;
  if (times.length === 1) return times[0] + idx * stepSec;
  if (idx <= 0) return times[0] + idx * stepSec;
  const lastIdx = times.length - 1;
  if (idx >= lastIdx) return times[lastIdx] + (idx - lastIdx) * stepSec;
  const lo = Math.floor(idx);
  const frac = idx - lo;
  return times[lo] + frac * (times[lo + 1] - times[lo]);
}

function timeToIndex(targetTime, times, stepSec) {
  if (!times || times.length === 0) return null;
  if (times.length === 1) return (targetTime - times[0]) / stepSec;
  if (targetTime <= times[0]) return (targetTime - times[0]) / stepSec;
  const lastIdx = times.length - 1;
  if (targetTime >= times[lastIdx]) return lastIdx + (targetTime - times[lastIdx]) / stepSec;

  let lo = 0;
  let hi = lastIdx;
  while (lo + 1 < hi) {
    const mid = (lo + hi) >> 1;
    if (times[mid] <= targetTime) lo = mid;
    else hi = mid;
  }
  const span = times[hi] - times[lo];
  if (span <= 0) return lo;
  return lo + (targetTime - times[lo]) / span;
}

function mapLogicalRange(range, srcTimes, dstTimes, srcTfMin, dstTfMin) {
  if (!range || !srcTimes?.length || !dstTimes?.length) return null;
  const srcStep = Math.max(1, srcTfMin) * 60;
  const dstStep = Math.max(1, dstTfMin) * 60;
  const tFrom = indexToTime(range.from, srcTimes, srcStep);
  const tTo = indexToTime(range.to, srcTimes, srcStep);
  if (tFrom === null || tTo === null) return null;
  const dFrom = timeToIndex(tFrom, dstTimes, dstStep);
  const dTo = timeToIndex(tTo, dstTimes, dstStep);
  if (!Number.isFinite(dFrom) || !Number.isFinite(dTo) || dFrom >= dTo) return null;
  return { from: dFrom, to: dTo };
}

class WarRoomApp {
  constructor() {
    this.ticker = "SPX";
    this.tfMin = 1;
    this.flowWin = "10";
    this.deltaWin = "session";
    this.rightBarMode = this._loadRightBarMode();
    this.greekSlot = this._loadGreekSlot();
    this._greekMatrixLoadedKey = null;
    this.ictSubFlags = loadIctSubFlags();

    this.latestState = null;
    this.sessions = [];
    this.mainTimes = [];
    this.biasTimes = [];
    this.pendingFit = true;

    // Skew-free countdown state anchored against performance.now()
    this.countdownAnchor = {
      serverClockEpochMs: null,
      barEndEpochMs: null,
      anchorPerfMs: 0,
      paused: false,
      mode: "replay",
      speed: 10,
    };
    this._lastCountdownState = {
      countdownText: null,
      countdownUrgent: false,
      countdownPaused: false,
    };

    this.ws = null;
    this.wsReconnectTimer = null;
    this.wsReconnectDelayMs = 600;
    this.errorToastTimer = null;

    this._cacheDom();
    this._initCharts();
    this._initComponents();
    this._initThemeStudio();
    this._initLayerRegistry();
    this._bindEvents();
    this._startCountdownLoop();
    this._bootstrap();
  }

  _initThemeStudio() {
    this.themeStudio = new ThemeStudioPopover({
      buttonEl: this.el.btnThemeStudio,
      popoverEl: this.el.themeStudioPopover,
      onThemeChange: (theme) => this._applyTheme(theme),
    });
    this._applyTheme(this.themeStudio.getTheme());
  }

  _applyTheme(theme) {
    if (!theme) return;
    this.activeTheme = theme;
    const L = window.LightweightCharts;
    const gridStyleMap = {
      solid: L.LineStyle.Solid,
      dashed: L.LineStyle.Dashed,
      dotted: L.LineStyle.Dotted,
      sparse_dotted: L.LineStyle.SparseDotted,
    };
    const lwcGridStyle = gridStyleMap[theme.grid_style] ?? L.LineStyle.Solid;
    const gridVisible = theme.grid_visible !== false;
    const gridCol = hexRgba(theme.grid_color || "#1d2636", theme.grid_opacity ?? 0.55);
    const chartPatch = {
      layout: {
        background: { type: L.ColorType.Solid, color: theme.chart_bg || "#0b0e14" },
      },
      grid: {
        vertLines: { visible: gridVisible, color: gridCol, style: lwcGridStyle },
        horzLines: { visible: gridVisible, color: gridCol, style: lwcGridStyle },
      },
    };
    if (this.mainChart) this.mainChart.applyOptions(chartPatch);
    if (this.biasChart) this.biasChart.applyOptions(chartPatch);

    if (this.candleSeries) {
      const up = theme.candle_up || "#10b981";
      const dn = theme.candle_down || "#f43f5e";
      this.candleSeries.applyOptions({
        upColor: up,
        downColor: dn,
        borderUpColor: up,
        borderDownColor: dn,
        wickUpColor: theme.wick_up || up,
        wickDownColor: theme.wick_down || dn,
      });
    }

    this.gammaSurfacePrimitive?.setTheme?.(theme);
    this.vannaFlipPrimitive?.setTheme?.(theme);
    this.cexOverlayPrimitive?.setTheme?.(theme);
    this.gexPrimitive?.setTheme?.(theme);
    this.bandsVwap?.setTheme?.(theme);
    this.dpPrimitive?.setTheme?.(theme);
    this.ictPrimitive?.setTheme?.(theme);
  }

  _loadRightBarMode() {
    try {
      const saved = window.localStorage.getItem(RIGHT_BAR_MODE_KEY);
      if (saved === "dealer" || saved === "standard_oi" || saved === "delta_thrust") {
        return saved;
      }
    } catch (_err) {
      // Ignore storage failures
    }
    return "dealer";
  }

  _saveRightBarMode(mode) {
    try {
      window.localStorage.setItem(RIGHT_BAR_MODE_KEY, mode);
    } catch (_err) {
      // Ignore
    }
  }

  _loadGreekSlot() {
    try {
      const saved = window.localStorage.getItem(GREEK_SLOT_KEY);
      if (saved === "0dte" || saved === "next") return saved;
    } catch (_err) {
      // Ignore
    }
    return "0dte";
  }

  _saveGreekSlot(slot) {
    try {
      window.localStorage.setItem(GREEK_SLOT_KEY, slot);
    } catch (_err) {
      // Ignore
    }
  }

  _isGreekSurfaceNeeded() {
    if (!this.layers || this.ticker !== "SPX") return false;
    return (
      this.layers.isEnabled("gamma_surface") ||
      this.layers.isEnabled("vanna_flip") ||
      this.layers.isEnabled("cex_overlay") ||
      this.layers.isEnabled("hedging_hud")
    );
  }

  _cacheDom() {
    this.el = {
      tickerPills: document.getElementById("ticker-pills"),
      tickerExtraSelect: document.getElementById("ticker-extra-select"),
      topSpotPrice: document.getElementById("top-spot-price"),
      topRegimePill: document.getElementById("top-regime-pill"),
      topWallGuard: document.getElementById("top-wall-guard"),
      modeSwitcher: document.getElementById("mode-switcher"),
      sessionWrap: document.getElementById("session-wrap"),
      sessionSelect: document.getElementById("session-select"),
      sessionRthBadge: document.getElementById("session-rth-badge"),
      replayControls: document.getElementById("replay-controls"),
      btnPlayPause: document.getElementById("btn-play-pause"),
      speedSelect: document.getElementById("speed-select"),
      seekEtInput: document.getElementById("seek-et-input"),
      btnSeekEt: document.getElementById("btn-seek-et"),
      etClockPill: document.getElementById("et-clock-pill"),
      wsStatusPill: document.getElementById("ws-status-pill"),
      tfPills: document.getElementById("tf-pills"),
      flowWinSelect: document.getElementById("flow-win-select"),
      deltaWinSelect: document.getElementById("delta-win-select"),
      rightBarMode: document.getElementById("right-bar-mode"),
      layerToolbar: document.getElementById("layer-toolbar"),
      greekSlotSwitch: document.getElementById("greek-slot-switch"),
      greekSlotNextBtn: document.getElementById("greek-slot-next-btn"),
      hedgingHudPanel: document.getElementById("hedging-hud-panel"),
      btnThemeStudio: document.getElementById("btn-theme-studio"),
      themeStudioPopover: document.getElementById("theme-studio-popover"),
      btnIctConfig: document.getElementById("btn-ict-config"),
      ictPopover: document.getElementById("ict-sublayer-popover"),
      ictSublayerList: document.getElementById("ict-sublayer-list"),
      btnIctAllOn: document.getElementById("btn-ict-all-on"),
      btnIctAllOff: document.getElementById("btn-ict-all-off"),
      toastError: document.getElementById("toast-error"),
      hudSymbol: document.getElementById("hud-symbol"),
      hudOhlc: document.getElementById("hud-ohlc"),
      hudIv: document.getElementById("hud-iv"),
      hudWallsRepaired: document.getElementById("hud-walls-repaired"),
      hudCNet: document.getElementById("hud-c-net"),
      hudPNet: document.getElementById("hud-p-net"),
      hudCpDiff: document.getElementById("hud-cp-diff"),
      hudNetBias: document.getElementById("hud-net-bias"),
      hudEmBounds: document.getElementById("hud-em-bounds"),
      hudVwap: document.getElementById("hud-vwap"),
      hudDpTop: document.getElementById("hud-dp-top"),
      biasCurVal: document.getElementById("bias-cur-val"),
      biasBarVal: document.getElementById("bias-bar-val"),
      biasPeakVal: document.getElementById("bias-peak-val"),
      biasTroughVal: document.getElementById("bias-trough-val"),
      mainChartContainer: document.getElementById("main-chart"),
      biasChartContainer: document.getElementById("bias-chart"),
      ladderPanel: document.getElementById("strike-ladder-panel"),
      eventLogPanel: document.getElementById("event-log-panel"),
      flowTapePanel: document.getElementById("flow-tape-panel"),
      shiftBanner: document.getElementById("shift-alert-banner"),
      shiftBannerTitle: document.getElementById("shift-alert-title"),
      shiftBannerDetail: document.getElementById("shift-alert-detail"),
      shiftBannerClose: document.getElementById("shift-alert-close"),
    };
  }

  _initCharts() {
    const L = window.LightweightCharts;
    if (!L || typeof L.createChart !== "function") {
      this._showError("LightweightCharts v5 库未能加载，请检查 /static/vendor/lightweight-charts.standalone.production.js");
      return;
    }

    const baseChartOpts = {
      autoSize: true,
      layout: {
        background: { type: L.ColorType.Solid, color: "#0b0e14" },
        textColor: "#94a3b8",
        fontSize: 11,
        fontFamily: "'JetBrains Mono', 'SF Mono', Menlo, monospace",
      },
      grid: {
        vertLines: { color: "rgba(29, 38, 54, 0.55)" },
        horzLines: { color: "rgba(29, 38, 54, 0.55)" },
      },
      crosshair: {
        mode: L.CrosshairMode.Normal,
        vertLine: { color: "rgba(148, 163, 184, 0.35)", labelBackgroundColor: "#1e293b" },
        horzLine: { color: "rgba(148, 163, 184, 0.35)", labelBackgroundColor: "#1e293b" },
      },
      localization: {
        timeFormatter: (t) => formatEtHm(t),
      },
      timeScale: {
        borderColor: "#1d2636",
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 16,
        tickMarkFormatter: (t) => formatEtHm(t),
      },
    };

    this.mainChart = L.createChart(this.el.mainChartContainer, {
      ...baseChartOpts,
      leftPriceScale: {
        visible: true,
        borderColor: "#1d2636",
        minimumWidth: 74,
        scaleMargins: { top: 0.12, bottom: 0.12 },
      },
      rightPriceScale: {
        visible: true,
        borderColor: "#1d2636",
        minimumWidth: 78,
        scaleMargins: { top: 0.08, bottom: 0.08 },
      },
    });

    this.candleSeries = this.mainChart.addSeries(L.CandlestickSeries, {
      priceScaleId: "right",
      upColor: "#10b981",
      downColor: "#f43f5e",
      borderUpColor: "#10b981",
      borderDownColor: "#f43f5e",
      wickUpColor: "#10b981",
      wickDownColor: "#f43f5e",
      priceLineVisible: true,
      lastValueVisible: true,
    });

    this.bandsVwap = new BandsVwapManager(this.mainChart, this.candleSeries);
    this.gexPrimitive = new GexProfilePrimitive();
    this.dpPrimitive = new DarkPoolLevelsPrimitive();
    this.ictPrimitive = new IctSuitePrimitive();
    this.gammaSurfacePrimitive = new GammaSurfacePrimitive();
    this.vannaFlipPrimitive = new VannaFlipLinePrimitive();
    this.cexOverlayPrimitive = new CexOverlayPrimitive();

    // Bottom synchronized NET ASK-BUY BIAS chart
    this.biasChart = L.createChart(this.el.biasChartContainer, {
      ...baseChartOpts,
      leftPriceScale: {
        visible: true,
        borderColor: "transparent",
        ticksVisible: false,
        textColor: "rgba(0,0,0,0)",
        minimumWidth: 74,
      },
      rightPriceScale: {
        visible: true,
        borderColor: "#1d2636",
        minimumWidth: 78,
        scaleMargins: { top: 0.18, bottom: 0.2 },
      },
    });

    this.biasAreaSeries = this.biasChart.addSeries(L.AreaSeries, {
      priceScaleId: "right",
      lineColor: "#f59e0b",
      topColor: "rgba(16, 185, 129, 0.34)",
      bottomColor: "rgba(16, 185, 129, 0.02)",
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "NET",
      priceFormat: {
        type: "custom",
        formatter: (v) => formatCompactUsd(v, true),
      },
    });

    this.biasBarSeries = this.biasChart.addSeries(L.HistogramSeries, {
      priceScaleId: "right",
      priceLineVisible: false,
      lastValueVisible: false,
      visible: false,
      priceFormat: {
        type: "custom",
        formatter: (v) => formatCompactUsd(v, true),
      },
    });

    // Zero baseline + dynamic intraday peak/trough dashed reference lines
    this.biasZeroLine = this.biasAreaSeries.createPriceLine({
      price: 0,
      color: "rgba(148, 163, 184, 0.38)",
      lineWidth: 1,
      lineStyle: L.LineStyle.Dashed,
      axisLabelVisible: false,
    });
    this.biasPeakLine = null;
    this.biasTroughLine = null;

    // Bidirectional time-scale synchronization with re-entrancy guard
    let isSyncingTimeScale = false;
    this.mainChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      if (isSyncingTimeScale || !range) return;
      isSyncingTimeScale = true;
      try {
        const mapped = mapLogicalRange(range, this.mainTimes, this.biasTimes, this.tfMin, 1);
        if (mapped) {
          this.biasChart.timeScale().setVisibleLogicalRange(mapped);
        }
      } finally {
        isSyncingTimeScale = false;
      }
    });

    this.biasChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      if (isSyncingTimeScale || !range) return;
      isSyncingTimeScale = true;
      try {
        const mapped = mapLogicalRange(range, this.biasTimes, this.mainTimes, 1, this.tfMin);
        if (mapped) {
          this.mainChart.timeScale().setVisibleLogicalRange(mapped);
        }
      } finally {
        isSyncingTimeScale = false;
      }
    });
  }

  _initComponents() {
    this.strikeLadder = new StrikeLadderComponent(this.el.ladderPanel);
    this.eventLog = new EventLogComponent(this.el.eventLogPanel, {
      banner: this.el.shiftBanner,
      title: this.el.shiftBannerTitle,
      detail: this.el.shiftBannerDetail,
      close: this.el.shiftBannerClose,
    });
    this.flowTape = new FlowTapeComponent(this.el.flowTapePanel);
    this.hedgingHud = new HedgingHudComponent(this.el.hedgingHudPanel);
  }

  _initLayerRegistry() {
    this.layers = new LayerRegistry();
    const syncAll = () => this._applyLayerVisibility();

    this.layers.register("gex_walls", { label: "GEX 墙", group: "gex", defaultOn: true, onToggle: syncAll, title: "Call Wall / Put Wall 菱形虚线" });
    this.layers.register("gex_king_flip", { label: "King/Flip", group: "gex", defaultOn: true, onToggle: syncAll, title: "金色光晕 King 磁铁线与 Gamma Flip 线" });
    this.layers.register("darkpool_levels", { label: "暗池 DP 位", group: "darkpool", defaultOn: true, onToggle: syncAll, title: "SPY 映射 / 个股原生暗池成交密集位" });
    this.layers.register("right_bars", { label: "右轴水平柱", group: "profile", defaultOn: true, onToggle: syncAll, title: "右侧 Dealer GEX / Standard OI / 净Delta 水平柱" });
    this.layers.register("cp_c_net", { label: "C净 虚线", group: "flow", defaultOn: true, onToggle: syncAll, title: "左轴 Call 主动净权利金虚线" });
    this.layers.register("cp_p_net", { label: "P净 虚线", group: "flow", defaultOn: true, onToggle: syncAll, title: "左轴 Put 主动净权利金虚线" });
    this.layers.register("em_cone", { label: "±1σ 剩余锥", group: "bands", defaultOn: true, onToggle: syncAll, title: "ACT/365 剩余时间动态 ±1σ 波动锥" });
    this.layers.register("em_session", { label: "±1σ 日内", group: "bands", defaultOn: false, onToggle: syncAll, title: "锚定 09:30 Open 的全天 ±1σ 边界" });
    this.layers.register("spx_vwap", { label: "SPX VWAP", group: "vwap", defaultOn: true, onToggle: syncAll, title: "SPY 基差映射 SPX 合成 VWAP / 个股原生 VWAP" });
    this.layers.register("flow_vwap", { label: "Flow VWAP", group: "vwap", defaultOn: false, onToggle: syncAll, title: "SPX 0DTE 权利金加权成本线" });
    this.layers.register("net_bias_area", { label: "底部 NET 面积", group: "bias", defaultOn: true, onToggle: syncAll, title: "NET ASK-BUY BIAS 累计净主动买偏" });
    this.layers.register("net_bar_1m", { label: "底部 1m 净柱", group: "bias", defaultOn: false, onToggle: syncAll, title: "叠加 1 分钟净多空方向柱" });
    this.layers.register("candle_countdown", { label: "K线倒计时", group: "chart", defaultOn: true, onToggle: syncAll, title: "基于服务端因果时钟的无偏收线倒计时" });
    this.layers.register("ict_suite", {
      label: "ICT v19",
      group: "ict",
      defaultOn: false,
      onToggle: () => {
        this._applyLayerVisibility();
        this._resubscribeStream();
      },
      title: "独立 ICT-AIO v19.1 模块 (FVG/CISD/AMT箱体/流动性/Sweep/SMT/Macro/PO3)，关闭时后端零计算",
    });

    const onGreekToggle = () => {
      this._applyLayerVisibility();
      this._resubscribeStream();
      if (this.layers.isEnabled("gamma_surface") || this.layers.isEnabled("vanna_flip")) {
        this._fetchGreekMatrix(true);
      }
    };
    this.layers.register("gamma_surface", {
      label: "Gamma曲面",
      group: "greek",
      defaultOn: false,
      onToggle: onGreekToggle,
      title: "连续二维 Gamma 曲面热图底座 (电光蓝=正Gamma / 熔岩金=负Gamma，超时自动置灰)",
    });
    this.layers.register("vanna_flip", {
      label: "Vanna Flip",
      group: "greek",
      defaultOn: false,
      onToggle: onGreekToggle,
      title: "基于 κ=1.0 情景剖面求根的动态净 VEX 变号参考线 + 25s 防抖 IV 门控穿越标记",
    });
    this.layers.register("cex_overlay", {
      label: "尾盘CEX",
      group: "greek",
      defaultOn: false,
      onToggle: onGreekToggle,
      title: "尾盘 -CEX 对冲流向方向压力条 (静态 IV 估算值，默认日内关闭)",
    });
    this.layers.register("hedging_hud", {
      label: "合力HUD",
      group: "greek",
      defaultOn: false,
      onToggle: onGreekToggle,
      title: "做市商调仓合力双向条 (Gamma/Vanna/Charm 分拆) + 0DTE 尾盘移箱灯 + 底仓鲜度监控",
    });

    this.layers.renderToolbar(this.el.layerToolbar);
    this._renderIctSublayerMenu();
    this._syncRightBarModeUi();
    this._syncGreekSlotUi();
    this._applyLayerVisibility();
  }

  _renderIctSublayerMenu() {
    const listEl = this.el.ictSublayerList;
    if (!listEl) return;
    listEl.textContent = "";
    for (const def of ICT_SUBLAYER_DEFS) {
      const row = document.createElement("label");
      row.className = "ict-sub-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.checked = Boolean(this.ictSubFlags[def.id]);
      cb.dataset.subId = def.id;
      cb.addEventListener("change", () => {
        this.ictSubFlags[def.id] = cb.checked;
        saveIctSubFlags(this.ictSubFlags);
        this.ictPrimitive.setState({ subFlags: { ...this.ictSubFlags } });
      });
      const span = document.createElement("span");
      span.textContent = def.label;
      row.appendChild(cb);
      row.appendChild(span);
      listEl.appendChild(row);
    }
  }

  _syncRightBarModeUi() {
    if (!this.el.rightBarMode) return;
    for (const btn of this.el.rightBarMode.querySelectorAll(".seg-btn")) {
      btn.classList.toggle("active", btn.dataset.mode === this.rightBarMode);
    }
  }

  _syncPrimitiveAttachments() {
    if (!this.candleSeries) return;
    const needGex =
      this.layers.isEnabled("gex_walls") ||
      this.layers.isEnabled("gex_king_flip") ||
      this.layers.isEnabled("right_bars") ||
      this.layers.isEnabled("candle_countdown");

    if (needGex && !this.gexPrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.gexPrimitive);
    } else if (!needGex && this.gexPrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.gexPrimitive);
    }

    const needDp = this.layers.isEnabled("darkpool_levels");
    if (needDp && !this.dpPrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.dpPrimitive);
    } else if (!needDp && this.dpPrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.dpPrimitive);
    }

    const needIct = this.layers.isEnabled("ict_suite");
    if (needIct && !this.ictPrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.ictPrimitive);
    } else if (!needIct && this.ictPrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.ictPrimitive);
    }

    const isSpx = this.ticker === "SPX";
    const needGammaSurf = isSpx && this.layers.isEnabled("gamma_surface");
    if (needGammaSurf && !this.gammaSurfacePrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.gammaSurfacePrimitive);
    } else if (!needGammaSurf && this.gammaSurfacePrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.gammaSurfacePrimitive);
    }

    const needVannaFlip = isSpx && this.layers.isEnabled("vanna_flip");
    if (needVannaFlip && !this.vannaFlipPrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.vannaFlipPrimitive);
    } else if (!needVannaFlip && this.vannaFlipPrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.vannaFlipPrimitive);
    }

    const needCex = isSpx && this.layers.isEnabled("cex_overlay");
    if (needCex && !this.cexOverlayPrimitive.isAttached()) {
      this.candleSeries.attachPrimitive(this.cexOverlayPrimitive);
    } else if (!needCex && this.cexOverlayPrimitive.isAttached()) {
      this.candleSeries.detachPrimitive(this.cexOverlayPrimitive);
    }
  }

  _applyLayerVisibility() {
    this._syncPrimitiveAttachments();

    this.gexPrimitive.setState({
      showWalls: this.layers.isEnabled("gex_walls"),
      showKingFlip: this.layers.isEnabled("gex_king_flip"),
      showRightBars: this.layers.isEnabled("right_bars"),
      showCountdown: this.layers.isEnabled("candle_countdown"),
      rightBarMode: this.rightBarMode,
    });

    this.dpPrimitive.setState({
      visible: this.layers.isEnabled("darkpool_levels"),
    });

    this.ictPrimitive.setState({
      visible: this.layers.isEnabled("ict_suite"),
      subFlags: { ...this.ictSubFlags },
      rightBarsEnabled: this.layers.isEnabled("right_bars"),
    });
    if (this.el.btnIctConfig) {
      this.el.btnIctConfig.classList.toggle("on", this.layers.isEnabled("ict_suite"));
    }

    const isSpx = this.ticker === "SPX";
    this.gammaSurfacePrimitive.setState({ visible: isSpx && this.layers.isEnabled("gamma_surface") });
    this.vannaFlipPrimitive.setState({ visible: isSpx && this.layers.isEnabled("vanna_flip") });
    this.cexOverlayPrimitive.setState({
      visible: isSpx && this.layers.isEnabled("cex_overlay"),
      rightBarsEnabled: this.layers.isEnabled("right_bars"),
    });
    if (this.hedgingHud) {
      this.hedgingHud.setVisible(isSpx && this.layers.isEnabled("hedging_hud"));
    }
    if (this.el.greekSlotSwitch) {
      this.el.greekSlotSwitch.classList.toggle("hidden", !this._isGreekSurfaceNeeded());
    }

    if (this.bandsVwap) {
      this.bandsVwap.setFlags({
        em_cone: this.layers.isEnabled("em_cone"),
        em_session: this.layers.isEnabled("em_session"),
        spx_vwap: this.layers.isEnabled("spx_vwap"),
        flow_vwap: this.layers.isEnabled("flow_vwap"),
        cp_c_net: this.layers.isEnabled("cp_c_net"),
        cp_p_net: this.layers.isEnabled("cp_p_net"),
        right_bars: this.layers.isEnabled("right_bars"),
      });
    }

    if (this.biasAreaSeries) {
      this.biasAreaSeries.applyOptions({ visible: this.layers.isEnabled("net_bias_area") });
    }
    if (this.biasBarSeries) {
      this.biasBarSeries.applyOptions({ visible: this.layers.isEnabled("net_bar_1m") });
    }
    this._syncBottomLeftAxisAlignment();
  }

  _syncBottomLeftAxisAlignment() {
    if (!this.biasChart || !this.latestState) return;
    const cpLen = (this.latestState.overlays?.cp_net_flow?.series || []).length;
    const showLeft =
      (this.latestState.ticker || "SPX") === "SPX" &&
      cpLen > 0 &&
      (this.layers.isEnabled("cp_c_net") || this.layers.isEnabled("cp_p_net"));
    this.biasChart.priceScale("left").applyOptions({ visible: showLeft });
  }

  _bindEvents() {
    // ICT sub-layer popover controls
    if (this.el.btnIctConfig && this.el.ictPopover) {
      this.el.btnIctConfig.addEventListener("click", (ev) => {
        ev.stopPropagation();
        this.el.ictPopover.classList.toggle("hidden");
      });
      document.addEventListener("click", (ev) => {
        if (
          !this.el.ictPopover.classList.contains("hidden") &&
          !this.el.ictPopover.contains(ev.target) &&
          ev.target !== this.el.btnIctConfig
        ) {
          this.el.ictPopover.classList.add("hidden");
        }
      });
    }
    const setAllIctSub = (val) => {
      for (const def of ICT_SUBLAYER_DEFS) {
        this.ictSubFlags[def.id] = val;
      }
      saveIctSubFlags(this.ictSubFlags);
      this._renderIctSublayerMenu();
      this.ictPrimitive.setState({ subFlags: { ...this.ictSubFlags } });
    };
    if (this.el.btnIctAllOn) {
      this.el.btnIctAllOn.addEventListener("click", () => setAllIctSub(true));
    }
    if (this.el.btnIctAllOff) {
      this.el.btnIctAllOff.addEventListener("click", () => setAllIctSub(false));
    }

    // Ticker core pills
    this.el.tickerPills.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-ticker]");
      if (!btn) return;
      this._selectTicker(btn.dataset.ticker);
    });

    // Extra tickers dropdown
    this.el.tickerExtraSelect.addEventListener("change", () => {
      const val = this.el.tickerExtraSelect.value;
      if (!val) return;
      this._selectTicker(val);
    });

    // Multi-TF pills
    this.el.tfPills.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-tf]");
      if (!btn) return;
      const nextTf = Number(btn.dataset.tf);
      if (!Number.isFinite(nextTf) || nextTf === this.tfMin) return;
      this.tfMin = nextTf;
      for (const b of this.el.tfPills.querySelectorAll("button[data-tf]")) {
        b.classList.toggle("active", Number(b.dataset.tf) === this.tfMin);
      }
      this.pendingFit = true;
      this._resubscribeStream();
    });

    // C/P Net rolling window
    this.el.flowWinSelect.addEventListener("change", () => {
      this.flowWin = this.el.flowWinSelect.value || "10";
      this._resubscribeStream();
    });

    // Delta Thrust rolling window
    this.el.deltaWinSelect.addEventListener("change", () => {
      this.deltaWin = this.el.deltaWinSelect.value || "session";
      this._resubscribeStream();
    });

    // Right bar 3-way mode
    this.el.rightBarMode.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-mode]");
      if (!btn) return;
      const mode = btn.dataset.mode;
      if (!mode || mode === this.rightBarMode) return;
      this.rightBarMode = mode;
      this._saveRightBarMode(mode);
      this._syncRightBarModeUi();
      this.gexPrimitive.setState({ rightBarMode: this.rightBarMode });
    });

    if (this.el.greekSlotSwitch) {
      this.el.greekSlotSwitch.addEventListener("click", (ev) => {
        const btn = ev.target.closest("button[data-slot]");
        if (!btn) return;
        const slot = btn.dataset.slot;
        if ((slot !== "0dte" && slot !== "next") || slot === this.greekSlot) return;
        this.greekSlot = slot;
        this._saveGreekSlot(slot);
        this._syncGreekSlotUi();
        this._greekMatrixLoadedKey = null;
        this.gammaSurfacePrimitive.clear();
        this.vannaFlipPrimitive.clear();
        this._resubscribeStream();
        this._fetchGreekMatrix(true);
      });
    }

    // Mode switcher (LIVE / REPLAY)
    this.el.modeSwitcher.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-mode]");
      if (!btn) return;
      const mode = btn.dataset.mode;
      if (mode !== "live" && mode !== "replay") return;
      const body = { mode };
      if (mode === "replay" && this.el.sessionSelect.value) {
        body.session_date = this.el.sessionSelect.value;
      }
      this.pendingFit = true;
      this.eventLog.resetTracking();
      this._postPlayback(body);
    });

    // Session date dropdown
    this.el.sessionSelect.addEventListener("change", () => {
      const sessionDate = this.el.sessionSelect.value;
      if (!sessionDate) return;
      this.pendingFit = true;
      this.eventLog.resetTracking();
      this._postPlayback({ mode: "replay", session_date: sessionDate });
    });

    // Play / Pause
    this.el.btnPlayPause.addEventListener("click", () => {
      const curPaused = Boolean(this.latestState?.playback?.paused);
      this._postPlayback({ paused: !curPaused });
    });

    // Replay Speed
    this.el.speedSelect.addEventListener("change", () => {
      const speed = Number(this.el.speedSelect.value);
      if (Number.isFinite(speed) && speed > 0) {
        this._postPlayback({ speed });
      }
    });

    // Seek ET
    const triggerSeek = async () => {
      const raw = (this.el.seekEtInput.value || "").trim();
      if (!raw) return;
      this.pendingFit = true;
      this.eventLog.resetTracking();
      await this._postPlayback({ mode: "replay", seek_et: raw });
    };
    this.el.btnSeekEt.addEventListener("click", triggerSeek);
    this.el.seekEtInput.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") {
        ev.preventDefault();
        triggerSeek();
      }
    });
  }

  _selectTicker(nextTicker) {
    const norm = String(nextTicker || "SPX").trim().toUpperCase() || "SPX";
    if (norm === this.ticker) return;
    this.ticker = norm;

    let matchedPill = false;
    for (const btn of this.el.tickerPills.querySelectorAll("button[data-ticker]")) {
      const isMatch = btn.dataset.ticker === norm;
      btn.classList.toggle("active", isMatch);
      if (isMatch) matchedPill = true;
    }
    if (matchedPill) {
      this.el.tickerExtraSelect.value = "";
      this.el.tickerExtraSelect.classList.remove("active-extra");
    } else {
      this.el.tickerExtraSelect.value = norm;
      this.el.tickerExtraSelect.classList.add("active-extra");
    }

    this.pendingFit = true;
    this._greekMatrixLoadedKey = null;
    this._applyLayerVisibility();
    this._resubscribeStream();
    if (norm === "SPX") {
      this._fetchGreekMatrix(true);
    }
  }

  _syncGreekSlotUi(availSlots = null) {
    if (!this.el.greekSlotSwitch) return;
    for (const btn of this.el.greekSlotSwitch.querySelectorAll(".seg-btn")) {
      btn.classList.toggle("active", btn.dataset.slot === this.greekSlot);
    }
    if (this.el.greekSlotNextBtn && availSlots) {
      if (availSlots.next) {
        const shortDate = String(availSlots.next).slice(5);
        this.el.greekSlotNextBtn.textContent = `次到期(${shortDate})`;
      } else {
        this.el.greekSlotNextBtn.textContent = "次到期";
      }
    }
  }

  async _fetchGreekMatrix(force = false) {
    if (!this._isGreekSurfaceNeeded()) return;
    if (!this.layers.isEnabled("gamma_surface") && !this.layers.isEnabled("vanna_flip")) return;
    const sessKey = `${this.ticker}:${this.greekSlot}:${this.latestState?.playback?.session_date || "live"}`;
    if (!force && this._greekMatrixLoadedKey === sessKey) return;
    try {
      const params = new URLSearchParams({ ticker: this.ticker, slot: this.greekSlot });
      const resp = await fetch(`/api/greek-surface/matrix?${params.toString()}`);
      if (!resp.ok) return;
      const mat = await resp.json();
      if (mat.slot !== this.greekSlot) return;
      this.gammaSurfacePrimitive.setBaseMatrix(mat);
      this.vannaFlipPrimitive.setBaseSeries(mat.vanna_flip_series || []);
      this._syncGreekSlotUi(mat.available_slots);
      if (Array.isArray(mat.col_times_sec) && mat.col_times_sec.length > 0) {
        this._greekMatrixLoadedKey = sessKey;
      }
    } catch (_err) {
      // Non-fatal
    }
  }

  async _bootstrap() {
    await this._fetchSessions();
    await this._fetchStateSnapshot();
    this._connectWebSocket();
  }

  async _fetchSessions() {
    try {
      const resp = await fetch("/api/sessions?ticker=SPX");
      if (!resp.ok) return;
      const body = await resp.json();
      this.sessions = Array.isArray(body.sessions) ? body.sessions : [];
      this._renderSessionsDropdown();
    } catch (_err) {
      // Non-fatal on startup
    }
  }

  _renderSessionsDropdown() {
    const sel = this.el.sessionSelect;
    const prevVal = sel.value;
    sel.textContent = "";

    if (this.sessions.length === 0) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "无归档会话";
      sel.appendChild(opt);
      this._updateSessionRthBadge(null);
      return;
    }

    for (const s of this.sessions) {
      const opt = document.createElement("option");
      opt.value = s.session_date;
      const mark = s.is_complete_rth ? "✓" : "!";
      opt.textContent = `${s.session_date} (${mark} ${s.bars_1m_count || 0}m)`;
      sel.appendChild(opt);
    }

    const activeDate = this.latestState?.playback?.session_date;
    if (activeDate && this.sessions.some((s) => s.session_date === activeDate)) {
      sel.value = activeDate;
    } else if (prevVal && this.sessions.some((s) => s.session_date === prevVal)) {
      sel.value = prevVal;
    } else {
      sel.value = this.sessions[this.sessions.length - 1].session_date;
    }

    const activeMeta = this.sessions.find((s) => s.session_date === sel.value) || null;
    this._updateSessionRthBadge(activeMeta);
  }

  _updateSessionRthBadge(sessionMeta) {
    const badge = this.el.sessionRthBadge;
    if (!sessionMeta) {
      badge.className = "rth-badge neutral";
      badge.textContent = "--";
      badge.title = "";
      return;
    }
    if (sessionMeta.is_complete_rth) {
      badge.className = "rth-badge complete";
      badge.textContent = "RTH✓";
      badge.title = `${sessionMeta.coverage_start_et || "--"} ~ ${sessionMeta.coverage_end_et || "--"} (max gap ${(sessionMeta.max_gap_sec ?? 0).toFixed(0)}s)`;
    } else {
      badge.className = "rth-badge partial";
      badge.textContent = "部分";
      badge.title = `${sessionMeta.coverage_start_et || "--"} ~ ${sessionMeta.coverage_end_et || "--"} (max gap ${(sessionMeta.max_gap_sec ?? 0).toFixed(0)}s)`;
    }
  }

  async _fetchStateSnapshot() {
    const params = new URLSearchParams({
      ticker: this.ticker,
      tf_min: String(this.tfMin),
      flow_win: this.flowWin,
      delta_win: this.deltaWin,
      include_ict: this.layers.isEnabled("ict_suite") ? "true" : "false",
      include_greek_surface: this._isGreekSurfaceNeeded() ? "true" : "false",
      greek_slot: this.greekSlot,
    });
    try {
      const resp = await fetch(`/api/state?${params.toString()}`);
      if (!resp.ok) return;
      const state = await resp.json();
      this._applyState(state);
    } catch (_err) {
      // WS stream will deliver state when available
    }
  }

  async _postPlayback(payload) {
    try {
      const resp = await fetch("/api/playback", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      if (!resp.ok) {
        let msg = `回放控制失败 (${resp.status})`;
        try {
          const errBody = await resp.json();
          if (errBody?.detail) msg = String(errBody.detail);
        } catch (_e) {
          // ignore
        }
        this._showError(msg);
        return;
      }
      await this._fetchStateSnapshot();
      if (payload.session_date || payload.seek_et || payload.mode) {
        this._greekMatrixLoadedKey = null;
        await this._fetchGreekMatrix(true);
      }
    } catch (err) {
      this._showError(`回放控制网络异常: ${err?.message || err}`);
    }
  }

  _showError(msg) {
    if (!this.el.toastError) return;
    this.el.toastError.textContent = msg;
    this.el.toastError.classList.remove("hidden");
    if (this.errorToastTimer) clearTimeout(this.errorToastTimer);
    this.errorToastTimer = setTimeout(() => {
      this.el.toastError.classList.add("hidden");
    }, 6000);
  }

  _setWsStatus(status, label) {
    const pill = this.el.wsStatusPill;
    if (!pill) return;
    pill.className = `ws-pill ${status}`;
    pill.textContent = label;
  }

  _connectWebSocket() {
    if (this.wsReconnectTimer) {
      clearTimeout(this.wsReconnectTimer);
      this.wsReconnectTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.onclose = null;
        this.ws.close();
      } catch (_err) {
        // ignore
      }
      this.ws = null;
    }

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const params = new URLSearchParams({
      ticker: this.ticker,
      tf_min: String(this.tfMin),
      flow_win: this.flowWin,
      delta_win: this.deltaWin,
      include_ict: this.layers.isEnabled("ict_suite") ? "true" : "false",
      include_greek_surface: this._isGreekSurfaceNeeded() ? "true" : "false",
      greek_slot: this.greekSlot,
    });
    const url = `${proto}//${window.location.host}/ws/stream?${params.toString()}`;
    this._setWsStatus("connecting", "● 连接中");

    const ws = new WebSocket(url);
    this.ws = ws;

    ws.onopen = () => {
      this.wsReconnectDelayMs = 600;
      this._setWsStatus("connected", "● WS 已连接");
    };

    ws.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch (_err) {
        return;
      }
      if (!msg || typeof msg !== "object") return;
      if (msg.type === "state" && msg.payload) {
        this._applyState(msg.payload);
      } else if (msg.type === "signal" && msg.payload) {
        this.eventLog.pushSignal(msg.payload);
      } else if (msg.type === "error" && msg.detail) {
        this._showError(String(msg.detail));
      }
    };

    ws.onerror = () => {
      this._setWsStatus("disconnected", "● WS 异常");
    };

    ws.onclose = () => {
      this._setWsStatus("disconnected", "● 重连中");
      const delay = this.wsReconnectDelayMs;
      this.wsReconnectDelayMs = Math.min(5000, Math.round(delay * 1.6));
      this.wsReconnectTimer = setTimeout(() => {
        this._connectWebSocket();
      }, delay);
    };
  }

  _resubscribeStream() {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(
        JSON.stringify({
          type: "subscribe",
          ticker: this.ticker,
          tf_min: this.tfMin,
          flow_win: this.flowWin,
          delta_win: this.deltaWin,
          include_ict: this.layers.isEnabled("ict_suite"),
          include_greek_surface: this._isGreekSurfaceNeeded(),
          greek_slot: this.greekSlot,
        })
      );
    } else {
      this._fetchStateSnapshot();
    }
  }

  _applyState(state) {
    if (!state || typeof state !== "object") return;
    // Ignore stale WS state frames belonging to an older ticker/tf selection
    if (
      state.ticker !== this.ticker ||
      Number(state.tf_min) !== this.tfMin
    ) {
      return;
    }

    this.latestState = state;

    // 1. Anchor skew-free candle countdown (null/<=0 epochs must yield null, never 0!)
    const pb = state.playback || {};
    this.countdownAnchor = {
      serverClockEpochMs: toFinitePos(state.clock_epoch_ms),
      barEndEpochMs: toFinitePos(state.bar_end_epoch_ms),
      anchorPerfMs: performance.now(),
      paused: Boolean(pb.paused),
      mode: pb.mode || "replay",
      speed: toFinitePos(pb.speed) ?? 1,
    };

    // 2. Topbar playback & spot/regime UI
    this._updateTopBar(state);

    // 3. Candles + LineSeries overlays (with strict ascending timestamp guard)
    const cleanCandles = sanitizeCandles(state.candles || []);
    this.mainTimes = cleanCandles.map((c) => c.time);
    if (this.candleSeries) {
      this.candleSeries.setData(cleanCandles);
    }
    if (this.bandsVwap) {
      this.bandsVwap.update(state, cleanCandles);
    }

    // 4. Canvas2D primitives (GEX walls, King/Flip, Right bars, DP levels)
    this.gexPrimitive.setState({
      gexWalls: state.overlays?.gex_walls || null,
      rightProfile: state.overlays?.right_profile || null,
      rightBarMode: this.rightBarMode,
      spot: state.spot,
      deltaWinMin: state.delta_win_min,
      showWalls: this.layers.isEnabled("gex_walls"),
      showKingFlip: this.layers.isEnabled("gex_king_flip"),
      showRightBars: this.layers.isEnabled("right_bars"),
      showCountdown: this.layers.isEnabled("candle_countdown"),
    });

    this.dpPrimitive.setState({
      visible: this.layers.isEnabled("darkpool_levels"),
      ticker: state.ticker,
      sourceTicker: state.overlays?.darkpool_levels?.source_ticker || state.ticker,
      levels: state.overlays?.darkpool_levels?.levels || [],
    });

    this.ictPrimitive.setState({
      visible: this.layers.isEnabled("ict_suite"),
      data: state.overlays?.ict_suite || null,
      subFlags: { ...this.ictSubFlags },
      rightBarsEnabled: this.layers.isEnabled("right_bars"),
    });

    const gsOverlay = state.overlays?.greek_surface || null;
    this.gammaSurfacePrimitive.setState({ barTimes: this.mainTimes, tfMin: this.tfMin });
    this.vannaFlipPrimitive.setState({ barTimes: this.mainTimes, tfMin: this.tfMin });
    if (gsOverlay && gsOverlay.slot === this.greekSlot) {
      this._syncGreekSlotUi(gsOverlay.available_slots);
      this.gammaSurfacePrimitive.applyDelta(gsOverlay);
      this.vannaFlipPrimitive.applyDelta(gsOverlay);
      this.cexOverlayPrimitive.applyDelta(gsOverlay);
      if (this.hedgingHud) {
        this.hedgingHud.update(gsOverlay);
      }
      if (
        gsOverlay.active &&
        !this._greekMatrixLoadedKey &&
        (this.layers.isEnabled("gamma_surface") || this.layers.isEnabled("vanna_flip"))
      ) {
        this._fetchGreekMatrix(false);
      }
    }

    // 5. Bottom synchronized NET ASK-BUY BIAS pane
    this._updateBiasChart(state, cleanCandles);

    // 6. Fit timeline only on initial load / explicit context switches
    if (this.pendingFit && cleanCandles.length > 0 && this.mainChart) {
      this.mainChart.timeScale().fitContent();
      if (this.biasChart && this.biasTimes.length > 0) {
        const curRange = this.mainChart.timeScale().getVisibleLogicalRange();
        const mapped = mapLogicalRange(curRange, this.mainTimes, this.biasTimes, this.tfMin, 1);
        if (mapped) this.biasChart.timeScale().setVisibleLogicalRange(mapped);
      }
      this.pendingFit = false;
    }

    // 7. HUD + Side Columns
    this._updateHud(state, cleanCandles);
    this.strikeLadder.update(state);
    this.eventLog.update(state);
    this.flowTape.update(state);
    this._updateCountdownDisplay();
  }

  _updateTopBar(state) {
    const spot = toFinitePos(state.spot);
    this.el.topSpotPrice.textContent = spot !== null ? fmtPx(spot, state.ticker) : "--";

    const gex = state.overlays?.gex_walls || {};
    const flip = toFinitePos(gex.gamma_flip);
    const regimeEl = this.el.topRegimePill;
    if (spot !== null && flip !== null) {
      if (spot >= flip) {
        regimeEl.className = "regime-pill pos";
        regimeEl.textContent = "+γ 正Gamma";
      } else {
        regimeEl.className = "regime-pill neg";
        regimeEl.textContent = "-γ 负Gamma";
      }
    } else {
      const totalGex = toFiniteNum(gex.total_gex_usd);
      if (totalGex !== null && totalGex !== 0) {
        regimeEl.className = `regime-pill ${totalGex > 0 ? "pos" : "neg"}`;
        regimeEl.textContent = totalGex > 0 ? "+γ 正Gamma" : "-γ 负Gamma";
      } else {
        regimeEl.className = "regime-pill neutral";
        regimeEl.textContent = "γ --";
      }
    }

    this.el.topWallGuard.classList.toggle("hidden", !gex.walls_repaired);

    const pb = state.playback || {};
    const mode = pb.mode === "live" ? "live" : "replay";
    for (const btn of this.el.modeSwitcher.querySelectorAll("button[data-mode]")) {
      btn.classList.toggle("active", btn.dataset.mode === mode);
    }

    const isReplay = mode === "replay";
    this.el.sessionWrap.classList.toggle("hidden", !isReplay);
    this.el.replayControls.classList.toggle("hidden", !isReplay);

    if (isReplay) {
      if (pb.session_date && this.el.sessionSelect.value !== pb.session_date) {
        const hasOpt = Array.from(this.el.sessionSelect.options).some((o) => o.value === pb.session_date);
        if (hasOpt) {
          this.el.sessionSelect.value = pb.session_date;
          const meta = this.sessions.find((s) => s.session_date === pb.session_date) || null;
          this._updateSessionRthBadge(meta);
        }
      }
      this.el.btnPlayPause.textContent = pb.paused ? "▶ 继续" : "⏸ 暂停";
      if (pb.speed) {
        const spdStr = String(Math.round(Number(pb.speed)));
        if (Array.from(this.el.speedSelect.options).some((o) => o.value === spdStr)) {
          this.el.speedSelect.value = spdStr;
        }
      }
    }

    this.el.etClockPill.textContent = formatEtClockFromIso(state.clock_utc || state.clock_epoch_ms);
  }

  _updateBiasChart(state, cleanCandles) {
    if (!this.biasAreaSeries || !this.biasBarSeries) return;
    const cpSeries = state.overlays?.cp_net_flow?.series || [];
    const { areaData, barData, times } = buildAlignedBiasSeries(cpSeries, cleanCandles);
    this.biasTimes = times;

    this.biasAreaSeries.setData(areaData);
    this.biasBarSeries.setData(barData);
    this._syncBottomLeftAxisAlignment();

    // Update intraday peak / trough lines + stats header
    let peak = null;
    let trough = null;
    for (const pt of areaData) {
      if (typeof pt.value !== "number" || !Number.isFinite(pt.value)) continue;
      if (peak === null || pt.value > peak) peak = pt.value;
      if (trough === null || pt.value < trough) trough = pt.value;
    }

    const isSpx = (state.ticker || "SPX") === "SPX";
    const latestCp = state.overlays?.cp_net_flow?.latest || {};
    const netBias = isSpx ? toFiniteNum(latestCp.net_bias) : null;
    const barNet = isSpx ? toFiniteNum(latestCp.bar_net) : null;

    this.el.biasCurVal.textContent = netBias !== null ? formatCompactUsd(netBias, true) : "--";
    this.el.biasCurVal.style.color = netBias === null ? "#94a3b8" : netBias >= 0 ? "#10b981" : "#f43f5e";
    this.el.biasBarVal.textContent = barNet !== null ? formatCompactUsd(barNet, true) : "--";
    this.el.biasBarVal.style.color = barNet === null ? "#94a3b8" : barNet >= 0 ? "#10b981" : "#f43f5e";
    this.el.biasPeakVal.textContent = peak !== null ? formatCompactUsd(peak, true) : "--";
    this.el.biasTroughVal.textContent = trough !== null ? formatCompactUsd(trough, true) : "--";

    const L = window.LightweightCharts;
    if (peak !== null) {
      if (!this.biasPeakLine) {
        this.biasPeakLine = this.biasAreaSeries.createPriceLine({
          price: peak,
          color: "rgba(16, 185, 129, 0.45)",
          lineWidth: 1,
          lineStyle: L.LineStyle.Dotted,
          axisLabelVisible: false,
        });
      } else {
        this.biasPeakLine.applyOptions({ price: peak });
      }
    } else if (this.biasPeakLine) {
      this.biasAreaSeries.removePriceLine(this.biasPeakLine);
      this.biasPeakLine = null;
    }

    if (trough !== null) {
      if (!this.biasTroughLine) {
        this.biasTroughLine = this.biasAreaSeries.createPriceLine({
          price: trough,
          color: "rgba(244, 63, 94, 0.45)",
          lineWidth: 1,
          lineStyle: L.LineStyle.Dotted,
          axisLabelVisible: false,
        });
      } else {
        this.biasTroughLine.applyOptions({ price: trough });
      }
    } else if (this.biasTroughLine) {
      this.biasAreaSeries.removePriceLine(this.biasTroughLine);
      this.biasTroughLine = null;
    }
  }

  _updateHud(state, cleanCandles) {
    this.el.hudSymbol.textContent = `${state.ticker} · ${state.tf_min}m`;
    const lastBar = cleanCandles.length > 0 ? cleanCandles[cleanCandles.length - 1] : null;
    if (lastBar) {
      this.el.hudOhlc.textContent = `O ${lastBar.open.toFixed(2)}  H ${lastBar.high.toFixed(2)}  L ${lastBar.low.toFixed(2)}  C ${lastBar.close.toFixed(2)}`;
    } else {
      this.el.hudOhlc.textContent = "O -- H -- L -- C --";
    }

    const emLatest = state.overlays?.em_bands?.latest || null;
    const iv = toFinitePos(emLatest?.atm_iv);
    this.el.hudIv.textContent = iv !== null ? `IV ${(iv * 100).toFixed(1)}%` : "IV --";

    const wallsRepaired = Boolean(state.overlays?.gex_walls?.walls_repaired);
    this.el.hudWallsRepaired.classList.toggle("hidden", !wallsRepaired);

    const cpLatest = state.overlays?.cp_net_flow?.latest || {};
    const cNet = toFiniteNum(cpLatest.c_net);
    const pNet = toFiniteNum(cpLatest.p_net);
    const diff = toFiniteNum(cpLatest.diff);
    const netBias = toFiniteNum(cpLatest.net_bias);

    this.el.hudCNet.textContent = state.ticker === "SPX" && cNet !== null ? formatCompactUsd(cNet, true) : "--";
    this.el.hudPNet.textContent = state.ticker === "SPX" && pNet !== null ? formatCompactUsd(pNet, true) : "--";
    this.el.hudCpDiff.textContent = state.ticker === "SPX" && diff !== null ? formatCompactUsd(diff, true) : "--";
    this.el.hudNetBias.textContent = state.ticker === "SPX" && netBias !== null ? formatCompactUsd(netBias, true) : "--";

    const coneDown = toFinitePos(emLatest?.cone_down);
    const coneUp = toFinitePos(emLatest?.cone_up);
    if (coneDown !== null && coneUp !== null) {
      this.el.hudEmBounds.textContent = `${coneDown.toFixed(1)} ~ ${coneUp.toFixed(1)}`;
    } else {
      this.el.hudEmBounds.textContent = "--";
    }

    const vwapVal = toFinitePos(
      (state.ticker === "SPX" ? state.overlays?.vwap?.latest_spx_vwap : state.overlays?.vwap?.latest_native_vwap) ??
        state.overlays?.vwap?.latest_vwap
    );
    this.el.hudVwap.textContent = vwapVal !== null ? vwapVal.toFixed(2) : "--";

    const dpLevels = state.overlays?.darkpool_levels?.levels || [];
    if (dpLevels.length > 0) {
      const top = dpLevels[0];
      const dpPx = toFinitePos(top.mapped_price_usd ?? top.price_usd);
      this.el.hudDpTop.textContent = dpPx !== null ? dpPx.toFixed(1) : "--";
    } else {
      this.el.hudDpTop.textContent = "--";
    }
  }

  _startCountdownLoop() {
    setInterval(() => {
      this._updateCountdownDisplay();
    }, 200);
  }

  _updateCountdownDisplay() {
    if (!this.gexPrimitive) return;
    let nextText = null;
    let nextUrgent = false;
    let nextPaused = false;

    if (this.layers && this.layers.isEnabled("candle_countdown")) {
      const { serverClockEpochMs, barEndEpochMs, anchorPerfMs, paused, mode, speed } = this.countdownAnchor;
      if (Number.isFinite(serverClockEpochMs) && Number.isFinite(barEndEpochMs)) {
        const rate = mode === "live" ? 1 : paused ? 0 : speed;
        const elapsedMs = Math.max(0, performance.now() - anchorPerfMs) * rate;
        const estimatedServerMs = serverClockEpochMs + elapsedMs;
        const maxSec = Math.max(60, this.tfMin * 60);
        const rawRemSec = Math.ceil((barEndEpochMs - estimatedServerMs) / 1000);
        const remSec = Math.max(0, Math.min(maxSec, rawRemSec));

        nextText = formatMmSs(remSec);
        nextUrgent = remSec <= 10 && !paused;
        nextPaused = mode === "replay" && paused;
      }
    }

    const last = this._lastCountdownState;
    if (
      last &&
      last.countdownText === nextText &&
      last.countdownUrgent === nextUrgent &&
      last.countdownPaused === nextPaused
    ) {
      return;
    }
    this._lastCountdownState = {
      countdownText: nextText,
      countdownUrgent: nextUrgent,
      countdownPaused: nextPaused,
    };
    this.gexPrimitive.setState(this._lastCountdownState);
  }
}

window.addEventListener("DOMContentLoaded", () => {
  window.__yhsWarRoom = new WarRoomApp();
});
