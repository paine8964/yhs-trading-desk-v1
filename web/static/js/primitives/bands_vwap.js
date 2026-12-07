/**
 * Manages Lightweight-Charts v5 LineSeries overlays and strict ascending timestamp guards:
 *  - em_cone (±1σ 剩余锥)
 *  - em_session (±1σ 日内)
 *  - spx_vwap (SPX synthetic VWAP or equity native VWAP)
 *  - flow_vwap (0DTE Flow-VWAP)
 *  - cp_c_net (Left Y-axis cyan dashed C净)
 *  - cp_p_net (Left Y-axis purple dashed P净)
 * Plus a lightweight ISeriesPrimitive rendering inline right-end tags (-1σ 7307, +1σ 7347, VWAP).
 */

export function formatCompactUsd(val, signed = false) {
  if (!Number.isFinite(val)) return "--";
  const sign = val < 0 ? "-" : signed && val > 0 ? "+" : "";
  const abs = Math.abs(val);
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(1)}K`;
  return `${sign}$${abs.toFixed(0)}`;
}

/**
 * Strict ascending unique-timestamp sanitizer for scalar Lightweight-Charts series.
 * Filters non-finite points, sorts ascending by integer Unix seconds, deduplicates keeping latest.
 */
export function sanitizeTimeSeries(points, valueKey = "value") {
  if (!Array.isArray(points) || points.length === 0) return [];
  const byTime = new Map();
  for (const pt of points) {
    if (!pt || typeof pt !== "object") continue;
    const rawT = pt.time;
    const rawV = pt[valueKey];
    if (
      rawT === null ||
      rawT === undefined ||
      typeof rawT === "boolean" ||
      rawV === null ||
      rawV === undefined ||
      typeof rawV === "boolean" ||
      rawV === ""
    ) {
      continue;
    }
    const t = Math.trunc(Number(rawT));
    const v = Number(rawV);
    if (!Number.isFinite(t) || t <= 0 || !Number.isFinite(v)) continue;
    byTime.set(t, v);
  }
  const times = Array.from(byTime.keys()).sort((a, b) => a - b);
  return times.map((t) => ({ time: t, value: byTime.get(t) }));
}

/**
 * Strict ascending unique-timestamp sanitizer for OHLC candlestick bars.
 */
export function sanitizeCandles(candles) {
  if (!Array.isArray(candles) || candles.length === 0) return [];
  const byTime = new Map();
  for (const bar of candles) {
    if (!bar || typeof bar !== "object") continue;
    const t = Math.trunc(Number(bar.time));
    const o = Number(bar.open);
    const h = Number(bar.high);
    const l = Number(bar.low);
    const c = Number(bar.close);
    if (
      !Number.isFinite(t) ||
      t <= 0 ||
      !Number.isFinite(o) ||
      o <= 0 ||
      !Number.isFinite(h) ||
      h <= 0 ||
      !Number.isFinite(l) ||
      l <= 0 ||
      !Number.isFinite(c) ||
      c <= 0
    ) {
      continue;
    }
    byTime.set(t, { time: t, open: o, high: h, low: l, close: c });
  }
  const times = Array.from(byTime.keys()).sort((a, b) => a - b);
  return times.map((t) => byTime.get(t));
}

/**
 * Bucket 1m overlay points onto the active `tfMin` RTH candle timestamps so higher-timeframe
 * candlesticks never fracture into thin 1-minute gaps.
 */
export function alignSeriesToTf(points, sanitizedCandles, tfMin, valueKey = "value") {
  const clean = sanitizeTimeSeries(points, valueKey);
  if (clean.length === 0 || tfMin <= 1 || !Array.isArray(sanitizedCandles) || sanitizedCandles.length === 0) {
    return clean;
  }
  const anchor = sanitizedCandles[0].time;
  const step = tfMin * 60;
  const bucketed = new Map();
  for (const pt of clean) {
    const bTime = anchor + Math.floor((pt.time - anchor) / step) * step;
    if (bTime > 0) {
      bucketed.set(bTime, pt.value);
    }
  }
  const times = Array.from(bucketed.keys()).sort((a, b) => a - b);
  return times.map((t) => ({ time: t, value: bucketed.get(t) }));
}

class BandsEndLabelsRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const { chart, candleSeries, items, rightBarsEnabled } = this._p._state;
    if (!chart || !candleSeries || !Array.isArray(items) || items.length === 0) {
      return;
    }

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      const timeScale = chart.timeScale();
      const placedYs = [];
      const maxBarWidth = Math.min(104, Math.max(48, w * 0.11));
      // Keep curve end labels strictly left of Band 2 (GEX/countdown pills) and Band 3/4 (right_bars)
      const rightReserve = rightBarsEnabled ? maxBarWidth + 158 : 96;
      const maxRightEdge = Math.max(115, w - rightReserve);

      ctx.save();
      ctx.font = "700 9.5px 'JetBrains Mono', 'SF Mono', Menlo, monospace";
      ctx.textBaseline = "middle";
      ctx.textAlign = "left";

      for (const item of items) {
        if (!item || !item.series || !Number.isFinite(item.time) || !Number.isFinite(item.value)) continue;
        const y = item.series.priceToCoordinate(item.value);
        if (y === null || !Number.isFinite(y) || y < 16 || y > h - 14) continue;

        const tw = ctx.measureText(item.label).width;
        let x = timeScale.timeToCoordinate(item.time);
        if (x === null || !Number.isFinite(x)) {
          x = maxRightEdge - tw - 12;
        }
        let drawX = x + 6;
        if (drawX + tw + 6 > maxRightEdge) {
          drawX = Math.max(8, Math.min(x - tw - 10, maxRightEdge - tw - 6));
        }

        // Bidirectional vertical nudge avoiding HUD zone (< 68px) and sibling labels
        const minLabelY = 68;
        const maxLabelY = Math.max(minLabelY, h - 14);
        let drawY = Math.max(minLabelY, Math.min(maxLabelY, Math.round(y)));
        const offsets = [0, 16, -16, 32, -32, 48, -48];
        for (const off of offsets) {
          const cand = Math.round(y + off);
          if (cand < minLabelY || cand > maxLabelY) continue;
          if (!placedYs.some((py) => Math.abs(py - cand) < 16)) {
            drawY = cand;
            break;
          }
        }
        if (placedYs.some((py) => Math.abs(py - drawY) < 15)) continue;
        placedYs.push(drawY);

        ctx.fillStyle = "rgba(11, 14, 20, 0.88)";
        ctx.fillRect(drawX - 3, drawY - 7, tw + 6, 14);
        ctx.fillStyle = item.color;
        ctx.fillText(item.label, drawX, drawY + 0.5);
      }
      ctx.restore();
    });
  }
}

class BandsEndLabelsPaneView {
  constructor(primitive) {
    this._renderer = new BandsEndLabelsRenderer(primitive);
  }
  zOrder() {
    return "top";
  }
  renderer() {
    return this._renderer;
  }
}

class BandsEndLabelsPrimitive {
  constructor() {
    this._requestUpdate = null;
    this._paneView = new BandsEndLabelsPaneView(this);
    this._state = { chart: null, candleSeries: null, items: [], rightBarsEnabled: true };
  }
  attached({ requestUpdate }) {
    this._requestUpdate = requestUpdate || null;
  }
  detached() {
    this._requestUpdate = null;
  }
  updateAllViews() {}
  paneViews() {
    return this._state.items.length > 0 ? [this._paneView] : [];
  }
  setItems(chart, candleSeries, items, rightBarsEnabled = true) {
    this._state = { chart, candleSeries, items, rightBarsEnabled: Boolean(rightBarsEnabled) };
    if (this._requestUpdate) this._requestUpdate();
  }
}

export class BandsVwapManager {
  constructor(mainChart, candleSeries) {
    this.chart = mainChart;
    this.candleSeries = candleSeries;

    const L = window.LightweightCharts;
    this.coneUpSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "rgba(56, 189, 248, 0.85)",
      lineWidth: 1.5,
      lineStyle: L.LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "+1σ",
    });
    this.coneDownSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "rgba(56, 189, 248, 0.85)",
      lineWidth: 1.5,
      lineStyle: L.LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "-1σ",
    });

    this.sessionUpSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "rgba(129, 140, 248, 0.85)",
      lineWidth: 1.4,
      lineStyle: L.LineStyle.Dotted,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "日+1σ",
      visible: false,
    });
    this.sessionDownSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "rgba(129, 140, 248, 0.85)",
      lineWidth: 1.4,
      lineStyle: L.LineStyle.Dotted,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "日-1σ",
      visible: false,
    });

    this.spxVwapSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "#eab308",
      lineWidth: 2,
      lineStyle: L.LineStyle.Solid,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "VWAP",
    });

    this.flowVwapSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "right",
      color: "#fb923c",
      lineWidth: 1.6,
      lineStyle: L.LineStyle.LargeDashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "FlowVWAP",
      visible: false,
    });

    this.cNetSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "left",
      color: "#22d3ee",
      lineWidth: 2,
      lineStyle: L.LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "C净",
      priceFormat: {
        type: "custom",
        formatter: (v) => formatCompactUsd(v, true),
      },
    });

    this.pNetSeries = mainChart.addSeries(L.LineSeries, {
      priceScaleId: "left",
      color: "#a855f7",
      lineWidth: 2,
      lineStyle: L.LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "P净",
      priceFormat: {
        type: "custom",
        formatter: (v) => formatCompactUsd(v, true),
      },
    });

    this.endLabelsPrimitive = new BandsEndLabelsPrimitive();
    this.candleSeries.attachPrimitive(this.endLabelsPrimitive);

    this._lastState = null;
    this._lastCandles = [];
    this._lastFlags = {
      em_cone: true,
      em_session: false,
      spx_vwap: true,
      flow_vwap: false,
      cp_c_net: true,
      cp_p_net: true,
      right_bars: true,
    };
  }

  setFlags(flags) {
    this._lastFlags = { ...this._lastFlags, ...flags };
    this._applyVisibility();
    this._refreshEndLabels();
  }

  _applyVisibility() {
    const f = this._lastFlags;
    this.coneUpSeries.applyOptions({ visible: Boolean(f.em_cone) });
    this.coneDownSeries.applyOptions({ visible: Boolean(f.em_cone) });
    this.sessionUpSeries.applyOptions({ visible: Boolean(f.em_session) });
    this.sessionDownSeries.applyOptions({ visible: Boolean(f.em_session) });
    this.spxVwapSeries.applyOptions({ visible: Boolean(f.spx_vwap) });
    this.flowVwapSeries.applyOptions({ visible: Boolean(f.flow_vwap) });
    this.cNetSeries.applyOptions({ visible: Boolean(f.cp_c_net) });
    this.pNetSeries.applyOptions({ visible: Boolean(f.cp_p_net) });

    const ticker = this._lastState?.ticker || "SPX";
    const cpLen = (this._lastState?.overlays?.cp_net_flow?.series || []).length;
    const showLeftAxis = ticker === "SPX" && cpLen > 0 && (Boolean(f.cp_c_net) || Boolean(f.cp_p_net));
    this.chart.priceScale("left").applyOptions({ visible: showLeftAxis });
  }

  update(state, sanitizedCandles, flags) {
    this._lastState = state;
    this._lastCandles = sanitizedCandles || [];
    if (flags) {
      this._lastFlags = { ...this._lastFlags, ...flags };
    }

    const tfMin = Number(state?.tf_min) || 1;
    const overlays = state?.overlays || {};
    const emSeries = overlays.em_bands?.series || [];
    const vwap = overlays.vwap || {};
    const cpSeries = overlays.cp_net_flow?.series || [];

    const coneUp = alignSeriesToTf(emSeries, this._lastCandles, tfMin, "cone_up");
    const coneDown = alignSeriesToTf(emSeries, this._lastCandles, tfMin, "cone_down");
    const sessUp = alignSeriesToTf(emSeries, this._lastCandles, tfMin, "session_up");
    const sessDown = alignSeriesToTf(emSeries, this._lastCandles, tfMin, "session_down");

    const mainVwapRaw =
      (state?.ticker || "SPX") === "SPX"
        ? vwap.spx_vwap || vwap.series || []
        : vwap.native_vwap || vwap.series || [];
    const spxVwapPts = alignSeriesToTf(mainVwapRaw, this._lastCandles, tfMin, "value");
    const flowVwapPts = alignSeriesToTf(vwap.flow_vwap || [], this._lastCandles, tfMin, "value");

    const cNetPts = alignSeriesToTf(cpSeries, this._lastCandles, tfMin, "c_net");
    const pNetPts = alignSeriesToTf(cpSeries, this._lastCandles, tfMin, "p_net");

    this.coneUpSeries.setData(coneUp);
    this.coneDownSeries.setData(coneDown);
    this.sessionUpSeries.setData(sessUp);
    this.sessionDownSeries.setData(sessDown);
    this.spxVwapSeries.setData(spxVwapPts);
    this.flowVwapSeries.setData(flowVwapPts);
    this.cNetSeries.setData(cNetPts);
    this.pNetSeries.setData(pNetPts);

    this._latestPoints = { coneUp, coneDown, sessUp, sessDown, spxVwapPts, flowVwapPts };
    this._applyVisibility();
    this._refreshEndLabels();
  }

  _refreshEndLabels() {
    const f = this._lastFlags;
    const pts = this._latestPoints || {};
    const items = [];
    const fmtPx = (v) => (v >= 1000 ? v.toFixed(0) : v.toFixed(2));

    if (f.em_cone && pts.coneUp?.length) {
      const last = pts.coneUp[pts.coneUp.length - 1];
      items.push({ series: this.coneUpSeries, time: last.time, value: last.value, label: `+1σ ${fmtPx(last.value)}`, color: "#38bdf8" });
    }
    if (f.em_cone && pts.coneDown?.length) {
      const last = pts.coneDown[pts.coneDown.length - 1];
      items.push({ series: this.coneDownSeries, time: last.time, value: last.value, label: `-1σ ${fmtPx(last.value)}`, color: "#38bdf8" });
    }
    if (f.em_session && pts.sessUp?.length) {
      const last = pts.sessUp[pts.sessUp.length - 1];
      items.push({ series: this.sessionUpSeries, time: last.time, value: last.value, label: `日+1σ ${fmtPx(last.value)}`, color: "#818cf8" });
    }
    if (f.em_session && pts.sessDown?.length) {
      const last = pts.sessDown[pts.sessDown.length - 1];
      items.push({ series: this.sessionDownSeries, time: last.time, value: last.value, label: `日-1σ ${fmtPx(last.value)}`, color: "#818cf8" });
    }
    if (f.spx_vwap && pts.spxVwapPts?.length) {
      const last = pts.spxVwapPts[pts.spxVwapPts.length - 1];
      items.push({ series: this.spxVwapSeries, time: last.time, value: last.value, label: `VWAP ${last.value.toFixed(1)}`, color: "#eab308" });
    }
    if (f.flow_vwap && pts.flowVwapPts?.length) {
      const last = pts.flowVwapPts[pts.flowVwapPts.length - 1];
      items.push({ series: this.flowVwapSeries, time: last.time, value: last.value, label: `F-VWAP ${last.value.toFixed(1)}`, color: "#fb923c" });
    }
    this.endLabelsPrimitive.setItems(
      this.chart,
      this.candleSeries,
      items,
      Boolean(f.right_bars)
    );
  }
}
