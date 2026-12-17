/**
 * Layer 1: GammaSurfacePrimitive — Continuous 2D Gamma Surface Heatmap (ISeriesPrimitive, zOrder="bottom")
 *  - Electric Blue (+ Long Gamma) / Lava Gold (- Short Gamma) hyperbolic-tanh palette
 *  - Automatic cool-gray desaturation when upstream source_at exceeds 2x poll interval (is_stale)
 *  - Incremental 1px-per-column offscreen canvas buffer + bilinear viewport stretch for 60 FPS pan/zoom
 */

import { hexToRgb } from "../theme_studio.js";

function clamp01(x) {
  return x < 0 ? 0 : x > 1 ? 1 : x;
}

/**
 * Resolve any 1m Unix timestamp onto the active chart's X pixel coordinate, even when
 * the candlestick series is aggregated at 2m/3m/5m/15m/30m/60m (where timeToCoordinate returns null
 * and Lightweight-Charts v5 logicalToCoordinate returns 0 for non-integer logical indices).
 */
export function resolveTimeCoordinate(timeScale, barTimes, tfMin, targetSec) {
  const direct = timeScale.timeToCoordinate(targetSec);
  if (direct !== null && Number.isFinite(direct)) return direct;
  if (!Array.isArray(barTimes) || barTimes.length === 0) return null;

  const stepSec = Math.max(60, Number(tfMin || 1) * 60);
  const n = barTimes.length;

  const barX = (idx) => {
    const x = timeScale.timeToCoordinate(barTimes[idx]);
    if (x !== null && Number.isFinite(x)) return x;
    const lx = timeScale.logicalToCoordinate(idx);
    return lx !== null && Number.isFinite(lx) ? lx : null;
  };

  if (n === 1) {
    const x0 = barX(0);
    if (x0 === null) return null;
    const xNext = timeScale.logicalToCoordinate(1);
    const xPrev = timeScale.logicalToCoordinate(0);
    const pxPerBar =
      xNext !== null &&
      xPrev !== null &&
      Number.isFinite(xNext - xPrev) &&
      Math.abs(xNext - xPrev) > 0.1
        ? xNext - xPrev
        : 6;
    return x0 + ((targetSec - barTimes[0]) / stepSec) * pxPerBar;
  }

  if (targetSec <= barTimes[0]) {
    const x0 = barX(0);
    const x1 = barX(1);
    if (x0 === null || x1 === null) return null;
    const dt = Math.max(1, barTimes[1] - barTimes[0]);
    return x0 + ((targetSec - barTimes[0]) / dt) * (x1 - x0);
  }

  if (targetSec >= barTimes[n - 1]) {
    const x0 = barX(n - 2);
    const x1 = barX(n - 1);
    if (x0 === null || x1 === null) return null;
    const dt = Math.max(1, barTimes[n - 1] - barTimes[n - 2]);
    return x1 + ((targetSec - barTimes[n - 1]) / dt) * (x1 - x0);
  }

  let lo = 0;
  let hi = n - 1;
  while (lo + 1 < hi) {
    const mid = (lo + hi) >> 1;
    if (barTimes[mid] <= targetSec) lo = mid;
    else hi = mid;
  }
  const xLo = barX(lo);
  const xHi = barX(hi);
  if (xLo === null || xHi === null) return null;
  const span = Math.max(1, barTimes[hi] - barTimes[lo]);
  return xLo + ((targetSec - barTimes[lo]) / span) * (xHi - xLo);
}

function mapGexColor(valMusd, scaleMusd, isStale, theme) {
  if (!Number.isFinite(valMusd) || Math.abs(valMusd) < 0.02) {
    return [0, 0, 0, 0];
  }
  const norm = Math.tanh(Math.abs(valMusd) / Math.max(1.0, scaleMusd));
  const intensity = Math.pow(clamp01(norm), 1.12);
  if (intensity < 0.04) return [0, 0, 0, 0];
  const core = Math.pow(clamp01((intensity - 0.52) / 0.48), 1.4);
  const opScale = Math.max(0.2, Math.min(1.0, Number(theme?.gamma_opacity ?? 0.78))) / 0.78;

  const basePos = hexToRgb(theme?.gamma_pos, [30, 200, 240]);
  const baseNeg = hexToRgb(theme?.gamma_neg, [245, 158, 11]);
  const base = valMusd > 0 ? basePos : baseNeg;

  if (isStale) {
    // Desaturate base hue toward neutral slate while keeping polarity readable
    const gray = Math.round(base[0] * 0.3 + base[1] * 0.59 + base[2] * 0.11);
    const desat = (ch) => Math.round(ch * 0.48 + gray * 0.52);
    const f = 0.45 + intensity * 0.55;
    const r = Math.min(255, Math.round(desat(base[0]) * f + core * 36));
    const g = Math.min(255, Math.round(desat(base[1]) * f + core * 36));
    const b = Math.min(255, Math.round(desat(base[2]) * f + core * 36));
    const a = Math.min(230, Math.round((12 + intensity * 106) * opScale));
    return [r, g, b, a];
  }

  // Deep base -> vivid hue -> bright core highlight at peak walls
  const f = 0.36 + intensity * 0.64;
  const r = Math.min(255, Math.round(base[0] * f + (255 - base[0]) * core * 0.42));
  const g = Math.min(255, Math.round(base[1] * f + (255 - base[1]) * core * 0.42));
  const b = Math.min(255, Math.round(base[2] * f + (255 - base[2]) * core * 0.42));
  const a = Math.min(242, Math.round((14 + intensity * 150) * opScale));
  return [r, g, b, a];
}

class GammaSurfaceRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const p = this._p;
    const chart = p._chart;
    const series = p._series;
    if (!p._state.visible || !chart || !series || p._yGrid.length < 2) return;

    const totalCols = p._colTimes.length + (p._liveCol ? 1 : 0);
    if (totalCols === 0) return;

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      const ts = chart.timeScale();
      const halfStep = 0.5 * (p._yGrid[1] - p._yGrid[0]);
      const yTop = series.priceToCoordinate(p._yGrid[p._yGrid.length - 1] + halfStep);
      const yBot = series.priceToCoordinate(p._yGrid[0] - halfStep);
      if (yTop === null || yBot === null || !Number.isFinite(yTop) || !Number.isFinite(yBot)) {
        return;
      }

      const drawY = Math.min(yTop, yBot);
      const drawH = Math.max(2, Math.abs(yBot - yTop));

      ctx.save();
      ctx.imageSmoothingEnabled = true;
      ctx.imageSmoothingQuality = "high";

      // Draw contiguous runs of 1m columns in a single drawImage call (zero alpha-overlap vertical seams)
      const times = p._liveCol ? [...p._colTimes, p._liveCol.col_time_sec] : p._colTimes;
      const barTimes = p._state.barTimes || [];
      const tfMin = p._state.tfMin || 1;
      const n = times.length;
      const xs = new Array(n);
      for (let i = 0; i < n; i++) {
        xs[i] = resolveTimeCoordinate(ts, barTimes, tfMin, times[i]);
      }

      // Estimate 1-minute pixel width from visible neighbors
      let colHalfW = 3;
      for (let i = 1; i < n; i++) {
        if (xs[i] !== null && xs[i - 1] !== null && xs[i] > xs[i - 1]) {
          colHalfW = Math.max(1.5, Math.min(24, (xs[i] - xs[i - 1]) * 0.5));
          break;
        }
      }

      const off = p._ensureOffscreenRendered();
      if (!off) {
        ctx.restore();
        return;
      }

      const nRows = p._yGrid.length;
      let runStart = -1;
      const flushRun = (startIdx, endIdx) => {
        if (startIdx < 0 || endIdx < startIdx) return;
        const left =
          startIdx > 0 && xs[startIdx - 1] !== null
            ? 0.5 * (xs[startIdx - 1] + xs[startIdx])
            : xs[startIdx] - colHalfW;
        const right =
          endIdx + 1 < n && xs[endIdx + 1] !== null
            ? 0.5 * (xs[endIdx] + xs[endIdx + 1])
            : xs[endIdx] + colHalfW;
        if (right < 0 || left > w) return;
        const runLen = endIdx - startIdx + 1;
        const sliceW = Math.max(1, right - left);
        ctx.drawImage(off, startIdx, 0, runLen, nRows, left, drawY, sliceW, drawH);
      };

      for (let i = 0; i < n; i++) {
        if (xs[i] === null) {
          if (runStart >= 0) {
            flushRun(runStart, i - 1);
            runStart = -1;
          }
          continue;
        }
        if (runStart < 0) {
          runStart = i;
        } else if (i > runStart && xs[i - 1] !== null && times[i] - times[i - 1] > 180) {
          flushRun(runStart, i - 1);
          runStart = i;
        }
      }
      if (runStart >= 0) {
        flushRun(runStart, n - 1);
      }

      if (p._isStale) {
        ctx.fillStyle = "rgba(15, 23, 42, 0.78)";
        ctx.strokeStyle = "rgba(244, 63, 94, 0.7)";
        ctx.lineWidth = 1;
        const bx = 12;
        const by = h - 30;
        ctx.fillRect(bx, by, 210, 20);
        ctx.strokeRect(bx, by, 210, 20);
        ctx.font = "600 10px 'JetBrains Mono', monospace";
        ctx.fillStyle = "#fda4af";
        ctx.fillText("⚠ 底仓数据延迟 · 低饱和显示", bx + 8, by + 13);
      }

      ctx.restore();
    });
  }
}

class GammaSurfacePaneView {
  constructor(primitive) {
    this._renderer = new GammaSurfaceRenderer(primitive);
  }
  zOrder() {
    return "bottom";
  }
  renderer() {
    return this._renderer;
  }
}

export class GammaSurfacePrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new GammaSurfacePaneView(this);

    this._state = { visible: false, barTimes: [], tfMin: 1 };
    this._yGrid = [];
    this._colTimes = [];
    this._gexCols = [];
    this._liveCol = null;
    this._lastFrozenSeq = 0;
    this._isStale = false;
    this._scaleMusd = 25.0;
    this._dirtyCanvas = true;
    this._offCanvas = null;
    this._theme = null;
  }

  setTheme(theme) {
    this._theme = theme || null;
    this._dirtyCanvas = true;
    if (this._requestUpdate) this._requestUpdate();
  }

  attached({ chart, series, requestUpdate }) {
    this._chart = chart || null;
    this._series = series || null;
    this._requestUpdate = requestUpdate || null;
    this._attached = true;
  }

  detached() {
    this._attached = false;
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
  }

  isAttached() {
    return this._attached;
  }

  updateAllViews() {}

  paneViews() {
    if (!this._state.visible) return [];
    return [this._paneView];
  }

  clear() {
    this._yGrid = [];
    this._colTimes = [];
    this._gexCols = [];
    this._liveCol = null;
    this._lastFrozenSeq = 0;
    this._dirtyCanvas = true;
    if (this._requestUpdate) this._requestUpdate();
  }

  setState(patch) {
    this._state = { ...this._state, ...patch };
    if (this._requestUpdate) this._requestUpdate();
  }

  setBaseMatrix(payload) {
    if (!payload || typeof payload !== "object") return;
    this._yGrid = Array.isArray(payload.y_grid) ? payload.y_grid.map(Number) : [];
    this._colTimes = Array.isArray(payload.col_times_sec) ? payload.col_times_sec.map(Number) : [];
    this._gexCols = Array.isArray(payload.gex_cols_musd) ? payload.gex_cols_musd : [];
    this._liveCol = payload.live_col || null;
    this._isStale = Boolean(payload.freshness?.is_stale);
    this._lastFrozenSeq = this._liveCol?.col_seq || this._colTimes.length;
    this._recomputeScale();
    this._dirtyCanvas = true;
    if (this._requestUpdate) this._requestUpdate();
  }

  applyDelta(delta) {
    if (!delta || typeof delta !== "object") return;
    const prevStale = this._isStale;
    this._isStale = Boolean(delta.freshness?.is_stale);
    if (prevStale !== this._isStale) {
      this._dirtyCanvas = true;
    }

    const frozen = delta.latest_frozen_col;
    if (
      frozen &&
      Array.isArray(frozen.values_musd) &&
      Number.isFinite(frozen.col_time_sec) &&
      (this._colTimes.length === 0 || frozen.col_time_sec > this._colTimes[this._colTimes.length - 1])
    ) {
      this._colTimes.push(Number(frozen.col_time_sec));
      this._gexCols.push(frozen.values_musd);
      if (this._colTimes.length > 420) {
        this._colTimes.shift();
        this._gexCols.shift();
      }
      this._lastFrozenSeq = frozen.col_seq || this._lastFrozenSeq + 1;
      this._recomputeScale();
      this._dirtyCanvas = true;
    }

    if (delta.live_col && Array.isArray(delta.live_col.values_musd)) {
      this._liveCol = delta.live_col;
      if (this._gexCols.length === 0) this._recomputeScale();
      this._dirtyCanvas = true;
    }

    if (this._requestUpdate) this._requestUpdate();
  }

  _recomputeScale() {
    const samples = [];
    const cols = this._liveCol ? [...this._gexCols, this._liveCol.values_musd] : this._gexCols;
    const step = Math.max(1, Math.floor(cols.length / 24));
    for (let c = 0; c < cols.length; c += step) {
      const arr = cols[c];
      if (!Array.isArray(arr)) continue;
      for (let r = 0; r < arr.length; r += 2) {
        const v = Math.abs(Number(arr[r]));
        if (Number.isFinite(v) && v > 0.05) samples.push(v);
      }
    }
    if (samples.length < 5) {
      this._scaleMusd = 20.0;
      return;
    }
    samples.sort((a, b) => a - b);
    const p88 = samples[Math.min(samples.length - 1, Math.floor(samples.length * 0.88))];
    this._scaleMusd = Math.max(2.0, p88);
  }

  _ensureOffscreenRendered() {
    const nRows = this._yGrid.length;
    const cols = this._liveCol ? [...this._gexCols, this._liveCol.values_musd] : this._gexCols;
    const nCols = cols.length;
    if (nRows < 2 || nCols === 0) return null;

    if (!this._offCanvas && typeof document !== "undefined") {
      this._offCanvas = document.createElement("canvas");
    }
    if (!this._offCanvas) return null;

    if (!this._dirtyCanvas && this._offCanvas.width === nCols && this._offCanvas.height === nRows) {
      return this._offCanvas;
    }

    this._offCanvas.width = nCols;
    this._offCanvas.height = nRows;
    const octx = this._offCanvas.getContext("2d");
    const img = octx.createImageData(nCols, nRows);
    const buf = img.data;

    // Row 0 of ImageData is highest price (yGrid[nRows - 1])
    for (let c = 0; c < nCols; c++) {
      const colVals = cols[c] || [];
      for (let r = 0; r < nRows; r++) {
        const gridIdx = nRows - 1 - r;
        const val = Number(colVals[gridIdx] ?? 0);
        const [cr, cg, cb, ca] = mapGexColor(val, this._scaleMusd, this._isStale, this._theme);
        const offset = (r * nCols + c) * 4;
        buf[offset] = cr;
        buf[offset + 1] = cg;
        buf[offset + 2] = cb;
        buf[offset + 3] = ca;
      }
    }
    octx.putImageData(img, 0, 0);
    this._dirtyCanvas = false;
    return this._offCanvas;
  }
}
