/**
 * Layer 1: GammaSurfacePrimitive — Continuous 2D Gamma Surface Heatmap (ISeriesPrimitive, zOrder="bottom")
 *  - Electric Blue (+ Long Gamma) / Lava Gold (- Short Gamma) hyperbolic-tanh palette
 *  - Automatic cool-gray desaturation when upstream source_at exceeds 2x poll interval (is_stale)
 *  - Incremental 1px-per-column offscreen canvas buffer + bilinear viewport stretch for 60 FPS pan/zoom
 */

function clamp01(x) {
  return x < 0 ? 0 : x > 1 ? 1 : x;
}

/**
 * Resolve any 1m Unix timestamp onto the active chart's X pixel coordinate, even when
 * the candlestick series is aggregated at 2m/3m/5m/15m/30m/60m (where timeToCoordinate returns null).
 */
export function resolveTimeCoordinate(timeScale, barTimes, tfMin, targetSec) {
  const direct = timeScale.timeToCoordinate(targetSec);
  if (direct !== null && Number.isFinite(direct)) return direct;
  if (!Array.isArray(barTimes) || barTimes.length === 0) return null;

  const stepSec = Math.max(60, Number(tfMin || 1) * 60);
  const n = barTimes.length;
  let logicalIdx;
  if (targetSec <= barTimes[0]) {
    logicalIdx = (targetSec - barTimes[0]) / stepSec;
  } else if (targetSec >= barTimes[n - 1]) {
    logicalIdx = n - 1 + (targetSec - barTimes[n - 1]) / stepSec;
  } else {
    let lo = 0;
    let hi = n - 1;
    while (lo + 1 < hi) {
      const mid = (lo + hi) >> 1;
      if (barTimes[mid] <= targetSec) lo = mid;
      else hi = mid;
    }
    const span = Math.max(1, barTimes[hi] - barTimes[lo]);
    logicalIdx = lo + (targetSec - barTimes[lo]) / span;
  }
  const cx = timeScale.logicalToCoordinate(logicalIdx);
  return cx !== null && Number.isFinite(cx) ? cx : null;
}

function mapGexColor(valMusd, scaleMusd, isStale) {
  if (!Number.isFinite(valMusd) || Math.abs(valMusd) < 0.02) {
    return [0, 0, 0, 0];
  }
  const norm = Math.tanh(Math.abs(valMusd) / Math.max(1.0, scaleMusd));
  const intensity = Math.pow(clamp01(norm), 0.78);
  if (intensity < 0.04) return [0, 0, 0, 0];

  if (isStale) {
    const lum = valMusd >= 0 ? 130 : 102;
    return [lum, lum + 8, lum + 16, Math.round(intensity * 135)];
  }

  if (valMusd > 0) {
    // Electric Blue / Deep Cyan-Teal (matching Figure 1 positive bands)
    const r = Math.round(6 + intensity * 26);
    const g = Math.round(78 + intensity * 124);
    const b = Math.round(115 + intensity * 135);
    const a = Math.round(32 + intensity * 168);
    return [r, g, b, a];
  }
  // Lava Gold / Warm Amber (matching Figure 1 negative bands)
  const r = Math.round(138 + intensity * 112);
  const g = Math.round(82 + intensity * 86);
  const b = Math.round(12 + intensity * 22);
  const a = Math.round(32 + intensity * 168);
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
      const yTop = series.priceToCoordinate(p._yGrid[p._yGrid.length - 1]);
      const yBot = series.priceToCoordinate(p._yGrid[0]);
      if (yTop === null || yBot === null || !Number.isFinite(yTop) || !Number.isFinite(yBot)) {
        return;
      }

      const drawY = Math.min(yTop, yBot);
      const drawH = Math.max(2, Math.abs(yBot - yTop));

      ctx.save();
      ctx.imageSmoothingEnabled = true;
      ctx.imageSmoothingQuality = "high";

      // Draw contiguous runs of 1m columns via offscreen canvas slices aligned across ALL timeframes (1m..60m)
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
          colHalfW = Math.max(1.5, Math.min(24, (xs[i] - xs[i - 1]) * 0.52));
          break;
        }
      }

      const off = p._ensureOffscreenRendered();
      if (!off) {
        ctx.restore();
        return;
      }

      const nRows = p._yGrid.length;
      for (let i = 0; i < n; i++) {
        const xMid = xs[i];
        if (xMid === null) continue;
        const left = i > 0 && xs[i - 1] !== null ? 0.5 * (xs[i - 1] + xMid) : xMid - colHalfW;
        const right = i + 1 < n && xs[i + 1] !== null ? 0.5 * (xMid + xs[i + 1]) : xMid + colHalfW;
        if (right < 0 || left > w) continue;
        const sliceW = Math.max(1, right - left);
        ctx.drawImage(off, i, 0, 1, nRows, left, drawY, sliceW + 0.4, drawH);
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
        ctx.fillText("⚠ 底仓数据延迟 · 热图已置灰", bx + 8, by + 13);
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
        const [cr, cg, cb, ca] = mapGexColor(val, this._scaleMusd, this._isStale);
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
