/**
 * Lightweight-Charts v5 ISeriesPrimitive Canvas2D overlay for Dark Pool Levels:
 *  - Renders SPY-mapped (on SPX) or native equity volume-price cluster lines
 *  - Label badge: "DP 7318.2 · 1.19M"
 */

import { hexRgba } from "../theme_studio.js";

function formatVolumeShort(vol) {
  if (!Number.isFinite(vol)) return "--";
  const abs = Math.abs(vol);
  if (abs >= 1e6) return `${(abs / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `${(abs / 1e3).toFixed(0)}K`;
  return String(Math.round(abs));
}

function drawRoundedRect(ctx, x, y, w, h, r) {
  const rad = Math.min(r, w * 0.5, h * 0.5);
  ctx.beginPath();
  ctx.moveTo(x + rad, y);
  ctx.lineTo(x + w - rad, y);
  ctx.quadraticCurveTo(x + w, y, x + w, y + rad);
  ctx.lineTo(x + w, y + h - rad);
  ctx.quadraticCurveTo(x + w, y + h, x + w - rad, y + h);
  ctx.lineTo(x + rad, y + h);
  ctx.quadraticCurveTo(x, y + h, x, y + h - rad);
  ctx.lineTo(x, y + rad);
  ctx.quadraticCurveTo(x, y, x + rad, y);
  ctx.closePath();
}

class DarkPoolLevelsRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const series = this._p._series;
    const { visible, levels, ticker } = this._p._state;
    if (!series || !visible || !Array.isArray(levels) || levels.length === 0) {
      return;
    }

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      let maxOff = 0;
      for (const lvl of levels) {
        const v = Number(lvl?.off_volume);
        if (Number.isFinite(v) && v > maxOff) maxOff = v;
      }
      if (maxOff <= 0) maxOff = 1;

      const labelYs = [];
      ctx.save();
      ctx.font = "600 10px 'JetBrains Mono', 'SF Mono', Menlo, monospace";

      for (const lvl of levels) {
        const rawPx = lvl?.mapped_price_usd ?? lvl?.price_usd;
        const px =
          rawPx !== null && rawPx !== undefined && typeof rawPx !== "boolean" && rawPx !== ""
            ? Number(rawPx)
            : NaN;
        const rawVol = lvl?.off_volume;
        const offVol =
          rawVol !== null && rawVol !== undefined && typeof rawVol !== "boolean" && rawVol !== ""
            ? Number(rawVol)
            : NaN;
        if (!Number.isFinite(px) || px <= 0) continue;

        const y = series.priceToCoordinate(px);
        if (y === null || !Number.isFinite(y) || y < 8 || y > h - 8) continue;

        const isExt = Boolean(lvl.is_extended);
        const weight = Number.isFinite(offVol) ? Math.max(0.15, Math.min(1, offVol / maxOff)) : 0.4;

        const dpHex = this._p._theme?.darkpool || "#60a5fa";
        ctx.save();
        ctx.strokeStyle = isExt
          ? "rgba(148, 163, 184, 0.34)"
          : hexRgba(dpHex, 0.35 + weight * 0.48);
        ctx.lineWidth = isExt ? 1 : 1.1 + weight * 1.1;
        ctx.setLineDash(isExt ? [2, 5] : [6, 4]);
        ctx.beginPath();
        ctx.moveTo(0, y);
        ctx.lineTo(w, y);
        ctx.stroke();
        ctx.restore();

        // Avoid placing label pills inside the top-left HUD box or overlapping sibling DP pills
        if (y < 64) continue;
        if (labelYs.some((py) => Math.abs(py - y) < 17)) continue;
        labelYs.push(y);

        const pxStr = px >= 1000 ? px.toFixed(1) : px.toFixed(2);
        const srcSuffix =
          lvl.source_ticker && ticker && lvl.source_ticker !== ticker
            ? ` (${lvl.source_ticker})`
            : "";
        const label = `DP ${pxStr} · ${formatVolumeShort(offVol)}${srcSuffix}`;
        const tw = ctx.measureText(label).width;
        const padX = 5;
        const boxW = tw + padX * 2;
        const boxH = 15;
        const boxX = 10;
        const boxY = Math.round(y - boxH / 2);

        ctx.fillStyle = isExt ? "rgba(15, 23, 42, 0.72)" : "rgba(12, 20, 36, 0.88)";
        ctx.strokeStyle = isExt ? "rgba(100, 116, 139, 0.45)" : hexRgba(dpHex, 0.65);
        ctx.lineWidth = 1;
        drawRoundedRect(ctx, boxX, boxY, boxW, boxH, 3);
        ctx.fill();
        ctx.stroke();

        ctx.fillStyle = isExt ? "#94a3b8" : dpHex;
        ctx.textBaseline = "middle";
        ctx.textAlign = "left";
        ctx.fillText(label, boxX + padX, boxY + boxH / 2 + 0.5);
      }
      ctx.restore();
    });
  }
}

class DarkPoolLevelsPaneView {
  constructor(primitive) {
    this._renderer = new DarkPoolLevelsRenderer(primitive);
  }
  zOrder() {
    return "bottom";
  }
  renderer() {
    return this._renderer;
  }
}

export class DarkPoolLevelsPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new DarkPoolLevelsPaneView(this);
    this._state = {
      visible: true,
      ticker: "SPX",
      sourceTicker: "SPY",
      levels: [],
    };
    this._theme = null;
  }

  setTheme(theme) {
    this._theme = theme || null;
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

  setState(patch) {
    this._state = { ...this._state, ...patch };
    if (this._requestUpdate) {
      this._requestUpdate();
    }
  }
}
