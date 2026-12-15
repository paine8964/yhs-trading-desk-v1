/**
 * Layer 3: CexOverlayPrimitive — Tail Charm (-CEX_dt) Directional Hedging Pressure Bars
 *  - Default Intraday Off (toggled on demand for tail close monitoring)
 *  - Mandatory static-IV disclaimer badge: "[CEX 估算值 · 静态IV]"
 */

import { hexRgba } from "../theme_studio.js";

function fmtShortUsd(v) {
  if (!Number.isFinite(v)) return "--";
  const sign = v >= 0 ? "+" : "-";
  const abs = Math.abs(v);
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(0)}K`;
  return `${sign}$${Math.round(abs)}`;
}

class CexOverlayRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const p = this._p;
    const series = p._series;
    const slice = p._slice;
    if (!p._state.visible || !series || !slice || !Array.isArray(slice.strikes) || slice.strikes.length === 0) {
      return;
    }

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      const rows = slice.strikes;
      let maxAbs = 1;
      for (const r of rows) {
        const m = Math.abs(Number(r.dealer_hedge_usd));
        if (Number.isFinite(m) && m > maxAbs) maxAbs = m;
      }

      const maxBarW = 64;
      const rightReserve = p._state.rightBarsEnabled ? 148 : 16;
      const anchorX = Math.max(maxBarW + 16, w - rightReserve - maxBarW - 8);

      ctx.save();
      // Mandatory disclaimer header badge
      const horizon = Number(slice.effective_horizon_min ?? slice.horizon_min ?? 30).toFixed(0);
      const totalTxt = fmtShortUsd(Number(slice.total_dealer_hedge_usd));
      const badgeText = `[-CEX ${horizon}m ${totalTxt} · 估算值 · 静态IV]`;
      ctx.font = "600 10px 'JetBrains Mono', monospace";
      const bw = ctx.measureText(badgeText).width + 12;
      const bx = Math.max(8, Math.min(w - bw - 8, anchorX - bw / 2));
      const by = 8;

      ctx.fillStyle = "rgba(15, 23, 42, 0.9)";
      ctx.strokeStyle = "rgba(168, 85, 247, 0.75)";
      ctx.lineWidth = 1;
      ctx.fillRect(bx, by, bw, 18);
      ctx.strokeRect(bx, by, bw, 18);
      ctx.fillStyle = "#e9d5ff";
      ctx.fillText(badgeText, bx + 6, by + 12);

      // Center axis line
      ctx.strokeStyle = "rgba(148, 163, 184, 0.35)";
      ctx.beginPath();
      ctx.moveTo(anchorX, 30);
      ctx.lineTo(anchorX, h - 10);
      ctx.stroke();

      for (const r of rows) {
        const k = Number(r.strike_usd);
        const val = Number(r.dealer_hedge_usd);
        if (!Number.isFinite(k) || !Number.isFinite(val) || val === 0) continue;
        const y = series.priceToCoordinate(k);
        if (y === null || !Number.isFinite(y) || y < 30 || y > h - 10) continue;

        const frac = Math.min(1, Math.abs(val) / maxAbs);
        const barLen = Math.max(2, frac * maxBarW);
        const isBuy = val > 0;

        const buyCol = hexRgba(p._theme?.cex_buy || "#10b981", 0.78);
        const sellCol = hexRgba(p._theme?.cex_sell || "#f43f5e", 0.78);
        ctx.fillStyle = isBuy ? buyCol : sellCol;
        if (isBuy) {
          ctx.fillRect(anchorX, y - 2.2, barLen, 4.4);
          // Arrowhead pointing right (passive buy pressure)
          ctx.beginPath();
          ctx.moveTo(anchorX + barLen + 4, y);
          ctx.lineTo(anchorX + barLen, y - 3.5);
          ctx.lineTo(anchorX + barLen, y + 3.5);
          ctx.closePath();
          ctx.fill();
        } else {
          ctx.fillRect(anchorX - barLen, y - 2.2, barLen, 4.4);
          // Arrowhead pointing left (passive sell pressure)
          ctx.beginPath();
          ctx.moveTo(anchorX - barLen - 4, y);
          ctx.lineTo(anchorX - barLen, y - 3.5);
          ctx.lineTo(anchorX - barLen, y + 3.5);
          ctx.closePath();
          ctx.fill();
        }
      }

      ctx.restore();
    });
  }
}

class CexOverlayPaneView {
  constructor(primitive) {
    this._renderer = new CexOverlayRenderer(primitive);
  }
  zOrder() {
    return "normal";
  }
  renderer() {
    return this._renderer;
  }
}

export class CexOverlayPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new CexOverlayPaneView(this);
    this._state = { visible: false, rightBarsEnabled: true };
    this._slice = null;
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
    if (this._requestUpdate) this._requestUpdate();
  }

  applyDelta(delta) {
    this._slice = delta?.cex_slice || null;
    if (this._requestUpdate) this._requestUpdate();
  }
}
