/**
 * Layer 2: VannaFlipLinePrimitive — Dynamic Scenario-Profile Vanna Flip Trajectory (ISeriesPrimitive)
 *  - High-contrast neon-green trajectory with dark halo for crisp readability over Gamma Surface
 *  - Explicit business disclaimer: "Vanna Flip · 净VEX变号参考线"
 *  - Renders debounced IV-gated crossing markers (REGULAR_CROSS vs BRITTLE_BREAK)
 */

import { resolveTimeCoordinate } from "./gamma_surface.js";
import { hexRgba } from "../theme_studio.js";

class VannaFlipRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const p = this._p;
    const chart = p._chart;
    const series = p._series;
    if (!p._state.visible || !chart || !series) return;

    const pts = p._points;
    const latestPx = p._latestPx;
    if (pts.length === 0 && !Number.isFinite(latestPx)) return;

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      const ts = chart.timeScale();
      const barTimes = p._state.barTimes || [];
      const tfMin = p._state.tfMin || 1;
      ctx.save();

      // 1. Draw historical + live Vanna Flip trajectory across ALL timeframes (1m..60m)
      const coords = [];
      for (const pt of pts) {
        const x = resolveTimeCoordinate(ts, barTimes, tfMin, pt.time);
        const y = series.priceToCoordinate(pt.value);
        if (x !== null && y !== null && Number.isFinite(x) && Number.isFinite(y)) {
          coords.push({ x, y });
        }
      }

      if (coords.length >= 2) {
        ctx.lineJoin = "round";
        ctx.lineCap = "round";
        // Outer dark halo
        ctx.beginPath();
        ctx.moveTo(coords[0].x, coords[0].y);
        for (let i = 1; i < coords.length; i++) ctx.lineTo(coords[i].x, coords[i].y);
        ctx.strokeStyle = "rgba(11, 14, 20, 0.88)";
        ctx.lineWidth = 4.2;
        ctx.stroke();

        const vfColor = p._theme?.vanna_flip || "#4ade80";
        // Inner core
        ctx.beginPath();
        ctx.moveTo(coords[0].x, coords[0].y);
        for (let i = 1; i < coords.length; i++) ctx.lineTo(coords[i].x, coords[i].y);
        ctx.strokeStyle = vfColor;
        ctx.lineWidth = 2.2;
        ctx.stroke();
      }

      // 2. Right projection dashed line + mandatory business label
      const anchorPx = Number.isFinite(latestPx)
        ? latestPx
        : pts.length > 0
          ? pts[pts.length - 1].value
          : null;

      if (Number.isFinite(anchorPx)) {
        const yCur = series.priceToCoordinate(anchorPx);
        const vfColor = p._theme?.vanna_flip || "#4ade80";
        if (yCur !== null && Number.isFinite(yCur) && yCur >= 8 && yCur <= h - 8) {
          const startX = coords.length > 0 ? coords[coords.length - 1].x : 0;
          ctx.save();
          ctx.setLineDash([5, 4]);
          ctx.strokeStyle = hexRgba(vfColor, 0.75);
          ctx.lineWidth = 1.4;
          ctx.beginPath();
          ctx.moveTo(Math.max(0, startX), yCur);
          ctx.lineTo(w - 6, yCur);
          ctx.stroke();
          ctx.restore();

          const label = `Vanna Flip ${anchorPx.toFixed(1)} · 净VEX变号参考线`;
          ctx.font = "600 10px 'JetBrains Mono', 'SF Mono', monospace";
          const tw = ctx.measureText(label).width + 12;
          const lx = Math.max(10, w - tw - 10);
          const ly = Math.max(6, Math.min(h - 22, yCur - 18));

          ctx.fillStyle = "rgba(11, 16, 24, 0.9)";
          ctx.strokeStyle = hexRgba(vfColor, 0.85);
          ctx.lineWidth = 1;
          ctx.fillRect(lx, ly, tw, 17);
          ctx.strokeRect(lx, ly, tw, 17);
          ctx.fillStyle = vfColor;
          ctx.fillText(label, lx + 6, ly + 12);
        } else if (yCur !== null && Number.isFinite(yCur)) {
          const isAbove = yCur < 8;
          const arrow = isAbove ? "↑" : "↓";
          const posHint = isAbove ? "视野上方" : "视野下方";
          const label = `${arrow} Vanna Flip ${anchorPx.toFixed(1)} (${posHint})`;
          ctx.font = "600 10px 'JetBrains Mono', 'SF Mono', monospace";
          const tw = ctx.measureText(label).width + 12;
          const lx = Math.max(10, w - tw - 10);
          const ly = isAbove ? 8 : Math.max(8, h - 25);

          ctx.fillStyle = "rgba(11, 16, 24, 0.86)";
          ctx.strokeStyle = hexRgba(vfColor, 0.65);
          ctx.lineWidth = 1;
          ctx.fillRect(lx, ly, tw, 17);
          ctx.strokeRect(lx, ly, tw, 17);
          ctx.fillStyle = vfColor;
          ctx.fillText(label, lx + 6, ly + 12);
        }
      }

      // 3. Debounced IV-gated crossing markers
      for (const al of p._alerts) {
        if (!al || !al.ts_utc || !Number.isFinite(al.flip_px)) continue;
        const sec = Math.floor(new Date(al.ts_utc).getTime() / 1000 / 60) * 60;
        const ax = resolveTimeCoordinate(ts, barTimes, tfMin, sec);
        const ay = series.priceToCoordinate(Number(al.flip_px));
        if (ax === null || ay === null || !Number.isFinite(ax) || !Number.isFinite(ay)) continue;

        const isBrittle = al.level === "BRITTLE_BREAK";
        ctx.save();
        ctx.beginPath();
        ctx.moveTo(ax, ay - 7);
        ctx.lineTo(ax + 7, ay);
        ctx.lineTo(ax, ay + 7);
        ctx.lineTo(ax - 7, ay);
        ctx.closePath();
        ctx.fillStyle = isBrittle ? "#f43f5e" : "#4ade80";
        ctx.strokeStyle = "#ffffff";
        ctx.lineWidth = 1.5;
        ctx.fill();
        ctx.stroke();

        ctx.font = "700 10px 'JetBrains Mono', monospace";
        ctx.fillStyle = isBrittle ? "#fda4af" : "#bbf7d0";
        ctx.fillText(isBrittle ? "⚡脆断共振" : "穿越确认", ax + 9, ay + 3);
        ctx.restore();
      }

      ctx.restore();
    });
  }
}

class VannaFlipPaneView {
  constructor(primitive) {
    this._renderer = new VannaFlipRenderer(primitive);
  }
  zOrder() {
    return "normal";
  }
  renderer() {
    return this._renderer;
  }
}

export class VannaFlipLinePrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new VannaFlipPaneView(this);
    this._state = { visible: false, barTimes: [], tfMin: 1 };
    this._points = [];
    this._latestPx = null;
    this._alerts = [];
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

  clear() {
    this._points = [];
    this._latestPx = null;
    this._alerts = [];
    if (this._requestUpdate) this._requestUpdate();
  }

  setState(patch) {
    this._state = { ...this._state, ...patch };
    if (this._requestUpdate) this._requestUpdate();
  }

  setBaseSeries(seriesArr) {
    if (!Array.isArray(seriesArr)) {
      this._points = [];
    } else {
      this._points = seriesArr
        .map((p) => ({ time: Number(p.time), value: Number(p.value) }))
        .filter((p) => Number.isFinite(p.time) && Number.isFinite(p.value))
        .sort((a, b) => a.time - b.time);
    }
    if (this._requestUpdate) this._requestUpdate();
  }

  applyDelta(delta) {
    if (!delta || typeof delta !== "object") return;
    const vpx = Number(delta.vanna_flip_px);
    this._latestPx = Number.isFinite(vpx) && vpx > 0 ? vpx : null;

    const liveCol = delta.live_col;
    if (liveCol && Number.isFinite(liveCol.col_time_sec) && Number.isFinite(liveCol.vanna_flip_px)) {
      const t = Number(liveCol.col_time_sec);
      const v = Number(liveCol.vanna_flip_px);
      const n = this._points.length;
      if (n === 0 || t > this._points[n - 1].time) {
        this._points.push({ time: t, value: v });
        if (this._points.length > 425) this._points.shift();
      } else if (t === this._points[n - 1].time) {
        this._points[n - 1].value = v;
      }
    }
    this._alerts = Array.isArray(delta.recent_alerts) ? delta.recent_alerts : [];
    if (this._requestUpdate) this._requestUpdate();
  }
}
