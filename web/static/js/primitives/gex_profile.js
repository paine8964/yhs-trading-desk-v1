/**
 * Lightweight-Charts v5 ISeriesPrimitive Canvas2D layer for:
 *  - gex_walls (diamond-dotted CW / PW)
 *  - gex_king_flip (glowing golden KING/CW·MAG halo + amber FLIP)
 *  - right_bars (Dealer GEX | Standard OI | 净Delta horizontal histogram)
 *  - candle_countdown (skew-free live bar countdown pill)
 */

function toFiniteNum(val) {
  if (val === null || val === undefined || typeof val === "boolean" || val === "") return null;
  const n = Number(val);
  return Number.isFinite(n) ? n : null;
}

function toFinitePos(val) {
  const n = toFiniteNum(val);
  return n !== null && n > 0 ? n : null;
}

function fmtStrike(val) {
  if (!Number.isFinite(val)) return "--";
  return Math.abs(val - Math.round(val)) < 1e-4 ? String(Math.round(val)) : val.toFixed(1);
}

function resolvePillY(targetY, placedYs, minY, maxY, minGap = 18) {
  const offsets = [0, 18, -18, 36, -36, 54, -54, 72, -72];
  for (const off of offsets) {
    const cand = Math.round(targetY + off);
    if (cand < minY || cand > maxY) continue;
    if (!placedYs.some((py) => Math.abs(py - cand) < minGap)) {
      placedYs.push(cand);
      return cand;
    }
  }
  const fallback = Math.max(minY, Math.min(maxY, Math.round(targetY)));
  placedYs.push(fallback);
  return fallback;
}

import { hexRgba } from "../theme_studio.js";

export function formatCompactUsdShort(val, signed = true) {
  if (!Number.isFinite(val)) return "--";
  const sign = val < 0 ? "-" : signed && val > 0 ? "+" : "";
  const abs = Math.abs(val);
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(0)}K`;
  return `${sign}$${abs.toFixed(0)}`;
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

function drawLabelPill(ctx, text, anchorX, y, alignRight, bg, border, textColor) {
  ctx.save();
  ctx.font = "700 10px 'JetBrains Mono', 'SF Mono', Menlo, monospace";
  const padX = 6;
  const h = 16;
  const tw = ctx.measureText(text).width;
  const w = tw + padX * 2;
  const x = alignRight ? anchorX - w : anchorX;
  const top = Math.round(y - h / 2);

  ctx.fillStyle = bg;
  ctx.strokeStyle = border;
  ctx.lineWidth = 1;
  drawRoundedRect(ctx, x, top, w, h, 3);
  ctx.fill();
  ctx.stroke();

  ctx.fillStyle = textColor;
  ctx.textBaseline = "middle";
  ctx.textAlign = "left";
  ctx.fillText(text, x + padX, top + h / 2 + 0.5);
  ctx.restore();
}

function drawDiamondDottedLine(ctx, y, x0, x1, color, lineWidth = 1.4, dashPattern = [5, 5], stepPx = 46) {
  if (x1 <= x0) return;
  ctx.save();
  ctx.strokeStyle = color;
  ctx.lineWidth = lineWidth;
  ctx.setLineDash(dashPattern);
  ctx.beginPath();
  ctx.moveTo(x0, y);
  ctx.lineTo(x1, y);
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.fillStyle = color;
  const r = Math.max(2.5, Math.min(4.5, lineWidth + 1.5));
  for (let x = x0 + 28; x < x1 - 24; x += stepPx) {
    ctx.beginPath();
    ctx.moveTo(x, y - r);
    ctx.lineTo(x + r, y);
    ctx.lineTo(x, y + r);
    ctx.lineTo(x - r, y);
    ctx.closePath();
    ctx.fill();
  }
  ctx.restore();
}

function drawStyledLevelLine(ctx, y, x0, x1, color, style = "solid", width = 1.8) {
  if (x1 <= x0) return;
  const lw = Math.max(0.8, Math.min(4, Number(width) || 1.8));
  if (style === "diamond") {
    drawDiamondDottedLine(ctx, y, x0, x1, hexRgba(color, 0.86), lw, [5, 5], 46);
    return;
  }
  ctx.save();
  if (style === "halo") {
    ctx.strokeStyle = hexRgba(color, 0.25);
    ctx.lineWidth = lw * 3;
    ctx.beginPath();
    ctx.moveTo(x0, y);
    ctx.lineTo(x1, y);
    ctx.stroke();

    ctx.shadowColor = hexRgba(color, 0.9);
    ctx.shadowBlur = 10;
    ctx.strokeStyle = color;
    ctx.lineWidth = lw;
    ctx.beginPath();
    ctx.moveTo(x0, y);
    ctx.lineTo(x1, y);
    ctx.stroke();
    ctx.restore();
    return;
  }
  ctx.strokeStyle = color;
  ctx.lineWidth = lw;
  if (style === "dashed") ctx.setLineDash([6, 4]);
  else if (style === "dotted") ctx.setLineDash([2, 4]);
  ctx.beginPath();
  ctx.moveTo(x0, y);
  ctx.lineTo(x1, y);
  ctx.stroke();
  ctx.restore();
}

class GexProfileRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const series = this._p._series;
    if (!series) return;

    const {
      gexWalls,
      rightProfile,
      rightBarMode,
      spot,
      deltaWinMin,
      countdownText,
      countdownUrgent,
      countdownPaused,
      showWalls,
      showKingFlip,
      showRightBars,
      showCountdown,
    } = this._p._state;

    if (!showWalls && !showKingFlip && !showRightBars && !showCountdown) {
      return;
    }

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      const maxBarWidth = Math.min(104, Math.max(48, w * 0.11));
      const labelRightEdge = showRightBars ? Math.max(115, w - maxBarWidth - 72) : w - 10;
      const placedPillYs = [];
      const minPillY = 34;
      const maxPillY = Math.max(minPillY, h - 14);

      const drawLevelPillWithGuide = (tag, yLine, bg, border, fg) => {
        const pillY = resolvePillY(yLine, placedPillYs, minPillY, maxPillY, 18);
        if (Math.abs(pillY - yLine) > 2) {
          ctx.save();
          ctx.strokeStyle = border;
          ctx.lineWidth = 1;
          ctx.beginPath();
          ctx.moveTo(labelRightEdge + 2, yLine);
          ctx.lineTo(labelRightEdge + 2, pillY);
          ctx.stroke();
          ctx.restore();
        }
        drawLabelPill(ctx, tag, labelRightEdge, pillY, true, bg, border, fg);
      };

      const cw = toFinitePos(gexWalls?.call_wall);
      const pw = toFinitePos(gexWalls?.put_wall);
      const king = toFinitePos(gexWalls?.king_strike);
      const flip = toFinitePos(gexWalls?.gamma_flip);
      const repaired = Boolean(gexWalls?.walls_repaired);

      const th = this._p._theme || {};
      const resolveLineSpan = (spanMode) => {
        if (spanMode === "label_only") return null;
        if (spanMode === "right") return [Math.max(0, labelRightEdge - 140), w];
        return [0, w];
      };

      // 1) King & Gamma Flip — highest pill priority
      if (showKingFlip && gexWalls) {
        if (king !== null) {
          const y = series.priceToCoordinate(king);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            const isCwMag = cw !== null && Math.abs(king - cw) < 1e-4;
            const kingCol = th.gex_king || "#fbbf24";
            const span = resolveLineSpan(th.gex_king_span || "full");
            if (span) {
              drawStyledLevelLine(
                ctx,
                y,
                span[0],
                span[1],
                kingCol,
                th.gex_king_style || "halo",
                th.gex_king_width ?? 2
              );
            }

            const tag = isCwMag ? `CW·MAG ${fmtStrike(king)}` : `KING ${fmtStrike(king)}`;
            drawLevelPillWithGuide(tag, y, "rgba(24, 18, 6, 0.94)", kingCol, kingCol);
          }
        }

        if (flip !== null) {
          const y = series.priceToCoordinate(flip);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            const flipCol = th.gex_flip || "#f59e0b";
            const span = resolveLineSpan(th.gex_flip_span || "full");
            if (span) {
              drawStyledLevelLine(
                ctx,
                y,
                span[0],
                span[1],
                flipCol,
                th.gex_flip_style || "solid",
                th.gex_flip_width ?? 1.8
              );
            }

            drawLevelPillWithGuide(
              `FLIP ${fmtStrike(flip)}`,
              y,
              "rgba(24, 16, 6, 0.92)",
              hexRgba(flipCol, 0.85),
              flipCol
            );
          }
        }
      }

      // 2) GEX Walls (CW / PW customizable lines)
      if (showWalls && gexWalls) {
        const kingCoversCw =
          showKingFlip && king !== null && cw !== null && Math.abs(king - cw) < 1e-4;

        if (cw !== null && !kingCoversCw) {
          const y = series.priceToCoordinate(cw);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            const cwCol = th.gex_call_wall || "#22d3ee";
            const span = resolveLineSpan(th.gex_call_wall_span || "full");
            if (span) {
              drawStyledLevelLine(
                ctx,
                y,
                span[0],
                span[1],
                cwCol,
                th.gex_call_wall_style || "diamond",
                th.gex_call_wall_width ?? 1.5
              );
            }
            const tag = repaired ? `CW ${fmtStrike(cw)}*` : `CW ${fmtStrike(cw)}`;
            drawLevelPillWithGuide(
              tag,
              y,
              "rgba(11, 14, 20, 0.9)",
              hexRgba(cwCol, 0.72),
              cwCol
            );
          }
        }

        if (pw !== null) {
          const y = series.priceToCoordinate(pw);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            const pwCol = th.gex_put_wall || "#c084fc";
            const span = resolveLineSpan(th.gex_put_wall_span || "full");
            if (span) {
              drawStyledLevelLine(
                ctx,
                y,
                span[0],
                span[1],
                pwCol,
                th.gex_put_wall_style || "diamond",
                th.gex_put_wall_width ?? 1.5
              );
            }
            const tag = repaired ? `PW ${fmtStrike(pw)}*` : `PW ${fmtStrike(pw)}`;
            drawLevelPillWithGuide(
              tag,
              y,
              "rgba(11, 14, 20, 0.9)",
              hexRgba(pwCol, 0.72),
              pwCol
            );
          }
        }
      }

      // 3) Right-axis Horizontal Profile Bars (Dealer GEX / Standard OI / 净Delta)
      if (showRightBars && rightProfile) {
        this._drawRightBars(ctx, series, w, h, rightProfile, rightBarMode, deltaWinMin, maxBarWidth);
      }

      // 4) Candle Countdown Pill (collision-avoided against level pills)
      if (showCountdown && countdownText) {
        const spotNum = toFinitePos(spot);
        let targetY = spotNum !== null ? series.priceToCoordinate(spotNum) : null;
        if (targetY === null || !Number.isFinite(targetY)) {
          targetY = h - 22;
        } else {
          targetY = Math.min(maxPillY, Math.max(minPillY, targetY + 20));
        }
        const drawY = resolvePillY(targetY, placedPillYs, minPillY, maxPillY, 18);
        const borderColor = countdownPaused
          ? "rgba(148, 163, 184, 0.55)"
          : countdownUrgent
            ? "rgba(245, 158, 11, 0.85)"
            : "rgba(56, 189, 248, 0.55)";
        const textColor = countdownPaused
          ? "#cbd5e1"
          : countdownUrgent
            ? "#fde68a"
            : "#e2e8f0";
        drawLabelPill(
          ctx,
          countdownPaused ? `⏸ ${countdownText}` : `⏱ ${countdownText}`,
          labelRightEdge,
          drawY,
          true,
          "rgba(11, 14, 20, 0.92)",
          borderColor,
          textColor
        );
      }
    });
  }

  _drawRightBars(ctx, series, w, h, rightProfile, rightBarMode, deltaWinMin, maxBarWidthArg) {
    let rawMap = rightProfile.dealer;
    let modeTitle = "Dealer GEX";
    if (rightBarMode === "standard_oi") {
      rawMap = rightProfile.standard_oi;
      modeTitle = "Standard OI";
    } else if (rightBarMode === "delta_thrust") {
      rawMap = rightProfile.delta_thrust;
      modeTitle = deltaWinMin ? `净Delta ${deltaWinMin}m` : "净Delta 全天";
    }

    const divergentSet = new Set(
      (rightProfile.divergent_strikes || [])
        .map((s) => Number(s))
        .filter((s) => Number.isFinite(s))
        .map((s) => Math.round(s * 100))
    );

    const entries = [];
    if (rawMap && typeof rawMap === "object") {
      for (const [kStr, rawVal] of Object.entries(rawMap)) {
        const strike = toFinitePos(kStr);
        const val = toFiniteNum(rawVal);
        if (strike === null || val === null || val === 0) continue;
        entries.push({ strike, val });
      }
    }

    // Mode watermark badge at top-right (well clear of left HUD)
    drawLabelPill(
      ctx,
      modeTitle,
      w - 6,
      14,
      true,
      "rgba(16, 21, 31, 0.92)",
      "rgba(43, 56, 80, 0.85)",
      "#94a3b8"
    );

    if (entries.length === 0) return;

    let maxAbs = 0;
    for (const item of entries) {
      const a = Math.abs(item.val);
      if (a > maxAbs) maxAbs = a;
    }
    if (maxAbs <= 0) return;

    const plotted = [];
    for (const item of entries) {
      const y = series.priceToCoordinate(item.strike);
      if (y === null || !Number.isFinite(y) || y < 28 || y > h - 10) continue;
      plotted.push({ ...item, y });
    }
    if (plotted.length === 0) return;

    plotted.sort((a, b) => a.y - b.y);
    let minGap = 14;
    for (let i = 1; i < plotted.length; i += 1) {
      const g = Math.abs(plotted[i].y - plotted[i - 1].y);
      if (g > 1 && g < minGap) minGap = g;
    }
    const barH = Math.max(3, Math.min(12, Math.floor(minGap * 0.72)));
    const rightAxisX = w - 2;
    const maxBarWidth = maxBarWidthArg ?? Math.min(104, Math.max(48, w * 0.11));

    ctx.save();
    // Subtle vertical baseline
    ctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(rightAxisX, 26);
    ctx.lineTo(rightAxisX, h - 6);
    ctx.stroke();

    const tPos = this._p._theme?.right_bar_pos || "#10b981";
    const tNeg = this._p._theme?.right_bar_neg || "#f43f5e";
    const tCnet = this._p._theme?.c_net || "#22d3ee";
    const tPnet = this._p._theme?.p_net || "#a855f7";
    const posStroke = rightBarMode === "delta_thrust" ? tCnet : tPos;
    const posFill = hexRgba(posStroke, 0.44);
    const negStroke = rightBarMode === "delta_thrust" ? tPnet : tNeg;
    const negFill = hexRgba(negStroke, 0.44);

    for (const item of plotted) {
      const frac = Math.min(1, Math.abs(item.val) / maxAbs);
      const barW = Math.max(2, Math.round(frac * maxBarWidth));
      const top = Math.round(item.y - barH / 2);
      const x = rightAxisX - barW;

      ctx.fillStyle = item.val >= 0 ? posFill : negFill;
      ctx.strokeStyle = item.val >= 0 ? posStroke : negStroke;
      ctx.lineWidth = 1;
      ctx.fillRect(x, top, barW, barH);
      ctx.strokeRect(x, top, barW, barH);
    }

    // Labels for largest bars without vertical collisions
    const byMag = [...plotted].sort((a, b) => Math.abs(b.val) - Math.abs(a.val));
    const placedYs = [];
    ctx.font = "600 9.5px 'JetBrains Mono', 'SF Mono', Menlo, monospace";
    ctx.textBaseline = "middle";
    ctx.textAlign = "right";

    for (const item of byMag) {
      if (placedYs.length >= 10) break;
      const frac = Math.abs(item.val) / maxAbs;
      if (frac < 0.14 && placedYs.length >= 4) continue;
      if (placedYs.some((py) => Math.abs(py - item.y) < 15)) continue;
      if (item.y < 30) continue;
      placedYs.push(item.y);

      const barW = Math.max(2, Math.round(Math.min(1, frac) * maxBarWidth));
      const isDiv = divergentSet.has(Math.round(item.strike * 100));
      const text = `${isDiv ? "⚡" : ""}${formatCompactUsdShort(item.val, true)}`;
      const tx = rightAxisX - barW - 4;
      ctx.fillStyle = isDiv ? "#fbbf24" : item.val >= 0 ? "#a7f3d0" : "#fecdd3";
      ctx.fillText(text, tx, item.y + 0.5);
    }
    ctx.restore();
  }
}

class GexProfilePaneView {
  constructor(primitive) {
    this._renderer = new GexProfileRenderer(primitive);
  }
  zOrder() {
    return "top";
  }
  renderer() {
    return this._renderer;
  }
}

export class GexProfilePrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new GexProfilePaneView(this);
    this._state = {
      gexWalls: null,
      rightProfile: null,
      rightBarMode: "dealer",
      spot: null,
      deltaWinMin: null,
      countdownText: null,
      countdownUrgent: false,
      countdownPaused: false,
      showWalls: true,
      showKingFlip: true,
      showRightBars: true,
      showCountdown: true,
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

  updateAllViews() {
    // Coordinates are computed dynamically against series.priceToCoordinate inside draw().
  }

  paneViews() {
    const s = this._state;
    if (!s.showWalls && !s.showKingFlip && !s.showRightBars && !s.showCountdown) {
      return [];
    }
    return [this._paneView];
  }

  setState(patch) {
    this._state = { ...this._state, ...patch };
    if (this._requestUpdate) {
      this._requestUpdate();
    }
  }
}
