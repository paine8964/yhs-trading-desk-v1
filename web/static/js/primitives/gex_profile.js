/**
 * Lightweight-Charts v5 ISeriesPrimitive Canvas2D layer for:
 *  - gex_walls (diamond-dotted CW / PW)
 *  - gex_king_flip (glowing golden KING/CW·MAG halo + amber FLIP)
 *  - right_bars (Dealer GEX | Standard OI | 净Delta horizontal histogram)
 *  - candle_countdown (skew-free live bar countdown pill)
 */

function fmtStrike(val) {
  if (!Number.isFinite(val)) return "--";
  return Math.abs(val - Math.round(val)) < 1e-4 ? String(Math.round(val)) : val.toFixed(1);
}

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

function drawDiamondDottedLine(ctx, y, width, color, dashPattern = [5, 5], stepPx = 46) {
  ctx.save();
  ctx.strokeStyle = color;
  ctx.lineWidth = 1.4;
  ctx.setLineDash(dashPattern);
  ctx.beginPath();
  ctx.moveTo(0, y);
  ctx.lineTo(width, y);
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.fillStyle = color;
  const r = 3;
  for (let x = 28; x < width - 24; x += stepPx) {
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

      const labelRightEdge = showRightBars ? Math.max(120, w - 144) : w - 10;

      // 1) GEX Walls (CW / PW diamond-dotted lines)
      if (showWalls && gexWalls) {
        const cw = Number(gexWalls.call_wall);
        const pw = Number(gexWalls.put_wall);
        const repaired = Boolean(gexWalls.walls_repaired);
        const king = Number(gexWalls.king_strike);
        const kingCoversCw =
          showKingFlip && Number.isFinite(king) && Number.isFinite(cw) && Math.abs(king - cw) < 1e-4;

        if (Number.isFinite(cw) && cw > 0 && !kingCoversCw) {
          const y = series.priceToCoordinate(cw);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            drawDiamondDottedLine(ctx, y, w, "rgba(34, 211, 238, 0.85)", [6, 5], 50);
            const tag = repaired ? `CW ${fmtStrike(cw)}*` : `CW ${fmtStrike(cw)}`;
            drawLabelPill(
              ctx,
              tag,
              labelRightEdge,
              y,
              true,
              "rgba(11, 14, 20, 0.9)",
              "rgba(34, 211, 238, 0.7)",
              "#67e8f9"
            );
          }
        }

        if (Number.isFinite(pw) && pw > 0) {
          const y = series.priceToCoordinate(pw);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            drawDiamondDottedLine(ctx, y, w, "rgba(192, 132, 252, 0.88)", [5, 5], 46);
            const tag = repaired ? `PW ${fmtStrike(pw)}*` : `PW ${fmtStrike(pw)}`;
            drawLabelPill(
              ctx,
              tag,
              labelRightEdge,
              y,
              true,
              "rgba(11, 14, 20, 0.9)",
              "rgba(192, 132, 252, 0.72)",
              "#e9d5ff"
            );
          }
        }
      }

      // 2) King (Golden Magnet Halo) & Gamma Flip (Amber solid line)
      if (showKingFlip && gexWalls) {
        const king = Number(gexWalls.king_strike);
        const cw = Number(gexWalls.call_wall);
        const flip = Number(gexWalls.gamma_flip);

        if (Number.isFinite(flip) && flip > 0) {
          const y = series.priceToCoordinate(flip);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            ctx.save();
            ctx.strokeStyle = "#f59e0b";
            ctx.lineWidth = 1.8;
            ctx.beginPath();
            ctx.moveTo(0, y);
            ctx.lineTo(w, y);
            ctx.stroke();
            ctx.restore();

            drawLabelPill(
              ctx,
              `FLIP ${fmtStrike(flip)}`,
              labelRightEdge,
              y,
              true,
              "rgba(24, 16, 6, 0.92)",
              "rgba(245, 158, 11, 0.85)",
              "#fcd34d"
            );
          }
        }

        if (Number.isFinite(king) && king > 0) {
          const y = series.priceToCoordinate(king);
          if (y !== null && Number.isFinite(y) && y >= -12 && y <= h + 12) {
            const isCwMag = Number.isFinite(cw) && Math.abs(king - cw) < 1e-4;
            ctx.save();
            ctx.strokeStyle = "rgba(251, 191, 36, 0.25)";
            ctx.lineWidth = 6;
            ctx.beginPath();
            ctx.moveTo(0, y);
            ctx.lineTo(w, y);
            ctx.stroke();

            ctx.shadowColor = "rgba(251, 191, 36, 0.9)";
            ctx.shadowBlur = 10;
            ctx.strokeStyle = "#fbbf24";
            ctx.lineWidth = 2;
            ctx.beginPath();
            ctx.moveTo(0, y);
            ctx.lineTo(w, y);
            ctx.stroke();
            ctx.restore();

            const tag = isCwMag ? `CW·MAG ${fmtStrike(king)}` : `KING ${fmtStrike(king)}`;
            drawLabelPill(
              ctx,
              tag,
              labelRightEdge,
              y,
              true,
              "rgba(32, 22, 4, 0.94)",
              "#fbbf24",
              "#fef08a"
            );
          }
        }
      }

      // 3) Right-axis Horizontal Profile Bars (Dealer GEX / Standard OI / 净Delta)
      if (showRightBars && rightProfile) {
        this._drawRightBars(ctx, series, w, h, rightProfile, rightBarMode, deltaWinMin);
      }

      // 4) Candle Countdown Pill
      if (showCountdown && countdownText) {
        const spotNum = Number(spot);
        let y = Number.isFinite(spotNum) && spotNum > 0 ? series.priceToCoordinate(spotNum) : null;
        if (y === null || !Number.isFinite(y)) {
          y = h - 22;
        } else {
          y = Math.min(h - 18, Math.max(20, y + 18));
        }
        const anchorX = showRightBars ? Math.max(120, w - 144) : w - 10;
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
          anchorX,
          y,
          true,
          "rgba(11, 14, 20, 0.92)",
          borderColor,
          textColor
        );
      }
    });
  }

  _drawRightBars(ctx, series, w, h, rightProfile, rightBarMode, deltaWinMin) {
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
        const strike = Number(kStr);
        const val = Number(rawVal);
        if (!Number.isFinite(strike) || strike <= 0 || !Number.isFinite(val) || val === 0) continue;
        entries.push({ strike, val });
      }
    }

    // Mode watermark badge at top-right
    drawLabelPill(
      ctx,
      modeTitle,
      w - 6,
      14,
      true,
      "rgba(16, 21, 31, 0.9)",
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
      if (y === null || !Number.isFinite(y) || y < 24 || y > h - 10) continue;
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
    const maxBarWidth = Math.min(128, Math.max(54, w * 0.14));

    ctx.save();
    // Subtle vertical baseline
    ctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(rightAxisX, 26);
    ctx.lineTo(rightAxisX, h - 6);
    ctx.stroke();

    const posFill =
      rightBarMode === "delta_thrust" ? "rgba(34, 211, 238, 0.44)" : "rgba(16, 185, 129, 0.44)";
    const posStroke = rightBarMode === "delta_thrust" ? "#22d3ee" : "#10b981";
    const negFill =
      rightBarMode === "delta_thrust" ? "rgba(168, 85, 247, 0.46)" : "rgba(244, 63, 94, 0.44)";
    const negStroke = rightBarMode === "delta_thrust" ? "#a855f7" : "#f43f5e";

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
      if (placedYs.some((py) => Math.abs(py - item.y) < 13)) continue;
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
