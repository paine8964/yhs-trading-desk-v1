/**
 * Standalone Lightweight-Charts v5 ISeriesPrimitive Canvas2D overlay for ICT-AIO v19.1:
 *  - Unfilled FVG / iFVG / ★09:30 1st Presented FVG & LTF->HTF Fusion + 50% CE
 *  - Progressive LTF->HTF CISD lines
 *  - AMT Compact Balance Box [VAL..VAH] + POC + Judas Trap (诱多▼ / 诱空▲)
 *  - Skyline External Liquidity (BSL/SSL, HOD/LOD, PDH/PDL, 09:30 Open)
 *  - Active Sweep Lines (✕)
 *  - R/EQH·L Lines
 *  - Cross-Market SMT & Quarter SSMT Lines
 *  - ICT Macro Time Windows (ET)
 *  - Right-Margin PO3 Mini-Candles, Confluence Badges (★/◆), Auto RR & Compact HUD
 *
 * Dark-theme optimized and collision-aware with right-axis GEX horizontal bars.
 */

export const ICT_SUBLAYER_STORAGE_KEY = "yhs_ict_sublayers_v1";

export const ICT_SUBLAYER_DEFS = [
  { id: "fvg", label: "FVG / 09:30首缺口", defaultOn: true },
  { id: "cisd", label: "渐进 CISD", defaultOn: true },
  { id: "amt_box", label: "AMT 箱体 / 诱多诱空", defaultOn: true },
  { id: "liquidity", label: "BSL/SSL 流动性", defaultOn: true },
  { id: "sweeps", label: "Sweep 猎杀连线", defaultOn: true },
  { id: "eq_hl", label: "R/EQH·L 平齐池", defaultOn: true },
  { id: "smt", label: "跨市场 SMT / SSMT", defaultOn: true },
  { id: "macros", label: "Macro 时间窗", defaultOn: true },
  { id: "po3_rr", label: "PO3 / Auto RR / 状态卡", defaultOn: false },
];

export function loadIctSubFlags() {
  const defaults = {};
  for (const def of ICT_SUBLAYER_DEFS) {
    defaults[def.id] = def.defaultOn;
  }
  try {
    const raw = window.localStorage.getItem(ICT_SUBLAYER_STORAGE_KEY);
    if (!raw) return defaults;
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return defaults;
    for (const def of ICT_SUBLAYER_DEFS) {
      if (Object.prototype.hasOwnProperty.call(parsed, def.id)) {
        defaults[def.id] = Boolean(parsed[def.id]);
      }
    }
  } catch (_err) {
    // ignore storage errors
  }
  return defaults;
}

export function saveIctSubFlags(flags) {
  try {
    window.localStorage.setItem(ICT_SUBLAYER_STORAGE_KEY, JSON.stringify(flags));
  } catch (_err) {
    // ignore storage errors
  }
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

function fmtPx(px) {
  if (!Number.isFinite(px)) return "--";
  return Math.abs(px) >= 1000 ? px.toFixed(1) : px.toFixed(2);
}

/**
 * Resolve a UTC unix timestamp (seconds) to chart X coordinate.
 * If the timestamp is scrolled off the left or right edge, clamp cleanly
 * using visible range timestamps so extended boxes/lines stay anchored.
 */
function resolveX(timeScale, tSec, width, clampEdge = true) {
  if (!timeScale || !Number.isFinite(tSec)) return null;
  const direct = timeScale.timeToCoordinate(tSec);
  if (direct !== null && Number.isFinite(direct)) {
    return direct;
  }
  if (!clampEdge) return null;
  const vis = timeScale.getVisibleRange();
  if (!vis) return null;
  const fromT = typeof vis.from === "number" ? vis.from : null;
  const toT = typeof vis.to === "number" ? vis.to : null;
  if (fromT !== null && tSec <= fromT) return 0;
  if (toT !== null && tSec >= toT) return width;
  return null;
}

class IctSuiteRenderer {
  constructor(primitive) {
    this._p = primitive;
  }

  draw(target) {
    const chart = this._p._chart;
    const series = this._p._series;
    const { visible, data, subFlags, rightBarsEnabled } = this._p._state;
    if (!chart || !series || !visible || !data) return;

    const timeScale = chart.timeScale();
    const flags = subFlags || {};

    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const w = mediaSize.width;
      const h = mediaSize.height;
      if (w <= 0 || h <= 0) return;

      // Reserve right corridor so labels/PO3 do not collide with GEX horizontal bars
      const rightReserve = rightBarsEnabled ? 124 : 14;
      const rightEdgeX = Math.max(80, w - rightReserve);
      const lastTs = data.meta?.last_bar_ts;
      const lastBarXRaw = Number.isFinite(lastTs) ? resolveX(timeScale, lastTs, w, true) : null;
      const extendX = Math.min(rightEdgeX, lastBarXRaw !== null ? Math.max(lastBarXRaw + 32, rightEdgeX - 58) : rightEdgeX);

      ctx.save();
      ctx.font = "600 10px 'JetBrains Mono', 'SF Mono', Menlo, monospace";

      // 1. Macro Time Windows (background subtle vertical bands)
      if (flags.macros && Array.isArray(data.macros)) {
        for (const mc of data.macros) {
          const x1 = resolveX(timeScale, mc.t1, w, true);
          const x2 = resolveX(timeScale, mc.t2, w, true);
          const yT = series.priceToCoordinate(mc.top);
          const yB = series.priceToCoordinate(mc.bottom);
          if (x1 === null || x2 === null || yT === null || yB === null) continue;
          const bx = Math.min(x1, x2);
          const bw = Math.max(6, Math.abs(x2 - x1));
          const by = Math.min(yT, yB);
          const bh = Math.max(4, Math.abs(yB - yT));
          if (bx + bw < 0 || bx > w) continue;

          ctx.save();
          ctx.fillStyle = "rgba(148, 163, 184, 0.06)";
          ctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
          ctx.lineWidth = 1;
          ctx.setLineDash([3, 3]);
          ctx.fillRect(bx, by, bw, bh);
          ctx.strokeRect(bx, by, bw, bh);
          ctx.setLineDash([]);
          ctx.fillStyle = "rgba(148, 163, 184, 0.72)";
          ctx.textBaseline = "top";
          ctx.textAlign = "left";
          ctx.fillText(mc.label || "Macro", bx + 3, by + 2);
          ctx.restore();
        }
      }

      // 2. AMT Compact Balance Boxes + POC + Judas Trap badges
      if (flags.amt_box && Array.isArray(data.consols)) {
        for (const cr of data.consols) {
          const x1 = resolveX(timeScale, cr.t1, w, true);
          const x2 = cr.extend_right ? extendX : resolveX(timeScale, cr.t2, w, true);
          const yT = series.priceToCoordinate(cr.top);
          const yB = series.priceToCoordinate(cr.bottom);
          const yPoc = series.priceToCoordinate(cr.poc);
          if (x1 === null || x2 === null || yT === null || yB === null) continue;
          const bx = Math.min(x1, x2);
          const bw = Math.max(8, Math.abs(x2 - x1));
          const by = Math.min(yT, yB);
          const bh = Math.max(4, Math.abs(yB - yT));
          if (bx + bw < 0 || bx > w) continue;

          const isActive = cr.state === 0;
          const isBull = cr.state > 0;
          const strokeCol = isActive
            ? "rgba(245, 158, 11, 0.78)"
            : isBull
            ? "rgba(16, 185, 129, 0.72)"
            : "rgba(244, 63, 94, 0.72)";
          const fillCol = isActive
            ? "rgba(245, 158, 11, 0.10)"
            : "rgba(245, 158, 11, 0.055)";
          const txtCol = isActive ? "#fbbf24" : isBull ? "#34d399" : "#fb7185";

          ctx.save();
          ctx.fillStyle = fillCol;
          ctx.strokeStyle = strokeCol;
          ctx.lineWidth = isActive ? 1.2 : 1;
          ctx.setLineDash(isActive ? [] : [5, 3]);
          ctx.fillRect(bx, by, bw, bh);
          ctx.strokeRect(bx, by, bw, bh);

          if (yPoc !== null && Number.isFinite(yPoc)) {
            ctx.strokeStyle = "rgba(251, 191, 36, 0.42)";
            ctx.lineWidth = 1;
            ctx.setLineDash([2, 3]);
            ctx.beginPath();
            ctx.moveTo(bx, yPoc);
            ctx.lineTo(bx + bw, yPoc);
            ctx.stroke();
          }

          ctx.setLineDash([]);
          ctx.fillStyle = txtCol;
          ctx.textBaseline = "top";
          ctx.textAlign = "right";
          ctx.fillText(cr.label || "横盘箱体", bx + bw - 4, by + 2);

          if (cr.trap_label && Number.isFinite(cr.trap_t) && Number.isFinite(cr.trap_price)) {
            const tx = resolveX(timeScale, cr.trap_t, w, false);
            const ty = series.priceToCoordinate(cr.trap_price);
            if (tx !== null && ty !== null) {
              const isTrapBear = cr.trap_dir < 0;
              ctx.fillStyle = isTrapBear ? "#fb7185" : "#34d399";
              ctx.textAlign = "center";
              ctx.textBaseline = isTrapBear ? "bottom" : "top";
              ctx.fillText(cr.trap_label, tx, isTrapBear ? ty - 4 : ty + 4);
            }
          }
          ctx.restore();
        }
      }

      // 3. Unfilled FVG / iFVG / ★09:30 1st Presented FVG & CE 50%
      if (flags.fvg && Array.isArray(data.zones)) {
        for (const z of data.zones) {
          const x1 = resolveX(timeScale, z.t1, w, true);
          const x2 = z.extend_right ? extendX : resolveX(timeScale, z.t2, w, true);
          const yT = series.priceToCoordinate(z.top);
          const yB = series.priceToCoordinate(z.bottom);
          const yM = series.priceToCoordinate(z.mid);
          if (x1 === null || x2 === null || yT === null || yB === null) continue;
          const bx = Math.min(x1, x2);
          const bw = Math.max(6, Math.abs(x2 - x1));
          const by = Math.min(yT, yB);
          const bh = Math.max(3, Math.abs(yB - yT));
          if (bx + bw < 0 || bx > w) continue;

          const is1st = z.kind === 1;
          const isIfvg = z.state === 1;
          const isBull = z.dir === 1;

          let fillCol = isBull ? "rgba(59, 130, 246, 0.13)" : "rgba(148, 163, 184, 0.11)";
          let borderCol = isBull ? "rgba(96, 165, 250, 0.42)" : "rgba(148, 163, 184, 0.36)";
          let txtCol = isBull ? "#93c5fd" : "#cbd5e1";

          if (is1st) {
            fillCol = isIfvg ? "rgba(16, 185, 129, 0.17)" : "rgba(236, 72, 153, 0.17)";
            borderCol = isIfvg ? "rgba(52, 211, 153, 0.72)" : "rgba(244, 114, 182, 0.72)";
            txtCol = isIfvg ? "#6ee7b7" : "#f9a8d4";
          } else if (isIfvg) {
            fillCol = "rgba(168, 85, 247, 0.15)";
            borderCol = "rgba(192, 132, 252, 0.58)";
            txtCol = "#d8b4fe";
          }

          ctx.save();
          ctx.fillStyle = fillCol;
          ctx.fillRect(bx, by, bw, bh);
          if (is1st || z.rank >= 400 || (z.fused_count || 1) >= 2) {
            ctx.strokeStyle = borderCol;
            ctx.lineWidth = 1;
            ctx.setLineDash(is1st ? [4, 3] : [2, 2]);
            ctx.strokeRect(bx, by, bw, bh);
          }
          if (!z.filled && yM !== null && (z.rank >= 200 || is1st)) {
            ctx.strokeStyle = borderCol;
            ctx.lineWidth = 0.9;
            ctx.setLineDash([2, 3]);
            ctx.beginPath();
            ctx.moveTo(bx, yM);
            ctx.lineTo(bx + bw, yM);
            ctx.stroke();
          }
          if (bh >= 10 && bw >= 36) {
            ctx.setLineDash([]);
            ctx.fillStyle = txtCol;
            ctx.textAlign = "right";
            ctx.textBaseline = "middle";
            ctx.fillText(z.tag || "FVG", bx + bw - 4, by + bh * 0.5);
          }
          ctx.restore();
        }
      }

      // 4. Auto RR Active Trade Box
      if (flags.po3_rr && data.auto_rr && data.auto_rr.active) {
        const rr = data.auto_rr;
        const x1 = resolveX(timeScale, rr.t1, w, true);
        const yE = series.priceToCoordinate(rr.entry);
        const ySl = series.priceToCoordinate(rr.sl);
        const yTp = series.priceToCoordinate(rr.tp);
        const yBe = series.priceToCoordinate(rr.be);
        if (x1 !== null && yE !== null && ySl !== null && yTp !== null) {
          const x2 = Math.max(x1 + 36, extendX);
          ctx.save();
          // Win zone
          ctx.fillStyle = "rgba(16, 185, 129, 0.12)";
          ctx.strokeStyle = "rgba(16, 185, 129, 0.55)";
          ctx.lineWidth = 1;
          ctx.fillRect(x1, Math.min(yE, yTp), x2 - x1, Math.abs(yTp - yE));
          ctx.strokeRect(x1, Math.min(yE, yTp), x2 - x1, Math.abs(yTp - yE));
          // Loss zone
          ctx.fillStyle = "rgba(244, 63, 94, 0.12)";
          ctx.strokeStyle = "rgba(244, 63, 94, 0.55)";
          ctx.fillRect(x1, Math.min(yE, ySl), x2 - x1, Math.abs(ySl - yE));
          ctx.strokeRect(x1, Math.min(yE, ySl), x2 - x1, Math.abs(ySl - yE));
          // Entry line
          ctx.strokeStyle = "#e2e8f0";
          ctx.lineWidth = 1.5;
          ctx.beginPath();
          ctx.moveTo(x1, yE);
          ctx.lineTo(x2, yE);
          ctx.stroke();
          // BE line
          if (yBe !== null) {
            ctx.strokeStyle = "rgba(52, 211, 153, 0.65)";
            ctx.lineWidth = 1;
            ctx.setLineDash([2, 3]);
            ctx.beginPath();
            ctx.moveTo(x1, yBe);
            ctx.lineTo(x2, yBe);
            ctx.stroke();
          }
          ctx.setLineDash([]);
          ctx.fillStyle = rr.dir === 1 ? "#34d399" : "#fb7185";
          ctx.textAlign = "right";
          ctx.textBaseline = rr.dir === 1 ? "bottom" : "top";
          ctx.fillText(
            `${rr.dir === 1 ? "▲" : "▼"}${Number(rr.rr || 0).toFixed(1)}R ${rr.model || ""} → ${rr.dol || ""}`,
            x2 - 4,
            rr.dir === 1 ? yTp - 3 : yTp + 3
          );
          ctx.restore();
        }
      }

      // Track placed right-corridor label Y positions to avoid stacking
      const rightLabelYs = [];
      const solveRightY = (targetY) => {
        for (let step = 0; step <= 3; step += 1) {
          for (const sgn of step === 0 ? [0] : [1, -1]) {
            const cy = targetY + step * sgn * 14;
            if (cy < 14 || cy > h - 14) continue;
            if (!rightLabelYs.some((py) => Math.abs(py - cy) < 13)) {
              rightLabelYs.push(cy);
              return cy;
            }
          }
        }
        rightLabelYs.push(targetY);
        return targetY;
      };

      // 5. Skyline External Liquidity (BSL/SSL, HOD/LOD, 09:30 Open, PDH/PDL)
      if (flags.liquidity && Array.isArray(data.liquidity)) {
        for (const lc of data.liquidity) {
          const x1 = resolveX(timeScale, lc.t1, w, true);
          const y = series.priceToCoordinate(lc.price);
          if (x1 === null || y === null || y < 8 || y > h - 8) continue;

          let col = lc.is_high ? "#fb7185" : "#60a5fa";
          if (lc.tag === "09:30") col = "#fbbf24";
          else if (lc.tag === "00:00") col = "#94a3b8";

          ctx.save();
          ctx.strokeStyle = col;
          ctx.globalAlpha = lc.major ? 0.78 : 0.55;
          ctx.lineWidth = lc.major ? 1.25 : 1;
          ctx.setLineDash(lc.major ? [] : [3, 3]);
          ctx.beginPath();
          ctx.moveTo(x1, y);
          ctx.lineTo(extendX, y);
          ctx.stroke();

          ctx.setLineDash([]);
          ctx.globalAlpha = 0.95;
          const ly = solveRightY(y);
          const txt = lc.label || `${lc.tag} ${fmtPx(lc.price)}`;
          ctx.fillStyle = col;
          ctx.textAlign = "left";
          ctx.textBaseline = "middle";
          ctx.fillText(txt, Math.min(extendX + 4, rightEdgeX - 4), ly);
          ctx.restore();
        }
      }

      // 6. Sweep Lines
      if (flags.sweeps && Array.isArray(data.sweeps)) {
        for (const sr of data.sweeps) {
          const x1 = resolveX(timeScale, sr.t1, w, true);
          const x2 = resolveX(timeScale, sr.t2, w, false);
          const y = series.priceToCoordinate(sr.price);
          const yExt = series.priceToCoordinate(sr.extreme);
          if (x1 === null || x2 === null || y === null) continue;

          const ictBull = this._p._theme?.ict_bull || "#10b981";
          const ictBear = this._p._theme?.ict_bear || "#f43f5e";
          const col = sr.is_high ? ictBear : ictBull;
          ctx.save();
          ctx.strokeStyle = col;
          ctx.globalAlpha = 0.78;
          ctx.lineWidth = 1.1;
          ctx.setLineDash([2, 3]);
          ctx.beginPath();
          ctx.moveTo(x1, y);
          ctx.lineTo(x2, y);
          ctx.stroke();

          ctx.setLineDash([]);
          ctx.fillStyle = col;
          ctx.textAlign = "right";
          ctx.textBaseline = sr.is_high ? "bottom" : "top";
          const yLbl = yExt !== null ? (sr.is_high ? Math.min(y, yExt) - 3 : Math.max(y, yExt) + 3) : y;
          ctx.fillText(sr.label || "✕", x2, yLbl);
          ctx.restore();
        }
      }

      // 7. R/EQH·L Lines
      if (flags.eq_hl && Array.isArray(data.eq_hl)) {
        for (const eq of data.eq_hl) {
          const x1 = resolveX(timeScale, eq.t1, w, true);
          const x2 = resolveX(timeScale, eq.t2, w, false);
          const y1 = series.priceToCoordinate(eq.p1);
          const y2 = series.priceToCoordinate(eq.p2);
          if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

          ctx.save();
          ctx.strokeStyle = "#2dd4bf";
          ctx.globalAlpha = 0.85;
          ctx.lineWidth = 1.1;
          ctx.setLineDash([5, 3]);
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(x2, y2);
          ctx.stroke();

          ctx.setLineDash([]);
          ctx.fillStyle = "#5eead4";
          ctx.textAlign = "center";
          ctx.textBaseline = eq.is_high ? "bottom" : "top";
          ctx.fillText(eq.tag || "EQ", (x1 + x2) * 0.5, (y1 + y2) * 0.5 + (eq.is_high ? -3 : 3));
          ctx.restore();
        }
      }

      // 8. Cross-Market SMT & Quarter SSMT
      if (flags.smt) {
        const drawSmtList = (list, dashed) => {
          if (!Array.isArray(list)) return;
          for (const sm of list) {
            const x1 = resolveX(timeScale, sm.t1, w, true);
            const x2 = resolveX(timeScale, sm.t2, w, false);
            const y1 = series.priceToCoordinate(sm.p1);
            const y2 = series.priceToCoordinate(sm.p2);
            if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

            const col = sm.is_high ? "#f59e0b" : "#38bdf8";
            ctx.save();
            ctx.strokeStyle = col;
            ctx.lineWidth = (sm.rank || 0) >= 300 ? 1.8 : 1.25;
            ctx.setLineDash(dashed ? [4, 3] : []);
            ctx.beginPath();
            ctx.moveTo(x1, y1);
            ctx.lineTo(x2, y2);
            ctx.stroke();

            ctx.setLineDash([]);
            ctx.fillStyle = col;
            ctx.textAlign = "center";
            ctx.textBaseline = sm.is_high ? "bottom" : "top";
            ctx.fillText(sm.label || "SMT", (x1 + x2) * 0.5, (y1 + y2) * 0.5 + (sm.is_high ? -4 : 4));
            ctx.restore();
          }
        };
        drawSmtList(data.smts, false);
        drawSmtList(data.qt_ssmts, true);
      }

      // 9. Progressive CISD Lines
      if (flags.cisd && Array.isArray(data.cisds)) {
        for (const cr of data.cisds) {
          const x1 = resolveX(timeScale, cr.t1, w, true);
          const x2 = resolveX(timeScale, cr.t2, w, true);
          const y = series.priceToCoordinate(cr.price);
          if (x1 === null || x2 === null || y === null || y < 8 || y > h - 8) continue;

          const ictBull = this._p._theme?.ict_bull || "#3b82f6";
          const ictBear = this._p._theme?.ict_bear || "#f43f5e";
          const col = cr.dir === 1 ? ictBull : ictBear;
          ctx.save();
          ctx.strokeStyle = col;
          ctx.globalAlpha = cr.invalidated ? 0.38 : cr.is_htf ? 0.92 : 0.72;
          ctx.lineWidth = cr.is_htf ? 1.8 : 1.15;
          ctx.setLineDash(cr.invalidated ? [2, 2] : cr.is_htf ? [] : [4, 3]);
          ctx.beginPath();
          ctx.moveTo(x1, y);
          ctx.lineTo(Math.max(x1 + 14, x2), y);
          ctx.stroke();

          ctx.setLineDash([]);
          ctx.fillStyle = cr.dir === 1 ? "#93c5fd" : "#fda4af";
          ctx.textAlign = "right";
          ctx.textBaseline = cr.dir === -1 ? "bottom" : "top";
          ctx.fillText(cr.label || "CISD", Math.max(x1 + 14, x2), cr.dir === -1 ? y - 3 : y + 3);
          ctx.restore();
        }
      }

      // 10. Confluence Badges (★/◆) + Right-Margin PO3 Mini-Candles + Compact HUD
      if (flags.po3_rr) {
        if (Array.isArray(data.confs)) {
          for (const cf of data.confs) {
            const x = resolveX(timeScale, cf.t, w, false);
            const y = series.priceToCoordinate(cf.price);
            if (x === null || y === null) continue;
            ctx.save();
            ctx.font = "700 12px 'JetBrains Mono', monospace";
            ctx.fillStyle = cf.dir === 1 ? "#34d399" : "#fbbf24";
            ctx.textAlign = "center";
            ctx.textBaseline = cf.dir === -1 ? "bottom" : "top";
            ctx.fillText(cf.label || "★", x, cf.dir === -1 ? y - 6 : y + 6);
            ctx.restore();
          }
        }

        if (Array.isArray(data.po3) && data.po3.length > 0) {
          const po3StartX = Math.max(60, rightEdgeX - data.po3.length * 22 - 8);
          data.po3.forEach((bar, idx) => {
            const gx = po3StartX + idx * 22;
            const yO = series.priceToCoordinate(bar.open);
            const yH = series.priceToCoordinate(bar.high);
            const yL = series.priceToCoordinate(bar.low);
            const yC = series.priceToCoordinate(bar.close);
            if (yO === null || yH === null || yL === null || yC === null) return;

            const bull = bar.close >= bar.open;
            const topY = Math.min(yO, yC);
            const botY = Math.max(yO, yC);
            const bodyH = Math.max(2, botY - topY);

            ctx.save();
            // Wick
            ctx.strokeStyle = "#94a3b8";
            ctx.lineWidth = 1;
            ctx.beginPath();
            ctx.moveTo(gx, yH);
            ctx.lineTo(gx, yL);
            ctx.stroke();
            // Open tick
            ctx.strokeStyle = "#f59e0b";
            ctx.lineWidth = 1.6;
            ctx.beginPath();
            ctx.moveTo(gx - 6, yO);
            ctx.lineTo(gx - 2, yO);
            ctx.stroke();
            // Body
            ctx.fillStyle = bull ? "rgba(16, 185, 129, 0.78)" : "rgba(100, 116, 139, 0.78)";
            ctx.strokeStyle = bull ? "#34d399" : "#cbd5e1";
            ctx.lineWidth = 1;
            ctx.fillRect(gx - 3, topY, 6, bodyH);
            ctx.strokeRect(gx - 3, topY, 6, bodyH);
            // TF label
            ctx.fillStyle = "#cbd5e1";
            ctx.textAlign = "center";
            ctx.textBaseline = "bottom";
            ctx.fillText(bar.tf, gx, Math.min(yH, topY) - 3);
            ctx.restore();
          });
        }

        // Compact 4-row Dark HUD card in bottom-left (avoids top-left chart HUD & right GEX bars)
        if (data.hud) {
          const hud = data.hud;
          const rows = [
            ["HTF偏置", hud.htf_bias_text || "--", hud.htf_bias === 1 ? "#34d399" : hud.htf_bias === -1 ? "#fb7185" : "#94a3b8"],
            ["执行窗", hud.exec_win || "--", hud.q4_lock ? "#fb7185" : "#34d399"],
            ["季度/QT", `QT ${hud.qt_seq || "--"}`, "#cbd5e1"],
            ["Auto RR", hud.auto_rr_text || "--", data.auto_rr ? "#34d399" : "#94a3b8"],
          ];
          const cardW = 196;
          const cardH = 74;
          const cardX = 10;
          const cardY = Math.max(76, h - cardH - 12);

          ctx.save();
          ctx.fillStyle = "rgba(11, 14, 20, 0.86)";
          ctx.strokeStyle = "rgba(51, 65, 85, 0.75)";
          ctx.lineWidth = 1;
          drawRoundedRect(ctx, cardX, cardY, cardW, cardH, 5);
          ctx.fill();
          ctx.stroke();

          ctx.font = "600 10px 'JetBrains Mono', 'SF Mono', Menlo, monospace";
          rows.forEach(([k, v, c], idx) => {
            const ry = cardY + 13 + idx * 16;
            ctx.fillStyle = "#64748b";
            ctx.textAlign = "left";
            ctx.textBaseline = "middle";
            ctx.fillText(k, cardX + 8, ry);
            ctx.fillStyle = c;
            ctx.textAlign = "right";
            ctx.fillText(v, cardX + cardW - 8, ry);
          });
          ctx.restore();
        }
      }

      ctx.restore();
    });
  }
}

class IctSuitePaneView {
  constructor(primitive) {
    this._renderer = new IctSuiteRenderer(primitive);
  }
  zOrder() {
    return "normal";
  }
  renderer() {
    return this._renderer;
  }
}

export class IctSuitePrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._attached = false;
    this._paneView = new IctSuitePaneView(this);
    this._state = {
      visible: false,
      data: null,
      subFlags: loadIctSubFlags(),
      rightBarsEnabled: true,
    };
    this._theme = null;
  }

  setTheme(theme) {
    this._theme = theme || null;
    if (this._requestUpdate) {
      this._requestUpdate();
    }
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

  setState(patch) {
    this._state = { ...this._state, ...patch };
    if (this._requestUpdate) {
      this._requestUpdate();
    }
  }

  paneViews() {
    return [this._paneView];
  }
}
