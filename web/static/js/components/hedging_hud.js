/**
 * Layer 4: HedgingHudComponent — Dealer Net Hedging Flow & Dynamic Risk HUD
 *  - Bidirectional NetHedgeFlow bar + Gamma / Vanna / Charm split + dominant driver badge
 *  - 0DTE final-60m Gamma peak shift status lamp (稳定 / 快速衰减 / 已移箱 / 0DTE源已归档)
 *  - Upstream source_at freshness monitor ("底仓数据延迟" alert when > 2x poll interval)
 */

const _etTimeFmt = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

function fmtUsd(v) {
  if (!Number.isFinite(v)) return "--";
  const sign = v > 0 ? "+" : v < 0 ? "-" : "";
  const abs = Math.abs(v);
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(0)}K`;
  return `${sign}$${Math.round(abs)}`;
}

function fmtSourceTimeEt(isoStr) {
  if (!isoStr) return "--:--:-- ET";
  const d = new Date(isoStr);
  if (Number.isNaN(d.getTime())) return "--:--:-- ET";
  return `${_etTimeFmt.format(d)} ET`;
}

const DRIVER_LABELS = {
  gamma: "现价驱动 (Gamma)",
  vanna: "波动率驱动 (Vanna)",
  charm: "时间衰减驱动 (Charm)",
  neutral: "均衡中性",
};

const TAIL_LABELS = {
  INACTIVE: { text: "日内常规 (>60m)", cls: "neutral" },
  STABLE: { text: "● 稳定", cls: "ok" },
  FAST_DECAY: { text: "▲ 快速衰减", cls: "warn" },
  SHIFTED: { text: "⚡ 已移箱", cls: "alert" },
  SOURCE_DROPPED: { text: "■ 0DTE源已归档", cls: "muted" },
};

export class HedgingHudComponent {
  constructor(container) {
    this.container = container;
    this.visible = false;
    this._buildDom();
  }

  _buildDom() {
    if (!this.container) return;
    this.container.innerHTML = `
      <div class="gs-hud-head">
        <span class="gs-hud-title">做市商调仓合力 HUD</span>
        <span class="gs-hud-driver neutral" id="gs-hud-driver">均衡中性</span>
        <span class="gs-hud-stale hidden" id="gs-hud-stale-pill">⚠ 底仓数据延迟 (底仓已过期)</span>
      </div>
      <div class="gs-hud-bar-row">
        <span class="gs-hud-side sell">被动卖</span>
        <div class="gs-hud-bidir-track">
          <div class="gs-hud-bidir-mid"></div>
          <div class="gs-hud-bidir-fill" id="gs-hud-bar-fill"></div>
        </div>
        <span class="gs-hud-side buy">被动买</span>
        <b class="gs-hud-total num" id="gs-hud-total">--</b>
      </div>
      <div class="gs-hud-splits num">
        <span>Gamma <b id="gs-hud-gamma">--</b></span>
        <span>Vanna <b id="gs-hud-vanna">--</b></span>
        <span>Charm <b id="gs-hud-charm">--</b></span>
        <span>残差 <b id="gs-hud-cross">--</b></span>
      </div>
      <div class="gs-hud-footer num">
        <span id="gs-hud-tail" class="gs-tail-pill neutral">尾盘移箱: 日内常规</span>
        <span id="gs-hud-iv-src" class="gs-iv-pill">IV: --</span>
        <span id="gs-hud-fresh" class="gs-fresh-pill">最近底仓快照: --:--:-- ET</span>
      </div>
    `;
    this.el = {
      driver: this.container.querySelector("#gs-hud-driver"),
      stalePill: this.container.querySelector("#gs-hud-stale-pill"),
      barFill: this.container.querySelector("#gs-hud-bar-fill"),
      total: this.container.querySelector("#gs-hud-total"),
      gamma: this.container.querySelector("#gs-hud-gamma"),
      vanna: this.container.querySelector("#gs-hud-vanna"),
      charm: this.container.querySelector("#gs-hud-charm"),
      cross: this.container.querySelector("#gs-hud-cross"),
      tail: this.container.querySelector("#gs-hud-tail"),
      ivSrc: this.container.querySelector("#gs-hud-iv-src"),
      fresh: this.container.querySelector("#gs-hud-fresh"),
    };
  }

  setVisible(flag) {
    this.visible = Boolean(flag);
    if (this.container) {
      this.container.classList.toggle("hidden", !this.visible);
    }
  }

  update(gsOverlay) {
    if (!this.container || !this.visible) return;
    if (!gsOverlay || !gsOverlay.active) {
      this.el.total.textContent = "--";
      this.el.fresh.textContent = "最近底仓快照: 等待 SPX 数据";
      return;
    }

    const hud = gsOverlay.hedging_hud || {};
    const fresh = gsOverlay.freshness || {};
    const tail = gsOverlay.tail_monitor || {};
    const isStale = Boolean(fresh.is_stale || hud.is_stale);

    this.el.stalePill.classList.toggle("hidden", !isStale);
    this.container.classList.toggle("is-stale", isStale);

    const net = Number(hud.net_hedge_flow_usd ?? 0);
    const gFlow = Number(hud.gamma_flow_usd ?? 0);
    const vFlow = Number(hud.vanna_flow_usd ?? 0);
    const cFlow = Number(hud.charm_flow_usd ?? 0);
    const xFlow = Number(hud.cross_residual_usd ?? 0);

    const drvKey = hud.dominant_driver || "neutral";
    this.el.driver.textContent = DRIVER_LABELS[drvKey] || DRIVER_LABELS.neutral;
    this.el.driver.className = `gs-hud-driver ${drvKey}`;

    this.el.total.textContent = fmtUsd(net);
    this.el.total.style.color = net > 0 ? "#10b981" : net < 0 ? "#f43f5e" : "#94a3b8";

    // Bidirectional bar scaled against $250M saturation
    const pct = Math.min(50, Math.tanh(Math.abs(net) / 180_000_000) * 50);
    if (net >= 0) {
      this.el.barFill.style.left = "50%";
      this.el.barFill.style.width = `${pct.toFixed(1)}%`;
      this.el.barFill.style.background = "#10b981";
    } else {
      this.el.barFill.style.left = `${(50 - pct).toFixed(1)}%`;
      this.el.barFill.style.width = `${pct.toFixed(1)}%`;
      this.el.barFill.style.background = "#f43f5e";
    }

    const colorize = (elNode, val) => {
      elNode.textContent = fmtUsd(val);
      elNode.style.color = val > 0 ? "#34d399" : val < 0 ? "#fb7185" : "#94a3b8";
    };
    colorize(this.el.gamma, gFlow);
    colorize(this.el.vanna, vFlow);
    colorize(this.el.charm, cFlow);
    colorize(this.el.cross, xFlow);

    const tMeta = TAIL_LABELS[tail.status] || TAIL_LABELS.INACTIVE;
    let tailExtra = "";
    if (tail.status === "SHIFTED" && tail.prev_major_strike && tail.major_pos_strike) {
      const prevK = Number(tail.prev_major_strike);
      const currK = Number(tail.major_pos_strike);
      const dK = currK - prevK;
      const dStr = Number.isFinite(dK) && dK !== 0 ? ` ${dK > 0 ? "+" : ""}${dK}` : "";
      tailExtra = ` (${prevK}→${currK}${dStr})`;
    } else if (tail.status === "FAST_DECAY" && Number.isFinite(tail.decay_pct_per_5m)) {
      tailExtra = ` (${tail.decay_pct_per_5m.toFixed(0)}%/5m)`;
    }
    this.el.tail.className = `gs-tail-pill ${tMeta.cls}`;
    this.el.tail.textContent = `尾盘移箱: ${tMeta.text}${tailExtra}`;

    const ivSrc = gsOverlay.iv_source || hud.iv_source || "--";
    this.el.ivSrc.textContent =
      ivSrc === "0dte_skew_proxy"
        ? "IV: 0DTE偏斜代理"
        : ivSrc === "chain_0dte"
          ? "IV: 0DTE实盘链"
          : "IV: 默认回退";

    const ageTxt = Number.isFinite(fresh.age_sec) ? ` (${Math.round(fresh.age_sec)}s前)` : "";
    this.el.fresh.textContent = `最近底仓快照: ${fmtSourceTimeEt(fresh.source_at_utc)}${ageTxt}`;
    this.el.fresh.classList.toggle("stale", isStale);
  }
}
