/**
 * Right-bottom column component:
 *  - Filterable Live Whale Tape: 全部 / 扫单 / >=$50K / 0DTE / 组合PKG
 */

const BUY_SIDES = new Set(["at_ask", "above_ask", "above_mid"]);
const SELL_SIDES = new Set(["at_bid", "below_bid", "below_mid"]);

const _etTimeFmt = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

function formatEtTime(iso) {
  if (!iso) return "--:--:--";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "--:--:--";
  return _etTimeFmt.format(d);
}

function toFiniteNum(val) {
  if (val === null || val === undefined || typeof val === "boolean" || val === "") return null;
  const n = Number(val);
  return Number.isFinite(n) ? n : null;
}

function toFinitePos(val) {
  const n = toFiniteNum(val);
  return n !== null && n > 0 ? n : null;
}

function fmtUsd(v) {
  if (!Number.isFinite(v)) return "--";
  if (v >= 1e6) return `$${(v / 1e6).toFixed(2)}M`;
  if (v >= 1e3) return `$${(v / 1e3).toFixed(1)}K`;
  return `$${v.toFixed(0)}`;
}

function sideMeta(side) {
  const s = String(side || "").toLowerCase();
  if (s === "above_ask") return { label: "ABV ASK", cls: "buy" };
  if (s === "at_ask") return { label: "AT ASK", cls: "buy" };
  if (s === "above_mid") return { label: "ABV MID", cls: "buy" };
  if (s === "below_bid") return { label: "BLW BID", cls: "sell" };
  if (s === "at_bid") return { label: "AT BID", cls: "sell" };
  if (s === "below_mid") return { label: "BLW MID", cls: "sell" };
  if (BUY_SIDES.has(s)) return { label: s.toUpperCase(), cls: "buy" };
  if (SELL_SIDES.has(s)) return { label: s.toUpperCase(), cls: "sell" };
  return { label: s ? s.toUpperCase() : "MID", cls: "mid" };
}

const FILTER_TABS = [
  { id: "all", label: "全部" },
  { id: "sweep", label: "扫单" },
  { id: "large50k", label: ">=$50K" },
  { id: "0dte", label: "0DTE" },
  { id: "package", label: "组合PKG" },
];

export class FlowTapeComponent {
  constructor(container) {
    this.container = container;
    this.filterMode = "all";
    this._lastState = null;
    this._tabButtons = new Map();
    this._buildShell();
  }

  _buildShell() {
    this.container.textContent = "";

    const header = document.createElement("div");
    header.className = "panel-header tape-header";

    const titleRow = document.createElement("div");
    titleRow.className = "tape-title-row";

    const title = document.createElement("span");
    title.className = "panel-title";
    title.textContent = "实时大单流";

    this._countBadge = document.createElement("span");
    this._countBadge.className = "clock-pill num";
    this._countBadge.textContent = "0 笔";

    titleRow.appendChild(title);
    titleRow.appendChild(this._countBadge);

    const tabs = document.createElement("div");
    tabs.className = "panel-tabs tape-tabs";

    for (const t of FILTER_TABS) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `panel-tab${t.id === this.filterMode ? " active" : ""}`;
      btn.textContent = t.label;
      btn.addEventListener("click", () => {
        this.filterMode = t.id;
        for (const [id, b] of this._tabButtons.entries()) {
          b.classList.toggle("active", id === this.filterMode);
        }
        this._renderList();
      });
      this._tabButtons.set(t.id, btn);
      tabs.appendChild(btn);
    }

    header.appendChild(titleRow);
    header.appendChild(tabs);

    this._bodyEl = document.createElement("div");
    this._bodyEl.className = "panel-body";

    this.container.appendChild(header);
    this.container.appendChild(this._bodyEl);
  }

  update(state) {
    this._lastState = state || null;
    this._renderList();
  }

  _filterWhales(whales) {
    if (!Array.isArray(whales)) return [];
    switch (this.filterMode) {
      case "sweep":
        return whales.filter((w) => Boolean(w.has_sweep));
      case "large50k":
        return whales.filter((w) => (toFiniteNum(w.premium_usd) ?? 0) >= 50000);
      case "0dte":
        return whales.filter((w) => w.min_dte === 0);
      case "package":
        return whales.filter((w) => String(w.kind || "").toLowerCase() === "package");
      default:
        return whales;
    }
  }

  _renderList() {
    this._bodyEl.textContent = "";
    const state = this._lastState;
    if (!state) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "等待大单流...";
      this._bodyEl.appendChild(empty);
      return;
    }

    if ((state.ticker || "SPX") !== "SPX") {
      if (this._countBadge) {
        this._countBadge.textContent = "--";
      }
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = `${state.ticker} 期权大单流将在后续阶段接入；请切换至 SPX 查看实时大单表。`;
      this._bodyEl.appendChild(empty);
      return;
    }

    const filtered = this._filterWhales(state.whales || []);
    if (this._countBadge) {
      this._countBadge.textContent = `${filtered.length} 笔`;
    }
    if (filtered.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "当前过滤条件下暂无大单记录";
      this._bodyEl.appendChild(empty);
      return;
    }

    const frag = document.createDocumentFragment();
    for (const w of filtered.slice(0, 120)) {
      const row = document.createElement("div");
      row.className = "tape-row";

      const top = document.createElement("div");
      top.className = "tape-row-top num";

      const contractEl = document.createElement("span");
      const right = String(w.right || "").toUpperCase();
      contractEl.className = `tape-contract ${right === "C" ? "call" : right === "P" ? "put" : ""}`;
      const strikeNum =
        w.strike_usd !== null &&
        w.strike_usd !== undefined &&
        typeof w.strike_usd !== "boolean" &&
        w.strike_usd !== ""
          ? Number(w.strike_usd)
          : NaN;
      const strikeTxt =
        Number.isFinite(strikeNum) && strikeNum > 0
          ? `${Math.round(strikeNum)}${right || ""}`
          : w.contract_symbol || w.ticker || "PKG";
      const dteNum = toFiniteNum(w.min_dte);
      const dteTxt = dteNum !== null ? `${dteNum}D` : "--";
      contractEl.textContent = `${strikeTxt} · ${dteTxt}`;

      const premEl = document.createElement("span");
      const premVal = toFiniteNum(w.premium_usd) ?? 0;
      premEl.className = `tape-prem${premVal >= 100000 ? " whale-big" : ""}`;
      premEl.textContent = fmtUsd(premVal);

      top.appendChild(contractEl);
      top.appendChild(premEl);

      const bot = document.createElement("div");
      bot.className = "tape-row-bot num";

      const badges = document.createElement("span");
      badges.className = "tape-badges";

      const sMeta = sideMeta(w.side);
      const sideBadge = document.createElement("span");
      sideBadge.className = `t-badge ${sMeta.cls}`;
      sideBadge.textContent = sMeta.label;
      badges.appendChild(sideBadge);

      if (w.has_sweep) {
        const sw = document.createElement("span");
        sw.className = "t-badge sweep";
        sw.textContent = "SWEEP";
        badges.appendChild(sw);
      }
      if (w.volume_greater_than_oi) {
        const vo = document.createElement("span");
        vo.className = "t-badge voloi";
        vo.textContent = "VOL>OI";
        badges.appendChild(vo);
      }
      if (String(w.kind || "").toLowerCase() === "package" || (Number(w.leg_count) || 1) > 1) {
        const pk = document.createElement("span");
        pk.className = "t-badge pkg";
        pk.textContent = `PKG×${w.leg_count || 2}`;
        badges.appendChild(pk);
      }

      const metaRight = document.createElement("span");
      metaRight.style.color = "#94a3b8";
      metaRight.style.fontSize = "10px";
      const qty = toFiniteNum(w.contracts) ?? 0;
      const fill = toFinitePos(w.avg_fill_usd);
      const fillTxt = fill !== null ? ` @${fill.toFixed(2)}` : "";
      metaRight.textContent = `${qty}x${fillTxt} · ${formatEtTime(w.occurred_at_utc)}`;

      bot.appendChild(badges);
      bot.appendChild(metaRight);

      row.appendChild(top);
      row.appendChild(bot);
      frag.appendChild(row);
    }

    this._bodyEl.appendChild(frag);
  }
}
