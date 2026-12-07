/**
 * Middle column component:
 *  - Tab 1: GEX 阶梯(含⚡背离) — Dealer GEX vs Standard OI + ⚡ divergence badges
 *  - Tab 2: 逐档资金梯 — SPX 0DTE Call/Put premium, contracts, buy% + C/P totals header
 *  - Interleaved structural dividers: CW, KING, FLIP, VWAP, ▼ 现价, PW
 */

function fmtCompactUsd(val, signed = false) {
  if (!Number.isFinite(val)) return "--";
  const sign = val < 0 ? "-" : signed && val > 0 ? "+" : "";
  const abs = Math.abs(val);
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(0)}K`;
  return `${sign}$${abs.toFixed(0)}`;
}

function fmtCount(n) {
  if (!Number.isFinite(n)) return "0";
  if (n >= 1e6) return `${(n / 1e6).toFixed(1)}M`;
  if (n >= 1e3) return `${(n / 1e3).toFixed(1)}k`;
  return String(Math.round(n));
}

function fmtStrike(k) {
  if (!Number.isFinite(k)) return "--";
  return Math.abs(k - Math.round(k)) < 1e-4 ? String(Math.round(k)) : k.toFixed(1);
}

function toFinitePos(val) {
  if (val === null || val === undefined || typeof val === "boolean" || val === "") return null;
  const n = Number(val);
  return Number.isFinite(n) && n > 0 ? n : null;
}

function fmtPrice(p) {
  if (!Number.isFinite(p)) return "--";
  return p >= 1000 ? p.toFixed(2) : p.toFixed(2);
}

export class StrikeLadderComponent {
  constructor(container) {
    this.container = container;
    this.activeTab = "gex"; // 'gex' | 'flow'
    this._lastState = null;
    this._buildShell();
  }

  _buildShell() {
    this.container.textContent = "";

    const header = document.createElement("div");
    header.className = "panel-header";

    const title = document.createElement("span");
    title.className = "panel-title";
    title.textContent = "结构阶梯";

    const tabs = document.createElement("div");
    tabs.className = "panel-tabs";

    this._tabGex = document.createElement("button");
    this._tabGex.type = "button";
    this._tabGex.className = "panel-tab active";
    this._tabGex.textContent = "GEX 阶梯(含⚡背离)";
    this._tabGex.addEventListener("click", () => {
      this.activeTab = "gex";
      this._syncTabs();
      this._renderBody();
    });

    this._tabFlow = document.createElement("button");
    this._tabFlow.type = "button";
    this._tabFlow.className = "panel-tab";
    this._tabFlow.textContent = "逐档资金梯";
    this._tabFlow.addEventListener("click", () => {
      this.activeTab = "flow";
      this._syncTabs();
      this._renderBody();
    });

    tabs.appendChild(this._tabGex);
    tabs.appendChild(this._tabFlow);
    header.appendChild(title);
    header.appendChild(tabs);

    this._totalsEl = document.createElement("div");
    this._totalsEl.className = "ladder-totals num";

    this._colsHeadEl = document.createElement("div");
    this._colsHeadEl.className = "ladder-cols-head";

    this._bodyEl = document.createElement("div");
    this._bodyEl.className = "panel-body";

    this.container.appendChild(header);
    this.container.appendChild(this._totalsEl);
    this.container.appendChild(this._colsHeadEl);
    this.container.appendChild(this._bodyEl);
  }

  _syncTabs() {
    this._tabGex.classList.toggle("active", this.activeTab === "gex");
    this._tabFlow.classList.toggle("active", this.activeTab === "flow");
  }

  update(state) {
    this._lastState = state || null;
    this._renderTotals();
    this._renderBody();
  }

  _renderTotals() {
    const totals = this._lastState?.strike_ladder?.totals || {};
    const callPrem = Number(totals.call_prem_usd) || 0;
    const callQty = Number(totals.call_contracts) || 0;
    const putPrem = Number(totals.put_prem_usd) || 0;
    const putQty = Number(totals.put_contracts) || 0;
    const pkgPrem = Number(totals.package_prem_usd) || 0;
    const pkgCnt = Number(totals.package_count) || 0;

    this._totalsEl.textContent = "";

    const cSpan = document.createElement("span");
    cSpan.className = "ladder-total-call";
    cSpan.textContent = `C ${fmtCompactUsd(callPrem)} · ${fmtCount(callQty)}`;

    const pSpan = document.createElement("span");
    pSpan.className = "ladder-total-put";
    pSpan.textContent = `P ${fmtCompactUsd(putPrem)} · ${fmtCount(putQty)}`;

    this._totalsEl.appendChild(cSpan);
    this._totalsEl.appendChild(pSpan);

    if (pkgCnt > 0 || pkgPrem > 0) {
      const pkgSpan = document.createElement("span");
      pkgSpan.className = "ladder-total-pkg";
      pkgSpan.textContent = `PKG ${fmtCompactUsd(pkgPrem)} · ${pkgCnt}`;
      this._totalsEl.appendChild(pkgSpan);
    }
  }

  _buildDividers(state) {
    const gexWalls = state?.overlays?.gex_walls || {};
    const vwap = state?.overlays?.vwap || {};
    const spot = toFinitePos(state?.spot);
    const vwapPx = toFinitePos(
      (state?.ticker === "SPX" ? vwap.latest_spx_vwap : vwap.latest_native_vwap) ?? vwap.latest_vwap
    );

    const raw = [
      { price: toFinitePos(gexWalls.call_wall), cls: "cw", label: "CW", fmt: fmtStrike },
      { price: toFinitePos(gexWalls.king_strike), cls: "king", label: "★ KING", fmt: fmtStrike },
      { price: toFinitePos(gexWalls.gamma_flip), cls: "flip", label: "FLIP", fmt: fmtStrike },
      { price: spot, cls: "spot", label: "▼ 现价", fmt: fmtPrice },
      { price: vwapPx, cls: "vwap", label: "VWAP", fmt: fmtPrice },
      { price: toFinitePos(gexWalls.put_wall), cls: "pw", label: "PW", fmt: fmtStrike },
    ];

    const orderMap = { cw: 0, king: 1, flip: 2, spot: 3, vwap: 4, pw: 5 };
    return raw
      .filter((m) => m.price !== null)
      .sort((a, b) => b.price - a.price || orderMap[a.cls] - orderMap[b.cls]);
  }

  _createDividerEl(marker) {
    const el = document.createElement("div");
    el.className = `ladder-divider ${marker.cls} num`;
    const l = document.createElement("span");
    l.textContent = marker.label;
    const r = document.createElement("span");
    r.textContent = marker.fmt(marker.price);
    el.appendChild(l);
    el.appendChild(r);
    return el;
  }

  _renderBody() {
    this._colsHeadEl.textContent = "";
    this._bodyEl.textContent = "";

    const state = this._lastState;
    if (!state) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "等待数据加载...";
      this._bodyEl.appendChild(empty);
      return;
    }

    if (this.activeTab === "gex") {
      this._renderGexTab(state);
    } else {
      this._renderFlowTab(state);
    }
  }

  _renderGexTab(state) {
    for (const text of ["Dealer GEX", "行权价", "Standard OI"]) {
      const s = document.createElement("span");
      s.textContent = text;
      this._colsHeadEl.appendChild(s);
    }

    const rp = state.overlays?.right_profile || {};
    const dealerMap = rp.dealer || {};
    const stdMap = rp.standard_oi || {};
    const divergentSet = new Set(
      (rp.divergent_strikes || [])
        .map((x) => Number(x))
        .filter((x) => Number.isFinite(x))
        .map((x) => Math.round(x * 100))
    );

    const strikeMap = new Map();
    const ingest = (src, field) => {
      for (const [kStr, rawVal] of Object.entries(src)) {
        const k = Number(kStr);
        const v = Number(rawVal);
        if (!Number.isFinite(k) || k <= 0 || !Number.isFinite(v)) continue;
        const normKey = Math.round(k * 100);
        if (!strikeMap.has(normKey)) {
          strikeMap.set(normKey, { strike: k, dealer: 0, std: 0 });
        }
        strikeMap.get(normKey)[field] = v;
      }
    };
    ingest(dealerMap, "dealer");
    ingest(stdMap, "std");

    let rows = Array.from(strikeMap.values()).sort((a, b) => b.strike - a.strike);
    const spot = Number(state.spot);
    if (rows.length > 28 && Number.isFinite(spot) && spot > 0) {
      let bestIdx = 0;
      let bestDist = Infinity;
      for (let i = 0; i < rows.length; i += 1) {
        const d = Math.abs(rows[i].strike - spot);
        if (d < bestDist) {
          bestDist = d;
          bestIdx = i;
        }
      }
      const start = Math.max(0, Math.min(rows.length - 28, bestIdx - 14));
      rows = rows.slice(start, start + 28);
    }

    if (rows.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = `${state.ticker || "SPX"} 暂无 GEX 剖面数据`;
      this._bodyEl.appendChild(empty);
      return;
    }

    let maxDealer = 1e-9;
    let maxStd = 1e-9;
    for (const r of rows) {
      if (Math.abs(r.dealer) > maxDealer) maxDealer = Math.abs(r.dealer);
      if (Math.abs(r.std) > maxStd) maxStd = Math.abs(r.std);
    }

    const dividers = this._buildDividers(state);
    let divIdx = 0;
    const frag = document.createDocumentFragment();

    for (const r of rows) {
      while (divIdx < dividers.length && dividers[divIdx].price >= r.strike) {
        frag.appendChild(this._createDividerEl(dividers[divIdx]));
        divIdx += 1;
      }

      const rowEl = document.createElement("div");
      rowEl.className = "ladder-row num";

      // Left: Dealer GEX
      const leftCell = document.createElement("div");
      leftCell.className = "ladder-cell left";
      const dBar = document.createElement("div");
      dBar.className = `ladder-bar ${r.dealer >= 0 ? "pos" : "neg"}`;
      dBar.style.width = `${Math.min(100, Math.round((Math.abs(r.dealer) / maxDealer) * 100))}%`;
      const dSub = document.createElement("span");
      dSub.className = "ladder-sub";
      dSub.textContent = r.dealer !== 0 ? (r.dealer >= 0 ? "+" : "-") : "";
      const dVal = document.createElement("span");
      dVal.className = "ladder-val";
      dVal.style.color = r.dealer > 0 ? "#6ee7b7" : r.dealer < 0 ? "#fda4af" : "#64748b";
      dVal.textContent = r.dealer !== 0 ? fmtCompactUsd(r.dealer, true) : "--";
      leftCell.appendChild(dBar);
      leftCell.appendChild(dSub);
      leftCell.appendChild(dVal);

      // Center: Strike + Divergence ⚡
      const midCell = document.createElement("div");
      midCell.className = "ladder-strike";
      const kSpan = document.createElement("span");
      kSpan.textContent = fmtStrike(r.strike);
      midCell.appendChild(kSpan);
      if (divergentSet.has(Math.round(r.strike * 100))) {
        const bolt = document.createElement("span");
        bolt.className = "div-bolt";
        bolt.title = "Dealer GEX 与 Standard OI 方向背离";
        bolt.textContent = "⚡";
        midCell.appendChild(bolt);
      }

      // Right: Standard OI
      const rightCell = document.createElement("div");
      rightCell.className = "ladder-cell right";
      const sBar = document.createElement("div");
      sBar.className = `ladder-bar ${r.std >= 0 ? "pos" : "neg"}`;
      sBar.style.width = `${Math.min(100, Math.round((Math.abs(r.std) / maxStd) * 100))}%`;
      const sSub = document.createElement("span");
      sSub.className = "ladder-sub";
      sSub.textContent = "";
      const sVal = document.createElement("span");
      sVal.className = "ladder-val";
      sVal.style.color = r.std > 0 ? "#6ee7b7" : r.std < 0 ? "#fda4af" : "#64748b";
      sVal.textContent = r.std !== 0 ? fmtCompactUsd(r.std, true) : "--";
      rightCell.appendChild(sBar);
      rightCell.appendChild(sSub);
      rightCell.appendChild(sVal);

      rowEl.appendChild(leftCell);
      rowEl.appendChild(midCell);
      rowEl.appendChild(rightCell);
      frag.appendChild(rowEl);
    }

    while (divIdx < dividers.length) {
      frag.appendChild(this._createDividerEl(dividers[divIdx]));
      divIdx += 1;
    }

    this._bodyEl.appendChild(frag);
  }

  _renderFlowTab(state) {
    for (const text of ["Call 权利金 · 买%", "行权价", "Put 权利金 · 买%"]) {
      const s = document.createElement("span");
      s.textContent = text;
      this._colsHeadEl.appendChild(s);
    }

    if ((state.ticker || "SPX") !== "SPX") {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = `${state.ticker} 个股多到期日资金梯将在后续阶段接入；请切换至 SPX 查看 0DTE 逐档资金梯。`;
      this._bodyEl.appendChild(empty);
      return;
    }

    const rows = state.strike_ladder?.rows || [];
    if (rows.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "等待 SPX 0DTE 资金流进入...";
      this._bodyEl.appendChild(empty);
      return;
    }

    const divergentSet = new Set(
      (state.overlays?.right_profile?.divergent_strikes || [])
        .map((x) => Number(x))
        .filter((x) => Number.isFinite(x))
        .map((x) => Math.round(x * 100))
    );

    let maxPrem = 1e-9;
    for (const r of rows) {
      const cp = Number(r.call_prem_usd) || 0;
      const pp = Number(r.put_prem_usd) || 0;
      if (cp > maxPrem) maxPrem = cp;
      if (pp > maxPrem) maxPrem = pp;
    }

    const dividers = this._buildDividers(state);
    let divIdx = 0;
    const frag = document.createDocumentFragment();

    for (const r of rows) {
      const strike = Number(r.strike);
      if (!Number.isFinite(strike)) continue;

      while (divIdx < dividers.length && dividers[divIdx].price >= strike) {
        frag.appendChild(this._createDividerEl(dividers[divIdx]));
        divIdx += 1;
      }

      const callPrem = Number(r.call_prem_usd) || 0;
      const callBuyPct = Number(r.call_buy_pct) || 0;
      const putPrem = Number(r.put_prem_usd) || 0;
      const putBuyPct = Number(r.put_buy_pct) || 0;

      const rowEl = document.createElement("div");
      rowEl.className = "ladder-row num";

      // Call cell
      const leftCell = document.createElement("div");
      leftCell.className = "ladder-cell left";
      const cBar = document.createElement("div");
      cBar.className = "ladder-bar call";
      cBar.style.width = `${Math.min(100, Math.round((callPrem / maxPrem) * 100))}%`;
      const cPct = document.createElement("span");
      cPct.className = "ladder-sub";
      cPct.style.color = callBuyPct >= 55 ? "#10b981" : callBuyPct <= 45 && callPrem > 0 ? "#f43f5e" : "#94a3b8";
      cPct.textContent = callPrem > 0 ? `${Math.round(callBuyPct)}%` : "";
      const cVal = document.createElement("span");
      cVal.className = "ladder-val";
      cVal.style.color = callPrem > 0 ? "#6ee7b7" : "#64748b";
      cVal.textContent = callPrem > 0 ? fmtCompactUsd(callPrem) : "--";
      leftCell.appendChild(cBar);
      leftCell.appendChild(cPct);
      leftCell.appendChild(cVal);

      // Strike center
      const midCell = document.createElement("div");
      midCell.className = "ladder-strike";
      const kSpan = document.createElement("span");
      kSpan.textContent = fmtStrike(strike);
      midCell.appendChild(kSpan);
      if (divergentSet.has(Math.round(strike * 100))) {
        const bolt = document.createElement("span");
        bolt.className = "div-bolt";
        bolt.textContent = "⚡";
        midCell.appendChild(bolt);
      }

      // Put cell
      const rightCell = document.createElement("div");
      rightCell.className = "ladder-cell right";
      const pBar = document.createElement("div");
      pBar.className = "ladder-bar put";
      pBar.style.width = `${Math.min(100, Math.round((putPrem / maxPrem) * 100))}%`;
      const pPct = document.createElement("span");
      pPct.className = "ladder-sub";
      pPct.style.color = putBuyPct >= 55 ? "#f43f5e" : putBuyPct <= 45 && putPrem > 0 ? "#10b981" : "#94a3b8";
      pPct.textContent = putPrem > 0 ? `${Math.round(putBuyPct)}%` : "";
      const pVal = document.createElement("span");
      pVal.className = "ladder-val";
      pVal.style.color = putPrem > 0 ? "#fda4af" : "#64748b";
      pVal.textContent = putPrem > 0 ? fmtCompactUsd(putPrem) : "--";
      rightCell.appendChild(pBar);
      rightCell.appendChild(pPct);
      rightCell.appendChild(pVal);

      rowEl.appendChild(leftCell);
      rowEl.appendChild(midCell);
      rowEl.appendChild(rightCell);
      frag.appendChild(rowEl);
    }

    while (divIdx < dividers.length) {
      frag.appendChild(this._createDividerEl(dividers[divIdx]));
      divIdx += 1;
    }

    this._bodyEl.appendChild(frag);
  }
}
