/**
 * Right-top column component:
 *  - ⚡结构移位 (STRUCTURAL_SHIFT) event cards
 *  - Top alert banner toast trigger & dismiss
 *  - SessionQualityReport diagnostics badge + Live/Replay lag & event counter
 */

const _etTimeFmt = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

function formatEtTime(isoOrMs) {
  if (!isoOrMs) return "--:--:--";
  const d = typeof isoOrMs === "number" ? new Date(isoOrMs) : new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return "--:--:--";
  return _etTimeFmt.format(d);
}

export class EventLogComponent {
  constructor(container, bannerEls = {}) {
    this.container = container;
    this.banner = bannerEls.banner || null;
    this.bannerTitle = bannerEls.title || null;
    this.bannerDetail = bannerEls.detail || null;
    this.bannerClose = bannerEls.close || null;

    this._seenEventIds = new Set();
    this._initialized = false;
    this._bannerTimer = null;
    this._liveSignals = [];

    if (this.bannerClose && this.banner) {
      this.bannerClose.addEventListener("click", () => {
        this._hideBanner();
      });
    }

    this._buildShell();
  }

  _buildShell() {
    this.container.textContent = "";

    const header = document.createElement("div");
    header.className = "panel-header";

    const title = document.createElement("span");
    title.className = "panel-title";
    title.textContent = "⚡ 结构移位 & 诊断";

    this._countBadge = document.createElement("span");
    this._countBadge.className = "clock-pill num";
    this._countBadge.textContent = "0 条";

    header.appendChild(title);
    header.appendChild(this._countBadge);

    this._diagEl = document.createElement("div");
    this._diagEl.className = "diag-strip num";

    this._bodyEl = document.createElement("div");
    this._bodyEl.className = "panel-body";

    this.container.appendChild(header);
    this.container.appendChild(this._diagEl);
    this.container.appendChild(this._bodyEl);
  }

  _hideBanner() {
    if (this._bannerTimer) {
      clearTimeout(this._bannerTimer);
      this._bannerTimer = null;
    }
    if (this.banner) {
      this.banner.classList.add("hidden");
    }
  }

  _showBanner(ev) {
    if (!this.banner || !ev) return;
    if (this.bannerTitle) {
      this.bannerTitle.textContent = `${ev.ticker || "SPX"} · ${ev.title || "结构移位"}`;
    }
    if (this.bannerDetail) {
      this.bannerDetail.textContent = `${formatEtTime(ev.ts_utc)} ET · ${ev.detail || ""}`;
    }
    this.banner.classList.remove("hidden");
    if (this._bannerTimer) clearTimeout(this._bannerTimer);
    this._bannerTimer = setTimeout(() => {
      this._hideBanner();
    }, 12000);
  }

  resetTracking() {
    this._seenEventIds.clear();
    this._initialized = false;
    this._liveSignals = [];
    this._hideBanner();
  }

  pushSignal(sig) {
    if (!sig || !sig.event_id) return;
    if (!this._seenEventIds.has(sig.event_id)) {
      this._seenEventIds.add(sig.event_id);
      this._liveSignals.unshift(sig);
      if (this._liveSignals.length > 50) this._liveSignals.length = 50;
      this._showBanner(sig);
    }
  }

  update(state) {
    const quality = state?.quality || null;
    const playback = state?.playback || {};
    const wallsRepaired = Boolean(state?.overlays?.gex_walls?.walls_repaired);

    // Update diagnostics strip
    this._diagEl.textContent = "";

    if (quality) {
      const qBadge = document.createElement("span");
      qBadge.className = `diag-badge ${quality.is_complete_rth ? "ok" : "warn"}`;
      qBadge.textContent = quality.is_complete_rth ? "RTH 完整" : "部分/断线";
      const rawGap = quality.max_gap_sec;
      const gapNum =
        rawGap !== null && rawGap !== undefined && typeof rawGap !== "boolean" && rawGap !== ""
          ? Number(rawGap)
          : NaN;
      const gap = Number.isFinite(gapNum) ? `${gapNum.toFixed(0)}s` : "--";
      qBadge.title = `覆盖 ${quality.coverage_start_et || "--"}~${quality.coverage_end_et || "--"} | 最大断档 ${gap} | GEX ${quality.gex_snapshot_count} | 1m ${quality.bars_1m_count}`;
      this._diagEl.appendChild(qBadge);

      const covSpan = document.createElement("span");
      covSpan.textContent = `${quality.coverage_start_et || "--"}~${quality.coverage_end_et || "--"} · gap ${gap}`;
      this._diagEl.appendChild(covSpan);
    } else if (playback.mode === "live") {
      const liveBadge = document.createElement("span");
      liveBadge.className = "diag-badge ok";
      liveBadge.textContent = "LIVE 热流";
      this._diagEl.appendChild(liveBadge);
    }

    const metaSpan = document.createElement("span");
    if (playback.mode === "replay") {
      metaSpan.textContent = `${playback.events_processed || 0} ev · ${playback.speed || 10}x`;
    } else {
      metaSpan.textContent = `seq #${playback.last_applied_seq || 0}`;
    }
    this._diagEl.appendChild(metaSpan);

    if (wallsRepaired) {
      const wg = document.createElement("span");
      wg.className = "diag-badge warn";
      wg.textContent = "墙防坍缩";
      this._diagEl.appendChild(wg);
    }

    // Merge server state.events with immediate liveSignals (deduped by event_id)
    const serverEvents = Array.isArray(state?.events) ? state.events : [];
    const seen = new Set();
    const merged = [];
    for (const ev of [...serverEvents, ...this._liveSignals]) {
      if (!ev || !ev.event_id || seen.has(ev.event_id)) continue;
      seen.add(ev.event_id);
      merged.push(ev);
    }
    merged.sort((a, b) => new Date(b.ts_utc || 0).getTime() - new Date(a.ts_utc || 0).getTime());

    if (!this._initialized) {
      for (const ev of merged) this._seenEventIds.add(ev.event_id);
      this._initialized = true;
    } else {
      for (const ev of merged) {
        if (!this._seenEventIds.has(ev.event_id)) {
          this._seenEventIds.add(ev.event_id);
          if (ev.event_type === "STRUCTURAL_SHIFT") {
            this._showBanner(ev);
          }
          break; // Trigger banner once for the newest unseen event
        }
      }
      for (const ev of merged) this._seenEventIds.add(ev.event_id);
    }

    this._countBadge.textContent = `${merged.length} 条`;
    this._bodyEl.textContent = "";

    if (merged.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "暂无结构移位信号 (CW/PW/King 移位 >=5pt 或穿越 Flip 时触发)";
      this._bodyEl.appendChild(empty);
      return;
    }

    const frag = document.createDocumentFragment();
    for (const ev of merged) {
      const card = document.createElement("article");
      const sev = String(ev.severity || "warning").toLowerCase();
      card.className = `event-card${sev === "high" ? " high" : ""}`;

      const top = document.createElement("div");
      top.className = "event-card-top num";

      const leftGroup = document.createElement("span");
      const sevEl = document.createElement("span");
      sevEl.className = "event-sev";
      sevEl.textContent = sev === "high" ? "HIGH" : "SHIFT";
      leftGroup.appendChild(sevEl);

      const timeEl = document.createElement("span");
      timeEl.textContent = `${formatEtTime(ev.ts_utc)} ET`;

      top.appendChild(leftGroup);
      top.appendChild(timeEl);

      const titleEl = document.createElement("div");
      titleEl.className = "event-title";
      titleEl.textContent = String(ev.title || ev.event_type || "STRUCTURAL_SHIFT");

      const detailEl = document.createElement("div");
      detailEl.className = "event-detail num";
      detailEl.textContent = String(ev.detail || "");

      card.appendChild(top);
      card.appendChild(titleEl);
      card.appendChild(detailEl);
      frag.appendChild(card);
    }

    this._bodyEl.appendChild(frag);
  }
}
