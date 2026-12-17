/**
 * Theme & Color Template Studio (localStorage + JSON export/import)
 * Full customization for candlesticks, chart canvas/grid, Gamma surface,
 * Vanna Flip, CEX overlay, GEX walls/right bars, VWAP/±1σ/C-P net, Darkpool, and ICT.
 */

export const THEME_ACTIVE_KEY = "yhs_warroom_theme_active_v1";
export const THEME_TEMPLATES_KEY = "yhs_warroom_theme_templates_v1";

export function hexToRgb(hex, fallback = [148, 163, 184]) {
  if (typeof hex !== "string") return fallback;
  const clean = hex.trim().replace(/^#/, "");
  if (clean.length === 3) {
    const r = parseInt(clean[0] + clean[0], 16);
    const g = parseInt(clean[1] + clean[1], 16);
    const b = parseInt(clean[2] + clean[2], 16);
    return Number.isFinite(r) && Number.isFinite(g) && Number.isFinite(b) ? [r, g, b] : fallback;
  }
  if (clean.length === 6) {
    const r = parseInt(clean.slice(0, 2), 16);
    const g = parseInt(clean.slice(2, 4), 16);
    const b = parseInt(clean.slice(4, 6), 16);
    return Number.isFinite(r) && Number.isFinite(g) && Number.isFinite(b) ? [r, g, b] : fallback;
  }
  return fallback;
}

export function hexRgba(hex, alpha, fallback = "rgba(148, 163, 184, 0.5)") {
  const rgb = hexToRgb(hex, null);
  if (!rgb) return fallback;
  const a = Math.max(0, Math.min(1, Number(alpha)));
  return `rgba(${rgb[0]}, ${rgb[1]}, ${rgb[2]}, ${a.toFixed(2)})`;
}

export const BUILTIN_PRESETS = [
  {
    id: "tradingview_dark",
    name: "TV 专业暗黑",
    colors: {
      chart_bg: "#131722",
      grid_color: "#22293a",
      candle_up: "#26a69a",
      candle_down: "#ef5350",
      wick_up: "#26a69a",
      wick_down: "#ef5350",
      gamma_pos: "#00bcd4",
      gamma_neg: "#ff9800",
      gamma_opacity: 0.72,
      vanna_flip: "#69f0ae",
      cex_buy: "#26a69a",
      cex_sell: "#ef5350",
      gex_call_wall: "#4dd0e1",
      gex_put_wall: "#ba68c8",
      gex_king: "#ffd54f",
      gex_flip: "#ffb74d",
      right_bar_pos: "#26a69a",
      right_bar_neg: "#ef5350",
      vwap: "#ffd54f",
      flow_vwap: "#ff8a65",
      em_band: "#78909c",
      c_net: "#4fc3f7",
      p_net: "#ce93d8",
      darkpool: "#64b5f6",
      ict_bull: "#26a69a",
      ict_bear: "#ef5350",
    },
  },
  {
    id: "bookmap_neon",
    name: "Bookmap 霓虹",
    colors: {
      chart_bg: "#070a12",
      grid_color: "#172033",
      candle_up: "#00e5a0",
      candle_down: "#ff3b6b",
      wick_up: "#00e5a0",
      wick_down: "#ff3b6b",
      gamma_pos: "#00d8ff",
      gamma_neg: "#ff8c00",
      gamma_opacity: 0.8,
      vanna_flip: "#a78bfa",
      cex_buy: "#00e5a0",
      cex_sell: "#ff3b6b",
      gex_call_wall: "#00f0ff",
      gex_put_wall: "#d946ef",
      gex_king: "#facc15",
      gex_flip: "#fb923c",
      right_bar_pos: "#00e5a0",
      right_bar_neg: "#ff3b6b",
      vwap: "#fde047",
      flow_vwap: "#fb923c",
      em_band: "#6366f1",
      c_net: "#38bdf8",
      p_net: "#e879f9",
      darkpool: "#60a5fa",
      ict_bull: "#34d399",
      ict_bear: "#fb7185",
    },
  },
  {
    id: "nordic_slate",
    name: "极简冷灰护眼",
    colors: {
      chart_bg: "#151a24",
      grid_color: "#252e3f",
      candle_up: "#5fb3a2",
      candle_down: "#d9777f",
      wick_up: "#5fb3a2",
      wick_down: "#d9777f",
      gamma_pos: "#569cd6",
      gamma_neg: "#d49a6a",
      gamma_opacity: 0.62,
      vanna_flip: "#8ec07c",
      cex_buy: "#5fb3a2",
      cex_sell: "#d9777f",
      gex_call_wall: "#7aa2c7",
      gex_put_wall: "#b39ddb",
      gex_king: "#e5c07b",
      gex_flip: "#d19a66",
      right_bar_pos: "#5fb3a2",
      right_bar_neg: "#d9777f",
      vwap: "#e5c07b",
      flow_vwap: "#d19a66",
      em_band: "#7f8c9b",
      c_net: "#7aa2f7",
      p_net: "#bb9af7",
      darkpool: "#7dcfff",
      ict_bull: "#5fb3a2",
      ict_bear: "#d9777f",
    },
  },
  {
    id: "classic_yhs",
    name: "原始默认",
    colors: {
      chart_bg: "#0b0e14",
      grid_color: "#1d2636",
      candle_up: "#10b981",
      candle_down: "#f43f5e",
      wick_up: "#10b981",
      wick_down: "#f43f5e",
      gamma_pos: "#1ec8f0",
      gamma_neg: "#f59e0b",
      gamma_opacity: 0.78,
      vanna_flip: "#4ade80",
      cex_buy: "#10b981",
      cex_sell: "#f43f5e",
      gex_call_wall: "#22d3ee",
      gex_put_wall: "#c084fc",
      gex_king: "#fbbf24",
      gex_flip: "#f59e0b",
      right_bar_pos: "#10b981",
      right_bar_neg: "#f43f5e",
      vwap: "#eab308",
      flow_vwap: "#fb923c",
      em_band: "#7494c4",
      c_net: "#22d3ee",
      p_net: "#a855f7",
      darkpool: "#60a5fa",
      ict_bull: "#10b981",
      ict_bear: "#f43f5e",
    },
  },
];

export const GRID_STYLE_OPTIONS = [
  { value: "solid", label: "实线" },
  { value: "dashed", label: "虚线" },
  { value: "dotted", label: "点线" },
  { value: "sparse_dotted", label: "稀疏点" },
];

export const LINE_SPAN_OPTIONS = [
  { value: "full", label: "全宽贯穿" },
  { value: "right", label: "右侧短线" },
  { value: "label_only", label: "仅留标签" },
];

export const LINE_STYLE_OPTIONS = [
  { value: "solid", label: "实线" },
  { value: "dashed", label: "虚线" },
  { value: "dotted", label: "点线" },
  { value: "diamond", label: "菱形虚线" },
  { value: "halo", label: "光晕实线" },
];

export const LINE_WIDTH_OPTIONS = [
  { value: 1, label: "1px" },
  { value: 1.5, label: "1.5px" },
  { value: 2, label: "2px" },
  { value: 2.5, label: "2.5px" },
  { value: 3, label: "3px" },
];

const STYLE_DEFAULTS = {
  grid_visible: true,
  grid_style: "solid",
  grid_opacity: 0.55,
  gex_king_span: "full",
  gex_king_style: "halo",
  gex_king_width: 2,
  gex_flip_span: "full",
  gex_flip_style: "solid",
  gex_flip_width: 1.8,
  gex_call_wall_span: "full",
  gex_call_wall_style: "diamond",
  gex_call_wall_width: 1.5,
  gex_put_wall_span: "full",
  gex_put_wall_style: "diamond",
  gex_put_wall_width: 1.5,
};

export const DEFAULT_THEME = { ...STYLE_DEFAULTS, ...BUILTIN_PRESETS[3].colors };

export const THEME_FIELD_GROUPS = [
  {
    title: "画布、方格线与 K 线",
    fields: [
      { key: "chart_bg", label: "背景色", type: "color" },
      { key: "grid_visible", label: "显示方格线", type: "checkbox" },
      { key: "grid_color", label: "方格线色", type: "color" },
      { key: "grid_style", label: "方格线型", type: "select", options: GRID_STYLE_OPTIONS },
      { key: "grid_opacity", label: "方格透明度", type: "range", min: 0.05, max: 1.0, step: 0.05 },
      { key: "candle_up", label: "阳线实体", type: "color" },
      { key: "candle_down", label: "阴线实体", type: "color" },
      { key: "wick_up", label: "阳线影线", type: "color" },
      { key: "wick_down", label: "阴线影线", type: "color" },
    ],
  },
  {
    title: "Gamma 热图与希腊字母",
    fields: [
      { key: "gamma_pos", label: "+Gamma 色", type: "color" },
      { key: "gamma_neg", label: "-Gamma 色", type: "color" },
      { key: "gamma_opacity", label: "热图透明度", type: "range", min: 0.2, max: 1.0, step: 0.02 },
      { key: "vanna_flip", label: "Vanna Flip", type: "color" },
      { key: "cex_buy", label: "CEX 被动买", type: "color" },
      { key: "cex_sell", label: "CEX 被动卖", type: "color" },
    ],
  },
  {
    title: "GEX 关键线与右轴柱",
    fields: [
      { key: "gex_king", label: "King 磁极", type: "line_style" },
      { key: "gex_flip", label: "GEX Flip", type: "line_style" },
      { key: "gex_call_wall", label: "Call Wall", type: "line_style" },
      { key: "gex_put_wall", label: "Put Wall", type: "line_style" },
      { key: "right_bar_pos", label: "右轴正柱", type: "color" },
      { key: "right_bar_neg", label: "右轴负柱", type: "color" },
    ],
  },
  {
    title: "VWAP / 波动锥 / 资金流",
    fields: [
      { key: "vwap", label: "SPX VWAP", type: "color" },
      { key: "flow_vwap", label: "Flow VWAP", type: "color" },
      { key: "em_band", label: "±1σ 波动锥", type: "color" },
      { key: "c_net", label: "C净 虚线", type: "color" },
      { key: "p_net", label: "P净 虚线", type: "color" },
    ],
  },
  {
    title: "暗池与 ICT",
    fields: [
      { key: "darkpool", label: "暗池水位", type: "color" },
      { key: "ict_bull", label: "ICT 多头", type: "color" },
      { key: "ict_bear", label: "ICT 空头", type: "color" },
    ],
  },
];

const VALID_GRID_STYLES = new Set(GRID_STYLE_OPTIONS.map((o) => o.value));
const VALID_LINE_SPANS = new Set(LINE_SPAN_OPTIONS.map((o) => o.value));
const VALID_LINE_STYLES = new Set(LINE_STYLE_OPTIONS.map((o) => o.value));

export function sanitizeTheme(raw) {
  const out = { ...DEFAULT_THEME };
  if (!raw || typeof raw !== "object") return out;
  for (const key of Object.keys(DEFAULT_THEME)) {
    if (key === "gamma_opacity") {
      const v = Number(raw[key]);
      if (Number.isFinite(v)) out[key] = Math.max(0.2, Math.min(1.0, Math.round(v * 100) / 100));
    } else if (key === "grid_opacity") {
      const v = Number(raw[key]);
      if (Number.isFinite(v)) out[key] = Math.max(0.05, Math.min(1.0, Math.round(v * 100) / 100));
    } else if (key === "grid_visible") {
      if (typeof raw[key] === "boolean") out[key] = raw[key];
    } else if (key === "grid_style") {
      if (VALID_GRID_STYLES.has(raw[key])) out[key] = raw[key];
    } else if (key.endsWith("_span")) {
      if (VALID_LINE_SPANS.has(raw[key])) out[key] = raw[key];
    } else if (key.endsWith("_style")) {
      if (VALID_LINE_STYLES.has(raw[key])) out[key] = raw[key];
    } else if (key.endsWith("_width")) {
      const v = Number(raw[key]);
      if (Number.isFinite(v)) out[key] = Math.max(0.8, Math.min(4.0, Math.round(v * 10) / 10));
    } else if (typeof raw[key] === "string" && /^#[0-9a-fA-F]{3,6}$/.test(raw[key].trim())) {
      out[key] = raw[key].trim();
    }
  }
  return out;
}

export function loadActiveThemeState() {
  try {
    const raw = window.localStorage.getItem(THEME_ACTIVE_KEY);
    if (!raw) return { activeId: "classic_yhs", colors: { ...DEFAULT_THEME } };
    const parsed = JSON.parse(raw);
    return {
      activeId: typeof parsed?.activeId === "string" ? parsed.activeId : "custom",
      colors: sanitizeTheme(parsed?.colors),
    };
  } catch (_err) {
    return { activeId: "classic_yhs", colors: { ...DEFAULT_THEME } };
  }
}

export function saveActiveThemeState(activeId, colors) {
  try {
    window.localStorage.setItem(
      THEME_ACTIVE_KEY,
      JSON.stringify({ activeId, colors: sanitizeTheme(colors) })
    );
  } catch (_err) {
    // ignore storage quota errors
  }
}

export function loadUserTemplates() {
  try {
    const raw = window.localStorage.getItem(THEME_TEMPLATES_KEY);
    if (!raw) return [];
    const arr = JSON.parse(raw);
    if (!Array.isArray(arr)) return [];
    return arr
      .filter((t) => t && typeof t.id === "string" && typeof t.name === "string")
      .map((t) => ({ id: t.id, name: t.name.slice(0, 32), colors: sanitizeTheme(t.colors) }));
  } catch (_err) {
    return [];
  }
}

export function saveUserTemplates(list) {
  try {
    window.localStorage.setItem(THEME_TEMPLATES_KEY, JSON.stringify(list));
  } catch (_err) {
    // ignore storage quota errors
  }
}

export class ThemeStudioPopover {
  constructor({ buttonEl, popoverEl, onThemeChange }) {
    this.buttonEl = buttonEl;
    this.popoverEl = popoverEl;
    this.onThemeChange = onThemeChange;
    const loaded = loadActiveThemeState();
    this.activeId = loaded.activeId;
    this.colors = loaded.colors;
    this.userTemplates = loadUserTemplates();
    this.selectedTemplateId = this.userTemplates.some((t) => t.id === this.activeId)
      ? this.activeId
      : "";
    this.isDirty = false;
    this._inputs = new Map();
    this._statusEl = null;
    this._btnUpdate = null;

    if (this.popoverEl) {
      this._render();
    }
    this._bindToggle();
  }

  getTheme() {
    return { ...this.colors };
  }

  _bindToggle() {
    if (!this.buttonEl || !this.popoverEl) return;
    this.buttonEl.addEventListener("click", (e) => {
      e.stopPropagation();
      const willOpen = this.popoverEl.classList.contains("hidden");
      this.popoverEl.classList.toggle("hidden", !willOpen);
      this.buttonEl.classList.toggle("on", willOpen);
      if (willOpen) this._reposition();
    });
    this.popoverEl.addEventListener("click", (e) => e.stopPropagation());
    document.addEventListener("click", () => {
      if (!this.popoverEl.classList.contains("hidden")) {
        this.popoverEl.classList.add("hidden");
        this.buttonEl.classList.remove("on");
      }
    });
  }

  _reposition() {
    if (!this.buttonEl || !this.popoverEl) return;
    const rect = this.buttonEl.getBoundingClientRect();
    const popW = Math.min(396, window.innerWidth - 16);
    const left = Math.max(8, Math.min(rect.left, window.innerWidth - popW - 8));
    const top = Math.min(rect.bottom + 6, window.innerHeight - 120);
    this.popoverEl.style.left = `${Math.round(left)}px`;
    this.popoverEl.style.top = `${Math.round(top)}px`;
    this.popoverEl.style.width = `${Math.round(popW)}px`;
  }

  _emit(nextId = this.activeId, { markDirty = false } = {}) {
    this.activeId = nextId;
    if (markDirty) {
      this.isDirty = Boolean(this.selectedTemplateId);
    }
    saveActiveThemeState(this.activeId, this.colors);
    this._syncControlValues();
    if (this.onThemeChange) this.onThemeChange({ ...this.colors });
  }

  _flashStatus(msg) {
    if (!this._statusEl) return;
    this._statusEl.textContent = msg;
    clearTimeout(this._statusTimer);
    this._statusTimer = setTimeout(() => {
      if (this._statusEl) this._statusEl.textContent = "";
    }, 2400);
  }

  _render() {
    this.popoverEl.innerHTML = "";

    const head = document.createElement("div");
    head.className = "theme-pop-head";
    head.innerHTML = `
      <span>🎨 配色与模版工作室</span>
      <span class="theme-pop-status" id="theme-pop-status"></span>
    `;
    this._statusEl = head.querySelector("#theme-pop-status");
    this.popoverEl.appendChild(head);

    // Built-in preset strip
    const presetRow = document.createElement("div");
    presetRow.className = "theme-preset-row";
    this._presetBtns = new Map();
    for (const p of BUILTIN_PRESETS) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "theme-preset-btn";
      btn.textContent = p.name;
      btn.addEventListener("click", () => {
        this.colors = sanitizeTheme(p.colors);
        this.selectedTemplateId = "";
        this.isDirty = false;
        this._emit(p.id);
        this._flashStatus(`已切换: ${p.name}`);
      });
      this._presetBtns.set(p.id, btn);
      presetRow.appendChild(btn);
    }
    this.popoverEl.appendChild(presetRow);

    // User template bar
    const tplRow = document.createElement("div");
    tplRow.className = "theme-tpl-row";
    this._tplSelect = document.createElement("select");
    this._tplSelect.className = "theme-tpl-select";
    this._tplSelect.addEventListener("change", () => {
      const id = this._tplSelect.value;
      const found = this.userTemplates.find((t) => t.id === id);
      if (found) {
        this.colors = sanitizeTheme(found.colors);
        this.selectedTemplateId = found.id;
        this.isDirty = false;
        this._emit(found.id);
        this._flashStatus(`已加载: ${found.name}`);
      } else {
        this.selectedTemplateId = "";
        this.isDirty = false;
        this._syncControlValues();
      }
    });

    const btnUpdate = document.createElement("button");
    btnUpdate.type = "button";
    btnUpdate.className = "ict-mini-btn theme-save-btn";
    btnUpdate.textContent = "保存";
    btnUpdate.title = "将当前所有颜色与线条样式保存到选中的已存模版";
    btnUpdate.addEventListener("click", () => {
      const id = this.selectedTemplateId || this._tplSelect.value;
      const found = this.userTemplates.find((t) => t.id === id);
      if (!found) {
        this._flashStatus("请先选择一个已存模版");
        return;
      }
      found.colors = sanitizeTheme(this.colors);
      saveUserTemplates(this.userTemplates);
      this.selectedTemplateId = found.id;
      this.isDirty = false;
      this._emit(found.id);
      this._flashStatus(`已保存更新: ${found.name}`);
    });
    this._btnUpdate = btnUpdate;

    const btnSave = document.createElement("button");
    btnSave.type = "button";
    btnSave.className = "ict-mini-btn";
    btnSave.textContent = "另存";
    btnSave.title = "另存为一个新的自定义模版";
    btnSave.addEventListener("click", () => {
      const name = window.prompt("输入新配色模版名称:", `我的配色 ${this.userTemplates.length + 1}`);
      if (!name || !name.trim()) return;
      const cleanName = name.trim().slice(0, 32);
      const existing = this.userTemplates.find((t) => t.name === cleanName);
      let id;
      if (existing) {
        existing.colors = sanitizeTheme(this.colors);
        id = existing.id;
      } else {
        id = `user_${Date.now()}`;
        this.userTemplates.push({ id, name: cleanName, colors: sanitizeTheme(this.colors) });
      }
      saveUserTemplates(this.userTemplates);
      this.selectedTemplateId = id;
      this.isDirty = false;
      this._rebuildTemplateOptions();
      this._emit(id);
      this._flashStatus(`已保存: ${cleanName}`);
    });

    const btnDel = document.createElement("button");
    btnDel.type = "button";
    btnDel.className = "ict-mini-btn";
    btnDel.textContent = "删除";
    btnDel.addEventListener("click", () => {
      const id = this.selectedTemplateId || this._tplSelect.value;
      if (!id) return;
      this.userTemplates = this.userTemplates.filter((t) => t.id !== id);
      saveUserTemplates(this.userTemplates);
      this.selectedTemplateId = "";
      this.isDirty = false;
      this._rebuildTemplateOptions();
      this._emit("custom");
      this._flashStatus("已删除模版");
    });

    const btnExport = document.createElement("button");
    btnExport.type = "button";
    btnExport.className = "ict-mini-btn";
    btnExport.textContent = "导出";
    btnExport.title = "导出当前配色 JSON 文件";
    btnExport.addEventListener("click", () => {
      const payload = JSON.stringify(
        {
          schema: "yhs_theme.v1",
          activeId: this.activeId,
          colors: this.colors,
          templates: this.userTemplates,
        },
        null,
        2
      );
      const blob = new Blob([payload], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `yhs-theme-${this.activeId || "custom"}.json`;
      a.click();
      URL.revokeObjectURL(url);
      this._flashStatus("已导出 JSON");
    });

    const fileInput = document.createElement("input");
    fileInput.type = "file";
    fileInput.accept = "application/json,.json";
    fileInput.style.display = "none";
    fileInput.addEventListener("change", async () => {
      const file = fileInput.files?.[0];
      if (!file) return;
      try {
        const text = await file.text();
        const parsed = JSON.parse(text);
        if (parsed?.colors) {
          this.colors = sanitizeTheme(parsed.colors);
        } else {
          this.colors = sanitizeTheme(parsed);
        }
        if (Array.isArray(parsed?.templates)) {
          const byId = new Map(this.userTemplates.map((t) => [t.id, t]));
          for (const t of parsed.templates) {
            if (t && typeof t.id === "string" && typeof t.name === "string") {
              byId.set(t.id, { id: t.id, name: t.name.slice(0, 32), colors: sanitizeTheme(t.colors) });
            }
          }
          this.userTemplates = [...byId.values()];
          saveUserTemplates(this.userTemplates);
          this._rebuildTemplateOptions();
        }
        this._emit(parsed?.activeId || "imported");
        this._flashStatus("导入成功");
      } catch (_err) {
        this._flashStatus("JSON 格式无效");
      } finally {
        fileInput.value = "";
      }
    });

    const btnImport = document.createElement("button");
    btnImport.type = "button";
    btnImport.className = "ict-mini-btn";
    btnImport.textContent = "导入";
    btnImport.addEventListener("click", () => fileInput.click());

    tplRow.append(this._tplSelect, btnUpdate, btnSave, btnDel, btnExport, btnImport, fileInput);
    this.popoverEl.appendChild(tplRow);

    // Grouped color pickers
    const body = document.createElement("div");
    body.className = "theme-groups-scroll";

    for (const grp of THEME_FIELD_GROUPS) {
      const sec = document.createElement("div");
      sec.className = "theme-group";
      const h4 = document.createElement("div");
      h4.className = "theme-group-title";
      h4.textContent = grp.title;
      sec.appendChild(h4);

      const grid = document.createElement("div");
      grid.className = "theme-field-grid";

      for (const f of grp.fields) {
        if (f.type === "line_style") {
          const row = document.createElement("div");
          row.className = "theme-field theme-field-wide theme-line-row";
          const span = document.createElement("span");
          span.className = "theme-line-label";
          span.textContent = f.label;

          const colInp = document.createElement("input");
          colInp.type = "color";
          colInp.className = "theme-color-inp";
          colInp.title = `${f.label} 颜色`;
          colInp.addEventListener("input", () => {
            this.colors[f.key] = colInp.value;
            this._emit("custom", { markDirty: true });
          });
          this._inputs.set(f.key, { inp: colInp, type: "color" });

          const makeSel = (subKey, opts, title, numeric = false) => {
            const sel = document.createElement("select");
            sel.className = "theme-select";
            sel.title = title;
            for (const o of opts) {
              const opt = document.createElement("option");
              opt.value = String(o.value);
              opt.textContent = o.label;
              sel.appendChild(opt);
            }
            sel.addEventListener("change", () => {
              this.colors[subKey] = numeric ? Number(sel.value) : sel.value;
              this._emit("custom", { markDirty: true });
            });
            this._inputs.set(subKey, { inp: sel, type: numeric ? "select_num" : "select" });
            return sel;
          };

          const spanSel = makeSel(`${f.key}_span`, LINE_SPAN_OPTIONS, `${f.label} 贯穿方式`);
          const styleSel = makeSel(`${f.key}_style`, LINE_STYLE_OPTIONS, `${f.label} 线型`);
          const widthSel = makeSel(`${f.key}_width`, LINE_WIDTH_OPTIONS, `${f.label} 线宽`, true);

          row.append(span, colInp, spanSel, styleSel, widthSel);
          grid.appendChild(row);
          continue;
        }

        const row = document.createElement("label");
        row.className = f.type === "range" ? "theme-field theme-field-wide" : "theme-field";
        const span = document.createElement("span");
        span.textContent = f.label;
        row.appendChild(span);

        if (f.type === "range") {
          const wrap = document.createElement("div");
          wrap.className = "theme-range-wrap";
          const inp = document.createElement("input");
          inp.type = "range";
          inp.min = String(f.min);
          inp.max = String(f.max);
          inp.step = String(f.step);
          const valLbl = document.createElement("b");
          valLbl.className = "num";
          inp.addEventListener("input", () => {
            this.colors[f.key] = Number(inp.value);
            valLbl.textContent = `${Math.round(this.colors[f.key] * 100)}%`;
            this._emit("custom", { markDirty: true });
          });
          wrap.append(inp, valLbl);
          row.appendChild(wrap);
          this._inputs.set(f.key, { inp, valLbl, type: "range" });
        } else if (f.type === "checkbox") {
          const inp = document.createElement("input");
          inp.type = "checkbox";
          inp.className = "theme-check-inp";
          inp.addEventListener("change", () => {
            this.colors[f.key] = Boolean(inp.checked);
            this._emit("custom", { markDirty: true });
          });
          row.appendChild(inp);
          this._inputs.set(f.key, { inp, type: "checkbox" });
        } else if (f.type === "select") {
          const sel = document.createElement("select");
          sel.className = "theme-select";
          for (const o of f.options || []) {
            const opt = document.createElement("option");
            opt.value = String(o.value);
            opt.textContent = o.label;
            sel.appendChild(opt);
          }
          sel.addEventListener("change", () => {
            this.colors[f.key] = sel.value;
            this._emit("custom", { markDirty: true });
          });
          row.appendChild(sel);
          this._inputs.set(f.key, { inp: sel, type: "select" });
        } else {
          const inp = document.createElement("input");
          inp.type = "color";
          inp.className = "theme-color-inp";
          inp.addEventListener("input", () => {
            this.colors[f.key] = inp.value;
            this._emit("custom", { markDirty: true });
          });
          row.appendChild(inp);
          this._inputs.set(f.key, { inp, type: "color" });
        }
        grid.appendChild(row);
      }

      sec.appendChild(grid);
      body.appendChild(sec);
    }

    this.popoverEl.appendChild(body);
    this._rebuildTemplateOptions();
    this._syncControlValues();
  }

  _rebuildTemplateOptions() {
    if (!this._tplSelect) return;
    this._tplSelect.innerHTML = "";
    const defOpt = document.createElement("option");
    defOpt.value = "";
    defOpt.textContent = this.userTemplates.length ? "选择已存模版..." : "暂无自定义模版";
    this._tplSelect.appendChild(defOpt);
    for (const t of this.userTemplates) {
      const opt = document.createElement("option");
      opt.value = t.id;
      opt.textContent = t.name;
      this._tplSelect.appendChild(opt);
    }
  }

  _syncControlValues() {
    for (const [id, btn] of this._presetBtns.entries()) {
      btn.classList.toggle("active", id === this.activeId);
    }
    if (this._tplSelect) {
      const targetTplId = this.selectedTemplateId || this.activeId;
      const hasUser = this.userTemplates.some((t) => t.id === targetTplId);
      this._tplSelect.value = hasUser ? targetTplId : "";
      if (this._btnUpdate) {
        this._btnUpdate.disabled = !hasUser;
        this._btnUpdate.classList.toggle("dirty", hasUser && this.isDirty);
        this._btnUpdate.textContent = hasUser && this.isDirty ? "保存*" : "保存";
      }
    }
    for (const [key, meta] of this._inputs.entries()) {
      if (meta.type === "range") {
        const v = Number(this.colors[key] ?? DEFAULT_THEME[key] ?? 0.75);
        meta.inp.value = String(v);
        meta.valLbl.textContent = `${Math.round(v * 100)}%`;
      } else if (meta.type === "checkbox") {
        meta.inp.checked = Boolean(this.colors[key]);
      } else if (meta.type === "select" || meta.type === "select_num") {
        const val = this.colors[key] ?? DEFAULT_THEME[key];
        const strVal = String(val);
        if (meta.type === "select_num") {
          // Match nearest option value (e.g. 1.8 -> "2" if not exact)
          const opts = Array.from(meta.inp.options).map((o) => Number(o.value));
          const nearest = opts.reduce((a, b) => (Math.abs(b - Number(val)) < Math.abs(a - Number(val)) ? b : a), opts[0]);
          meta.inp.value = String(nearest);
        } else {
          meta.inp.value = strVal;
        }
      } else {
        meta.inp.value = this.colors[key] || "#ffffff";
      }
    }
  }
}
