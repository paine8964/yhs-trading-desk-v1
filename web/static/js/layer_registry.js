/**
 * Modular per-indicator LayerRegistry with localStorage persistence.
 * Key: yhs_war_room_layers_v1
 */

export const LAYER_STORAGE_KEY = "yhs_war_room_layers_v1";

export class LayerRegistry {
  constructor(storageKey = LAYER_STORAGE_KEY) {
    this.storageKey = storageKey;
    this._layers = new Map();
    this._state = this._loadPersistedState();
    this._toolbarContainer = null;
  }

  _loadPersistedState() {
    try {
      const raw = window.localStorage.getItem(this.storageKey);
      if (!raw) return {};
      const parsed = JSON.parse(raw);
      return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
    } catch (_err) {
      return {};
    }
  }

  _savePersistedState() {
    try {
      window.localStorage.setItem(this.storageKey, JSON.stringify(this._state));
    } catch (_err) {
      // Ignore storage quota or private-mode errors safely.
    }
  }

  register(id, { label, group = "chart", defaultOn = true, onToggle = null, title = "" }) {
    if (!id || typeof id !== "string") {
      throw new Error(`Invalid layer id: ${id}`);
    }
    const hasSaved = Object.prototype.hasOwnProperty.call(this._state, id);
    const enabled = hasSaved ? Boolean(this._state[id]) : Boolean(defaultOn);
    this._state[id] = enabled;

    const entry = {
      id,
      label: label || id,
      group,
      defaultOn: Boolean(defaultOn),
      onToggle: typeof onToggle === "function" ? onToggle : null,
      title: title || label || id,
      enabled,
    };
    this._layers.set(id, entry);
    return entry;
  }

  isEnabled(id) {
    const entry = this._layers.get(id);
    if (!entry) return false;
    return Boolean(entry.enabled);
  }

  setEnabled(id, enabled, { silent = false } = {}) {
    const entry = this._layers.get(id);
    if (!entry) return false;
    const next = Boolean(enabled);
    entry.enabled = next;
    this._state[id] = next;
    this._savePersistedState();
    this._syncChipDom(id, next);
    if (!silent && entry.onToggle) {
      entry.onToggle(next, id);
    }
    return next;
  }

  toggle(id) {
    return this.setEnabled(id, !this.isEnabled(id));
  }

  getAll() {
    return Array.from(this._layers.values());
  }

  _syncChipDom(id, enabled) {
    if (!this._toolbarContainer) return;
    const btn = this._toolbarContainer.querySelector(`[data-layer-id="${id}"]`);
    if (!btn) return;
    btn.classList.toggle("on", enabled);
    btn.setAttribute("aria-pressed", enabled ? "true" : "false");
  }

  renderToolbar(container) {
    if (!container) return;
    this._toolbarContainer = container;
    container.textContent = "";

    for (const layer of this._layers.values()) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `layer-chip${layer.enabled ? " on" : ""}`;
      btn.dataset.layerId = layer.id;
      btn.dataset.group = layer.group;
      btn.setAttribute("aria-pressed", layer.enabled ? "true" : "false");
      btn.title = layer.title;

      const dot = document.createElement("span");
      dot.className = "chip-dot";
      const text = document.createElement("span");
      text.textContent = layer.label;

      btn.appendChild(dot);
      btn.appendChild(text);
      btn.addEventListener("click", () => {
        this.toggle(layer.id);
      });
      container.appendChild(btn);
    }
  }
}
