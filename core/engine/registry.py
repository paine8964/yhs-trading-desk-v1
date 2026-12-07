"""IndicatorPlugin protocol and isolated PluginRegistry for Layer-2 CoreEngine."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class IndicatorPlugin(Protocol):
    """Protocol implemented by each independent overlay/indicator snapshot producer."""

    plugin_id: str

    def reset(self) -> None:
        """Reset internal plugin state."""
        ...

    def snapshot(self, ticker: str, params: dict[str, Any]) -> dict[str, Any]:
        """Produce an immutable JSON-ready overlay payload for `ticker`."""
        ...


class PluginRegistry:
    """Stores independent IndicatorPlugin instances keyed by unique `plugin_id`."""

    def __init__(self) -> None:
        self._plugins: dict[str, IndicatorPlugin] = {}

    def register(self, plugin: IndicatorPlugin) -> None:
        """Register an IndicatorPlugin under its unique `plugin_id`."""
        pid = getattr(plugin, "plugin_id", "").strip()
        if not pid:
            raise ValueError("IndicatorPlugin must define a non-empty plugin_id")
        if pid in self._plugins:
            raise ValueError(f"Duplicate plugin_id {pid!r} already registered")
        self._plugins[pid] = plugin

    def get(self, plugin_id: str) -> IndicatorPlugin | None:
        """Return the registered plugin for `plugin_id`, or None if absent."""
        return self._plugins.get(plugin_id)

    def plugin_ids(self) -> list[str]:
        """Return registered plugin IDs in registration order."""
        return list(self._plugins.keys())

    def reset_all(self) -> None:
        """Reset all registered plugins."""
        for plugin in self._plugins.values():
            plugin.reset()

    def snapshot_all(
        self, ticker: str, params: dict[str, Any] | None = None
    ) -> dict[str, dict[str, Any]]:
        """Collect namespaced overlay snapshots across every registered plugin."""
        resolved_params = params or {}
        return {
            pid: plugin.snapshot(ticker, resolved_params)
            for pid, plugin in self._plugins.items()
        }
