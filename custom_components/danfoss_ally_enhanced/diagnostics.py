"""Redacted integration diagnostics, generated only when requested."""

from homeassistant.core import HomeAssistant

from . import AllyConfigEntry
from .const import CONF_CONTACTS, CONF_FORWARD, CONF_WINDOW


async def async_get_config_entry_diagnostics(hass: HomeAssistant, entry: AllyConfigEntry) -> dict:
    """Return only explicitly allowed runtime fields, never identifiers or topics."""
    runtime = getattr(entry, "runtime_data", None)
    enabled = bool(entry.options.get(CONF_FORWARD))
    forwarder = runtime.forwarder if runtime else None
    window = runtime.window if runtime else None
    coordinate = bool(entry.options.get(CONF_WINDOW))
    return {
        "external_temperature": forwarder.diagnostics() if forwarder else {
            "enabled": enabled,
            "status": "suspended" if enabled else "disabled",
            "suspension_reason": "runtime_not_loaded" if enabled else None,
        },
        "window_coordination": window.diagnostics() if window else {
            "enabled": coordinate,
            "status": "suspended" if coordinate else "disabled",
            "reason": "runtime_not_loaded" if coordinate else None,
            "configured_contacts": len(entry.options.get(CONF_CONTACTS, [])),
        },
    }
