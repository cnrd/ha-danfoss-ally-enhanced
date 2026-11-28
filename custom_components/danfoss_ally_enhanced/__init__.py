"""Danfoss Ally Enhanced config-entry lifecycle."""

from homeassistant.components import mqtt
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady

from .const import CONF_DIAGNOSTICS, CONF_SOURCE
from .runtime import Thermostat, ally_source

type AllyConfigEntry = ConfigEntry[Thermostat]


def platforms(entry: AllyConfigEntry) -> list[Platform]:
    """Return the platforms enabled for this entry."""
    return [Platform.CLIMATE, Platform.BINARY_SENSOR] if entry.options.get(CONF_DIAGNOSTICS) else [Platform.CLIMATE]


async def async_setup_entry(hass: HomeAssistant, entry: AllyConfigEntry) -> bool:
    """Set up one adapter without creating a device."""
    if not (source := ally_source(hass, entry.data[CONF_SOURCE])):
        raise ConfigEntryNotReady("The registered Danfoss Ally source is missing or disabled")
    if not await mqtt.async_wait_for_mqtt_client(hass):
        raise ConfigEntryNotReady("Home Assistant MQTT is not ready")
    mqtt_entry = hass.config_entries.async_get_entry(source.config_entry_id or "")
    prefix = mqtt_entry.options.get("discovery_prefix", "homeassistant") if mqtt_entry else "homeassistant"
    runtime = entry.runtime_data = Thermostat(hass, source, dict(entry.options))
    runtime.loaded_platforms = platforms(entry)
    entry.async_on_unload(runtime.close)
    await runtime.async_start(prefix)
    await hass.config_entries.async_forward_entry_setups(entry, runtime.loaded_platforms)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: AllyConfigEntry) -> bool:
    """Unload adapter entities and let the config entry clean up subscriptions."""
    # OptionsFlowWithReload may already have changed options at this point.
    return await hass.config_entries.async_unload_platforms(entry, entry.runtime_data.loaded_platforms)
