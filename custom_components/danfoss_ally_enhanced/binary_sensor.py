"""Optional read-only window and actuator diagnostics."""

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant, callback, split_entity_id
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from . import AllyConfigEntry
from .const import CONF_SOURCE, DOMAIN
from .protocol import valve_alarm, window_open
from .runtime import Thermostat


async def async_setup_entry(
    hass: HomeAssistant, entry: AllyConfigEntry, async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Add diagnostics only when an equivalent entity isn't already registered."""
    source = entry.runtime_data
    assert source.device_id
    registry = er.async_get(hass)
    native = registry.async_get(entry.data[CONF_SOURCE])
    assert native is not None
    _, object_id = split_entity_id(native.entity_id)
    existing = [
        item for item in er.async_entries_for_device(registry, source.device_id)
        if item.domain == "binary_sensor" and item.platform != DOMAIN and not item.disabled
    ]
    entities = []
    if not any((item.device_class or item.original_device_class) == BinarySensorDeviceClass.WINDOW or "window_open" in item.unique_id for item in existing):
        entities.append(AllyDiagnostic(
            source, "window_open", BinarySensorDeviceClass.WINDOW,
            f"binary_sensor.{object_id}_native_window_open",
        ))
    if "status" in source.ids and not any("valve_alarm" in item.unique_id for item in existing):
        entities.append(AllyDiagnostic(
            source, "valve_alarm", BinarySensorDeviceClass.PROBLEM,
            f"binary_sensor.{object_id}_valve_alarm",
        ))
    async_add_entities(entities)


class AllyDiagnostic(BinarySensorEntity):
    """Translate a native report without sending any commands."""

    _attr_has_entity_name = True
    _attr_should_poll = False
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(
        self, source: Thermostat, key: str, device_class: BinarySensorDeviceClass, suggested_entity_id: str,
    ) -> None:
        self.source = source
        self.device_entry = source.device
        self._attr_unique_id = f"{source.ieee}_{key}_enhanced"
        self._attr_translation_key = key
        self._attr_device_class = device_class
        # Core uses this only as a suggestion and preserves registered IDs.
        self.entity_id = suggested_entity_id
        self._key = key
        self._last_reading: bool | None = None

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self._last_reading = self.is_on
        self.async_on_remove(self.source.listen(self._source_updated))

    @callback
    def _source_updated(self, _source_report: bool) -> None:
        reading = self.is_on
        if reading != self._last_reading:
            self._last_reading = reading
            self.async_write_ha_state()

    @property
    def available(self) -> bool:
        return self.is_on is not None

    @property
    def is_on(self) -> bool | None:
        if self.source.state(CONF_SOURCE) is None:
            return None
        if self._key == "window_open":
            return window_open(self.source.text("internal"), self.source.text("external"))
        return valve_alarm(self.source.text("status"))
