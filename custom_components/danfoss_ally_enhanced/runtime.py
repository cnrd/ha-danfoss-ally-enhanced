"""Shared subscriptions for one physical thermostat."""

from collections.abc import Callable

from homeassistant.components import mqtt
from homeassistant.components.climate import ATTR_HVAC_ACTION, HVACAction
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_RESTORED,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
    Platform,
)
from homeassistant.core import Event, HomeAssistant, State, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.device import async_entity_id_to_device
from homeassistant.helpers.event import (
    async_track_state_change_event,
    async_track_state_report_event,
)

from .const import (
    CONF_CLOSE_DELAY,
    CONF_CONTACTS,
    CONF_EXTERNAL,
    CONF_FORWARD,
    CONF_OPEN_DELAY,
    CONF_SOURCE,
    CONF_WINDOW,
    DEFAULT_WINDOW_DELAY,
)
from .forwarding import ExternalTemperature
from .protocol import CLIMATE_UID, number
from .window import WindowCoordinator

RELATED = {
    "demand": ("sensor", "pi_heating_demand"),
    "internal": ("sensor", "window_open_internal"),
    "external": ("switch", "switch_window_open_external"),
    "adaptation": ("sensor", "adaptation_run_status"),
    "mounted": ("binary_sensor", "mounted_mode_active"),
    "status": ("sensor", "system_status_code"),
    "scheduled_setpoint": ("number", "occupied_heating_setpoint_scheduled"),
}
FORWARDING_ENTITIES = {
    "cover": ("switch", "switch_radiator_covered"),
    "external_temperature": ("number", "external_measured_room_sensor"),
}


@callback
def ally_source(hass: HomeAssistant, entity_id: str) -> er.RegistryEntry | None:
    """Validate the registered MQTT climate and its physical device."""
    registry = er.async_get(hass)
    resolved = er.async_resolve_entity_id(registry, entity_id)
    source = registry.async_get(resolved) if resolved else None
    if (
        source is None or source.disabled or source.domain != "climate"
        or source.platform != "mqtt" or not CLIMATE_UID.fullmatch(source.unique_id)
    ):
        return None
    device = async_entity_id_to_device(hass, source.id)
    if (
        device is None or (device.manufacturer or "").lower() != "danfoss"
        or not (
            device.model_id in {"014G2461", "014G2463"}
            or device.model in {"Ally thermostat", "014G2461", "014G2463"}
        )
    ):
        return None
    return source


class Thermostat:
    """Resolve stable registry references for the native entities."""

    def __init__(
        self, hass: HomeAssistant, source: er.RegistryEntry, entry: ConfigEntry,
    ) -> None:
        self.hass = hass
        self.registry = er.async_get(hass)
        self.source_uuid = source.id
        match = CLIMATE_UID.fullmatch(source.unique_id)
        assert match is not None
        self.ieee = match[1]
        self.device_id = source.device_id
        self.device = async_entity_id_to_device(hass, source.id)
        self.external_uuid = entry.options.get(CONF_EXTERNAL)
        self.loaded_platforms: list[Platform] = []
        self.ids: dict[str, str] = {}
        self._disabled: dict[str, str] = {}
        self._listeners: list[Callable[[bool], None]] = []
        self._stop: list[Callable[[], None]] = []
        self._untrack: Callable[[], None] | None = None
        self._untrack_report: Callable[[], None] | None = None
        self._mqtt_connected = False
        self.forwarder = (
            ExternalTemperature(hass, entry, self._forwarding_prerequisites)
            if entry.options.get(CONF_FORWARD) else None
        )
        self.window = (
            WindowCoordinator(
                hass, entry, entry.options.get(CONF_CONTACTS, []),
                entry.options.get(CONF_OPEN_DELAY, DEFAULT_WINDOW_DELAY),
                entry.options.get(CONF_CLOSE_DELAY, DEFAULT_WINDOW_DELAY),
                self._window_prerequisites, lambda: self.text("internal"),
            ) if entry.options.get(CONF_WINDOW) else None
        )

    @callback
    def start(self) -> None:
        """Listen to registry, native states and broker connection status."""
        self._mqtt_connected = mqtt.is_connected(self.hass)
        self._bind_states()
        self._stop.append(self.hass.bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, self._registry_changed))
        self._stop.append(mqtt.async_subscribe_connection_status(self.hass, self._connection))
        if self.forwarder:
            self.forwarder.reconcile()
        if self.window:
            self.window.bind()
            self.window.reconcile()

    @callback
    def close(self) -> None:
        """Stop all runtime subscriptions."""
        if self.forwarder:
            self.forwarder.close()
        if self.window:
            self.window.close()
        for unsubscribe in self._stop:
            unsubscribe()
        self._stop.clear()
        if self._untrack:
            self._untrack()
            self._untrack = None
        if self._untrack_report:
            self._untrack_report()
            self._untrack_report = None

    @callback
    def listen(self, listener: Callable[[bool], None]) -> Callable[[], None]:
        """Attach an entity state writer."""
        self._listeners.append(listener)
        return lambda: self._listeners.remove(listener)

    @callback
    def _notify(self, source_report: bool = False) -> None:
        for listener in self._listeners:
            listener(source_report)

    @callback
    def _connection(self, connected: bool) -> None:
        self._mqtt_connected = connected
        self._notify()
        if self.forwarder:
            self.forwarder.reconcile()
        if self.window:
            self.window.reconcile()

    @callback
    def _registry_changed(self, event: Event) -> None:
        entity_id = event.data["entity_id"]
        item = self.registry.async_get(entity_id)
        if (
            entity_id in self.ids.values()
            or entity_id in self._disabled.values()
            or event.data.get("old_entity_id") in self.ids.values()
            or (item and (item.id in (self.source_uuid, self.external_uuid)
                          or (item.device_id == self.device_id and item.platform == "mqtt")))
        ):
            self._bind_states()
            self._notify()
            if self.forwarder:
                self.forwarder.reconcile()
        if self.window:
            self.window.bind()
            self.window.reconcile()

    @callback
    def _bind_states(self) -> None:
        ids = {}
        for key, uuid in ((CONF_SOURCE, self.source_uuid), (CONF_EXTERNAL, self.external_uuid)):
            if (
                uuid and (item := self.registry.async_get(uuid)) and not item.disabled
                and (key != CONF_SOURCE or item.device_id == self.device_id)
            ):
                ids[key] = item.entity_id
        related = RELATED | FORWARDING_ENTITIES if self.forwarder else RELATED
        disabled = {}
        for key, (domain, prop) in related.items():
            unique_id = f"{self.ieee}_{prop}_zigbee2mqtt"
            if (
                (entity_id := self.registry.async_get_entity_id(domain, "mqtt", unique_id))
                and (item := self.registry.async_get(entity_id))
                and item.device_id == self.device_id
            ):
                if item.disabled:
                    disabled[key] = entity_id
                else:
                    ids[key] = entity_id
        self._disabled = disabled
        if ids == self.ids:
            return
        self.ids = ids
        if self.forwarder:
            self.forwarder.bind(ids.get(CONF_EXTERNAL))
        if self._untrack:
            self._untrack()
            self._untrack = None
        if tracked := {entity_id for key, entity_id in ids.items() if key != CONF_EXTERNAL}:
            self._untrack = async_track_state_change_event(self.hass, tracked, self._state_changed)
        if self._untrack_report:
            self._untrack_report()
            self._untrack_report = None
        if source_id := ids.get(CONF_SOURCE):
            self._untrack_report = async_track_state_report_event(
                self.hass, source_id, self._source_reported
            )

    @callback
    def _source_reported(self, event: Event) -> None:
        # Core emits this for an identical write, not for a changed state.
        self._notify(source_report=True)

    def state(self, key: str) -> State | None:
        """Read an available source or related entity."""
        if (
            (entity_id := self.ids.get(key)) and (state := self.hass.states.get(entity_id))
            and state.state not in (STATE_UNKNOWN, STATE_UNAVAILABLE)
        ):
            return state
        return None

    def text(self, key: str) -> str | None:
        """Read related entity state as text."""
        return state.state if (state := self.state(key)) else None

    @callback
    def _state_changed(self, event: Event) -> None:
        entity_id = event.data["entity_id"]
        is_source = entity_id == self.ids.get(CONF_SOURCE)
        if entity_id not in (self.ids.get("cover"), self.ids.get("external_temperature"), self.ids.get("scheduled_setpoint")):
            self._notify(source_report=is_source)
        if self.forwarder and (is_source or entity_id in (self.ids.get("cover"), self.ids.get("external_temperature"))):
            self.forwarder.reconcile()
        if self.window and (is_source or entity_id == self.ids.get("external")):
            self.window.reconcile()

    @property
    def connected(self) -> bool:
        """Guard the interval before Core updates the native availability state."""
        return self._mqtt_connected and mqtt.is_connected(self.hass)

    def command_entity_issue(self, key: str) -> str | None:
        """Explain why a native command entity cannot be used."""
        if key in self._disabled:
            return f"{key}_disabled"
        if key not in self.ids:
            return f"{key}_missing"
        if not (state := self.state(key)) or state.attributes.get(ATTR_RESTORED):
            return f"{key}_unavailable"
        return None

    def _window_prerequisites(self) -> tuple[str | None, str | None, str | None]:
        source = self.state(CONF_SOURCE)
        reported = self.text("external")
        if not self.connected:
            reason = "mqtt_disconnected"
        elif not source or source.attributes.get(ATTR_RESTORED):
            reason = "native_climate_unavailable"
        else:
            reason = self.command_entity_issue("external") or (
                "external_state_invalid" if reported not in ("on", "off") else None
            )
        return self.ids.get("external"), reported if reported in ("on", "off") else None, reason

    def _forwarding_prerequisites(self) -> tuple[str | None, str | None, str | None]:
        cover = self.state("cover")
        mode = cover.state if cover and not cover.attributes.get(ATTR_RESTORED) and cover.state in ("on", "off") else None
        source = self.state(CONF_SOURCE)
        if not self.connected:
            reason = "mqtt_disconnected"
        elif not source or source.attributes.get(ATTR_RESTORED):
            # Zigbee2MQTT's native climate availability combines bridge and
            # device availability when the latter is enabled on the bridge.
            reason = "native_climate_unavailable"
        else:
            reason = (self.command_entity_issue("cover") or ("unknown_cover_mode" if mode is None else None)
                      or self.command_entity_issue("external_temperature"))
        return self.ids.get("external_temperature"), mode, reason

    def heating_block(self) -> str | None:
        """Return the highest-priority confirmed native heating block."""
        if not self._mqtt_connected or not self.state(CONF_SOURCE):
            return None
        if self.text("mounted") == "on":
            return "mounted_mode"
        if self.text("internal") in {"open", "external_open"}:
            return "window"
        return None

    def valve_demand(self) -> float | None:
        """Return native PI demand, or binary operating demand during adaptation."""
        if not self._mqtt_connected or not (source := self.state(CONF_SOURCE)):
            return None
        if self.text("adaptation") in {"in_progress", "lost_in_progress"}:
            match source.attributes.get(ATTR_HVAC_ACTION):
                case HVACAction.HEATING:
                    return 100.0
                case HVACAction.IDLE:
                    return 0.0
                case _:
                    return None
        value = number(self.text("demand"))
        return value if value is not None and 0 <= value <= 100 else None
