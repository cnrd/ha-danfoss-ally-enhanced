"""Shared subscriptions for one physical thermostat."""

from collections.abc import Callable
from datetime import datetime
from typing import Any

from homeassistant.components import mqtt
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN, Platform
from homeassistant.core import Event, HomeAssistant, State, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.device import async_entity_id_to_device
from homeassistant.helpers.event import (
    async_call_later,
    async_track_state_change_event,
    async_track_state_report_event,
)
from homeassistant.util import dt as dt_util

from .const import CONF_EXTERNAL, CONF_SOURCE, CONF_TOPIC, VALVE_MAX_AGE
from .protocol import CLIMATE_UID, discovery_topic, number

RELATED = {
    "demand": ("sensor", "pi_heating_demand"),
    "internal": ("sensor", "window_open_internal"),
    "external": ("switch", "switch_window_open_external"),
    "adaptation": ("sensor", "adaptation_run_status"),
    "status": ("sensor", "system_status_code"),
}
DEMAND_BINDINGS = (CONF_SOURCE, "demand", "internal", "external", "adaptation")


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
    """Resolve stable registry references and keep discovery current."""

    def __init__(
        self, hass: HomeAssistant, source: er.RegistryEntry, options: dict[str, Any]
    ) -> None:
        self.hass = hass
        self.registry = er.async_get(hass)
        self.source_uuid = source.id
        self.source_unique_id = source.unique_id
        match = CLIMATE_UID.fullmatch(source.unique_id)
        assert match is not None
        self.ieee = match[1]
        self.device_id = source.device_id
        self.device = async_entity_id_to_device(hass, source.id)
        self.external_uuid = options.get(CONF_EXTERNAL)
        self.override = options.get(CONF_TOPIC)
        self.loaded_platforms: list[Platform] = []
        self.ids: dict[str, str] = {}
        self._topics: dict[str, str] = {}
        self._listeners: list[Callable[[bool], None]] = []
        self._stop: list[Callable[[], None]] = []
        self._untrack: Callable[[], None] | None = None
        self._untrack_report: Callable[[], None] | None = None
        self._expire: Callable[[], None] | None = None
        self._demand_changed_at: datetime | None = None

    @property
    def topic(self) -> str | None:
        """Return the override or unambiguous, currently advertised topic."""
        topics = set(self._topics.values())
        return self.override or (next(iter(topics)) if len(topics) == 1 else None)

    async def async_start(self, discovery_prefix: str) -> None:
        """Listen to registry, source states and only this device's discovery."""
        self._bind_states()
        self._stop.append(self.hass.bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, self._registry_changed))
        self._stop.append(mqtt.async_subscribe_connection_status(self.hass, self._connection))
        if not self.override:
            for topic in (
                f"{discovery_prefix}/climate/{self.ieee}/+/config",
                f"{discovery_prefix}/device/{self.ieee}/config",
            ):
                self._stop.append(await mqtt.async_subscribe(self.hass, topic, self._discovery))

    @callback
    def close(self) -> None:
        """Stop all runtime subscriptions."""
        for unsubscribe in self._stop:
            unsubscribe()
        self._stop.clear()
        if self._untrack:
            self._untrack()
            self._untrack = None
        if self._untrack_report:
            self._untrack_report()
            self._untrack_report = None
        self._reset_demand()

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
        if not connected:
            # Retained discovery is replayed by Core's MQTT resubscription.
            # Do not send to a pre-disconnect name if it changed meanwhile.
            self._topics.clear()
            self._reset_demand()
        self._notify()

    @callback
    def _discovery(self, message: mqtt.ReceiveMessage) -> None:
        previous = self.topic
        if topic := discovery_topic(message.payload, self.source_unique_id):
            self._topics[message.topic] = topic
        else:
            self._topics.pop(message.topic, None)
        if self.topic != previous:
            self._reset_demand()
            self._notify()

    @callback
    def _registry_changed(self, event: Event) -> None:
        entity_id = event.data["entity_id"]
        item = self.registry.async_get(entity_id)
        if (
            entity_id in self.ids.values()
            or event.data.get("old_entity_id") in self.ids.values()
            or (item and (item.id in (self.source_uuid, self.external_uuid)
                          or (item.device_id == self.device_id and item.platform == "mqtt")))
        ):
            self._bind_states()
            self._notify()

    @callback
    def _bind_states(self) -> None:
        ids = {}
        for key, uuid in ((CONF_SOURCE, self.source_uuid), (CONF_EXTERNAL, self.external_uuid)):
            if (
                uuid and (item := self.registry.async_get(uuid)) and not item.disabled
                and (key != CONF_SOURCE or item.device_id == self.device_id)
            ):
                ids[key] = item.entity_id
        for key, (domain, prop) in RELATED.items():
            unique_id = f"{self.ieee}_{prop}_zigbee2mqtt"
            if (
                (entity_id := self.registry.async_get_entity_id(domain, "mqtt", unique_id))
                and (item := self.registry.async_get(entity_id)) and not item.disabled
                and item.device_id == self.device_id
            ):
                ids[key] = entity_id
        if ids == self.ids:
            return
        if any(ids.get(key) != self.ids.get(key) for key in DEMAND_BINDINGS):
            self._reset_demand()
        self.ids = ids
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
        if not self.state(CONF_SOURCE) or not self._regulating():
            self._reset_demand()
        elif event.data["entity_id"] == self.ids.get("demand"):
            old, new = (event.data.get(key) for key in ("old_state", "new_state"))
            old_value = number(old.state) if old else None
            new_value = number(new.state) if new else None
            if new_value is None or not 0 <= new_value <= 100:
                self._reset_demand()
            elif old_value is not None and 0 <= old_value <= 100 and old_value != new_value:
                self._reset_demand()
                self._demand_changed_at = new.last_changed
                self._expire = async_call_later(self.hass, VALVE_MAX_AGE, self._expire_demand)
        self._notify(source_report=event.data["entity_id"] == self.ids.get(CONF_SOURCE))

    @callback
    def _reset_demand(self) -> None:
        if self._expire:
            self._expire()
            self._expire = None
        self._demand_changed_at = None

    @callback
    def _expire_demand(self, _: datetime) -> None:
        self._expire = None
        self._demand_changed_at = None
        self._notify()

    def valve_demand(self) -> float | None:
        """Return recently changed demand during normal regulation only."""
        if (
            not self.state(CONF_SOURCE) or not self._demand_changed_at
            or dt_util.utcnow() - self._demand_changed_at >= VALVE_MAX_AGE
            or not self._regulating()
        ):
            return None
        value = number(self.text("demand"))
        return value if value is not None and 0 <= value <= 100 else None

    def _regulating(self) -> bool:
        return (
            self.text("internal") == "closed" and self.text("external") == "off"
            and self.text("adaptation") in {"none", "found"}
        )
