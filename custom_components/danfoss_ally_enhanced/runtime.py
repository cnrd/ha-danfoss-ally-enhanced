"""Shared subscriptions for one physical thermostat."""

from collections.abc import Callable

from homeassistant.components import mqtt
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

from .const import CONF_EXTERNAL, CONF_FORWARD, CONF_SOURCE, CONF_TOPIC
from .forwarding import ExternalTemperature
from .protocol import CLIMATE_UID, discovery_topic, number

RELATED = {
    "demand": ("sensor", "pi_heating_demand"),
    "internal": ("sensor", "window_open_internal"),
    "external": ("switch", "switch_window_open_external"),
    "adaptation": ("sensor", "adaptation_run_status"),
    "mounted": ("binary_sensor", "mounted_mode_active"),
    "status": ("sensor", "system_status_code"),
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
    """Resolve stable registry references and keep discovery current."""

    def __init__(
        self, hass: HomeAssistant, source: er.RegistryEntry, entry: ConfigEntry,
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
        self.external_uuid = entry.options.get(CONF_EXTERNAL)
        self.override = entry.options.get(CONF_TOPIC)
        self.loaded_platforms: list[Platform] = []
        self.ids: dict[str, str] = {}
        self._topics: dict[str, str] = {}
        self._listeners: list[Callable[[bool], None]] = []
        self._stop: list[Callable[[], None]] = []
        self._untrack: Callable[[], None] | None = None
        self._untrack_report: Callable[[], None] | None = None
        self._mqtt_connected = False
        self.forwarder = (
            ExternalTemperature(hass, entry, self._forwarding_prerequisites)
            if entry.options.get(CONF_FORWARD) else None
        )

    @property
    def topic(self) -> str | None:
        """Return the override or unambiguous, currently advertised topic."""
        topics = set(self._topics.values())
        return self.override or (next(iter(topics)) if len(topics) == 1 else None)

    async def async_start(self, discovery_prefix: str) -> None:
        """Listen to registry, source states and only this device's discovery."""
        self._bind_states()
        self._mqtt_connected = mqtt.is_connected(self.hass)
        self._stop.append(self.hass.bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, self._registry_changed))
        self._stop.append(mqtt.async_subscribe_connection_status(self.hass, self._connection))
        if not self.override:
            for topic in (
                f"{discovery_prefix}/climate/{self.ieee}/+/config",
                f"{discovery_prefix}/device/{self.ieee}/config",
            ):
                self._stop.append(await mqtt.async_subscribe(self.hass, topic, self._discovery))
        if self.forwarder:
            self.forwarder.reconcile()

    @callback
    def close(self) -> None:
        """Stop all runtime subscriptions."""
        if self.forwarder:
            self.forwarder.close()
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
        if not connected:
            # Retained discovery is replayed by Core's MQTT resubscription.
            # Do not send to a pre-disconnect name if it changed meanwhile.
            self._topics.clear()
        self._notify()
        if self.forwarder:
            self.forwarder.reconcile()

    @callback
    def _discovery(self, message: mqtt.ReceiveMessage) -> None:
        if topic := discovery_topic(message.payload, self.source_unique_id):
            self._topics[message.topic] = topic
        else:
            self._topics.pop(message.topic, None)
        if self.forwarder:
            self.forwarder.reconcile()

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
            if self.forwarder:
                self.forwarder.reconcile()

    @callback
    def _bind_states(self) -> None:
        ids = {}
        for key, uuid in ((CONF_SOURCE, self.source_uuid), (CONF_EXTERNAL, self.external_uuid)):
            if (
                uuid and (item := self.registry.async_get(uuid)) and not item.disabled
                and (key != CONF_SOURCE or item.device_id == self.device_id)
            ):
                ids[key] = item.entity_id
        related = RELATED | {"cover": ("switch", "switch_radiator_covered")} if self.forwarder else RELATED
        for key, (domain, prop) in related.items():
            unique_id = f"{self.ieee}_{prop}_zigbee2mqtt"
            if (
                (entity_id := self.registry.async_get_entity_id(domain, "mqtt", unique_id))
                and (item := self.registry.async_get(entity_id)) and not item.disabled
                and item.device_id == self.device_id
            ):
                ids[key] = entity_id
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
        if entity_id != self.ids.get("cover"):
            self._notify(source_report=is_source)
        if self.forwarder and (is_source or entity_id == self.ids.get("cover")):
            self.forwarder.reconcile()

    def _forwarding_prerequisites(self) -> tuple[str | None, str | None, str | None]:
        cover = self.state("cover")
        mode = cover.state if cover and not cover.attributes.get(ATTR_RESTORED) and cover.state in ("on", "off") else None
        topic = self.topic
        source = self.state(CONF_SOURCE)
        if not self._mqtt_connected or not mqtt.is_connected(self.hass):
            reason = "mqtt_disconnected"
        elif not source or source.attributes.get(ATTR_RESTORED):
            # Zigbee2MQTT's native climate availability combines bridge and
            # device availability when the latter is enabled on the bridge.
            reason = "native_climate_unavailable"
        elif not topic:
            reason = "missing_or_ambiguous_topic"
        elif mode is None:
            reason = "unknown_cover_mode"
        else:
            reason = None
        return topic, mode, reason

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
        """Return the latest valid native PI heating demand."""
        if (
            not self._mqtt_connected
            or not self.state(CONF_SOURCE)
            or self.text("adaptation") in {"in_progress", "lost_in_progress"}
        ):
            return None
        value = number(self.text("demand"))
        return value if value is not None and 0 <= value <= 100 else None
