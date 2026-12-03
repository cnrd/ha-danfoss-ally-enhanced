"""Exercise the adapter on real Home Assistant Core with in-memory MQTT I/O."""

import ast
import asyncio
import json
import os
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Optional
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from homeassistant import auth, bootstrap, config_entries, loader
from homeassistant.components import mqtt
from homeassistant.components.binary_sensor import BinarySensorDeviceClass
from homeassistant.components.climate import HVACAction
from homeassistant.components.climate.services import _async_service_temperature_set
from homeassistant.components.config.config_entries import (
    _async_matching_config_entries_json_fragments,
)
from homeassistant.components.mqtt import entity as mqtt_entity
from homeassistant.components.mqtt.climate import MqttClimate
from homeassistant.components.mqtt.number import MqttNumber
from homeassistant.components.mqtt.switch import MqttSwitch
from homeassistant.components.number.services import _async_set_value
from homeassistant.components.sensor import SensorDeviceClass
from homeassistant.const import STATE_ON, STATE_UNAVAILABLE, EntityCategory
from homeassistant.core import Context, HomeAssistant, ServiceCall, State
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import area_registry as ar
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.util import dt as dt_util

from custom_components.danfoss_ally_enhanced.const import (
    DOMAIN,
    MANUAL_COMMAND,
    SCHEDULED_COMMAND,
)
from custom_components.danfoss_ally_enhanced.diagnostics import (
    async_get_config_entry_diagnostics,
)
from custom_components.danfoss_ally_enhanced.forwarding import (
    ExternalTemperature,
    centidegrees,
)
from custom_components.danfoss_ally_enhanced.protocol import number
from custom_components.danfoss_ally_enhanced.window import WindowCoordinator

ATTRS = {
    "temperature": 20, "current_temperature": 19.4, "temperature_unit": "°C",
    "min_temp": 5, "max_temp": 35, "target_temp_step": 0.5, "hvac_modes": ["heat"],
    "hvac_action": "heating", "supported_features": 1,
}


@pytest_asyncio.fixture
async def instance(tmp_path, monkeypatch, unused_tcp_port):
    (tmp_path / "custom_components").symlink_to(Path(__file__).resolve().parents[1] / "custom_components")
    hass = HomeAssistant(str(tmp_path))
    hass.config.skip_pip = True
    loader.async_setup(hass)
    hass.config_entries = config_entries.ConfigEntries(
        hass, {"http": {"server_host": "127.0.0.1", "server_port": unused_tcp_port}}
    )
    assert await bootstrap.async_load_base_functionality(hass)
    hass.auth = await auth.auth_manager_from_config(hass, [], [])

    native_climates = set()
    connection = []
    connected = Mock(return_value=True)
    command = AsyncMock()
    publish = command  # Existing cadence assertions count native submissions now.
    native_call = type(hass.services).async_call

    async def route(registry, domain, service, data=None, **kwargs):
        if (domain, service) in {("number", "set_value"), ("switch", "turn_on"), ("switch", "turn_off")} or (
            domain == "climate" and service in {"set_temperature", "set_hvac_mode"}
            and (data or {}).get("entity_id") in native_climates
        ):
            await command(domain, service, data, **kwargs)
            return None
        return await native_call(registry, domain, service, data, **kwargs)

    def connection_status(_hass, listener):
        connection.append(listener)
        return lambda: connection.remove(listener)

    monkeypatch.setattr(mqtt, "async_setup_entry", AsyncMock(return_value=True))
    monkeypatch.setattr(mqtt, "async_unload_entry", AsyncMock(return_value=True))
    monkeypatch.setattr(mqtt, "async_wait_for_mqtt_client", AsyncMock(return_value=True))
    monkeypatch.setattr(type(hass.services), "async_call", route)
    monkeypatch.setattr(mqtt, "async_subscribe_connection_status", connection_status)
    monkeypatch.setattr(mqtt, "is_connected", connected)
    monkeypatch.setattr(mqtt, "async_publish", AsyncMock(side_effect=AssertionError("Direct MQTT publish")))
    monkeypatch.setattr(mqtt, "async_subscribe", AsyncMock(side_effect=AssertionError("Direct MQTT subscription")))
    mqtt_entry = config_entries.ConfigEntry(
        domain="mqtt", title="MQTT", data={}, options={"discovery_prefix": "ha/custom"},
        source="user", version=1, minor_version=1, unique_id=None,
        discovery_keys=MappingProxyType({}), subentries_data=None,
    )
    await hass.config_entries.async_add(mqtt_entry)
    try:
        yield SimpleNamespace(**locals())
    finally:
        for entry in hass.config_entries.async_entries(DOMAIN):
            await hass.config_entries.async_remove(entry.entry_id)
        await hass.async_stop(force=True)


def add_source(instance, name, ieee):
    hass = instance.hass
    registry = er.async_get(hass)
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=instance.mqtt_entry.entry_id,
        identifiers={("mqtt", f"zigbee2mqtt_{ieee}")},
        manufacturer="Danfoss", model="Ally thermostat", model_id="014G2461", name=name,
    )

    def register(domain, prop, *, device_class=None):
        return registry.async_get_or_create(
            domain, "mqtt", f"{ieee}_{prop}_zigbee2mqtt", suggested_object_id=f"{name}_{prop}",
            device_id=device.id, config_entry=instance.mqtt_entry, original_device_class=device_class,
        )

    climate = register("climate", "climate")
    instance.native_climates.add(climate.entity_id)
    hass.states.async_set(climate.entity_id, "heat", ATTRS)
    return device, climate, register


async def flow(hass, source, **options):
    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
    assert result["type"] == FlowResultType.FORM
    result = await hass.config_entries.flow.async_configure(result["flow_id"], {"source": source.entity_id, **options})
    await hass.async_block_till_done()
    return result


def native_number(hass, register, prop, value="20", **attrs):
    item = register("number", prop)
    hass.states.async_set(item.entity_id, value, attrs)
    return item


def entities(hass, entry):
    return {item.domain if item.domain == "climate" else item.translation_key: item
            for item in er.async_entries_for_config_entry(er.async_get(hass), entry.entry_id)}


@pytest.fixture
def forwarding_clock(monkeypatch):
    clock = SimpleNamespace(now=0, timers=[])

    def schedule(_self, when, action):
        timer = SimpleNamespace(when=when, action=action, cancelled=False)
        timer.cancel = lambda: setattr(timer, "cancelled", True)
        clock.timers.append(timer)
        return timer

    def advance(minutes):
        clock.now = minutes * 60
        while due := [t for t in clock.timers if not t.cancelled and t.when <= clock.now]:
            timer = min(due, key=lambda t: t.when)
            timer.cancel()
            timer.action()

    clock.advance = advance
    monkeypatch.setattr(ExternalTemperature, "_now", lambda _: clock.now)
    monkeypatch.setattr(ExternalTemperature, "_call_at", schedule)
    monkeypatch.setattr(WindowCoordinator, "_now", lambda _: clock.now)
    monkeypatch.setattr(WindowCoordinator, "_call_at", schedule)
    return clock


async def window_setup(instance, *, contacts=None, native="off", name="fixture", ieee="0x0011223344556677",
                       **options):
    hass = instance.hass
    _, source, register = add_source(instance, name, ieee)
    if contacts is None:
        contacts = [register("binary_sensor", "contact", device_class="window").entity_id]
        hass.states.async_set(contacts[0], "off")
    switch = register("switch", "switch_window_open_external")
    hass.states.async_set(switch.entity_id, native)
    entry = (await flow(hass, source, window_contacts=contacts, **options))["result"]
    return entry, source, switch, contacts


@pytest.mark.asyncio
@pytest.mark.parametrize("left", ["on", "off", "unknown", "unavailable", None])
@pytest.mark.parametrize("right", ["on", "off", "unknown", "unavailable", None])
async def test_window_contact_matrix(instance, forwarding_clock, left, right):
    hass = instance.hass
    _, _, register = add_source(instance, "contacts", "0x0011223344556611")
    contacts = [register("binary_sensor", key, device_class="door").entity_id for key in ("a", "b")]
    for entity_id, value in zip(contacts, (left, right)):
        if value is not None:
            hass.states.async_set(entity_id, value)
    desired = "on" if "on" in (left, right) else "off" if left == right == "off" else None
    entry, _, switch, _ = await window_setup(
        instance, contacts=contacts, native="off" if desired == "on" else "on", coordinate_windows=True,
        window_open_delay=0, window_close_delay=0,
    )
    snap = entry.runtime_data.window.diagnostics()
    assert snap["desired_external_state"] == desired
    assert snap["open_contacts"] == (left, right).count("on")
    assert snap["closed_contacts"] == (left, right).count("off")
    assert snap["unknown_contacts"] == 2 - snap["open_contacts"] - snap["closed_contacts"]
    if desired is None:
        assert snap["reason"] == "contacts_indeterminate"
        instance.command.assert_not_awaited()
    else:
        instance.command.assert_awaited_once_with(
            "switch", "turn_on" if desired == "on" else "turn_off", {"entity_id": switch.entity_id}, blocking=True,
        )


@pytest.mark.asyncio
async def test_window_delays_shared_contacts_and_reload(instance, forwarding_clock):
    hass = instance.hass
    _, _, register = add_source(instance, "contacts", "0x0011223344556611")
    a, b = [register("binary_sensor", key, device_class="door").entity_id for key in ("a", "b")]
    hass.states.async_set(a, "off")
    hass.states.async_set(b, "off")
    entry, _, switch, _ = await window_setup(instance, contacts=[a, b], coordinate_windows=True, window_close_delay=60)
    second, _, other, _ = await window_setup(instance, contacts=[a, b], name="second", ieee="0x0011223344556688",
                                            coordinate_windows=True, window_open_delay=60)
    disabled, _, _, _ = await window_setup(instance, contacts=[a], name="disabled", ieee="0x0011223344556699")
    assert (await async_get_config_entry_diagnostics(hass, disabled))["window_coordination"]["status"] == "disabled"

    async def state(entity, value):
        hass.states.async_set(entity, value)
        await hass.async_block_till_done()

    await state(a, "on")
    forwarding_clock.advance(0.25)
    await state(a, "off")
    forwarding_clock.advance(1)
    instance.command.assert_not_awaited()
    await state(a, "on")
    forwarding_clock.advance(1.25)
    await state(b, "on")
    await state(a, "off")
    forwarding_clock.advance(1.5)
    await hass.async_block_till_done()
    instance.command.assert_awaited_once_with("switch", "turn_on", {"entity_id": switch.entity_id}, blocking=True)
    await state(switch.entity_id, "on")
    assert await hass.config_entries.async_reload(second.entry_id)
    forwarding_clock.advance(2)
    await hass.async_block_till_done()
    assert instance.command.await_count == 1
    forwarding_clock.advance(2.5)
    await hass.async_block_till_done()
    assert instance.command.await_args.args[2] == {"entity_id": other.entity_id}
    await state(b, "off")
    await state(a, "unavailable")
    forwarding_clock.advance(5)
    await hass.async_block_till_done()
    assert instance.command.await_count == 2
    await state(a, "off")
    await hass.config_entries.async_remove(entry.entry_id)
    forwarding_clock.advance(7)
    await hass.async_block_till_done()
    assert instance.command.await_count == 2


@pytest.mark.asyncio
async def test_window_bounded_retry_and_correction(instance, forwarding_clock):
    hass = instance.hass
    entry, _, switch, (contact,) = await window_setup(instance, coordinate_windows=True, window_open_delay=0)
    window = entry.runtime_data.window
    instance.command.side_effect = HomeAssistantError("mock failure")
    hass.states.async_set(contact, "on")
    await hass.async_block_till_done()
    assert instance.command.await_count == 1
    assert window.diagnostics()["pending_transition"] == "retry"
    forwarding_clock.advance(0.5)
    await hass.async_block_till_done()
    assert instance.command.await_count == 2
    assert window.diagnostics()["retry_used"]
    forwarding_clock.advance(5)
    hass.states.async_set(switch.entity_id, "off", {"unrelated": True})
    await hass.async_block_till_done()
    assert instance.command.await_count == 2
    instance.command.side_effect = None
    instance.connection[0](False)
    instance.connection[0](True)
    await hass.async_block_till_done()
    assert instance.command.await_count == 3
    assert window.diagnostics()["pending_transition"] == "awaiting_switch_report"
    forwarding_clock.advance(11)
    await hass.async_block_till_done()
    assert window.diagnostics()["reason"] == "switch_state_mismatch"
    assert instance.command.await_count == 3
    for expected in (4, 4):
        hass.states.async_set(switch.entity_id, "on")
        await hass.async_block_till_done()
        hass.states.async_set(switch.entity_id, "off")
        await hass.async_block_till_done()
        assert instance.command.await_count == expected
    assert window.diagnostics()["correction_used"]


@pytest.mark.asyncio
async def test_window_native_transport_and_independence(instance, forwarding_clock, monkeypatch):
    hass = instance.hass
    _, source, register = add_source(instance, "fixture", "0x0011223344556677")
    _, _, contact_registry = add_source(instance, "contacts", "0x0011223344556611")
    contact = contact_registry("binary_sensor", "contact", device_class="window")
    switch = register("switch", "switch_window_open_external")
    internal = register("sensor", "window_open_internal")
    sensor = register("sensor", "room", device_class="temperature").entity_id
    native_number(hass, register, "external_measured_room_sensor", "2144")
    hass.states.async_set(register("switch", "switch_radiator_covered").entity_id, "on")
    for entity_id, value in ((contact.entity_id, "off"), (switch.entity_id, "off"), (internal.entity_id, "closed")):
        hass.states.async_set(entity_id, value)
    entry = (await flow(hass, source, diagnostics=True, external_sensor=sensor, forward_external_temperature=True,
                        coordinate_windows=True, window_contacts=[contact.entity_id], window_open_delay=0,
                        window_close_delay=0))["result"]
    climate = entities(hass, entry)["climate"].entity_id
    diag = entities(hass, entry)["window_open"].entity_id
    topic = "zigbee2mqtt/fixture/set/window_open_external"
    entity = MqttSwitch(hass, MqttSwitch.config_schema()({
        "unique_id": switch.unique_id, "command_topic": topic, "state_topic": "zigbee2mqtt/fixture",
        "payload_on": "true", "payload_off": "false",
    }), instance.mqtt_entry, None)
    entity.entity_id = switch.entity_id
    send = AsyncMock()
    monkeypatch.setattr(mqtt_entity, "async_publish", send)
    monkeypatch.setattr(mqtt_entity, "log_message", Mock())

    async def handler(domain, service, data, **kwargs):
        if domain == "switch":
            assert data == {"entity_id": switch.entity_id}
            assert kwargs["blocking"]
            await (entity.async_turn_on if service == "turn_on" else entity.async_turn_off)()

    instance.command.side_effect = handler
    await room_report(hass, sensor, 21.44)
    stamp = hass.states.get(climate).last_reported
    hass.states.async_set(contact.entity_id, "on")
    await hass.async_block_till_done()
    assert hass.states.get(climate).last_reported == stamp
    assert hass.states.get(diag).state == "off"
    hass.states.async_set(switch.entity_id, "on")
    await hass.async_block_till_done()
    assert hass.states.get(diag).state == "on"
    assert "heating_blocked_by" not in hass.states.get(climate).attributes
    snapshot = await async_get_config_entry_diagnostics(hass, entry)
    assert snapshot["window_coordination"]["reported_internal_status"] == "closed"
    assert snapshot["window_coordination"]["physical_suspension_confirmed"] is False
    assert all(s not in json.dumps(snapshot) for s in (contact.entity_id, switch.entity_id, source.entity_id, topic))
    assert send.await_count == 1
    forwarding_clock.advance(15)
    await room_report(hass, sensor, 21.44)
    forwarding_clock.advance(30)
    await hass.async_block_till_done()
    assert [c.args[2]["value"] for c in instance.command.await_args_list if c.args[0] == "number"] == [2144, 2144]
    hass.states.async_set(internal.entity_id, "external_open")
    hass.states.async_set(contact.entity_id, "off")
    await hass.async_block_till_done()
    assert hass.states.get(climate).attributes["heating_blocked_by"] == "window"
    assert [(c.args[1], c.args[2], c.args[3:5]) for c in send.await_args_list] == [
        (topic, "true", (0, False)), (topic, "false", (0, False)),
    ]


@pytest.mark.asyncio
async def test_window_rebind_and_unload_inflight(instance, forwarding_clock):
    hass = instance.hass
    registry = er.async_get(hass)
    entry, source, switch, (contact,) = await window_setup(instance, coordinate_windows=True, window_open_delay=0)
    renamed = registry.async_update_entity(contact, new_entity_id="binary_sensor.renamed_contact")
    switch = registry.async_update_entity(switch.entity_id, new_entity_id="switch.renamed_external_window")
    hass.states.async_set(source.entity_id, "unavailable")
    hass.states.async_set(renamed.entity_id, "on")
    hass.states.async_set(switch.entity_id, "unavailable")
    await hass.async_block_till_done()
    assert entry.runtime_data.window.diagnostics()["reason"] == "native_climate_unavailable"
    hass.states.async_set(source.entity_id, "heat", ATTRS)
    await hass.async_block_till_done()
    assert entry.runtime_data.window.diagnostics()["reason"] == "external_unavailable"
    instance.command.assert_not_awaited()
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def pending(*args, **kwargs):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    instance.command.side_effect = pending
    hass.states.async_set(switch.entity_id, "off")
    await asyncio.wait_for(started.wait(), 3)
    hass.states.async_set(switch.entity_id, "on")
    hass.states.async_set(switch.entity_id, "off")
    await asyncio.sleep(0)
    assert instance.command.await_count == 1
    await hass.config_entries.async_remove(entry.entry_id)
    await asyncio.wait_for(cancelled.wait(), 3)
    assert all(t.cancelled for t in forwarding_clock.timers)
    instance.command.assert_awaited_once_with("switch", "turn_on", {"entity_id": switch.entity_id}, blocking=True)


@pytest.mark.asyncio
async def test_window_registry_loss_and_recreation(instance, forwarding_clock):
    hass = instance.hass
    registry = er.async_get(hass)
    entry, _, switch, (contact_id,) = await window_setup(instance, coordinate_windows=True)
    coordinator = entry.runtime_data.window
    contact = registry.async_get(contact_id)
    assert entry.options["window_contacts"] == [contact.id]

    hass.states.async_set(contact_id, "on")
    await hass.async_block_till_done()
    assert coordinator.diagnostics()["remaining_delay_seconds"] == 30
    registry.async_remove(contact_id)
    await hass.async_block_till_done()
    assert coordinator.diagnostics()["reason"] == "contacts_indeterminate"
    assert coordinator.diagnostics()["pending_transition"] is None
    instance.command.assert_not_awaited()

    recovered = registry.async_get_or_create(
        "binary_sensor", "mqtt", contact.unique_id, device_id=contact.device_id,
        config_entry=instance.mqtt_entry, original_device_class="window",
    )
    assert recovered.id == contact.id
    registry.async_update_entity(switch.entity_id, disabled_by=er.RegistryEntryDisabler.USER)
    hass.states.async_set(recovered.entity_id, "on")
    await hass.async_block_till_done()
    assert coordinator.diagnostics()["reason"] == "external_disabled"
    registry.async_remove(switch.entity_id)
    await hass.async_block_till_done()
    assert coordinator.diagnostics()["reason"] == "external_missing"
    restored = registry.async_get_or_create(
        "switch", "mqtt", switch.unique_id, device_id=switch.device_id, config_entry=instance.mqtt_entry,
    )
    registry.async_update_entity(restored.entity_id, disabled_by=None)
    hass.states.async_set(restored.entity_id, "off")
    await hass.async_block_till_done()
    forwarding_clock.advance(0.5)
    await hass.async_block_till_done()
    instance.command.assert_awaited_once_with("switch", "turn_on", {"entity_id": restored.entity_id}, blocking=True)


@pytest.mark.asyncio
async def test_window_options_require_physical_contacts(instance):
    hass = instance.hass
    entry, source, _, (contact,) = await window_setup(instance)
    options = await hass.config_entries.options.async_init(entry.entry_id)
    options = await hass.config_entries.options.async_configure(options["flow_id"], {"coordinate_windows": True})
    assert options["errors"] == {"window_contacts": "coordination_requires_contacts"}
    options = await hass.config_entries.options.async_configure(options["flow_id"], {
        "coordinate_windows": True, "window_contacts": [source.entity_id],
    })
    assert options["errors"] == {"window_contacts": "invalid_contact"}
    options = await hass.config_entries.options.async_configure(options["flow_id"], {
        "coordinate_windows": True, "window_contacts": [contact], "window_open_delay": 0, "window_close_delay": 30,
    })
    assert options["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert entry.options["window_contacts"] == [er.async_get(hass).async_get(contact).id]
    assert entry.runtime_data.window.delays == {"on": 0, "off": 30}
    instance.command.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("replace", [False, True])
async def test_options_preserve_missing_sensor_references_until_edited(instance, replace):
    hass = instance.hass
    registry = er.async_get(hass)
    _, source, register = add_source(instance, "fixture", "0x0011223344556677")
    contact = register("binary_sensor", "contact_a", device_class="door")
    other = register("binary_sensor", "contact_b", device_class="window")
    external = register("sensor", "room")
    hass.states.async_set(external.entity_id, "21", {"device_class": "temperature"})
    switch = register("switch", "switch_window_open_external")
    hass.states.async_set(switch.entity_id, "on")
    for item in (contact, other):
        hass.states.async_set(item.entity_id, "off")
    entry = (await flow(hass, source, coordinate_windows=True, window_contacts=[contact.entity_id, other.entity_id],
                        forward_external_temperature=True, external_sensor=external.entity_id))["result"]

    async def form_values():
        form = await hass.config_entries.options.async_init(entry.entry_id)
        values = {key.schema: key.description["suggested_value"] for key in form["data_schema"].schema if key.description}
        return form, values

    contact = registry.async_update_entity(contact.entity_id, new_entity_id="binary_sensor.renamed_door")
    external = registry.async_update_entity(external.entity_id, new_entity_id="sensor.renamed_room")
    hass.states.async_set(contact.entity_id, "unavailable")
    hass.states.async_set(external.entity_id, "unavailable")
    form, values = await form_values()
    assert values["window_contacts"] == [contact.entity_id, other.entity_id]
    assert values["external_sensor"] == external.entity_id
    result = await hass.config_entries.options.async_configure(form["flow_id"], {**values, "valve_position": True})
    assert result["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()

    registry.async_remove(contact.entity_id)
    registry.async_remove(external.entity_id)
    await hass.async_block_till_done()
    form, values = await form_values()
    assert values["window_contacts"] == [contact.id, other.entity_id]
    assert values["external_sensor"] == external.id
    unknown = "0" * 32
    rejected = await hass.config_entries.options.async_configure(form["flow_id"], {
        **values, "external_sensor": unknown, "window_contacts": [unknown],
    })
    assert rejected["errors"] == {"external_sensor": "invalid_sensor", "window_contacts": "invalid_contact"}
    result = await hass.config_entries.options.async_configure(form["flow_id"], {**values, "valve_position": False})
    assert result["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert entry.options["window_contacts"] == [contact.id, other.id]
    assert entry.options["external_sensor"] == external.id
    assert entry.options["forward_external_temperature"] is True
    assert entry.runtime_data.window.diagnostics()["reason"] == "contacts_indeterminate"
    instance.command.assert_not_awaited()

    form, values = await form_values()
    values["window_contacts"] = [other.entity_id]
    if replace:
        new_contact = register("binary_sensor", "new_door", device_class="door")
        new_external = register("sensor", "new_room", device_class="temperature")
        values["window_contacts"].append(new_contact.entity_id)
        values["external_sensor"] = new_external.entity_id
    else:
        values.pop("external_sensor")
        values["forward_external_temperature"] = False
    result = await hass.config_entries.options.async_configure(form["flow_id"], values)
    assert result["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert entry.options["window_contacts"] == ([other.id, new_contact.id] if replace else [other.id])
    assert entry.options.get("external_sensor") == (new_external.id if replace else None)
    instance.command.assert_not_awaited()


async def add_forwarding(instance, mode="off", *, name="test_trv", ieee="0x0011223344556677", sensor=None, enabled=True):
    hass = instance.hass
    _, source, register = add_source(instance, name, ieee)
    cover = register("switch", "switch_radiator_covered").entity_id
    hass.states.async_set(cover, mode)
    native_number(hass, register, "external_measured_room_sensor", "2100")
    sensor = sensor or register("sensor", "room", device_class="temperature").entity_id
    entry = (await flow(hass, source, external_sensor=sensor, forward_external_temperature=enabled))["result"]
    return entry, source.entity_id, sensor, cover


async def room_report(hass, sensor, value, unit="°C", **attrs):
    hass.states.async_set(sensor, str(value), {"unit_of_measurement": unit, **attrs})
    await hass.async_block_till_done()


@pytest.mark.asyncio
async def test_forwarding_binds_zigbee2mqtt_cover_switch_by_unique_id(instance):
    hass = instance.hass
    ieee = "0x0011223344556677"
    _, source, register = add_source(instance, "example", ieee)
    sensor = register("sensor", "room", device_class="temperature").entity_id
    target = native_number(hass, register, "external_measured_room_sensor", "2100")
    entry = (await flow(hass, source, external_sensor=sensor, forward_external_temperature=True))["result"]
    await room_report(hass, sensor, 21)
    instance.publish.assert_not_awaited()
    forwarder = entry.runtime_data.forwarder
    assert forwarder.diagnostics()["suspension_reason"] == "cover_missing"

    # Zigbee2MQTT discovery prefixes the switch unique ID, not the device property.
    cover = er.async_get(hass).async_get_or_create(
        "switch", "mqtt", f"{ieee}_switch_radiator_covered_zigbee2mqtt",
        device_id=source.device_id, config_entry=instance.mqtt_entry,
        suggested_object_id="renamed_cover_switch",
    )
    hass.states.async_set(cover.entity_id, "on")
    await hass.async_block_till_done()
    assert forwarder.diagnostics()["cover_mode"] == "covered"
    assert forwarder.diagnostics()["suspension_reason"] is None
    instance.publish.assert_awaited_once_with(
        "number", "set_value", {"entity_id": target.entity_id, "value": 2100}, blocking=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "period"), [("off", 175), ("on", 30)])
async def test_forwarding_refresh_and_stale_recovery(instance, forwarding_clock, mode, period):
    hass = instance.hass
    entry, _, sensor, _ = await add_forwarding(instance, mode)
    climate = entities(hass, entry)["climate"].entity_id
    stamp = hass.states.get(climate).last_reported
    await room_report(hass, sensor, 21.4)
    instance.command.assert_awaited_once_with("number", "set_value", {
        "entity_id": entry.runtime_data.ids["external_temperature"], "value": 2140,
    }, blocking=True)
    for minute in range(10, period, 10):
        forwarding_clock.advance(minute)
        await room_report(hass, sensor, 21.4)
    forwarding_clock.advance(period - 0.01)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 1
    forwarding_clock.advance(period)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 2
    assert entry.runtime_data.forwarder.last_submission_reason == "periodic refresh"
    forwarding_clock.advance(period * 2 - 1)
    await room_report(hass, sensor, 21.4, unrelated="metadata")
    forwarding_clock.advance(period * 2)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 2
    # An identical report (including its attributes) recovers the stale reading.
    await room_report(hass, sensor, 21.4, unrelated="metadata")
    assert instance.publish.await_count == 3
    assert hass.states.get(climate).last_reported == stamp


@pytest.mark.asyncio
async def test_forwarding_thresholds_and_deadlines(instance, forwarding_clock):
    hass = instance.hass
    entry, source, sensor, cover = await add_forwarding(instance, "on")
    for value in (21, 21.04, 20.92, 21.09, 21.10):
        await room_report(hass, sensor, value)
    forwarding_clock.advance(4.99)
    await room_report(hass, sensor, 21.49)
    assert instance.publish.await_count == 1
    forwarding_clock.advance(5)
    # A report coinciding with the timer must not start a second publish.
    await room_report(hass, sensor, 21.10)
    assert instance.publish.await_count == 2
    assert entry.runtime_data.forwarder.last_submission_reason == "normal change"
    forwarding_clock.advance(6)
    await room_report(hass, sensor, 21.59)
    assert instance.publish.await_count == 2
    await room_report(hass, sensor, 21.60)
    assert instance.publish.await_count == 3
    assert entry.runtime_data.forwarder.last_submission_reason == "immediate change"
    hass.states.async_set(source, "unavailable")
    await room_report(hass, sensor, 21.70)
    forwarding_clock.advance(9)
    hass.states.async_set(source, "heat", ATTRS)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    hass.states.async_set(cover, "off")
    forwarding_clock.advance(11)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    hass.states.async_set(cover, "on")
    await hass.async_block_till_done()
    assert instance.publish.await_count == 4


@pytest.mark.asyncio
async def test_forwarding_suspension_diagnostics_and_cleanup(instance, forwarding_clock):
    hass = instance.hass
    entry, source, sensor, cover = await add_forwarding(instance, "on")
    await room_report(hass, sensor, 70.52, "°F", restored=True)
    instance.publish.assert_not_awaited()
    await room_report(hass, sensor, 70.52, "°F")
    instance.publish.assert_not_awaited()
    await room_report(hass, sensor, 70.52, "°F")
    assert instance.command.await_args.args[2]["value"] == 2140
    forwarding_clock.advance(10)
    await room_report(hass, sensor, 70.52, "°F")
    forwarding_clock.advance(29.99)
    await room_report(hass, sensor, "unavailable")
    forwarding_clock.advance(30)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 1
    instance.connection[0](False)
    await room_report(hass, sensor, 21.4)
    instance.connection[0](True)
    hass.states.async_set(cover, "unknown")
    await hass.async_block_till_done()
    assert instance.publish.await_count == 1
    data = await async_get_config_entry_diagnostics(hass, entry)
    snapshot = data["external_temperature"]
    assert snapshot["suspension_reason"] == "cover_unavailable"
    assert snapshot["last_submitted_c"] == 21.4
    assert snapshot["physical_delivery_confirmed"] is False
    assert all(private not in json.dumps(data) for private in (source, sensor, cover, "mock/test_trv", entry.entry_id))
    assert instance.publish.await_count == 1
    hass.states.async_set(cover, "on")
    await hass.async_block_till_done()
    assert instance.publish.await_count == 2
    await hass.config_entries.async_remove(entry.entry_id)
    assert not instance.connection
    assert all(t.cancelled for t in forwarding_clock.timers)
    await room_report(hass, sensor, 22)
    assert instance.publish.await_count == 2


@pytest.mark.asyncio
async def test_forwarding_shared_sensor_and_reload_pending(instance, forwarding_clock):
    hass = instance.hass
    entry, _, sensor, _ = await add_forwarding(instance)
    second, _, _, _ = await add_forwarding(instance, "on", name="second", ieee="0x0011223344556688", sensor=sensor)
    disabled, _, _, _ = await add_forwarding(instance, name="disabled", ieee="0x0011223344556699", sensor=sensor, enabled=False)
    assert (await async_get_config_entry_diagnostics(hass, disabled))["external_temperature"]["status"] == "disabled"
    await room_report(hass, sensor, 21)
    forwarding_clock.advance(5)
    await room_report(hass, sensor, 21.1)
    target = entry.runtime_data.ids["external_temperature"]
    commands = [c.args[2]["entity_id"] for c in instance.command.await_args_list]
    assert commands == [target, second.runtime_data.ids["external_temperature"], second.runtime_data.ids["external_temperature"]]

    started, cancelled = asyncio.Event(), asyncio.Event()

    async def pending(_domain, _service, data, **_kwargs):
        if data["entity_id"] == target:
            started.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

    instance.publish.side_effect = pending
    hass.states.async_set(sensor, "22", {"unit_of_measurement": "°C"})
    await asyncio.wait_for(started.wait(), 3)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await asyncio.wait_for(cancelled.wait(), 3)
    await hass.async_block_till_done()
    instance.publish.reset_mock(side_effect=True)
    await room_report(hass, sensor, 22)
    instance.command.assert_awaited_once_with("number", "set_value", {"entity_id": target, "value": 2200}, blocking=True)


@pytest.mark.parametrize(("value", "unit", "expected"), [
    ("21.416", "°C", 2142), ("294.55", "K", 2140), ("35", "°C", 3500),
    ("35.001", "°C", None), ("-80", "°C", None), ("-79.999", "°C", None),
    ("-80.1", "°C", None), ("-79.99", "°C", -7999), ("nan", "°C", None),
    ("inf", "°C", None), ("21", "%", None), ("21", None, None),
])
def test_forwarding_native_value_validation(value, unit, expected):
    assert centidegrees(State("sensor.example", value, {"unit_of_measurement": unit})) == expected


@pytest.mark.asyncio
async def test_forwarding_enablement_and_number_recovery(instance, forwarding_clock):
    hass = instance.hass
    ieee = "0x0011223344556677"
    _, source, register = add_source(instance, "example", ieee)
    sensor = register("sensor", "room", device_class="temperature").entity_id
    hass.states.async_set(register("switch", "switch_radiator_covered").entity_id, "on")
    entry = (await flow(hass, source, external_sensor=sensor))["result"]
    await room_report(hass, sensor, 21)
    instance.publish.assert_not_awaited()

    options = await hass.config_entries.options.async_init(entry.entry_id)
    options = await hass.config_entries.options.async_configure(options["flow_id"], {"forward_external_temperature": True})
    assert options["errors"] == {"external_sensor": "forwarding_requires_sensor"}
    options = await hass.config_entries.options.async_configure(
        options["flow_id"], {"forward_external_temperature": True, "external_sensor": sensor},
    )
    assert options["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    instance.publish.assert_not_awaited()  # No seed from the already-present state.
    await room_report(hass, sensor, 21)
    instance.publish.assert_not_awaited()
    forwarder = entry.runtime_data.forwarder
    assert forwarder.diagnostics()["suspension_reason"] == "external_temperature_missing"
    target = native_number(hass, register, "external_measured_room_sensor", "unavailable")
    await hass.async_block_till_done()
    assert forwarder.diagnostics()["suspension_reason"] == "external_temperature_unavailable"
    hass.states.async_set(target.entity_id, "2100")
    await hass.async_block_till_done()
    instance.command.assert_awaited_once_with("number", "set_value", {
        "entity_id": target.entity_id, "value": 2100,
    }, blocking=True)


@pytest.mark.asyncio
async def test_forwarding_failed_attempt_and_immediate_refresh_reset(instance, forwarding_clock):
    hass = instance.hass
    entry, _, sensor, _ = await add_forwarding(instance, "on")
    await room_report(hass, sensor, 21)
    forwarding_clock.advance(2)
    instance.publish.side_effect = HomeAssistantError("mock broker error")
    await room_report(hass, sensor, 21.5)
    forwarder = entry.runtime_data.forwarder
    assert forwarder.diagnostics()["last_submitted_c"] == 21
    assert forwarder.diagnostics()["suspension_reason"] == "command_failed"
    await room_report(hass, sensor, 21.5)
    assert instance.publish.await_count == 2
    instance.publish.side_effect = None
    forwarding_clock.advance(7)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    assert forwarder.last_submission_reason == "immediate change"
    forwarding_clock.advance(20)
    await room_report(hass, sensor, 21.5)
    forwarding_clock.advance(30)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    forwarding_clock.advance(37)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 4
    assert forwarder.last_submission_reason == "periodic refresh"


@pytest.mark.asyncio
async def test_default_climate_names_and_ids(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    areas = ar.async_get(hass)
    devices = dr.async_get(hass)
    for ieee, device_name, native_id, native_name, custom, label, friendly in (
        ("0x0011223344556677", "Alcove", "alcove_trv", "Alcove TRV", False,
         "TRV Enhanced", "Alcove TRV Enhanced"),
        ("0x0011223344556688", "Studio", "studio_remote", "Studio Thermostat", True,
         "Thermostat Enhanced", "Studio Thermostat Enhanced"),
        ("0x0011223344556699", "Loft TRV", "loft_trv", None, False,
         "Enhanced", "Loft TRV Enhanced"),
        ("0x00112233445566aa", "Annex", "annex_panel", None, False,
         "Panel Enhanced", "Annex Panel Enhanced"),
    ):
        device, source, register = add_source(instance, device_name, ieee)
        register("sensor", "system_status_code")
        devices.async_update_device(device.id, area_id=areas.async_get_or_create(f"{device_name} Area").id)
        hass.states.async_remove(source.entity_id)
        source = registry.async_update_entity(
            source.entity_id, new_entity_id=f"climate.{native_id}",
            **({"name": native_name} if custom else {"original_name": native_name}),
        )
        if native_id == "studio_remote":
            hass.states.async_set(source.entity_id, STATE_UNAVAILABLE)
        elif native_id == "annex_panel":
            hass.states.async_set(source.entity_id, "heat", {**ATTRS, "friendly_name": "Annex Panel"})
        entry = (await flow(hass, source, diagnostics=True))["result"]
        linked = entities(hass, entry)
        item = linked["climate"]
        assert item.entity_id == f"climate.{native_id}_enhanced"
        assert item.suggested_object_id == f"{native_id}_enhanced"
        assert item.original_name == friendly
        assert item.entity_name == label
        assert json.loads(item.display_json_repr)["en"] == label
        assert item.name is None
        assert item.unique_id == f"{ieee}_enhanced"
        assert item.device_id == device.id
        assert devices.async_get(device.id).config_entry_id == instance.mqtt_entry.entry_id
        state = hass.states.get(item.entity_id)
        assert state.state == ("heat" if native_id == "annex_panel" else STATE_UNAVAILABLE)
        assert state.attributes["friendly_name"] == friendly
        for key, suffix, name, device_class in (
            ("window_open", "native_window_open", "Native window open", BinarySensorDeviceClass.WINDOW),
            ("valve_alarm", "valve_alarm", "Valve alarm", BinarySensorDeviceClass.PROBLEM),
        ):
            diagnostic = linked[key]
            assert diagnostic.suggested_object_id == f"{native_id}_{suffix}"
            assert diagnostic.entity_id == f"binary_sensor.{native_id}_{suffix}"
            assert diagnostic.entity_name == diagnostic.original_name == name
            assert diagnostic.unique_id == f"{ieee}_{key}_enhanced"
            assert diagnostic.device_id == device.id
            assert diagnostic.entity_category == EntityCategory.DIAGNOSTIC
            assert diagnostic.original_device_class == device_class
            assert hass.states.get(diagnostic.entity_id).attributes["friendly_name"] == f"{device_name} {name}"
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_climate_name_fallback_and_collision(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    device, source, _ = add_source(instance, "anonymous", "0x0011223344556677")
    dr.async_get(hass).async_update_device(device.id, name=None)
    hass.states.async_remove(source.entity_id)
    source = registry.async_update_entity(source.entity_id, new_entity_id="climate.spare_trv_enhanced")
    occupied = registry.async_get_or_create(
        "binary_sensor", "mqtt", "unrelated", suggested_object_id="spare_trv_enhanced_native_window_open",
        config_entry=instance.mqtt_entry,
    )
    entry = (await flow(hass, source, diagnostics=True))["result"]
    linked = entities(hass, entry)
    item = linked["climate"]
    assert item.suggested_object_id == "spare_trv_enhanced"
    assert item.entity_id == "climate.spare_trv_enhanced_2"
    assert registry.async_get(source.entity_id) == source
    assert item.original_name == "Spare Trv Enhanced"
    assert hass.states.get(item.entity_id).attributes["friendly_name"] == item.original_name
    assert linked["window_open"].suggested_object_id == "spare_trv_enhanced_native_window_open"
    assert linked["window_open"].entity_id == "binary_sensor.spare_trv_enhanced_native_window_open_2"
    assert registry.async_get(occupied.entity_id) == occupied
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_climate_upgrade_reload_and_reimport_naming(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    ieee = "0x0011223344556677"
    device, source, _ = add_source(instance, "Attic", ieee)
    source = registry.async_update_entity(source.entity_id, original_name="Attic Radiator")
    unique_id = f"{ieee}_enhanced"
    legacy = registry.async_get_or_create(
        "climate", DOMAIN, unique_id, suggested_object_id="old_area_attic_enhanced",
        original_name="Enhanced", has_entity_name=True, device_id=device.id,
    )
    entry = (await flow(hass, source))["result"]
    item = entities(hass, entry)["climate"]
    assert (item.entity_id, item.id) == (legacy.entity_id, legacy.id)
    assert item.original_name == "Attic Radiator Enhanced"
    registry.async_update_entity(item.entity_id, name="My radiator")
    source = registry.async_update_entity(source.entity_id, new_entity_id="climate.attic_radiator")
    await hass.async_block_till_done()
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert hass.config_entries.async_get_entry(entry.entry_id) is entry
    item = entities(hass, entry)["climate"]
    assert (item.entity_id, item.id, item.device_id) == (legacy.entity_id, legacy.id, device.id)
    assert item.name == item.entity_name == "My radiator"
    assert hass.states.get(item.entity_id).attributes["friendly_name"] == "Attic My radiator"
    registry.async_update_entity(item.entity_id, name=None)
    await hass.config_entries.async_remove(entry.entry_id)
    assert registry.async_get(item.entity_id) is None

    reimported = (await flow(hass, source))["result"]
    item = entities(hass, reimported)["climate"]
    # Core restores deleted IDs for the same unique ID, but updates defaults.
    assert item.entity_id == legacy.entity_id
    assert item.unique_id == unique_id and item.device_id == device.id
    assert item.suggested_object_id == "attic_radiator_enhanced"
    assert item.original_name == "Attic Radiator Enhanced"
    new_id = registry.async_regenerate_entity_id(item)
    assert new_id == "climate.attic_radiator_enhanced"
    registry.async_update_entity(item.entity_id, new_entity_id=new_id)
    await hass.async_block_till_done()
    assert hass.states.get(new_id).attributes["friendly_name"] == "Attic Radiator Enhanced"
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_diagnostic_upgrade_reload_and_reimport_ids(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    ieee = "0x0011223344556677"
    device, source, register = add_source(instance, "Attic", ieee)
    register("sensor", "system_status_code")
    legacy = {
        key: registry.async_get_or_create(
            "binary_sensor", DOMAIN, f"{ieee}_{key}_enhanced", suggested_object_id=f"old_area_attic_{key}",
            device_id=device.id, has_entity_name=True,
        )
        for key in ("window_open", "valve_alarm")
    }
    window = legacy["window_open"]
    registry.async_update_entity(window.entity_id, name="My window indicator")
    entry = (await flow(hass, source, diagnostics=True))["result"]
    for key, old in legacy.items():
        assert entities(hass, entry)[key].entity_id == old.entity_id

    source = registry.async_update_entity(source.entity_id, new_entity_id="climate.attic_panel")
    await hass.async_block_till_done()
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert hass.config_entries.async_get_entry(entry.entry_id) is entry
    linked = entities(hass, entry)
    assert linked["window_open"].name == "My window indicator"
    assert hass.states.get(window.entity_id).attributes["friendly_name"] == "Attic My window indicator"
    for key, old in legacy.items():
        assert (linked[key].entity_id, linked[key].id) == (old.entity_id, old.id)

    await hass.config_entries.async_remove(entry.entry_id)
    assert all(registry.async_get(item.entity_id) is None for item in legacy.values())
    reimported = (await flow(hass, source, diagnostics=True))["result"]
    linked = entities(hass, reimported)
    assert linked["window_open"].name == "My window indicator"
    for key, suffix in (("window_open", "native_window_open"), ("valve_alarm", "valve_alarm")):
        item = linked[key]
        old = legacy[key]
        assert (item.entity_id, item.id, item.unique_id, item.device_id) == (
            old.entity_id, old.id, old.unique_id, device.id,
        )
        assert item.suggested_object_id == f"attic_panel_{suffix}"
        if item.name is not None:
            # Core prioritizes a custom name over the integration's suggestion.
            assert registry.async_regenerate_entity_id(item) != f"binary_sensor.attic_panel_{suffix}"
            item = registry.async_update_entity(item.entity_id, name=None)
        assert registry.async_regenerate_entity_id(item) == f"binary_sensor.attic_panel_{suffix}"
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_equivalent_native_diagnostics_prevent_duplicates(instance):
    hass = instance.hass
    _, source, register = add_source(instance, "Studio", "0x0011223344556677")
    register("sensor", "system_status_code")
    register("binary_sensor", "contact", device_class=BinarySensorDeviceClass.WINDOW)
    register("binary_sensor", "valve_alarm")
    entry = (await flow(hass, source, diagnostics=True))["result"]
    assert set(entities(hass, entry)) == {"climate"}
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_mirroring_discovery_association_and_lifecycle(instance):
    hass = instance.hass
    ieee = "0x0011223344556677"
    device, source, register = add_source(instance, "trv_a", ieee)
    register("sensor", "system_status_code")
    sensor = register("sensor", "room_temperature", device_class="temperature")
    hass.states.async_set(sensor.entity_id, "21", {"device_class": "temperature"})
    result = await flow(hass, source, diagnostics=True, external_sensor=sensor.entity_id)
    assert result["type"] == FlowResultType.CREATE_ENTRY
    entry = result["result"]
    assert entry.state is config_entries.ConfigEntryState.LOADED
    linked = entities(hass, entry)
    assert set(linked) == {"climate", "window_open", "valve_alarm"}
    assert {item.device_id for item in linked.values()} == {device.id}
    assert dr.async_get(hass).async_get(device.id).config_entry_id == instance.mqtt_entry.entry_id
    entity_id = linked["climate"].entity_id
    enhanced = hass.states.get(entity_id)
    assert enhanced.state == "heat"
    for key, value in ATTRS.items():
        assert enhanced.attributes[key] == value
    assert enhanced.attributes["sensor_temperature_id"] == sensor.entity_id

    target = native_number(hass, register, SCHEDULED_COMMAND)
    await hass.async_block_till_done()
    await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert instance.command.await_args.args == ("number", "set_value", {"entity_id": target.entity_id, "value": 23})
    assert instance.command.await_count == 1
    assert hass.states.get(entity_id).attributes["temperature"] == 20

    for invalid in ("nan", 40):
        with pytest.raises(ServiceValidationError):
            await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": invalid}, blocking=True)
    instance.connected.return_value = False
    instance.connection[0](False)
    with pytest.raises(HomeAssistantError) as disconnected:
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert disconnected.value.translation_key == "mqtt_disconnected"
    instance.connected.return_value = True
    instance.connection[0](True)
    hass.states.async_set(target.entity_id, "unavailable")
    with pytest.raises(HomeAssistantError) as missing:
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert missing.value.translation_key == "scheduled_setpoint_unavailable"
    registry = er.async_get(hass)
    target = registry.async_update_entity(target.entity_id, new_entity_id="number.renamed_schedule")
    await hass.async_block_till_done()
    hass.states.async_set(target.entity_id, "23")
    await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert instance.command.await_args.args[2]["entity_id"] == target.entity_id

    renamed = registry.async_update_entity(source.entity_id, new_entity_id="climate.renamed")
    registry.async_update_entity(sensor.entity_id, new_entity_id="sensor.renamed_room")
    await hass.async_block_till_done()
    hass.states.async_set(renamed.entity_id, "heat", {**ATTRS, "temperature": 23})
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).attributes["temperature"] == 23
    assert hass.states.get(entity_id).attributes["sensor_temperature_id"] == "sensor.renamed_room"
    assert (await flow(hass, renamed))["reason"] == "already_configured"

    options = await hass.config_entries.options.async_init(entry.entry_id)
    updated = await hass.config_entries.options.async_configure(options["flow_id"], {"strategy": "manual"})
    assert updated["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert len(instance.connection) == 1
    assert hass.states.get(entity_id).attributes["temperature"] == 23
    assert hass.states.get(linked["window_open"].entity_id).state == STATE_UNAVAILABLE
    await hass.config_entries.async_remove(entry.entry_id)
    assert not instance.connection
    assert registry.async_get(entity_id) is None
    assert registry.async_get(renamed.entity_id).device_id == device.id
    assert dr.async_get(hass).async_get(device.id) is not None


@pytest.mark.asyncio
async def test_helper_entry_survives_device_reclassification(instance, monkeypatch):
    hass = instance.hass
    device, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    register("sensor", "system_status_code")
    integration = await loader.async_get_integration(hass, DOMAIN)
    integration_types = ["device", "hub", "service", "hardware"]

    with monkeypatch.context() as legacy:
        legacy.setitem(integration.manifest, "integration_type", "helper")
        legacy.setitem(integration.manifest, "version", "0.1.2")
        entry = (await flow(hass, source, diagnostics=True, valve_position=True))["result"]
        assert await _async_matching_config_entries_json_fragments(hass, ["helper"], DOMAIN)
        assert not await _async_matching_config_entries_json_fragments(hass, integration_types, DOMAIN)
        before = entry.as_dict()
        linked = entities(hass, entry)

    # A Core restart reloads this cached manifest property.
    integration.__dict__.pop("integration_type", None)
    assert integration.integration_type == "device"
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.state is config_entries.ConfigEntryState.LOADED
    assert hass.config_entries.async_get_entry(entry.entry_id).as_dict() == before
    assert entities(hass, entry) == linked
    assert {item.device_id for item in linked.values()} == {device.id}
    assert dr.async_get(hass).async_get(device.id).config_entry_id == instance.mqtt_entry.entry_id
    assert dr.async_entries_for_config_entry(dr.async_get(hass), entry.entry_id) == []
    assert not await _async_matching_config_entries_json_fragments(hass, ["helper"], DOMAIN)
    assert await _async_matching_config_entries_json_fragments(hass, integration_types, DOMAIN) == [entry.as_json_fragment]


@pytest.mark.asyncio
async def test_concurrent_contexts_and_independent_thermostats(instance):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    schedule_a = native_number(hass, register, SCHEDULED_COMMAND)
    first = (await flow(hass, source))["result"]
    original_runtime = first.runtime_data
    original_entity = entities(hass, first)["climate"]
    original_state = hass.states.get(original_entity.entity_id)
    original_report = original_state.last_reported

    _, other, register = add_source(instance, "trv_b", "0x0011223344556688")
    schedule_b = native_number(hass, register, SCHEDULED_COMMAND)
    second = (await flow(hass, other))["result"]
    assert first.runtime_data is original_runtime
    assert entities(hass, first)["climate"] == original_entity
    assert hass.states.get(original_entity.entity_id).last_reported == original_report
    entity_a = entities(hass, first)["climate"].entity_id
    entity_b = entities(hass, second)["climate"].entity_id
    started, finish = asyncio.Event(), asyncio.Event()
    messages = []

    async def submit(domain, service, data, *, context, blocking):
        assert blocking
        messages.append((domain, service, data, context))
        if len(messages) == 1:
            started.set()
            await finish.wait()

    instance.command.side_effect = submit

    async def send(entity_id, value, context=None):
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": value}, blocking=True, context=context)

    user = await hass.auth.async_create_user("Test user")
    manual = Context(user_id=user.id)
    scheduled = Context(parent_id="automation")
    active = asyncio.create_task(send(entity_a, 21, manual))
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        await send(entity_a, 22, scheduled)
        await send(entity_b, 23)
    finally:
        finish.set()
        await active
    assert messages[:2] == [
        ("climate", "set_temperature", {"entity_id": source.entity_id, "temperature": 21}, manual),
        ("number", "set_value", {"entity_id": schedule_a.entity_id, "value": 22}, scheduled),
    ]
    assert messages[2][:3] == ("number", "set_value", {"entity_id": schedule_b.entity_id, "value": 23})


@pytest.mark.asyncio
async def test_native_mqtt_command_equivalence(instance, forwarding_clock, monkeypatch):
    """Run Core's actual service handlers and MQTT entities using synthetic discovery."""
    hass = instance.hass
    _, source, register = add_source(instance, "example", "0x0011223344556677")
    sensor = register("sensor", "room", device_class="temperature").entity_id
    hass.states.async_set(register("switch", "switch_radiator_covered").entity_id, "on")
    scheduled = native_number(hass, register, SCHEDULED_COMMAND)
    prop = "external_measured_room_sensor"
    external = native_number(hass, register, prop, "2144")
    root = "zigbee2mqtt/fixture"
    climate = MqttClimate(hass, MqttClimate.config_schema()({
        "unique_id": source.unique_id, "temperature_command_topic": f"{root}/set/{MANUAL_COMMAND}",
        "temperature_state_topic": root, "temperature_state_template": "{{ value_json.occupied_heating_setpoint }}",
        "temperature_unit": "C", "min_temp": 5, "max_temp": 35, "temp_step": 0.5, "modes": ["heat", "off"],
        "mode_command_topic": f"{root}/set/system_mode",
        "mode_state_topic": root,
    }), instance.mqtt_entry, None)

    def mqtt_number(entry, name, low, high, step, **extra):
        return MqttNumber(hass, MqttNumber.config_schema()({
            "unique_id": entry.unique_id, "command_topic": f"{root}/set/{name}", "state_topic": root,
            "value_template": "{{ value_json." + name + " }}", "min": low, "max": high, "step": step, **extra,
        }), instance.mqtt_entry, None)

    native = {
        source.entity_id: climate,
        scheduled.entity_id: mqtt_number(scheduled, SCHEDULED_COMMAND, 5, 35, 0.5, unit_of_measurement="°C"),
        external.entity_id: mqtt_number(external, prop, -8000, 3500, 1),
    }
    for entity_id, entity in native.items():
        entity.entity_id = entity_id
    send = AsyncMock()
    monkeypatch.setattr(mqtt_entity, "async_publish", send)
    monkeypatch.setattr(mqtt_entity, "log_message", Mock())

    async def handler(domain, service, data, *, blocking, context=None):
        assert blocking
        entity = native[data["entity_id"]]
        values = {k: v for k, v in data.items() if k != "entity_id"}
        if domain == "number":
            values["value"] = float(values["value"])
        call = ServiceCall(hass, domain, service, values, context)
        if service == "set_hvac_mode":
            await entity.async_set_hvac_mode(values["hvac_mode"])
        else:
            await (_async_set_value if domain == "number" else _async_service_temperature_set)(entity, call)

    instance.command.side_effect = handler
    entry = (await flow(hass, source, external_sensor=sensor, forward_external_temperature=True))["result"]
    enhanced = entities(hass, entry)["climate"].entity_id
    user = await hass.auth.async_create_user("Test user")
    for context in (Context(user_id=user.id), None):
        for _ in range(2):
            await hass.services.async_call("climate", "set_temperature", {
                "entity_id": enhanced, "temperature": 22.26,
            }, blocking=True, context=context)
    await room_report(hass, sensor, 21.44)
    forwarding_clock.advance(15)
    await room_report(hass, sensor, 21.44)
    forwarding_clock.advance(30)
    await hass.async_block_till_done()
    assert [(c.args[1], float(c.args[2]), c.args[3:5]) for c in send.await_args_list] == [
        (f"{root}/set/{MANUAL_COMMAND}", 22.5, (0, False)),
        (f"{root}/set/{MANUAL_COMMAND}", 22.5, (0, False)),
        (f"{root}/set/{SCHEDULED_COMMAND}", 22.5, (0, False)),
        (f"{root}/set/{SCHEDULED_COMMAND}", 22.5, (0, False)),
        (f"{root}/set/{prop}", 2144, (0, False)),
        (f"{root}/set/{prop}", 2144, (0, False)),
    ]
    assert hass.states.get(enhanced).attributes["temperature"] == 20
    hass.states.async_set(source.entity_id, "heat", {**ATTRS, "hvac_modes": ["heat", "off"]})
    await hass.async_block_till_done()
    for strategy, ctx, prop in (("manual", None, MANUAL_COMMAND), ("scheduled", Context(user_id=user.id), SCHEDULED_COMMAND)):
        hass.config_entries.async_update_entry(entry, options={**entry.options, "strategy": strategy})
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        send.reset_mock()
        await hass.services.async_call("climate", "set_temperature", {
            "entity_id": enhanced, "temperature": 23, "hvac_mode": "off",
        }, blocking=True, context=ctx)
        assert [c.args[1] for c in send.await_args_list] == [f"{root}/set/system_mode", f"{root}/set/{prop}"]


@pytest.mark.asyncio
async def test_scheduled_number_binding_and_legacy_override(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    _, source, register = add_source(instance, "example", "0x0011223344556677")
    other, _, _ = add_source(instance, "other", "0x0011223344556688")
    entry = (await flow(hass, source))["result"]
    climate = entities(hass, entry)["climate"]
    hass.config_entries.async_update_entry(entry, options={**entry.options, "device_topic": "obsolete/topic"})
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert entities(hass, entry)["climate"] == climate
    stamp = hass.states.get(climate.entity_id).last_reported
    number_entity = native_number(hass, register, SCHEDULED_COMMAND)

    async def submit(error=None):
        args = {"entity_id": climate.entity_id, "temperature": 22}
        if error:
            with pytest.raises(HomeAssistantError) as exc:
                await hass.services.async_call("climate", "set_temperature", args, blocking=True)
            assert exc.value.translation_key == error
            instance.command.assert_not_awaited()
        else:
            await hass.services.async_call("climate", "set_temperature", args, blocking=True)

    registry.async_update_entity(number_entity.entity_id, device_id=other.id)
    await hass.async_block_till_done()
    await submit("scheduled_setpoint_missing")
    registry.async_update_entity(number_entity.entity_id, device_id=source.device_id, disabled_by=er.RegistryEntryDisabler.USER)
    await hass.async_block_till_done()
    await submit("scheduled_setpoint_disabled")
    registry.async_remove(number_entity.entity_id)
    await hass.async_block_till_done()
    await submit("scheduled_setpoint_missing")
    restored = native_number(hass, register, SCHEDULED_COMMAND)
    registry.async_update_entity(restored.entity_id, disabled_by=None)
    await hass.async_block_till_done()
    assert hass.states.get(climate.entity_id).last_reported == stamp
    await submit()
    assert instance.command.await_args.args == ("number", "set_value", {"entity_id": restored.entity_id, "value": 22})


@pytest.mark.asyncio
async def test_demand_isolated_per_thermostat(instance):
    hass = instance.hass
    _, first, register_a = add_source(instance, "trv_a", "0x0011223344556677")
    _, second, register_b = add_source(instance, "trv_b", "0x0011223344556688")
    demand_a = register_a("sensor", "pi_heating_demand").entity_id
    demand_b = register_b("sensor", "pi_heating_demand").entity_id
    hass.states.async_set(demand_a, "0")
    hass.states.async_set(demand_b, "73")
    entry_a = (await flow(hass, first, valve_position=True))["result"]
    entry_b = (await flow(hass, second, valve_position=True))["result"]
    climate_a = entities(hass, entry_a)["climate"].entity_id
    climate_b = entities(hass, entry_b)["climate"].entity_id
    assert hass.states.get(climate_a).attributes["current_valve_position"] == 0
    assert hass.states.get(climate_b).attributes["current_valve_position"] == 73
    previous_b = hass.states.get(climate_b).last_reported
    hass.states.async_set(demand_a, "unavailable")
    await hass.async_block_till_done()
    assert "current_valve_position" not in hass.states.get(climate_a).attributes
    assert hass.states.get(climate_b).last_reported == previous_b


@pytest.mark.asyncio
async def test_latest_known_demand_and_regulation(instance, monkeypatch):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    demand = register("sensor", "pi_heating_demand").entity_id
    window = register("sensor", "window_open_internal").entity_id
    external = register("switch", "switch_window_open_external").entity_id
    status = register("sensor", "system_status_code").entity_id
    for entity_id, value in ((demand, "30"), (window, "closed"), (external, "off"), (status, "ok")):
        hass.states.async_set(entity_id, value)
    entry = (await flow(hass, source, diagnostics=True, valve_position=True))["result"]
    linked = entities(hass, entry)
    climate = linked["climate"].entity_id
    valve = linked["valve_alarm"].entity_id
    window_diag = linked["window_open"].entity_id

    async def update(entity_id, value):
        hass.states.async_set(entity_id, value)
        await hass.async_block_till_done()

    assert hass.states.get(climate).attributes["current_valve_position"] == 30
    await update(demand, "45")
    assert hass.states.get(climate).attributes["current_valve_position"] == 45
    reported = hass.states.get(climate).last_reported
    await update(demand, "45")
    hass.states.async_set(demand, "45", {"unit_of_measurement": "%"})
    await hass.async_block_till_done()
    assert hass.states.get(climate).last_reported == reported
    instance.connection[0](False)
    assert "current_valve_position" not in hass.states.get(climate).attributes
    instance.connection[0](True)
    assert hass.states.get(climate).attributes["current_valve_position"] == 45
    await update(demand, "46")
    assert hass.states.get(climate).attributes["current_valve_position"] == 46
    reported = hass.states.get(climate).last_reported
    window_reported = hass.states.get(window_diag).last_reported
    for transition in ("hold", "quarantine", "closed"):
        await update(window, transition)
        assert hass.states.get(climate).attributes["current_valve_position"] == 46
        assert hass.states.get(climate).last_reported == reported
        assert hass.states.get(window_diag).state == "off"
        assert hass.states.get(window_diag).last_reported == window_reported
    for suspension in ("open", "external_open"):
        await update(window, suspension)
        assert hass.states.get(climate).attributes["current_valve_position"] == 46
        await update(window, "hold")
        assert hass.states.get(climate).attributes["current_valve_position"] == 46
    await update(external, "on")
    assert hass.states.get(climate).attributes["current_valve_position"] == 46
    assert hass.states.get(window_diag).state == "on"
    await update(status, "motor_error,low_battery")
    assert hass.states.get(valve).state == "on"
    await update(status, "low_battery")
    assert hass.states.get(valve).state == "off"
    await update(external, "off")
    assert hass.states.get(climate).attributes["current_valve_position"] == 46
    for invalid in ("nan", "inf", "unknown", "unavailable", "-1", "101"):
        await update(demand, invalid)
        assert "current_valve_position" not in hass.states.get(climate).attributes
        await update(demand, "46")
        assert hass.states.get(climate).attributes["current_valve_position"] == 46
    for value in (46, 0):
        await update(demand, str(value))
        future = hass.states.get(demand).last_changed + timedelta(hours=3)
        with monkeypatch.context() as patch:
            patch.setattr(dt_util, "utcnow", lambda future=future: future)
            assert entry.runtime_data.valve_demand() == value
            await update(demand, str(value))
            assert hass.states.get(climate).attributes["current_valve_position"] == value
    await update(source.entity_id, "unavailable")
    assert all(hass.states.get(item.entity_id).state == STATE_UNAVAILABLE for item in linked.values())
    assert "current_valve_position" not in hass.states.get(climate).attributes
    hass.states.async_set(source.entity_id, "heat", ATTRS)
    await hass.async_block_till_done()
    assert hass.states.get(climate).attributes["current_valve_position"] == 0
    assert hass.states.get(window_diag).state == "off"


@pytest.mark.asyncio
@pytest.mark.parametrize(("active", "terminal", "restored"), [
    ("in_progress", "found", "0"),
    ("lost_in_progress", "lost", "42"),
])
async def test_adaptation_demand_follows_native_action(instance, active, terminal, restored):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    demand = register("sensor", "pi_heating_demand").entity_id
    adaptation = register("sensor", "adaptation_run_status").entity_id
    hass.states.async_set(demand, "7")
    entry = (await flow(hass, source, valve_position=True))["result"]
    climate = entities(hass, entry)["climate"].entity_id

    def assert_demand(expected, action):
        attrs = hass.states.get(climate).attributes
        assert attrs.get("current_valve_position") == expected
        assert attrs.get("hvac_action") == action

    assert_demand(7, "heating")
    hass.states.async_set(adaptation, active)
    await hass.async_block_till_done()
    assert_demand(100, "heating")
    reported = hass.states.get(climate).last_reported
    for value in ("unavailable", "nan", restored):
        hass.states.async_set(demand, value)
        await hass.async_block_till_done()
        assert_demand(100, "heating")
        assert hass.states.get(climate).last_reported == reported

    for action, expected, mirrored in (
        ("idle", 0, "idle"), (None, None, None), ("unknown", None, None),
        ("cooling", None, "cooling"), ("heating", 100, "heating"),
    ):
        attrs = {key: value for key, value in ATTRS.items() if key != "hvac_action"}
        if action is not None:
            attrs["hvac_action"] = action
        hass.states.async_set(source.entity_id, "heat", attrs)
        await hass.async_block_till_done()
        assert_demand(expected, mirrored)

    instance.connection[0](False)
    assert_demand(None, "heating")
    instance.connection[0](True)
    assert_demand(100, "heating")
    hass.states.async_set(source.entity_id, "unavailable", ATTRS)
    await hass.async_block_till_done()
    assert hass.states.get(climate).state == STATE_UNAVAILABLE
    assert "current_valve_position" not in hass.states.get(climate).attributes
    hass.states.async_set(source.entity_id, "heat", ATTRS)
    await hass.async_block_till_done()
    assert_demand(100, "heating")

    hass.states.async_set(adaptation, terminal)
    await hass.async_block_till_done()
    assert_demand(float(restored), "heating")
    hass.states.async_set(source.entity_id, "heat", {**ATTRS, "hvac_action": "idle"})
    await hass.async_block_till_done()
    assert_demand(float(restored), "idle")
    instance.command.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("internal", "off", "indeterminate", "block"), [
    ("quarantine", "off", STATE_UNAVAILABLE, None),
    ("closed", "off", STATE_UNAVAILABLE, None),
    ("hold", "off", STATE_UNAVAILABLE, None),
    ("open", "on", "on", "window"),
    ("external_open", "on", "on", "window"),
    ("unknown", STATE_UNAVAILABLE, STATE_UNAVAILABLE, None),
    ("unavailable", STATE_UNAVAILABLE, STATE_UNAVAILABLE, None),
    ("invalid", STATE_UNAVAILABLE, STATE_UNAVAILABLE, None),
    (None, STATE_UNAVAILABLE, STATE_UNAVAILABLE, None),
])
async def test_native_window_diagnostic_matrix(instance, internal, off, indeterminate, block):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    window = register("sensor", "window_open_internal").entity_id
    external = register("switch", "switch_window_open_external").entity_id
    demand = register("sensor", "pi_heating_demand").entity_id
    if internal is not None:
        hass.states.async_set(window, internal)
    hass.states.async_set(demand, "42")
    entry = (await flow(hass, source, diagnostics=True, valve_position=True))["result"]
    linked = entities(hass, entry)
    climate = linked["climate"].entity_id
    diagnostic = linked["window_open"].entity_id
    reported = hass.states.get(climate).last_reported

    for value, expected in (
        ("off", off), ("on", "on"), ("unknown", indeterminate),
        ("unavailable", indeterminate), ("invalid", indeterminate), (None, indeterminate),
    ):
        if value is None:
            hass.states.async_remove(external)
        else:
            hass.states.async_set(external, value)
        await hass.async_block_till_done()
        assert hass.states.get(diagnostic).state == expected, value
        state = hass.states.get(climate)
        assert state.attributes["current_valve_position"] == 42
        if block is None:
            assert "heating_blocked_by" not in state.attributes
        else:
            assert state.attributes["heating_blocked_by"] == block
        assert state.last_reported == reported


@pytest.mark.asyncio
@pytest.mark.parametrize(("prerequisite", "disruption"), [
    ("source", "disable"),
    ("demand", "disable"),
    ("demand", "remove"),
    ("internal", "remove"),
    ("external", "disable"),
    ("adaptation", "remove"),
])
async def test_demand_across_registry_changes(instance, prerequisite, disruption):
    hass = instance.hass
    registry = er.async_get(hass)
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    properties = {
        "demand": ("sensor", "pi_heating_demand", "45"),
        "internal": ("sensor", "window_open_internal", "closed"),
        "external": ("switch", "switch_window_open_external", "off"),
        "adaptation": ("sensor", "adaptation_run_status", "found"),
    }
    related = {"source": source}
    for key, (domain, prop, value) in properties.items():
        related[key] = register(domain, prop)
        hass.states.async_set(related[key].entity_id, value)
    status = register("sensor", "system_status_code")
    room_sensor = register("sensor", "room_temperature", device_class="temperature")
    entry = (await flow(hass, source, valve_position=True, external_sensor=room_sensor.entity_id))["result"]
    climate = entities(hass, entry)["climate"].entity_id
    demand_id = related["demand"].entity_id

    def published_demand():
        return hass.states.get(climate).attributes.get("current_valve_position")

    hass.states.async_set(demand_id, "45")
    await hass.async_block_till_done()
    assert published_demand() == 45

    registry.async_update_entity(room_sensor.entity_id, new_entity_id="sensor.renamed_room")
    registry.async_update_entity(status.entity_id, new_entity_id="sensor.renamed_status")
    await hass.async_block_till_done()
    assert hass.states.get(climate).attributes["sensor_temperature_id"] == "sensor.renamed_room"
    assert entry.runtime_data.ids["status"] == "sensor.renamed_status"
    assert published_demand() == 45

    item = related[prerequisite]
    if disruption == "disable":
        registry.async_update_entity(item.entity_id, disabled_by=er.RegistryEntryDisabler.USER)
    else:
        registry.async_remove(item.entity_id)
    await hass.async_block_till_done()
    assert prerequisite not in entry.runtime_data.ids
    assert published_demand() == (None if prerequisite in {"source", "demand"} else 45)

    if disruption == "disable":
        registry.async_update_entity(item.entity_id, disabled_by=None)
    else:
        domain, prop, value = properties[prerequisite]
        item = register(domain, prop)
        hass.states.async_set(item.entity_id, value)
    await hass.async_block_till_done()
    assert entry.runtime_data.ids[prerequisite] == item.entity_id
    assert published_demand() == 45


@pytest.mark.asyncio
async def test_native_heating_block_transitions(instance):
    hass = instance.hass
    registry = er.async_get(hass)
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    _, other, _ = add_source(instance, "trv_b", "0x0011223344556688")
    window = register("sensor", "window_open_internal")
    external = register("switch", "switch_window_open_external")
    mounted = register("binary_sensor", "mounted_mode_active")
    control = register("switch", "switch_mounted_mode_control")
    demand = register("sensor", "pi_heating_demand")
    adaptation = register("sensor", "adaptation_run_status")
    fault = register("sensor", "system_status_code")
    hass.states.async_set(demand.entity_id, "42")
    entry = (await flow(hass, source, valve_position=True))["result"]
    second = (await flow(hass, other))["result"]
    climate = entities(hass, entry)["climate"].entity_id
    other_climate = entities(hass, second)["climate"].entity_id
    other_report = hass.states.get(other_climate).last_reported
    assert set(entities(hass, entry)) == {"climate"}

    def assert_signals(block, valve):
        attrs = hass.states.get(climate).attributes
        assert attrs.get("heating_blocked_by") == block
        assert attrs.get("current_valve_position") == valve

    async def update(item, value, attrs=None):
        hass.states.async_set(item.entity_id, value, attrs)
        await hass.async_block_till_done()

    assert_signals(None, 42)
    await update(control, "on")
    assert_signals(None, 42)
    for state in ("closed", "hold", "quarantine", "unknown", "unavailable", "invalid"):
        await update(window, state)
        assert_signals(None, 42)
    await update(external, "on")
    assert_signals(None, 42)
    await update(window, "external_open")
    assert_signals("window", 42)
    await update(external, "off")
    await update(window, "open")
    assert_signals("window", 42)
    reported = hass.states.get(climate).last_reported
    await update(window, "open", {"friendly_name": "Renamed"})
    assert hass.states.get(climate).last_reported == reported

    await update(mounted, "on")
    assert_signals("mounted_mode", 42)
    await update(mounted, "unavailable")
    assert_signals("window", 42)
    await update(mounted, "on")
    await update(window, "unavailable")
    assert_signals("mounted_mode", 42)
    await update(window, "open")

    registry.async_update_entity(mounted.entity_id, disabled_by=er.RegistryEntryDisabler.USER)
    await hass.async_block_till_done()
    assert_signals("window", 42)
    registry.async_update_entity(mounted.entity_id, disabled_by=None)
    await update(mounted, "on")
    assert_signals("mounted_mode", 42)
    registry.async_remove(mounted.entity_id)
    await hass.async_block_till_done()
    assert_signals("window", 42)
    mounted = register("binary_sensor", "mounted_mode_active")
    await update(mounted, "on")
    assert_signals("mounted_mode", 42)

    reported = hass.states.get(climate).last_reported
    await update(demand, "80")
    assert_signals("mounted_mode", 80)
    assert hass.states.get(climate).last_reported > reported
    reported = hass.states.get(climate).last_reported
    await update(demand, "80")
    assert hass.states.get(climate).last_reported == reported
    await update(demand, "0")
    assert_signals("mounted_mode", 0)
    for invalid in ("nan", "unavailable"):
        await update(demand, invalid)
        assert_signals("mounted_mode", None)
    hass.states.async_remove(demand.entity_id)
    await hass.async_block_till_done()
    assert_signals("mounted_mode", None)
    await update(demand, "42")
    for adapting in ("in_progress", "lost_in_progress"):
        await update(adaptation, adapting)
        assert_signals("mounted_mode", 100)
    await update(mounted, "off")
    assert_signals("window", 100)
    await update(source, "heat", {**ATTRS, "hvac_action": "idle"})
    assert_signals("window", 0)
    await update(source, "heat", ATTRS)
    await update(mounted, "on")
    await update(adaptation, "found")
    assert_signals("mounted_mode", 42)

    for connection in instance.connection:
        connection(False)
    assert_signals(None, None)
    for connection in instance.connection:
        connection(True)
    assert_signals("mounted_mode", 42)
    await update(source, "unavailable")
    assert_signals(None, None)
    await update(source, "heat", ATTRS)
    assert_signals("mounted_mode", 42)
    reported = hass.states.get(climate).last_reported
    await update(mounted, "off")
    assert_signals("window", 42)
    assert hass.states.get(climate).last_reported > reported
    await update(window, "closed")
    assert_signals(None, 42)
    await update(mounted, "invalid")
    await update(demand, "0")
    assert_signals(None, 0)
    await update(adaptation, "in_progress")
    assert_signals(None, 100)
    await update(adaptation, "found")
    await update(fault, "motor_error,encoder_jammed")
    assert_signals(None, 0)
    assert hass.states.get(other_climate).last_reported == other_report


@pytest.mark.asyncio
async def test_heating_block_option_and_existing_entries(instance):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    mounted = register("binary_sensor", "mounted_mode_active")
    demand = register("sensor", "pi_heating_demand")
    adaptation = register("sensor", "adaptation_run_status")
    hass.states.async_set(mounted.entity_id, "on")
    hass.states.async_set(demand.entity_id, "55")
    entry = (await flow(hass, source))["result"]
    # Simulate an entry saved before the option was introduced.
    options = {key: value for key, value in entry.options.items() if key != "report_heating_block"}
    hass.config_entries.async_update_entry(entry, options=options)
    assert await hass.config_entries.async_reload(entry.entry_id)
    climate = entities(hass, entry)["climate"].entity_id
    attrs = hass.states.get(climate).attributes
    assert attrs["heating_blocked_by"] == "mounted_mode"
    assert "current_valve_position" not in attrs
    reported = hass.states.get(climate).last_reported
    hass.states.async_set(adaptation.entity_id, "in_progress")
    await hass.async_block_till_done()
    assert "current_valve_position" not in hass.states.get(climate).attributes
    assert hass.states.get(climate).last_reported == reported
    hass.states.async_set(adaptation.entity_id, "found")

    form = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        form["flow_id"], {"report_heating_block": False, "valve_position": True}
    )
    assert result["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert entry.options["report_heating_block"] is False
    attrs = hass.states.get(climate).attributes
    assert "heating_blocked_by" not in attrs
    assert attrs["current_valve_position"] == 55
    hass.states.async_set(mounted.entity_id, "off")
    await hass.async_block_till_done()
    assert hass.states.get(climate).attributes["current_valve_position"] == 55


@pytest.mark.asyncio
async def test_climate_report_freshness_is_independent_of_diagnostics(instance):
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    window = register("sensor", "window_open_internal").entity_id
    status = register("sensor", "system_status_code").entity_id
    demand = register("sensor", "pi_heating_demand").entity_id
    hass.states.async_set(demand, "30")
    entry = (await flow(hass, source, diagnostics=True, valve_position=True))["result"]
    linked = entities(hass, entry)
    climate_id = linked["climate"].entity_id
    window_id = linked["window_open"].entity_id
    alarm_id = linked["valve_alarm"].entity_id
    reported = hass.states.get(climate_id).last_reported
    updated = hass.states.get(climate_id).last_updated

    hass.states.async_set(window, "hold")
    hass.states.async_set(demand, "30")
    hass.states.async_set(status, "motor_error,unrecognized_error")
    await hass.async_block_till_done()
    assert hass.states.get(window_id).state == STATE_UNAVAILABLE
    assert hass.states.get(alarm_id).state == "on"
    assert hass.states.get(climate_id).last_reported == reported
    alarm_reported = hass.states.get(alarm_id).last_reported
    hass.states.async_set(source.entity_id, "heat", ATTRS)
    await hass.async_block_till_done()
    assert hass.states.get(climate_id).last_reported > reported
    assert hass.states.get(climate_id).last_updated == updated
    assert hass.states.get(alarm_id).last_reported == alarm_reported

    hass.states.async_set(status, "low_battery,future_code")
    await hass.async_block_till_done()
    assert hass.states.get(alarm_id).state == STATE_UNAVAILABLE
    hass.states.async_set(status, "low_battery,invalid_clock_information")
    await hass.async_block_till_done()
    assert hass.states.get(alarm_id).state == "off"

    hass.states.async_set(source.entity_id, "heat", {**ATTRS, "current_temperature": 20.1})
    await hass.async_block_till_done()
    assert hass.states.get(climate_id).last_updated > updated
    assert hass.states.get(climate_id).attributes["current_temperature"] == 20.1


@pytest.mark.asyncio
async def test_optional_alarm_and_forwarding(instance):
    hass = instance.hass
    _, source, _ = add_source(instance, "trv_a", "0x0011223344556677")
    hass.states.async_set(source.entity_id, "heat", {
        **ATTRS, "min_temp": 10, "max_temp": 25, "supported_features": 17,
        "hvac_modes": ["heat", "off"], "preset_modes": ["away"], "preset_mode": "away",
    })
    entry = (await flow(hass, source, diagnostics=True))["result"]
    linked = entities(hass, entry)
    assert set(linked) == {"climate", "window_open"}
    entity_id = linked["climate"].entity_id
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 9.5}, blocking=True)
    instance.publish.assert_not_awaited()

    forwarded = AsyncMock()
    service_registry = type(hass.services)
    original = service_registry.async_call

    async def redirect(registry, domain, called, data, **kwargs):
        if data["entity_id"] == source.entity_id:
            await forwarded(domain, called, data, **kwargs)
        else:
            await original(registry, domain, called, data, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(service_registry, "async_call", redirect)
        for service, arguments in (("set_hvac_mode", {"hvac_mode": "off"}), ("set_preset_mode", {"preset_mode": "away"})):
            await hass.services.async_call("climate", service, {"entity_id": entity_id, **arguments}, blocking=True)
            assert forwarded.await_args.args == ("climate", service, {"entity_id": source.entity_id, **arguments})


@pytest.mark.asyncio
async def test_installed_sat_diagnostic_discovery(instance):
    """Run the installed SAT implementation against local HA registry entries."""
    if not (source_file := os.environ.get("SAT_ROOM_BALANCE_SOURCE")):
        pytest.skip("Set SAT_ROOM_BALANCE_SOURCE to the installed SAT room_balance.py")
    tree = ast.parse(Path(source_file).read_text(encoding="utf-8"))
    nodes = [
        node for node in tree.body
        if (isinstance(node, ast.ClassDef) and node.name in {"RoomSignals", "RoomSignalReading"})
        or (isinstance(node, ast.Assign) and any(isinstance(name, ast.Name) and name.id.startswith("UNIQUE_ID_") for name in node.targets))
    ]
    scope = {
        "__name__": __name__, "dataclass": dataclass, "Optional": Optional,
        "HomeAssistant": HomeAssistant, "er": er, "STATE_ON": STATE_ON,
        "BinarySensorDeviceClass": BinarySensorDeviceClass,
        "SensorDeviceClass": SensorDeviceClass, "float_value": number,
    }
    # Explicit opt-in: the caller supplies a trusted copy of their installed SAT source.
    exec(compile(ast.Module(body=nodes, type_ignores=[]), source_file, "exec"), scope)  # noqa: S102
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    window = register("sensor", "window_open_internal").entity_id
    external = register("switch", "switch_window_open_external").entity_id
    hass.states.async_set(window, "open")
    hass.states.async_set(external, "off")
    for domain, prop, value, device_class in (
        ("sensor", "system_status_code", "encoder_jammed", None),
        ("sensor", "local_temperature", "19.4", "temperature"),
    ):
        item = register(domain, prop, device_class=device_class)
        hass.states.async_set(item.entity_id, value)
    entry = (await flow(hass, source, diagnostics=True))["result"]
    linked = entities(hass, entry)
    enhanced = linked["climate"].entity_id
    signals = scope["RoomSignals"].read(hass, enhanced)
    assert (signals.window_open, signals.valve_alarm, signals.device_temperature) == (True, True, 19.4)
    registry = er.async_get(hass)
    for key, suffix in (("window_open", "native_window_open"), ("valve_alarm", "valve_alarm")):
        item = linked[key]
        old = registry.async_update_entity(item.entity_id, new_entity_id=f"binary_sensor.legacy_{key}")
        await hass.async_block_till_done()
        regenerated = registry.async_regenerate_entity_id(old)
        assert regenerated == f"binary_sensor.trv_a_climate_{suffix}"
        registry.async_update_entity(old.entity_id, new_entity_id=regenerated)
        await hass.async_block_till_done()
        assert hass.states.get(old.entity_id) is None
        assert hass.states.get(regenerated).state == "on"
    assert scope["RoomSignals"].read(hass, enhanced) == signals
    for closed in ("quarantine", "hold"):
        hass.states.async_set(window, closed)
        await hass.async_block_till_done()
        assert not scope["RoomSignals"].read(hass, enhanced).window_open
    hass.states.async_set(external, "on")
    await hass.async_block_till_done()
    assert scope["RoomSignals"].read(hass, enhanced).window_open
    assert "heating_blocked_by" not in hass.states.get(enhanced).attributes
    instance.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_installed_sat_valve_arbitration(instance):
    """Exercise SAT's actual valve threshold and absent-value fallback."""
    if not (source_file := os.environ.get("SAT_AREA_SOURCE")):
        pytest.skip("Set SAT_AREA_SOURCE to a trusted SAT area.py")
    tree = ast.parse(Path(source_file).read_text(encoding="utf-8"))
    area = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Area")
    methods = {"valve_position", "requires_heat", "reports_block", "is_blocked", "is_calling"}
    area.body = [node for node in area.body if isinstance(node, ast.FunctionDef) and node.name in methods]
    scope = {
        "Optional": Optional, "State": object, "HVACAction": HVACAction,
        "ATTR_CURRENT_VALVE_POSITION": "current_valve_position",
        "ATTR_HEATING_BLOCKED_BY": "heating_blocked_by",
        "float_value": number, "COLD_SETPOINT": 22,
    }
    # Explicit opt-in: the caller supplies trusted SAT source.
    exec(compile(ast.Module(body=[area], type_ignores=[]), source_file, "exec"), scope)  # noqa: S102
    hass = instance.hass
    _, source, register = add_source(instance, "trv_a", "0x0011223344556677")
    demand = register("sensor", "pi_heating_demand").entity_id
    hass.states.async_set(demand, "0")
    entry = (await flow(hass, source, valve_position=True))["result"]
    climate = entities(hass, entry)["climate"].entity_id
    room = scope["Area"]()
    room._hass = hass
    room.pid = SimpleNamespace(available=True, output=30)
    for value, expected_position, expected_heat in (("0", 0, False), ("9.5", 9.5, False), ("10", 10, True), ("unavailable", None, True)):
        hass.states.async_set(demand, value)
        await hass.async_block_till_done()
        room.climate_state = hass.states.get(climate)
        assert room.valve_position == expected_position
        assert room.requires_heat is expected_heat

    adaptation = register("sensor", "adaptation_run_status").entity_id
    hass.states.async_set(adaptation, "in_progress")
    for action, expected_position, expected_heat in (("idle", 0, False), ("heating", 100, True)):
        hass.states.async_set(source.entity_id, "heat", {**ATTRS, "hvac_action": action})
        await hass.async_block_till_done()
        room.climate_state = hass.states.get(climate)
        assert room.valve_position == expected_position
        assert room.requires_heat is expected_heat
        assert room.is_calling is expected_heat
    hass.states.async_set(adaptation, "found")

    window = register("sensor", "window_open_internal")
    mounted = register("binary_sensor", "mounted_mode_active")
    external = register("switch", "switch_window_open_external")
    hass.states.async_set(demand, "80")
    await hass.async_block_till_done()
    room.climate_state = hass.states.get(climate)
    assert room.valve_position == 80 and room.requires_heat and room.is_calling
    for item, active, inactive, reason in ((window, "open", "closed", "window"), (mounted, "on", "off", "mounted_mode")):
        hass.states.async_set(item.entity_id, active)
        await hass.async_block_till_done()
        room.climate_state = hass.states.get(climate)
        assert room.climate_state.attributes["heating_blocked_by"] == reason
        assert room.valve_position == 80
        assert room.reports_block(room.climate_state) and room.is_blocked
        assert not room.is_calling and not room.requires_heat

        hass.states.async_set(item.entity_id, inactive)
        await hass.async_block_till_done()
        room.climate_state = hass.states.get(climate)
        assert not room.is_blocked and room.is_calling and room.requires_heat
        assert room.valve_position == 80

    hass.states.async_set(external.entity_id, "on")
    for value, expected in (("80", True), ("9.5", False)):
        hass.states.async_set(demand, value)
        await hass.async_block_till_done()
        room.climate_state = hass.states.get(climate)
        assert room.valve_position == float(value)
        assert not room.is_blocked
        assert room.requires_heat is expected

    hass.states.async_set(demand, "80")
    hass.states.async_set(window.entity_id, "external_open")
    hass.config_entries.async_update_entry(entry, options={**entry.options, "report_heating_block": False})
    assert await hass.config_entries.async_reload(entry.entry_id)
    room.climate_state = hass.states.get(climate)
    assert not room.is_blocked and room.is_calling and room.requires_heat
    assert room.valve_position == 80
