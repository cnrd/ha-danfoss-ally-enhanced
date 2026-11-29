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
from homeassistant.components.config.config_entries import (
    _async_matching_config_entries_json_fragments,
)
from homeassistant.components.sensor import SensorDeviceClass
from homeassistant.const import STATE_ON, STATE_UNAVAILABLE, EntityCategory
from homeassistant.core import Context, HomeAssistant, State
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

    subscriptions = {}
    connection = []
    connected = Mock(return_value=True)
    publish = AsyncMock()

    async def subscribe(_hass, topic, listener):
        assert topic not in subscriptions
        subscriptions[topic] = listener
        return lambda: subscriptions.pop(topic)

    def connection_status(_hass, listener):
        connection.append(listener)
        return lambda: connection.remove(listener)

    monkeypatch.setattr(mqtt, "async_setup_entry", AsyncMock(return_value=True))
    monkeypatch.setattr(mqtt, "async_unload_entry", AsyncMock(return_value=True))
    monkeypatch.setattr(mqtt, "async_wait_for_mqtt_client", AsyncMock(return_value=True))
    monkeypatch.setattr(mqtt, "async_subscribe", subscribe)
    monkeypatch.setattr(mqtt, "async_subscribe_connection_status", connection_status)
    monkeypatch.setattr(mqtt, "is_connected", connected)
    monkeypatch.setattr(mqtt, "async_publish", publish)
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
    hass.states.async_set(climate.entity_id, "heat", ATTRS)
    return device, climate, register


async def flow(hass, source, **options):
    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
    assert result["type"] == FlowResultType.FORM
    result = await hass.config_entries.flow.async_configure(result["flow_id"], {"source": source.entity_id, **options})
    await hass.async_block_till_done()
    return result


def advertise(instance, source, ieee, device_topic):
    subscription = f"ha/custom/climate/{ieee}/+/config"
    topic = subscription.replace("+", "climate")
    instance.subscriptions[subscription](SimpleNamespace(topic=topic, payload=json.dumps({
        "uniq_id": source.unique_id, "temp_stat_t": device_topic,
        "temp_cmd_t": f"{device_topic}/set/{MANUAL_COMMAND}",
    })))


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
    return clock


async def add_forwarding(instance, mode="off", *, name="test_trv", ieee="0x0011223344556677", sensor=None, enabled=True):
    hass = instance.hass
    _, source, register = add_source(instance, name, ieee)
    cover = register("switch", "switch_radiator_covered").entity_id
    hass.states.async_set(cover, mode)
    sensor = sensor or register("sensor", "room", device_class="temperature").entity_id
    entry = (await flow(hass, source, external_sensor=sensor, forward_external_temperature=enabled,
                        device_topic=f"mock/{name}"))["result"]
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
    entry = (await flow(hass, source, external_sensor=sensor, forward_external_temperature=True,
                        device_topic="mock/example"))["result"]
    await room_report(hass, sensor, 21)
    instance.publish.assert_not_awaited()
    forwarder = entry.runtime_data.forwarder
    assert forwarder.diagnostics()["suspension_reason"] == "unknown_cover_mode"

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
        hass, "mock/example/set", '{"external_measured_room_sensor": 2100}', qos=0, retain=False,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "period"), [("off", 175), ("on", 30)])
async def test_forwarding_refresh_and_stale_recovery(instance, forwarding_clock, mode, period):
    hass = instance.hass
    entry, _, sensor, _ = await add_forwarding(instance, mode)
    climate = entities(hass, entry)["climate"].entity_id
    stamp = hass.states.get(climate).last_reported
    await room_report(hass, sensor, 21.4)
    instance.publish.assert_awaited_once_with(hass, "mock/test_trv/set", '{"external_measured_room_sensor": 2140}', qos=0, retain=False)
    for minute in range(10, period, 10):
        forwarding_clock.advance(minute)
        await room_report(hass, sensor, 21.4)
    forwarding_clock.advance(period - 0.01)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 1
    forwarding_clock.advance(period)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 2
    assert entry.runtime_data.forwarder.last_publish_reason == "periodic refresh"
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
    assert entry.runtime_data.forwarder.last_publish_reason == "normal change"
    forwarding_clock.advance(6)
    await room_report(hass, sensor, 21.59)
    assert instance.publish.await_count == 2
    await room_report(hass, sensor, 21.60)
    assert instance.publish.await_count == 3
    assert entry.runtime_data.forwarder.last_publish_reason == "immediate change"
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
    assert json.loads(instance.publish.await_args.args[2]) == {"external_measured_room_sensor": 2140}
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
    assert snapshot["suspension_reason"] == "unknown_cover_mode"
    assert snapshot["last_published_c"] == 21.4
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
    _, _, _, _ = await add_forwarding(instance, "on", name="second", ieee="0x0011223344556688", sensor=sensor)
    disabled, _, _, _ = await add_forwarding(instance, name="disabled", ieee="0x0011223344556699", sensor=sensor, enabled=False)
    assert (await async_get_config_entry_diagnostics(hass, disabled))["external_temperature"]["status"] == "disabled"
    await room_report(hass, sensor, 21)
    forwarding_clock.advance(5)
    await room_report(hass, sensor, 21.1)
    assert [c.args[1] for c in instance.publish.await_args_list].count("mock/test_trv/set") == 1
    assert [c.args[1] for c in instance.publish.await_args_list].count("mock/second/set") == 2

    started, cancelled = asyncio.Event(), asyncio.Event()

    async def pending(_hass, topic, *_args, **_kwargs):
        if topic == "mock/test_trv/set":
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
    instance.publish.assert_awaited_once_with(hass, "mock/test_trv/set", '{"external_measured_room_sensor": 2200}', qos=0, retain=False)


@pytest.mark.parametrize(("value", "unit", "expected"), [
    ("21.416", "°C", 2142), ("294.55", "K", 2140), ("35", "°C", 3500),
    ("35.001", "°C", None), ("-80", "°C", None), ("-79.999", "°C", None),
    ("-80.1", "°C", None), ("-79.99", "°C", -7999), ("nan", "°C", None),
    ("inf", "°C", None), ("21", "%", None), ("21", None, None),
])
def test_forwarding_native_value_validation(value, unit, expected):
    assert centidegrees(State("sensor.example", value, {"unit_of_measurement": unit})) == expected


@pytest.mark.asyncio
async def test_forwarding_enablement_and_topic_recovery(instance, forwarding_clock):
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
    advertise(instance, source, ieee, "mock/example")
    await hass.async_block_till_done()
    instance.publish.assert_not_awaited()  # No seed from the already-present state.

    topic = f"ha/custom/device/{ieee}/config"
    listener = instance.subscriptions[topic]
    listener(SimpleNamespace(topic=topic, payload=json.dumps({
        "uniq_id": source.unique_id, "temp_stat_t": "mock/other",
        "temp_cmd_t": f"mock/other/set/{MANUAL_COMMAND}",
    })))
    await room_report(hass, sensor, 21)
    instance.publish.assert_not_awaited()
    listener(SimpleNamespace(topic=topic, payload=""))
    await hass.async_block_till_done()
    instance.publish.assert_awaited_once()
    assert instance.publish.await_args.args[1] == "mock/example/set"


@pytest.mark.asyncio
async def test_forwarding_failed_attempt_and_immediate_refresh_reset(instance, forwarding_clock):
    hass = instance.hass
    entry, _, sensor, _ = await add_forwarding(instance, "on")
    await room_report(hass, sensor, 21)
    forwarding_clock.advance(2)
    instance.publish.side_effect = HomeAssistantError("mock broker error")
    await room_report(hass, sensor, 21.5)
    forwarder = entry.runtime_data.forwarder
    assert forwarder.diagnostics()["last_published_c"] == 21
    assert forwarder.diagnostics()["suspension_reason"] == "publish_failed"
    await room_report(hass, sensor, 21.5)
    assert instance.publish.await_count == 2
    instance.publish.side_effect = None
    forwarding_clock.advance(7)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    assert forwarder.last_publish_reason == "immediate change"
    forwarding_clock.advance(20)
    await room_report(hass, sensor, 21.5)
    forwarding_clock.advance(30)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 3
    forwarding_clock.advance(37)
    await hass.async_block_till_done()
    assert instance.publish.await_count == 4
    assert forwarder.last_publish_reason == "periodic refresh"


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

    topic = "custom/base/Room 1/TRV"
    advertise(instance, source, ieee, topic)
    await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    instance.publish.assert_awaited_once_with(hass, f"{topic}/set", json.dumps({SCHEDULED_COMMAND: 23.0}), qos=0, retain=False)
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
    with pytest.raises(HomeAssistantError) as missing:
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert missing.value.translation_key == "missing_topic"
    renamed_topic = "custom/base/New name/TRV"
    advertise(instance, source, ieee, renamed_topic)
    await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": 23}, blocking=True)
    assert instance.publish.await_args.args[1] == f"{renamed_topic}/set"

    registry = er.async_get(hass)
    renamed = registry.async_update_entity(source.entity_id, new_entity_id="climate.renamed")
    registry.async_update_entity(sensor.entity_id, new_entity_id="sensor.renamed_room")
    await hass.async_block_till_done()
    hass.states.async_set(renamed.entity_id, "heat", {**ATTRS, "temperature": 23})
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).attributes["temperature"] == 23
    assert hass.states.get(entity_id).attributes["sensor_temperature_id"] == "sensor.renamed_room"
    assert (await flow(hass, renamed))["reason"] == "already_configured"

    options = await hass.config_entries.options.async_init(entry.entry_id)
    updated = await hass.config_entries.options.async_configure(options["flow_id"], {"strategy": "manual", "device_topic": "override/TRV"})
    assert updated["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert not instance.subscriptions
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
    _, source, _ = add_source(instance, "trv_a", "0x0011223344556677")
    first = (await flow(hass, source, device_topic="base/A"))["result"]
    original_runtime = first.runtime_data
    original_entity = entities(hass, first)["climate"]
    original_state = hass.states.get(original_entity.entity_id)
    original_report = original_state.last_reported

    _, other, _ = add_source(instance, "trv_b", "0x0011223344556688")
    second = (await flow(hass, other, device_topic="base/B"))["result"]
    assert first.runtime_data is original_runtime
    assert entities(hass, first)["climate"] == original_entity
    assert hass.states.get(original_entity.entity_id).last_reported == original_report
    entity_a = entities(hass, first)["climate"].entity_id
    entity_b = entities(hass, second)["climate"].entity_id
    started, finish = asyncio.Event(), asyncio.Event()
    messages = []

    async def publish(_hass, topic, payload, **_kwargs):
        messages.append((topic, json.loads(payload)))
        if len(messages) == 1:
            started.set()
            await finish.wait()

    instance.publish.side_effect = publish

    async def send(entity_id, value, context=None):
        await hass.services.async_call("climate", "set_temperature", {"entity_id": entity_id, "temperature": value}, blocking=True, context=context)

    user = await hass.auth.async_create_user("Test user")
    active = asyncio.create_task(send(entity_a, 21, Context(user_id=user.id)))
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        await send(entity_a, 22, Context(parent_id="automation"))
        await send(entity_b, 23)
    finally:
        finish.set()
        await active
    assert messages == [("base/A/set", {MANUAL_COMMAND: 21}), ("base/A/set", {SCHEDULED_COMMAND: 22}), ("base/B/set", {SCHEDULED_COMMAND: 23})]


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
    adaptation = register("sensor", "adaptation_run_status").entity_id
    status = register("sensor", "system_status_code").entity_id
    for entity_id, value in ((demand, "30"), (window, "closed"), (external, "off"), (adaptation, "found"), (status, "ok")):
        hass.states.async_set(entity_id, value)
    entry = (await flow(hass, source, diagnostics=True, valve_position=True, device_topic="base/A"))["result"]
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
    for adapting in ("in_progress", "lost_in_progress"):
        await update(adaptation, adapting)
        assert "current_valve_position" not in hass.states.get(climate).attributes
        await update(adaptation, "found")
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
        assert_signals("mounted_mode", None)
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
    assert_signals(None, None)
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
    entry = (await flow(hass, source, diagnostics=True, device_topic="base/A"))["result"]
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
