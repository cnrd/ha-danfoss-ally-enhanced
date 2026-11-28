"""Offline tests for the Danfoss and Zigbee2MQTT contracts."""

import json

import pytest
from homeassistant.core import Context

from custom_components.danfoss_ally_enhanced.const import (
    MANUAL_COMMAND,
    SCHEDULED_COMMAND,
)
from custom_components.danfoss_ally_enhanced.protocol import (
    discovery_topic,
    number,
    setpoint_key,
    valid_device_topic,
    valve_alarm,
    window_open,
)

UID = "0x0011223344556677_climate_zigbee2mqtt"


@pytest.mark.parametrize(("strategy", "user", "parent", "key"), [
    ("automatic", None, None, SCHEDULED_COMMAND),
    ("automatic", "user", None, MANUAL_COMMAND),
    ("automatic", "user", "parent", SCHEDULED_COMMAND),
    ("automatic", None, "parent", SCHEDULED_COMMAND),
    ("scheduled", "user", None, SCHEDULED_COMMAND),
    ("manual", None, None, MANUAL_COMMAND),
])
def test_routing(strategy, user, parent, key):
    assert setpoint_key(strategy, Context(user_id=user, parent_id=parent)) == key
    assert setpoint_key("automatic", None) == SCHEDULED_COMMAND


def test_discovery():
    device = "custom/zigbee/Room 1/TRV"
    payload = {
        "uniq_id": UID,
        "temp_cmd_t": f"{device}/set/{MANUAL_COMMAND}",
        "temp_stat_t": device,
        "curr_temp_t": device,
        "curr_temp_tpl": "{{ value_json.local_temperature }}",
        "o": {"name": "Zigbee2MQTT", "sw": "2.14.3"},
        "min_temp": 5,
        "max_temp": 35,
        "temp_step": 0.5,
        "modes": ["heat"],
    }
    assert discovery_topic(json.dumps(payload), UID) == device
    assert discovery_topic(json.dumps(payload), "other") is None
    assert discovery_topic("", UID) is None
    assert discovery_topic(json.dumps({**payload, "temp_stat_t": "different"}), UID) is None
    assert discovery_topic(json.dumps({**payload, "temp_cmd_t": f"{device}/set/{SCHEDULED_COMMAND}"}), UID) is None
    component = {"p": "climate", "unique_id": UID, "temperature_command_topic": "~/set", "temperature_state_topic": "~"}
    assert discovery_topic(json.dumps({"~": device, "cmps": {"climate": component}}), UID) == device
    assert not valid_device_topic("custom/+/trv")
    assert not valid_device_topic("custom/trv/set")


@pytest.mark.parametrize(("internal", "off", "on", "indeterminate"), [
    ("quarantine", False, True, None),
    ("closed", False, True, None),
    ("hold", False, True, None),
    ("open", True, True, True),
    ("external_open", True, True, True),
    ("unknown", None, True, None),
    ("unavailable", None, True, None),
    ("invalid", None, True, None),
    (None, None, True, None),
])
def test_windows(internal, off, on, indeterminate):
    assert window_open(internal, "off") is off
    assert window_open(internal, "on") is on
    for external in (None, "unknown", "unavailable", "invalid"):
        assert window_open(internal, external) is indeterminate


@pytest.mark.parametrize(("payload", "expected"), [
    ("motor_error,low_battery", True), ("encoder_jammed", True), ("ok", False),
    ("invalid_clock_information,low_battery", False), ("lost", None),
    ("lost_in_progress", None), ("unknown", None), (None, None),
])
def test_actuator_faults(payload, expected):
    assert valve_alarm(payload) is expected


@pytest.mark.parametrize("value", ["unknown", "unavailable", "nan", "inf", None, True, {}])
def test_invalid_telemetry(value):
    assert number(value) is None
