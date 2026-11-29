"""Offline tests for the Danfoss and Zigbee2MQTT contracts."""

import pytest
from homeassistant.core import Context

from custom_components.danfoss_ally_enhanced.const import (
    MANUAL_COMMAND,
    SCHEDULED_COMMAND,
)
from custom_components.danfoss_ally_enhanced.protocol import (
    number,
    setpoint_key,
    valve_alarm,
    window_open,
)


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
