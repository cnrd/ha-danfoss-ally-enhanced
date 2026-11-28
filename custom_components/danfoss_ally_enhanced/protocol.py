"""Zigbee2MQTT discovery and Danfoss telemetry interpretation."""

import json
import math
import re
from collections.abc import Mapping
from typing import Any

from homeassistant.core import Context

from .const import AUTOMATIC, MANUAL, MANUAL_COMMAND, SCHEDULED_COMMAND

CLIMATE_UID = re.compile(r"(0x[0-9a-fA-F]{16})_climate_zigbee2mqtt")
VALVE_FAULTS = {"motor_error", "encoder_jammed"}
OTHER_FAULTS = {
    "top_pcb_sensor_error", "side_pcb_sensor_error", "non_volatile_memory_error",
    "unknown_hw_error", "invalid_internal_communication", "invalid_clock_information",
    "radio_communication_error", "low_battery", "critical_low_battery",
}


def setpoint_key(strategy: str, context: Context | None) -> str:
    """Treat only a top-level authenticated call as likely user interaction."""
    if strategy == MANUAL or (
        strategy == AUTOMATIC and context and context.user_id and not context.parent_id
    ):
        return MANUAL_COMMAND
    return SCHEDULED_COMMAND


def number(value: Any) -> float | None:
    """Parse finite numeric telemetry, never accepting booleans."""
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def valid_device_topic(topic: Any) -> bool:
    """Validate a complete MQTT device topic (not its /set endpoint)."""
    if not isinstance(topic, str) or not topic.strip() or topic.endswith("/set"):
        return False
    try:
        return not any(c in topic for c in "+#\x00") and len(topic.encode()) <= 65531
    except UnicodeError:
        return False


def _expand(topic: Any, prefix: Any) -> str:
    if not isinstance(topic, str):
        return ""
    if isinstance(prefix, str) and topic.startswith("~"):
        return prefix + topic[1:]
    if isinstance(prefix, str) and topic.endswith("~"):
        return topic[:-1] + prefix
    return topic


def discovery_topic(payload: str, unique_id: str) -> str | None:
    """Resolve a device topic from a matching climate discovery component."""
    try:
        doc = json.loads(payload)
    except (ValueError, TypeError):
        return None
    if not isinstance(doc, Mapping):
        return None
    components = doc.get("components", doc.get("cmps"))
    candidates = components.values() if isinstance(components, Mapping) else (doc,)
    matches = set()
    for candidate in candidates:
        if not isinstance(candidate, Mapping):
            continue
        if candidate.get("unique_id", candidate.get("uniq_id")) != unique_id:
            continue
        if candidate.get("platform", candidate.get("p", "climate")) != "climate":
            continue
        command = candidate.get("temperature_command_topic", candidate.get("temp_cmd_t"))
        state = candidate.get("temperature_state_topic", candidate.get("temp_stat_t"))
        prefix = candidate.get("~", doc.get("~"))

        command, state = _expand(command, prefix), _expand(state, prefix)
        # Only route standard Zigbee2MQTT command discovery. A generic /set
        # endpoint also needs the matching device state topic as corroboration.
        suffix = f"/set/{MANUAL_COMMAND}"
        if command.endswith(suffix):
            topic = command.removesuffix(suffix)
            if state and state != topic:
                continue
        elif state and command == f"{state}/set":
            topic = state
        else:
            continue
        if valid_device_topic(topic):
            matches.add(topic)
    return next(iter(matches)) if len(matches) == 1 else None


def window_open(internal: str | None, external: str | None) -> bool | None:
    """Return native window status, or None when it cannot be determined."""
    if external == "on" or internal in ("open", "external_open"):
        return True
    if internal in ("quarantine", "closed", "hold") and external == "off":
        return False
    return None


def valve_alarm(status: str | None) -> bool | None:
    """Recognize only Danfoss actuator faults, not adaptation or battery faults."""
    if not status:
        return None
    if status == "ok":
        return False
    codes = {code.strip() for code in status.split(",")}
    if codes & VALVE_FAULTS:
        return True
    return False if codes <= OTHER_FAULTS else None
