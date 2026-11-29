"""Zigbee2MQTT discovery and Danfoss telemetry interpretation."""

import math
import re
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
