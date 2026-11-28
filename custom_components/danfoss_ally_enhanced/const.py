"""Configuration keys and protocol constants."""

from datetime import timedelta

DOMAIN = "danfoss_ally_enhanced"
CONF_SOURCE = "source"
CONF_EXTERNAL = "external_sensor"
CONF_STRATEGY = "strategy"
CONF_VALVE = "valve_position"
CONF_DIAGNOSTICS = "diagnostics"
CONF_TOPIC = "device_topic"

AUTOMATIC = "automatic"
SCHEDULED = "scheduled"
MANUAL = "manual"
MANUAL_COMMAND = "occupied_heating_setpoint"
SCHEDULED_COMMAND = "occupied_heating_setpoint_scheduled"
VALVE_MAX_AGE = timedelta(hours=2)
