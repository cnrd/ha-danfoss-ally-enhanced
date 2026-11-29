"""Configuration keys and protocol constants."""

DOMAIN = "danfoss_ally_enhanced"
CONF_SOURCE = "source"
CONF_EXTERNAL = "external_sensor"
CONF_FORWARD = "forward_external_temperature"
CONF_WINDOW = "coordinate_windows"
CONF_CONTACTS = "window_contacts"
CONF_OPEN_DELAY = "window_open_delay"
CONF_CLOSE_DELAY = "window_close_delay"
CONTACT_CLASSES = {"door", "garage_door", "opening", "window"}
DEFAULT_WINDOW_DELAY = 30
MAX_WINDOW_DELAY = 3600
CONF_STRATEGY = "strategy"
CONF_VALVE = "valve_position"
CONF_HEATING_BLOCK = "report_heating_block"
CONF_DIAGNOSTICS = "diagnostics"

AUTOMATIC = "automatic"
SCHEDULED = "scheduled"
MANUAL = "manual"
MANUAL_COMMAND = "occupied_heating_setpoint"
SCHEDULED_COMMAND = "occupied_heating_setpoint_scheduled"
