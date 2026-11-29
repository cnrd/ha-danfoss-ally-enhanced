"""Mirror a Zigbee2MQTT climate and route its native setpoint commands."""

import math
from typing import Any

from homeassistant.components.climate import (
    ClimateEntity,
    ClimateEntityFeature,
    HVACAction,
    HVACMode,
)
from homeassistant.const import ATTR_FRIENDLY_NAME, UnitOfTemperature
from homeassistant.core import Context, HomeAssistant, State, callback, split_entity_id
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import translation
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.util.unit_conversion import TemperatureConverter

from . import AllyConfigEntry
from .const import (
    AUTOMATIC,
    CONF_EXTERNAL,
    CONF_HEATING_BLOCK,
    CONF_SOURCE,
    CONF_STRATEGY,
    CONF_VALVE,
    DOMAIN,
    MANUAL_COMMAND,
)
from .protocol import number, setpoint_key
from .runtime import Thermostat

FEATURES = (
    ClimateEntityFeature.TARGET_TEMPERATURE | ClimateEntityFeature.PRESET_MODE
    | ClimateEntityFeature.TURN_ON | ClimateEntityFeature.TURN_OFF
)


async def async_setup_entry(
    hass: HomeAssistant, entry: AllyConfigEntry, async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Add exactly one enhanced climate per configured device."""
    source = er.async_get(hass).async_get(entry.data[CONF_SOURCE])
    assert source is not None
    domain, object_id = split_entity_id(source.entity_id)
    state = hass.states.get(source.entity_id)
    source_name = (
        source.name
        or (state and state.attributes.get(ATTR_FRIENDLY_NAME))
        or er.async_get_legacy_friendly_name(hass, source)
        or object_id.removesuffix("_enhanced").replace("_", " ").title()
    )
    object_id = f"{object_id.removesuffix('_enhanced')}_enhanced"
    names = await translation.async_get_translations(hass, hass.config.language, "entity", {DOMAIN})
    template = names.get(f"component.{DOMAIN}.entity.climate.enhanced.name", "{source_name} Enhanced")
    async_add_entities([AllyClimate(entry, template.format(source_name=source_name), f"{domain}.{object_id}")])


class AllyClimate(ClimateEntity):
    """A non-optimistic, non-polling adapter for the underlying climate."""

    _attr_should_poll = False
    # This is a full source-derived name. Let Core separate an existing device
    # prefix rather than treating the whole name as a device-relative label.
    _attr_has_entity_name = False

    def __init__(self, entry: AllyConfigEntry, name: str, suggested_entity_id: str) -> None:
        self.source: Thermostat = entry.runtime_data
        self.device_entry = self.source.device
        self._attr_unique_id = f"{self.source.ieee}_enhanced"
        self._attr_name = name
        # The platform treats this as a suggestion, bypassing area/device
        # prefixes while still deferring to registered IDs and collision checks.
        self.entity_id = suggested_entity_id
        self._strategy = entry.options.get(CONF_STRATEGY, AUTOMATIC)
        self._show_demand = entry.options.get(CONF_VALVE, False)
        self._show_heating_block = entry.options.get(CONF_HEATING_BLOCK, True)
        self._service_context: Context | None = None
        self._mirror_metadata: tuple[str | None, dict[str, str | float]] = (None, {})

    async def async_added_to_hass(self) -> None:
        """Subscribe through the shared runtime."""
        await super().async_added_to_hass()
        self._mirror_metadata = self._metadata()
        self.async_on_remove(self.source.listen(self._source_updated))

    def _metadata(self) -> tuple[str | None, dict[str, str | float]]:
        return self.source.ids.get(CONF_SOURCE), self.extra_state_attributes

    @callback
    def _source_updated(self, source_report: bool) -> None:
        metadata = self._metadata()
        if source_report or metadata != self._mirror_metadata:
            self._mirror_metadata = metadata
            self.async_write_ha_state()

    @callback
    def async_set_context(self, context: Context) -> None:
        """Capture Core's service context for consumption at command entry."""
        super().async_set_context(context)
        self._service_context = context

    @callback
    def _take_context(self) -> Context | None:
        context, self._service_context = self._service_context, None
        return context

    @property
    def available(self) -> bool:
        return self.source.state(CONF_SOURCE) is not None

    def _attr(self, key: str) -> Any:
        return state.attributes.get(key) if (state := self.source.state(CONF_SOURCE)) else None

    @property
    def native_temperature_unit(self) -> str:
        return self._attr("temperature_unit") or self.hass.config.units.temperature_unit

    @property
    def native_current_temperature(self) -> float | None:
        return number(self._attr("current_temperature"))

    @property
    def native_target_temperature(self) -> float | None:
        return number(self._attr("temperature"))

    @property
    def min_temp(self) -> float:
        value = number(self._attr("min_temp"))
        return self._from_celsius(5) if value is None else value

    @property
    def max_temp(self) -> float:
        value = number(self._attr("max_temp"))
        return self._from_celsius(35) if value is None else value

    def _from_celsius(self, value: float) -> float:
        return TemperatureConverter.convert(value, UnitOfTemperature.CELSIUS, self.native_temperature_unit)

    @property
    def target_temperature_step(self) -> float | None:
        return number(self._attr("target_temp_step"))

    @property
    def hvac_mode(self) -> HVACMode | None:
        try:
            return HVACMode(self.source.text(CONF_SOURCE))
        except ValueError:
            return None

    @property
    def hvac_modes(self) -> list[HVACMode]:
        return [HVACMode(mode) for mode in self._attr("hvac_modes") or () if mode in HVACMode]

    @property
    def hvac_action(self) -> HVACAction | None:
        try:
            return HVACAction(self._attr("hvac_action"))
        except ValueError:
            return None

    @property
    def preset_mode(self) -> str | None:
        return self._attr("preset_mode")

    @property
    def preset_modes(self) -> list[str] | None:
        modes = self._attr("preset_modes")
        return list(modes) if modes is not None else None

    @property
    def supported_features(self) -> ClimateEntityFeature:
        return ClimateEntityFeature(self._attr("supported_features") or 0) & FEATURES

    @property
    def extra_state_attributes(self) -> dict[str, str | float]:
        attributes: dict[str, str | float] = {}
        if sensor := self.source.ids.get(CONF_EXTERNAL):
            attributes["sensor_temperature_id"] = sensor
        if self._show_demand and (demand := self.source.valve_demand()) is not None:
            attributes["current_valve_position"] = demand
        if self._show_heating_block and (reason := self.source.heating_block()) is not None:
            attributes["heating_blocked_by"] = reason
        return attributes

    async def async_set_temperature(self, **kwargs: Any) -> None:
        """Submit one native setpoint command and mirror the source report."""
        context = self._take_context()
        key = setpoint_key(self._strategy, context)
        value = number(kwargs.get("temperature"))
        if value is None or not self.min_temp <= value <= self.max_temp:
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key="invalid_temperature")
        if not self.available:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="source_unavailable")
        celsius = TemperatureConverter.convert(value, self.native_temperature_unit, UnitOfTemperature.CELSIUS)
        # Native protocol is in 0.5°C increments. Match nearest-step rounding
        # without sending a rounded value outside the source's configured limits.
        step = math.floor(celsius * 2 + 0.5) / 2
        if not 5 <= step <= 35 or not self.min_temp - 1e-6 <= self._from_celsius(step) <= self.max_temp + 1e-6:
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key="invalid_temperature")
        mode = kwargs.get("hvac_mode")
        if mode is not None and mode not in self.hvac_modes:
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key="unsupported_mode")
        manual = key == MANUAL_COMMAND
        if not self.source.connected:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="mqtt_disconnected")
        if not manual:
            self._scheduled_target()
        if mode is not None and mode != self.hvac_mode:
            await self._forward("set_hvac_mode", context, hvac_mode=mode)
        # Don't deduplicate equal setpoints: a repeat can deliberately request
        # a manual reaction even when the confirmed target is unchanged.
        if not self.source.connected:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="mqtt_disconnected")
        if manual:
            temperature = TemperatureConverter.convert(step, UnitOfTemperature.CELSIUS, self.hass.config.units.temperature_unit)
            await self._forward("set_temperature", context, temperature=temperature)
        else:
            target = self._scheduled_target()
            unit = target.attributes.get("unit_of_measurement", UnitOfTemperature.CELSIUS)
            if unit not in tuple(UnitOfTemperature):
                raise HomeAssistantError(translation_domain=DOMAIN, translation_key="scheduled_setpoint_unit")
            value = TemperatureConverter.convert(step, UnitOfTemperature.CELSIUS, unit)
            await self.hass.services.async_call(
                "number", "set_value", {"entity_id": target.entity_id, "value": value}, blocking=True, context=context,
            )

    def _scheduled_target(self) -> State:
        if not self.available:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="source_unavailable")
        if issue := self.source.command_entity_issue("scheduled_setpoint"):
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key=issue)
        target = self.source.state("scheduled_setpoint")
        assert target is not None
        return target

    async def _forward(self, service: str, context: Context | None, **data: Any) -> None:
        if not self.available or not (entity_id := self.source.ids.get(CONF_SOURCE)):
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="source_unavailable")
        await self.hass.services.async_call("climate", service, {"entity_id": entity_id, **data}, blocking=True, context=context)

    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        await self._forward("set_hvac_mode", self._take_context(), hvac_mode=hvac_mode)

    async def async_set_preset_mode(self, preset_mode: str) -> None:
        await self._forward("set_preset_mode", self._take_context(), preset_mode=preset_mode)

    async def async_turn_on(self) -> None:
        await self._forward("turn_on", self._take_context())

    async def async_turn_off(self) -> None:
        await self._forward("turn_off", self._take_context())
