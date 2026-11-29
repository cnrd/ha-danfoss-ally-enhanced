"""Native UI configuration for individual Danfoss Ally thermostats."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import probatio
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlowWithReload,
)
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import selector

from .const import (
    AUTOMATIC,
    CONF_CLOSE_DELAY,
    CONF_CONTACTS,
    CONF_DIAGNOSTICS,
    CONF_EXTERNAL,
    CONF_FORWARD,
    CONF_HEATING_BLOCK,
    CONF_OPEN_DELAY,
    CONF_SOURCE,
    CONF_STRATEGY,
    CONF_VALVE,
    CONF_WINDOW,
    CONTACT_CLASSES,
    DEFAULT_WINDOW_DELAY,
    DOMAIN,
    MANUAL,
    MAX_WINDOW_DELAY,
    SCHEDULED,
)
from .runtime import ally_source


def schema(sources: list[str] | None = None) -> probatio.Schema:
    """Build the common configuration form."""
    fields: dict[Any, Any] = {}
    if sources is not None:
        fields[probatio.Required(CONF_SOURCE)] = selector.EntitySelector(
            selector.EntitySelectorConfig(include_entities=sources, domain="climate")
        )
    fields.update({
        probatio.Optional(CONF_EXTERNAL): selector.EntitySelector(
            selector.EntitySelectorConfig(filter=[selector.EntityFilterSelectorConfig(domain="sensor", device_class="temperature")])
        ),
        probatio.Required(CONF_FORWARD, default=False): selector.BooleanSelector(),
        probatio.Required(CONF_WINDOW, default=False): selector.BooleanSelector(),
        probatio.Optional(CONF_CONTACTS): selector.EntitySelector(selector.EntitySelectorConfig(
            multiple=True, filter=[selector.EntityFilterSelectorConfig(
                domain=Platform.BINARY_SENSOR, device_class=sorted(CONTACT_CLASSES),
            )],
        )),
        **{
            probatio.Required(key, default=DEFAULT_WINDOW_DELAY): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=MAX_WINDOW_DELAY, step=1, unit_of_measurement="s", mode=selector.NumberSelectorMode.BOX),
            ) for key in (CONF_OPEN_DELAY, CONF_CLOSE_DELAY)
        },
        probatio.Required(CONF_STRATEGY, default=AUTOMATIC): selector.SelectSelector(
            selector.SelectSelectorConfig(options=[AUTOMATIC, SCHEDULED, MANUAL], translation_key="strategy")
        ),
        probatio.Required(CONF_VALVE, default=False): selector.BooleanSelector(),
        probatio.Required(CONF_HEATING_BLOCK, default=True): selector.BooleanSelector(),
        probatio.Required(CONF_DIAGNOSTICS, default=False): selector.BooleanSelector(),
    })
    return probatio.Schema(fields)


@callback
def validate_options(
    hass: HomeAssistant, data: dict[str, Any], previous: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate optional fields and store sensor UUID instead of its name."""
    options = {
        key: data[key]
        for key in (CONF_STRATEGY, CONF_VALVE, CONF_HEATING_BLOCK, CONF_DIAGNOSTICS, CONF_FORWARD, CONF_WINDOW)
        if key in data
    }
    errors = {}
    registry = er.async_get(hass)
    previous = previous or {}
    if ref := data.get(CONF_EXTERNAL):
        item = registry.async_get(ref)
        state = hass.states.get(item.entity_id) if item else None
        device_class = (
            (item.device_class or item.original_device_class) if item else None
        ) or (state.attributes.get("device_class") if state else None)
        if item is None and ref == previous.get(CONF_EXTERNAL):
            options[CONF_EXTERNAL] = ref
        elif not item or item.disabled or item.domain != "sensor" or (
            device_class != "temperature" and not (device_class is None and item.id == previous.get(CONF_EXTERNAL))
        ):
            errors[CONF_EXTERNAL] = "invalid_sensor"
        else:
            options[CONF_EXTERNAL] = item.id
    if data.get(CONF_FORWARD) and not data.get(CONF_EXTERNAL):
        errors[CONF_EXTERNAL] = "forwarding_requires_sensor"
    previous_contacts = set(previous.get(CONF_CONTACTS, []))
    contacts = []
    for ref in data.get(CONF_CONTACTS) or []:
        item = registry.async_get(ref)
        state = hass.states.get(item.entity_id) if item else None
        device_class = ((item.device_class or item.original_device_class) if item else None) or (
            state.attributes.get("device_class") if state else None
        )
        if item is None and ref in previous_contacts:
            contact = ref
        elif (not item or item.disabled or item.domain != Platform.BINARY_SENSOR or item.platform == DOMAIN
              or (device_class not in CONTACT_CLASSES and not (device_class is None and item.id in previous_contacts))):
            errors[CONF_CONTACTS] = "invalid_contact"
            break
        else:
            contact = item.id
        if contact not in contacts:
            contacts.append(contact)
    if contacts:
        options[CONF_CONTACTS] = contacts
    elif data.get(CONF_WINDOW):
        errors.setdefault(CONF_CONTACTS, "coordination_requires_contacts")
    for key in (CONF_OPEN_DELAY, CONF_CLOSE_DELAY):
        if key in data:
            value = data[key]
            if (isinstance(value, (int, float)) and not isinstance(value, bool)
                and 0 <= value <= MAX_WINDOW_DELAY and value == int(value)):
                options[key] = int(value)
            else:
                errors[key] = "invalid_window_delay"
    return options, errors


class AllyConfigFlow(ConfigFlow, domain=DOMAIN):
    """Configure exactly one adapter per physical Ally."""

    VERSION = 1

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Choose a physical thermostat and initial options."""
        errors = {}
        if user_input is not None:
            options, errors = validate_options(self.hass, user_input)
            if source := ally_source(self.hass, user_input[CONF_SOURCE]):
                assert source.device_id
                await self.async_set_unique_id(source.device_id)
                self._abort_if_unique_id_configured()
                if not errors:
                    state = self.hass.states.get(source.entity_id)
                    title = source.name or (state.name if state else source.original_name) or source.entity_id
                    return self.async_create_entry(title=title, data={CONF_SOURCE: source.id}, options=options)
            else:
                errors[CONF_SOURCE] = "invalid_source"
        sources = [item.entity_id for item in er.async_get(self.hass).entities.values() if item.domain == "climate" and ally_source(self.hass, item.entity_id)]
        if not sources:
            return self.async_abort(reason="no_sources")
        return self.async_show_form(step_id="user", data_schema=self.add_suggested_values_to_schema(schema(sources), user_input), errors=errors)

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> AllyOptionsFlow:
        """Return the options flow for this entry."""
        return AllyOptionsFlow()


class AllyOptionsFlow(OptionsFlowWithReload):
    """Reload only the adapter when its options change."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Edit routing and optional telemetry."""
        errors = {}
        if user_input is not None:
            options, errors = validate_options(self.hass, user_input, self.config_entry.options)
            if not errors:
                return self.async_create_entry(data=options)
        suggested = dict(self.config_entry.options) if user_input is None else user_input.copy()
        if user_input is None:
            registry = er.async_get(self.hass)
            # The picker displays live entity IDs by name and unresolved UUIDs as unknown.
            if ref := suggested.get(CONF_EXTERNAL):
                suggested[CONF_EXTERNAL] = er.async_resolve_entity_id(registry, ref) or ref
            if contacts := suggested.get(CONF_CONTACTS):
                suggested[CONF_CONTACTS] = [er.async_resolve_entity_id(registry, ref) or ref for ref in contacts]
        return self.async_show_form(step_id="init", data_schema=self.add_suggested_values_to_schema(schema(), suggested), errors=errors)
