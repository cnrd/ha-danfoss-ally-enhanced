# Danfoss Ally Enhanced

A Home Assistant adapter for existing Danfoss Ally thermostats paired with Zigbee2MQTT. Add one **Enhanced** climate per physical thermostat. The original climate stays in place and supplies the authoritative state. The adapter links its entities to the existing MQTT device without taking ownership. SAT is optional; it is not a dependency.

## Install and configure

Requires Home Assistant **2026.11.3** or newer and a working Home Assistant MQTT integration with Zigbee2MQTT-discovered Danfoss Ally 014G2461/014G2463 climate entities.

1. Install it as a HACS custom repository (category **Integration**), or copy `custom_components/danfoss_ally_enhanced` to your Home Assistant `custom_components` directory. Restart Home Assistant to load the new integration.
2. In **Settings → Devices & services → Add integration**, choose **Danfoss Ally Enhanced** and select the original climate entity.
3. Start with one thermostat and leave valve demand and additional diagnostics disabled for the first test. Verify both climates have the same readings and appear on the same physical device. Options can be changed without restarting Home Assistant.
4. If discovery cannot resolve the topic, enter the full **device** topic (for example `my/zigbee/Living Room/Radiator`), not a `/set` topic. Overrides must be updated manually after a Zigbee2MQTT rename. For automatic discovery the adapter watches the per-device climate and device discovery topics for the registered climate's exact MQTT unique ID, including updates and deletions. It does not guess from Home Assistant entity IDs or friendly names. Unrecognized layouts, missing discovery, or conflicting advertised topics require an override.

To remove the adapter, delete its config entry. Do not delete the physical MQTT device. If a controller has already been pointed at the enhanced entity, reselect the original climate there before removing the adapter.

## Setpoint routing

| Strategy | Command |
| --- | --- |
| Automatic (default) | Authenticated top-level Home Assistant call: `occupied_heating_setpoint`. Calls with a parent context, no user, or no context: `occupied_heating_setpoint_scheduled`. |
| Always scheduled | `occupied_heating_setpoint_scheduled` |
| Always manual | `occupied_heating_setpoint` |

Automatic routing is a heuristic, not an identity check. An authenticated script or API client that looks like a direct user will use the manual path. The SAT 5.1.0 code issues its climate setpoint service calls without passing a user context. Use **Always scheduled** if the origin of commands is uncertain. Dial adjustments still take place directly on the thermostat.

The adapter uses Home Assistant's MQTT connection. It converts the temperature to Celsius, rounds to the native half-degree step, rejects out-of-bounds targets, and publishes one non-retained command. It does not queue or retry while MQTT is unavailable and does not suppress repeated user requests. The enhanced target changes only when the **original Zigbee2MQTT climate** reports the new value. Supported HVAC, preset and on/off services are forwarded to the original. Fan, swing, humidity and ranged setpoint controls are not implemented or advertised.

## Optional SAT signals

- **`sensor_temperature_id`** is the configured external temperature sensor's current entity ID. SAT can read its own availability, state and freshness. The adapter does not copy the external temperature into the climate or send it to the valve. SAT 5.1.0 reads the numeric state directly; select a sensor whose displayed temperature scale matches the controller's expectations.
- **`current_valve_position`** is the native `pi_heating_demand` as a number from 0 to 100, not an independently measured spindle position. Danfoss calls it “% of valve opening,” and the converter exposes it as demand without rescaling. Converter 26.12.0 asks for reporting at a 10-point change or up to hourly; this is not a measured cadence and existing device configuration may differ. Zigbee2MQTT can republish cached values alongside unrelated reports, so unchanged values do not renew freshness. The adapter requires an observed numeric change after startup/reconnect and expires it after two hours. It omits invalid data and demand during unavailable, unconfirmed window, or adaptation states. A steady but valid value can therefore disappear. Actual valve travel during window suspension or adaptation was **not** verified. This option defaults off because SAT can use demand for boiler arbitration.
- **Native window open** is a diagnostic `binary_sensor` with device class `window`. Confirmed native `open`, `external_open` or an asserted external flag means on; internal `closed` plus external off means off. `hold` (possible opening), `quarantine`, and unknown or missing readings do not establish closure. SAT 5.1.0 itself treats only `on` as an active signal, not `unavailable`. This diagnostic does not control window suspension.
- **Valve alarm** reports Danfoss E6 motor error and E13 encoder jam when the Zigbee2MQTT `system_status_code` sensor is available. Low battery, clock faults and adaptation activity are not actuator alarms. Converter 26.12.0 did **not** expose the Ally status sensor; newer converter source does. The alarm remains unavailable with no status data. `lost`/`lost_in_progress` describe valve-characteristic validity, not a confirmed physical failure.
- **Device temperature:** compatible Zigbee2MQTT discovery can expose `local_temperature` with device class `temperature`, which SAT 5.1.0 can find when it is the sole temperature sensor on the device. This is the eTRV's calibrated local temperature, not verified raw body temperature, and not a substitute for an external room sensor. No duplicate or synthetic `device_temperature` sensor is created. The adapter does not emit `heating_blocked_by`: there is no verified mapping for all of SAT's expected blocking semantics.

Both diagnostic binary sensors are opt-in: because SAT searches by **device**, they can be discovered even if SAT still references the original climate. If an existing enabled binary sensor already matches SAT's discovery rules, the adapter reuses it by not adding a second one.

There is no room grouping, setpoint synchronization, external-temperature forwarding, load balancing, boiler control or management of any other Danfoss feature. Existing blueprints and heating integrations keep those responsibilities.

## Verification


- [Danfoss eTRV Feature Catalogue](https://assets.danfoss.com/documents/latest/602270/AU417130778872en-000201.pdf), sections 1.5, 1.6, 2.1, 2.6 and 3.3.
- [Zigbee2MQTT Ally documentation](https://www.zigbee2mqtt.io/devices/014G2461.html), [converter 26.12.0](https://github.com/Koenkk/zigbee-herdsman-converters/tree/v26.12.0/src), and [current converter](https://github.com/Koenkk/zigbee-herdsman-converters/blob/master/src/devices/danfoss.ts). Converter 26.12.0 sends one Zigbee command for either key (types 1 and 0 respectively); current upstream may send the manual Zigbee command twice internally. The adapter intentionally publishes only once.
- [Home Assistant 2026.11.3 source](https://github.com/home-assistant/core/tree/2026.11.3/homeassistant): `helpers/device.py` and `Entity.device_entry` for non-owning association; `helpers/service.py` for entity service context; `components/mqtt` for publish/subscribe.
- SAT 5.1.0: `climate.py`, `area.py`, `room_balance.py`. Discovery recognizes `window` class or `window_open` in a binary sensor unique ID, `valve_alarm` in a binary sensor unique ID, and exactly one `temperature` sensor (preferring a unique ID containing `device_temperature`).

Run local tests (real HA Core, no broker or thermostat):

```sh
uv run --python 3.14 --with-requirements requirements-test.txt --no-project python -m pytest -q
```

The optional SAT contract test also passed against the SAT 5.1.0 `RoomSignals` implementation with simulated telemetry. To rerun it, set `SAT_ROOM_BALANCE_SOURCE` to a trusted local copy of the installed `room_balance.py` before running pytest. It does not require running SAT or the heating system.
