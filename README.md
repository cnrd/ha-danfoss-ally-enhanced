# Danfoss Ally Enhanced

A Home Assistant adapter for existing Danfoss Ally thermostats paired with Zigbee2MQTT. Add one **Enhanced** climate per physical thermostat. The original climate stays in place and supplies the authoritative state. The adapter links its entities to the existing MQTT device without taking ownership. SAT is optional; it is not a dependency.

This is an independent integration, not affiliated with Danfoss. Its [radiator icon](custom_components/danfoss_ally_enhanced/brand/README.md) is original CC0 artwork, not the Danfoss logo.

## Install and configure

Requires Home Assistant **2026.11.3** or newer and a working Home Assistant MQTT integration with Zigbee2MQTT-discovered Danfoss Ally 014G2461/014G2463 climate entities.

1. Install it as a HACS custom repository (category **Integration**), or copy `custom_components/danfoss_ally_enhanced` to your Home Assistant `custom_components` directory. Restart Home Assistant to load the new integration.
2. In **Settings → Devices & services → Integrations**, select **Add integration**, choose **Danfoss Ally Enhanced**, and select the original Zigbee2MQTT climate entity. Starting with v0.1.3, it is listed as a device integration, not under **Helpers**.
3. Start with one thermostat and leave valve demand and additional diagnostics disabled for the first test. Verify both climates have the same readings and appear on the same physical device. Use the integration entry to change options without restarting Home Assistant.

**Upgrading to v0.2.2:** Existing entries, options, entity IDs, and device associations are preserved. The MQTT topic override was removed from the options UI; old stored overrides are ignored. No reimport or manual topic configuration is required.

**Upgrading from v0.1.2 or earlier:** Update the installed files and restart Home Assistant. Do not delete or re-add the integration. Existing entries, options, entity IDs, and device associations are retained. The **Integrations** listing changes, but no new virtual device is created and MQTT still owns the original device.

To remove the adapter, delete its config entry from **Integrations**. Do not delete the physical MQTT device. If a controller has already been pointed at the enhanced entity, reselect the original climate there before removing the adapter.

To add another or replacement TRV, pair it in Zigbee2MQTT first, then run **Add integration** again and select its original climate. Each physical TRV has its own config entry; adding one does not reload or change existing adapter entries. A replacement does not inherit the removed TRV's entry or controller assignments.

### Entity names and IDs

The default climate name comes from the original climate (for example, **Guest Room Radiator Enhanced**). Starting with v0.1.9, all three suggested IDs derive from the registered source climate ID, without using area names, device names, or display language. For `climate.guest_room_radiator`, the suggestions are:

| Entity | Suggested ID |
| --- | --- |
| Enhanced climate | `climate.guest_room_radiator_enhanced` |
| Native window open | `binary_sensor.guest_room_radiator_native_window_open` |
| Valve alarm | `binary_sensor.guest_room_radiator_valve_alarm` |

The diagnostic display names remain device-relative and translated. Home Assistant handles collisions, for example by adding `_2`. Naming works even when the source climate has no live state.

Home Assistant shows the device separately in entity selectors. If the source name is identical to the device name, the picker can still show **Enhanced** as the primary label, with the device and area on the second line. The full friendly name includes the device only once.

Existing IDs and custom names are retained, including when the native climate is renamed. You can regenerate an entity ID in Home Assistant or rename it manually. When regenerating, Home Assistant gives a custom entity name priority over the integration's suggestion. Removing and reimporting can restore the previous ID and custom name for the same unique ID. If you change or remove an entity ID, review references in integrations, dashboards, scripts, and automations.

## Setpoint routing

| Strategy | Command |
| --- | --- |
| Automatic (default) | Authenticated top-level Home Assistant call: `occupied_heating_setpoint`. Calls with a parent context, no user, or no context: `occupied_heating_setpoint_scheduled`. |
| Always scheduled | `occupied_heating_setpoint_scheduled` |
| Always manual | `occupied_heating_setpoint` |

Automatic routing is a heuristic, not an identity check. An authenticated script or API client that looks like a direct user will use the manual path. SAT 5.1.0 issues its climate setpoint service calls without passing a user context. Use **Always scheduled** if the origin of commands is uncertain. Dial adjustments still take place directly on the thermostat.

The adapter converts to Celsius, rounds to the native half-degree step and rejects out-of-bounds targets. Manual changes use `climate.set_temperature` on the original climate; scheduled changes use `number.set_value` on the native **Occupied heating setpoint scheduled** number. The adapter preserves the original service context and does not suppress repeated requests. A missing, disabled, or unavailable scheduled number causes an explicit error, never a manual fallback. The enhanced target changes only when the **original Zigbee2MQTT climate** reports the new value. Supported HVAC, preset and on/off services are forwarded to the original. Fan, swing, humidity and ranged setpoint controls are not implemented or advertised.

Native helpers are resolved by their Zigbee2MQTT registry unique IDs and must belong to the same MQTT device as the original climate. Renaming an entity does not break the lookup. Ally Enhanced does not enable disabled entities. Home Assistant's MQTT integration owns command topics, payloads and native availability. Ally Enhanced retains MQTT startup and connection checks so commands are blocked during a broker disconnect even before the native state updates; it does not subscribe to device topics or publish commands itself.

## Climate freshness

On Home Assistant 2026.11.3, changed states and identical state writes use separate events. The adapter listens to both for the **original climate**. An identical source write refreshes the enhanced entity's `last_reported` without changing its `last_updated`. Changes to `heating_blocked_by` or `current_valve_position` can also advance the enhanced climate timestamp. Repeated identical metadata or unrelated diagnostic updates do not write the climate. Diagnostics write independently and only when their translated value changes.

This mirrors Home Assistant **entity reports**, not Zigbee temperature samples. Home Assistant does not track `last_reported` per attribute or let an adapter preserve the source timestamp. Setup, reload, and changes to optional climate attributes can advance the enhanced timestamp without a new temperature measurement. The source MQTT climate itself can also write a state with cached `local_temperature`. No polling or timestamp manipulation is used.

For SAT 5.1.0 control-temperature freshness, configure a real room sensor when available: SAT prefers its own `last_reported` check on the referenced sensor, and falls back to climate freshness when the sensor is unavailable, stale, or not configured. SAT's separate `room_temperature` accessor also prefers the referenced sensor when available, but does not apply the same age check.

## Optional SAT signals

- **`sensor_temperature_id`** is the configured external temperature sensor's current entity ID. SAT can read its own availability, state and freshness. The adapter does not copy the external temperature into the climate or send it to the valve. SAT 5.1.0 reads the numeric state directly; select a sensor whose displayed temperature scale matches the controller's expectations.
- **`current_valve_position`** is an opt-in demand signal. In normal regulation it exposes the latest valid native `pi_heating_demand` (0–100, including zero). Danfoss calls that “% of valve opening”; it is a regulation signal, not independently measured spindle position or a guaranteed recent register reading. SAT 5.1.0 uses a 10% threshold when demand is present and falls back to PID-based arbitration when it is absent.
- **Native window open** is a diagnostic `binary_sensor` with device class `window`. Per the [Danfoss feature catalogue](https://assets.danfoss.com/documents/latest/602270/AU417130778872en-000201.pdf) §3.3, internal states 0–2 (`quarantine`, `closed`, `hold`) report closed when the external flag is off. States 3–4 (`open`, `external_open`) report open regardless of the external flag. An asserted external window request independently turns the diagnostic on; with no positive indication and insufficient telemetry to establish closure, it is unavailable. SAT 5.1.0 treats only `on` as active. This diagnostic is distinct from confirmed heating suspension: an external request alone does not set `heating_blocked_by`.
- **Valve alarm** translates E6 / bit 5 (`motor_error`) and E13 / bit 12 (`encoder_jammed`), including mixed fault lists. An explicit actuator fault wins even if another name is unrecognized. `ok` or only recognized non-actuator errors means off. An unrecognized name without a known actuator fault, or missing status, means unavailable. Converter 26.125.0 drops unknown bits before decoding (unknown-only can become `ok`); the adapter cannot recover those bits. Adaptation state, including `lost`/`lost_in_progress`, is not an actuator alarm. The adapter does not create an alarm if the enabled native status sensor is missing at setup. Reload the adapter after that sensor becomes registered or enabled.
- **Device temperature:** Zigbee2MQTT `local_temperature` comes from the thermostat's Zigbee Local Temperature register. HA uses it both for `current_temperature` on the original climate (which may round it) and, separately, for MQTT discovery's `sensor.*_local_temperature` with device class `temperature`. SAT 5.1.0 finds this existing sensor when it is the only eligible temperature sensor (or prefers a uniquely named `device_temperature` sensor). No extra sensor is created. Danfoss documents calibration of Local Temperature and describes external-temperature compensation in exposed mode and a separate control input/algorithm in covered mode. That does not make the register raw body temperature or the external room sensor.
- **`heating_blocked_by`** reports `window` for internal `open` or `external_open` (Danfoss §3.3 codes 3/4), or `mounted_mode` when the native read-only `mounted_mode_active` binary sensor is on (Danfoss §1.5/1.7). Mounting mode takes precedence; no new entity or device is created. SAT 5.1.0 treats either reason as truthy and excludes the climate from relevant heating arbitration, regardless of valve demand or PID output. **Report native heating blocks** defaults on, including for existing entries. It is independent of valve demand and diagnostics. An external window request alone, `hold`, `quarantine`, zero demand, `heat_required`, `heat_available`, and temperature above setpoint do not produce a hard block. Adaptation can require available heat, and a fault does not establish whether the valve is stuck open or closed, so neither produces a hard block.

Block reporting uses the latest valid state from the available native entity, while MQTT and the original climate are available. Missing or unavailable optional sources do not override a valid block from another source. The reason disappears when it clears, with no timer or latch. Native state can be cached; device availability does not guarantee recent reporting of individual attributes. The window and valve alarm diagnostics are unchanged.

### Valve demand availability and freshness

- The adapter omits demand when MQTT disconnects or the source climate is missing or unavailable. Outside active adaptation it also omits demand if the native MQTT demand sensor is missing or unavailable or its value is invalid. It relies on the enabled native entities on the same device, not a separate value cache. Enable [Zigbee2MQTT device availability](https://www.zigbee2mqtt.io/guide/configuration/device-availability.html) so standard HA discovery gates both entities on **bridge and device** availability. The passive timeout measures time since **any** device traffic, not demand-register freshness; a battery device can remain available for many hours without reporting. Without device availability, the adapter cannot detect a silent TRV on its own.
- Valve demand and heating blocks are independent. Window suspension, an external window request, and mounting mode no longer suppress native PI demand. During suspension or mounting mode, that regulation value may not reflect how far the physical valve is open. SAT 5.1.0 honors a reported heating block before evaluating valve demand or PID output in room arbitration. Turning off **Report native heating blocks** removes that override, but leaves valid demand exposed if enabled.
- During active adaptation (`in_progress` / `lost_in_progress`), native PI can stay below SAT's 10% threshold while the thermostat reports heating. The adapter instead translates the original climate's `hvac_action`: `heating` → 100, `idle` → 0. A missing or unexpected action omits demand so SAT can fall back to PID. These are synthetic demand values, not physical valve positions. This does not require the PI sensor or a separate `heat_required` entity. The mirrored action and any separate heating block are unchanged. Normal PI reporting resumes immediately when adaptation ends, even if PI has not changed.
- Zigbee2MQTT 2.14.4 with zigbee-herdsman-converters 26.139.0 maps Ally `running_state` to HA `hvac_action`. On each applicable message the converter prefers Danfoss output status when present, otherwise heat required. The action can therefore differ from a separate `heat_required` reading if the registers disagree or arrive in different messages. Binary demand changes room PID eligibility, not the PID output or SAT's separate whole-system heating gate. It cannot guarantee a particular boiler flow temperature or successful adaptation.
- SAT 5.1.0's room-balancing monitor uses window and valve alarm diagnostics, not `heating_blocked_by`, to exclude steady samples. An active window diagnostic still excludes window suspension from that sampling; mounting mode can contribute samples, and window suspension can also contribute if diagnostics are disabled. SAT does not universally exclude blocked rooms from PID updates, median temperature error calculations, or learning. These limitations do not change the native demand reported by this adapter.
- SAT 5.1.0 does not distinguish synthetic adaptation demand from normal PI. If an adapting room qualifies for steady room-balance sampling, 0/100 can bias its valve-position medians and balance advice. Heating-curve advice does not use 0/100 as a numeric input, but eligibility can change which room supplies the advice sample.
- In Zigbee2MQTT 2.14.3, [`filtered_cache`](https://github.com/Koenkk/zigbee2mqtt/blob/2.14.3/lib/state.ts) filters the **stored copy**, not the in-flight update. With a per-device filter of `"^pi_heating_demand$"`, an unchanged report still appears if the converter supplies that field. Once the cache is filtered, unrelated updates and cache replay omit it. A value already in the persistent cache can still appear on the first publish or startup replay because Zigbee2MQTT loads the old cache without applying the filter, then merges before filtering. MQTT does not label startup replays; retained messages and read responses can also carry demand. Disabling caching or changing the MQTT output format does not add Zigbee report provenance.
- The filter does not remove the field from MQTT discovery. The [HA discovery template](https://github.com/Koenkk/zigbee2mqtt/blob/2.14.3/lib/extension/homeassistant.ts) renders an empty value when the field is absent; the native numeric sensor ignores that empty state and retains the last value while available. The [Zigbee2MQTT frontend](https://github.com/Koenkk/zigbee2mqtt/blob/2.14.3/lib/extension/frontend.ts) seeds new sessions from cache and receives live updates, so a newly opened session can lack demand until the next report. Consumers expecting full snapshots may need changes; forwarding and load balancing use other fields and do not depend on PI demand being cached. The filter can help a controlled observer distinguish field-bearing packets after cache cleanup, but v0.1.4 does not require it or use packet arrivals, HA timestamps, or `last_seen` for attribute-specific expiration. No active reads are added.

Both diagnostic binary sensors are opt-in: because SAT searches by **device**, they can be discovered even if SAT still references the original climate. If an existing enabled binary sensor already matches SAT's discovery rules, the adapter reuses it by not adding a second one.

There is no room grouping, setpoint synchronization, load balancing, or boiler control. Existing blueprints and heating integrations keep those responsibilities.

## External room temperature forwarding (v0.2)

Select a registered room-temperature sensor, then opt in to **Forward external room temperature to thermostat**. This defaults to off, including for existing entries. The sensor can still be exposed to SAT independently. The thermostat continues to regulate itself; the adapter neither compensates its setpoint nor writes `radiator_covered`. The adapter reads that mode from the native Zigbee2MQTT switch; keep the switch enabled. Enable Zigbee2MQTT device availability so the native climate reflects both bridge and device availability. Without device availability reporting, a silent valve cannot be detected by the adapter.

| Mode | Minimum interval for a ≥0.10 °C change | Immediate change | Refresh even if unchanged | Native fallback |
| --- | --- | --- | --- | --- |
| Exposed | 30 min | ≥0.50 °C | 175 min | 180 min |
| Covered | 5 min | ≥0.50 °C | 30 min | 35 min |

Changes are measured against the last successfully submitted value in integer centidegrees. The ≥0.50 °C shortcut deliberately preserves the blueprint's behavior even though it can exceed Danfoss's normal update frequency. Forwarding calls `number.set_value` on the native **External measured room sensor** number (e.g. **2144** for **21.44 °C**); keep both that number and the native **Radiator covered** switch enabled and available. Each thermostat has its own schedule even when sharing a sensor. Forwarding continues independently of heating-system availability in v0.2.

After setup or reload, the adapter waits for a new HA sensor observation instead of seeding from the existing state. Changed and identical reports count; restored states and metadata-only changes do not. Measurements older than 25 minutes are not forwarded. A sensor that reports only on numeric change may therefore go stale. HA can still receive cached upstream data as a new report; its timestamps are not proof of a physical measurement. Similarly, the cover switch can retain a cached value after a valve reset.

Missing or stale measurements, missing prerequisites, and offline devices suspend forwarding. The valve falls back to native regulation when its own timer expires; the adapter never writes `-8000` or substitutes local temperature. Recovery uses the latest valid observation without replaying missed intervals. Native service failures are retried no sooner than the normal interval. Service completion (or a Zigbee2MQTT echo) is not confirmation of delivery. Zigbee2MQTT may still deliver an already queued command after forwarding stops.

**Migrate one thermostat at a time:** disable that thermostat's existing forwarding blueprint, enable forwarding in Ally Enhanced, and verify. To roll back, disable Ally Enhanced forwarding before re-enabling the blueprint. Never run both writers for one thermostat. Neither step requires changing SAT or radiator cover mode.

Home Assistant's **Download diagnostics** returns a redacted snapshot with forwarding status, measurement age, the last native command attempt and successful submission, and the next evaluation. It adds no entities, climate attributes, or persistent storage.

## Window and door coordination (v0.3)

Enable **Window and door coordination** for each thermostat you want to manage. It is off by default, including on upgrade. Select one or more registered physical contact sensors and set opening and closing delays (both default to **30 seconds**; zero is supported). Thermostats can share contacts and keep independent delays. Renaming a registered contact is supported; reselect a replacement if it has a different registry identity.

- **Any known open** requests native suspension. **All known closed** releases it. If none is open and any contact is missing, unknown, or unavailable, the coordinator cancels the pending transition and leaves the native request unchanged, even if it is already asserted.
- Startup, reload, and communication recovery reconcile the current states with a fresh delay. Changes that leave the aggregate unchanged do not restart it. The coordinator uses the existing native Zigbee2MQTT external-window switch and sends nothing while it, the native climate, or MQTT is unavailable. If the switch already matches, there is no write.
- For a stable request, the coordinator allows one delayed correction after a previously matching switch diverges, and one retry after a service error. The retry waits at least 30 seconds and respects a longer configured transition delay. Identical reports do not renew these budgets. After a successful submission, a six-minute response deadline only marks an unanswered request as a mismatch; it never triggers a write. There is no polling, periodic reassertion, or automatic expiry.

Contact state, external request, reported switch state, and native internal suspension are distinct. Successful HA service submission or a switch echo does not confirm physical suspension. `heating_blocked_by` still uses the thermostat's internal report, and the existing window diagnostic keeps its previous semantics. The coordinator does not change the native feature flag, cover mode, setpoint, or HVAC mode. External temperature forwarding and SAT's whole-house ventilation are independent. Redacted on-demand diagnostics show contact counts, both native reports, the pending action, and the retry/correction state without adding entities or recorder entries.

**Migration:** Disable the old writer before enabling coordination, then verify the contacts and native request. If a legacy automation writes to multiple thermostats, hand them off together or remove the migrating target from the legacy writer first. **Rollback:** Disable coordination before re-enabling the old writer. Disabling, unloading, or removing the coordinator does not clear an asserted request. Verify the switch during handoff; an edge-triggered automation may not correct it until a contact changes. Never run two writers for the same valve.

**Hardware validation (separate approval):** In both covered and exposed modes, record contact state, external request, internal status, PI demand, running state, `heat_required`, physical valve evidence, setpoint, external temperature, and Zigbee delivery and subsequent reports. Test opening even if internal status does not change, closing, a prolonged opening, thermostat reset, manual and scheduled setpoint changes, and active adaptation. Do not infer actual suspension from a successful command alone. Validate both modes before migration.

## Verification

### Zigbee2MQTT compatibility

- The [26.125.0 Danfoss converter](https://github.com/Koenkk/zigbee-herdsman-converters/blob/v26.125.0/src/devices/danfoss.ts) adds diagnostic status reporting and newer exposes, including `heating_system_mode`, heat limits and `idle` as the adaptation control enum. Its setpoint path still uses types 1 (manual) and 0 (scheduled), but now sends **two** Zigbee commands internally for the manual key, versus one on 26.12.0. Ally Enhanced submits one temperature service call to the native entity. Updated `running_state` uses `danfossOutputStatus` when included, otherwise `danfossHeatRequired` when included. Cached MQTT properties are not evidence of a current expose or of a fresh report; see [the 2.14.3 state publisher](https://github.com/Koenkk/zigbee2mqtt/blob/2.14.3/lib/controller.ts).
- Zigbee2MQTT uses Celsius ×100 for `external_measured_room_sensor`. Load balancing remains out of scope: the adapter does not write `load_room_mean` or change its settings.

### Future research: heating system mode (no adapter action)

[Danfoss eTRV Feature Catalogue](https://assets.danfoss.com/documents/latest/602270/AU417130778872en-000201.pdf) §2.7 says `auto_system` goes into Boiler Mode for 48 hours after receiving `HeatAvailable=False`; `boiler_heating` forces that mode, and `default_heating` forces normal regulation. Boiler Mode cuts off the TRV heat request above room setpoint with documented −0.5 K hysteresis; covered mode uses the external measured room temperature. Normal PID behaviour can request heat near or above setpoint to prevent cooling. `heat_required` is a native request for warm water; `heat_available` is a gateway input, not independently measured boiler availability. The adapter does not use either signal to control heating.

**v0.4 roadmap:** investigate seasonal suppression of unnecessary external temperature and window coordination writes, so a summer/winter automation can communicate heating availability once. Evaluate native `heat_available` only after verifying its effects on regulation, heat requests, and Boiler Mode. No seasonal gate is implemented in v0.3.

### Planned hardware validation (separate approval)

1. Establish the blueprint's baseline write frequency. Test one valve at a time with one writer, then repeat in both native modes. Record MQTT times separately from Zigbee write responses and explicit, controlled readbacks; do not count optimistic echoes or cached values as proof of receipt.
2. Verify that identical writes extend expiry. Measure command-to-device latency through sleep/check-in and packet loss, and confirm whether the five-minute margin works for both modes without adding traffic.
3. Stop source reporting, observe fallback at the native timeout, then resume with the same numeric temperature and verify recovery. Repeat after a controlled thermostat reset to check cover mode, retained state, and external input behavior.
4. Verify native regulation responds to changed external measurements in covered and exposed modes without setpoint compensation. Compare actual Zigbee write counts with the baseline before expanding the pilot.

### Automated validation

The [HA 2026.11.3 source](https://github.com/home-assistant/core/tree/2026.11.3/homeassistant) establishes registry association, service context and the two state events. SAT's `climate.py`, `helpers.py`, `area.py`, and `room_balance.py` establish routing context, freshness checks and diagnostic discovery: window class or `window_open` unique ID, a `valve_alarm` binary unique ID, and a single `temperature` sensor (preferring a `device_temperature` unique ID). Tests use local HA instances with simulated telemetry; GitHub Actions runs the standard suite on pushes and pull requests.

Run local tests (real HA Core, no broker or thermostat):

```sh
uv run --python 3.14 --with-requirements requirements-test.txt --no-project python -m pytest -q
```

Optional SAT contract tests run against trusted local copies of SAT source with simulated telemetry. Set `SAT_ROOM_BALANCE_SOURCE` to `room_balance.py` for diagnostic discovery and `SAT_AREA_SOURCE` to `area.py` for heating block and valve arbitration. Neither test requires running SAT or the heating system.

When trying the adapter, start with one thermostat. Verify mirroring and device association before changing any heating controller configuration.
