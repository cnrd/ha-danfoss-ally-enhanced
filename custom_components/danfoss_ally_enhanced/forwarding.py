"""Feed fresh room-temperature observations to one native thermostat."""

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_RESTORED,
    ATTR_UNIT_OF_MEASUREMENT,
    UnitOfTemperature,
)
from homeassistant.core import Event, HomeAssistant, State, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import (
    async_track_state_change_event,
    async_track_state_report_event,
)
from homeassistant.util import dt as dt_util
from homeassistant.util.unit_conversion import TemperatureConverter

from .protocol import number

_LOGGER = logging.getLogger(__name__)
MINUTE = 60
NORMAL_CHANGE = 10
IMMEDIATE_CHANGE = 50
FRESH_FOR = 25 * MINUTE
INTERVALS = {"off": (30 * MINUTE, 175 * MINUTE), "on": (5 * MINUTE, 30 * MINUTE)}
DISABLED_VALUE = -8000
MAX_VALUE = 3500


def centidegrees(state: State | None) -> int | None:
    """Convert a current temperature reading to the native wire format."""
    if state is None or state.attributes.get(ATTR_RESTORED):
        return None
    value = number(state.state)
    unit = state.attributes.get(ATTR_UNIT_OF_MEASUREMENT)
    if value is None or unit not in tuple(UnitOfTemperature):
        return None
    celsius = TemperatureConverter.convert(value, unit, UnitOfTemperature.CELSIUS)
    if not DISABLED_VALUE / 100 <= celsius <= MAX_VALUE / 100:
        return None
    raw = round(celsius * 100)
    return raw if raw != DISABLED_VALUE else None


class ExternalTemperature:
    """Own the sensor listeners, deadline and one in-flight service call."""

    def __init__(
        self, hass: HomeAssistant, entry: ConfigEntry,
        prerequisites: Callable[[], tuple[str | None, str | None, str | None]],
    ) -> None:
        self.hass = hass
        self.entry = entry
        self.prerequisites = prerequisites
        self.sensor: str | None = None
        self.reading: tuple[int, float] | None = None
        self.latest_valid: tuple[int, float] | None = None
        self.last_submitted: tuple[int, float] | None = None
        self.last_attempt: datetime | None = None
        self.last_submission: datetime | None = None
        self.last_submission_reason: str | None = None
        self._attempt_at: float | None = None
        self._failed = False
        self._sensor_reason = "awaiting_measurement"
        self._last_suspension: str | None = None
        self._stop: list[Callable[[], None]] = []
        self._timer: asyncio.TimerHandle | None = None
        self._task: asyncio.Task[None] | None = None
        self._deadline: float | None = None
        self._closed = False

    def _now(self) -> float:
        return self.hass.loop.time()

    def _call_at(self, when: float, action: Callable[[], None]) -> asyncio.TimerHandle:
        return self.hass.loop.call_at(when, action)

    @callback
    def bind(self, sensor: str | None) -> None:
        """Do not seed from the state machine: wait for a new observation."""
        if self._closed or sensor == self.sensor:
            return
        self._unbind()
        self.sensor = sensor
        self.reading = self.latest_valid = None
        self._sensor_reason = "awaiting_measurement"
        if sensor:
            self._stop = [
                async_track_state_change_event(self.hass, sensor, self._changed),
                async_track_state_report_event(self.hass, sensor, self._reported),
            ]
        self.reconcile()

    def _unbind(self) -> None:
        for unsubscribe in self._stop:
            unsubscribe()
        self._stop.clear()

    @callback
    def _changed(self, event: Event) -> None:
        old, new = event.data.get("old_state"), event.data.get("new_state")
        if new is None or old is None or old.state != new.state or centidegrees(new) is None:
            self._observe(event)
            return
        if (old.attributes.get(ATTR_RESTORED)
            or old.attributes.get(ATTR_UNIT_OF_MEASUREMENT) != new.attributes.get(ATTR_UNIT_OF_MEASUREMENT)):
            # A metadata-only unit change invalidates the old interpretation.
            self.reading = None
            self._sensor_reason = "awaiting_measurement"
            self.reconcile()
        elif old.attributes == new.attributes and new.last_changed == new.last_updated:
            # A source with force_update emits a changed event for an equal report.
            self._observe(event)

    @callback
    def _reported(self, event: Event) -> None:
        self._observe(event)

    @callback
    def _observe(self, event: Event) -> None:
        if self._closed or event.data["entity_id"] != self.sensor:
            return
        state = event.data.get("new_state")
        if (value := centidegrees(state)) is None:
            self.reading = None
            self._sensor_reason = "invalid_measurement"
        else:
            self.reading = self.latest_valid = (value, self._now())
        self.reconcile()

    def _plan(self, now: float) -> tuple[str | None, str | None, float | None]:
        """Return suspension reason, submission reason, and next deadline."""
        _, mode, unavailable = self.prerequisites()
        if unavailable:
            return unavailable, None, None
        if not self.sensor:
            return "missing_sensor", None, None
        if self.reading is None:
            return self._sensor_reason, None, None
        value, reported = self.reading
        expiry = reported + FRESH_FOR
        if now >= expiry:
            return "stale_measurement", None, None
        assert mode is not None
        minimum, refresh = INTERVALS[mode]
        if self._failed and self._attempt_at is not None and now < self._attempt_at + minimum:
            return "command_failed", None, min(expiry, self._attempt_at + minimum)
        if self.last_submitted is None:
            return None, "initial", None
        last, sent = self.last_submitted
        difference = abs(value - last)
        if difference >= IMMEDIATE_CHANGE:
            return None, "immediate change", None
        due = sent + minimum if difference >= NORMAL_CHANGE else sent + refresh
        if now >= due:
            return None, "normal change" if difference >= NORMAL_CHANGE else "periodic refresh", None
        return None, None, min(due, expiry)

    @callback
    def reconcile(self) -> None:
        """Replace the pending deadline or start one serialized evaluation."""
        if self._closed or self._task is not None:
            return
        if self._timer:
            self._timer.cancel()
            self._timer = None
        now = self._now()
        suspended, reason, self._deadline = self._plan(now)
        if suspended != self._last_suspension:
            if suspended:
                _LOGGER.debug("External temperature forwarding suspended: %s", suspended)
            else:
                _LOGGER.debug("External temperature forwarding resumed")
            self._last_suspension = suspended
        if reason:
            self._task = self.entry.async_create_task(
                self.hass, self._submit(), "Ally external temperature command", eager_start=False,
            )
        elif self._deadline is not None:
            self._timer = self._call_at(self._deadline, self.reconcile)

    async def _submit(self) -> None:
        try:
            now = self._now()
            _, reason, _ = self._plan(now)
            if self._closed or not reason:
                return
            entity_id, _, _ = self.prerequisites()
            assert entity_id is not None and self.reading is not None
            value = self.reading[0]
            self._attempt_at = now
            self.last_attempt = dt_util.utcnow()
            try:
                await self.hass.services.async_call(
                    "number", "set_value", {"entity_id": entity_id, "value": value}, blocking=True,
                )
            except (HomeAssistantError, OSError):
                # Native service errors can include private identifiers.
                if not self._failed:
                    _LOGGER.warning("External temperature command failed; retrying after the normal interval")
                self._failed = True
            else:
                self._failed = False
                self.last_submitted = (value, now)
                self.last_submission = dt_util.utcnow()
                self.last_submission_reason = reason
        finally:
            self._task = None
            self.reconcile()

    @callback
    def close(self) -> None:
        """Prevent new work and cancel all owned callbacks and submissions."""
        self._closed = True
        self._unbind()
        if self._timer:
            self._timer.cancel()
            self._timer = None
        self._deadline = None
        if self._task:
            self._task.cancel()

    def diagnostics(self) -> dict:
        """Snapshot only; times relative to the monotonic clock where applicable."""
        now = self._now()
        _, mode, _ = self.prerequisites()
        suspended, _, _ = self._plan(now)
        return {
            "enabled": True,
            "status": "suspended" if suspended else "ready",
            "suspension_reason": suspended,
            "cover_mode": {"on": "covered", "off": "exposed"}.get(mode),
            "latest_valid_source_c": self.latest_valid[0] / 100 if self.latest_valid else None,
            "latest_valid_source_age_seconds": max(0, now - self.latest_valid[1]) if self.latest_valid else None,
            "last_submitted_c": self.last_submitted[0] / 100 if self.last_submitted else None,
            "last_command_attempt": self.last_attempt.isoformat() if self.last_attempt else None,
            "last_successful_submission": self.last_submission.isoformat() if self.last_submission else None,
            "next_evaluation_in_seconds": max(0, self._deadline - now) if self._deadline is not None else None,
            "last_submission_reason": self.last_submission_reason,
            "physical_delivery_confirmed": False,
        }
