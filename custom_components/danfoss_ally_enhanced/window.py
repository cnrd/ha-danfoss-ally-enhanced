"""Coordinate contact transitions with one native external window switch."""

import asyncio
from collections.abc import Callable

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import ATTR_RESTORED
from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.util import dt as dt_util

# A response deadline is diagnostic only. It never triggers another write.
RESPONSE_WAIT = 360
RETRY_DELAY = 30


class WindowCoordinator:
    """One monotonic deadline and at most one service call in flight."""

    def __init__(
        self, hass: HomeAssistant, entry: ConfigEntry, contacts: list[str], opening: int, closing: int,
        native: Callable[[], tuple[str | None, str | None, str | None]],
        internal: Callable[[], str | None],
    ) -> None:
        self.hass = hass
        self.entry = entry
        self.contacts = tuple(dict.fromkeys(contacts))
        self.delays = {"on": opening, "off": closing}
        self.native = native
        self.internal = internal
        self._ids: dict[str, str] = {}
        self._untrack: Callable[[], None] | None = None
        self._intent: tuple[str, str] | None = None
        self._generation = 0
        self._intent_since = 0.0
        self._matched = False
        self._initial = self._corrected = self._retried = False
        self._failure: str | None = None
        self._response_until: float | None = None
        self._pending: str | None = None
        self._deadline: float | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._task: asyncio.Task[None] | None = None
        self._closed = False
        self.last_attempt: str | None = None
        self.last_submission: str | None = None

    def _now(self) -> float:
        return self.hass.loop.time()

    def _call_at(self, when: float, action: Callable[[], None]) -> asyncio.TimerHandle:
        return self.hass.loop.call_at(when, action)

    @callback
    def bind(self) -> None:
        """Resolve current IDs without guessing replacements for lost UUIDs."""
        registry = er.async_get(self.hass)
        ids = {
            uuid: item.entity_id for uuid in self.contacts
            if (item := registry.async_get(uuid)) and not item.disabled and item.domain == "binary_sensor"
        }
        if self._closed or ids == self._ids:
            return
        if self._untrack:
            self._untrack()
        self._ids = ids
        self._untrack = async_track_state_change_event(self.hass, list(ids.values()), self._changed) if ids else None

    @callback
    def _changed(self, _event: Event) -> None:
        self.reconcile()

    def _contacts(self) -> tuple[int, int, int, str | None]:
        opened = closed = 0
        for entity_id in self._ids.values():
            if (state := self.hass.states.get(entity_id)) and not state.attributes.get(ATTR_RESTORED):
                opened += state.state == "on"
                closed += state.state == "off"
        unknown = len(self.contacts) - opened - closed
        desired = "on" if opened else "off" if closed and not unknown else None
        return opened, closed, unknown, desired

    def _cancel_timer(self) -> None:
        if self._timer:
            self._timer.cancel()
        self._timer = self._pending = self._deadline = None

    def _schedule(self, action: str, when: float) -> None:
        if (action, when) != (self._pending, self._deadline):
            self._cancel_timer()
            self._pending, self._deadline = action, when
            self._timer = self._call_at(when, self.reconcile)

    @callback
    def reconcile(self) -> None:
        """Advance one intent; repeated reports never renew its budgets."""
        if self._closed:
            return
        target, reported, issue = self.native()
        desired = self._contacts()[3]
        intent = (target, desired) if target and desired and not issue else None
        if intent != self._intent:
            self._intent = intent
            self._generation += 1
            self._intent_since = self._now()
            self._matched = self._initial = self._corrected = self._retried = False
            self._failure = self._response_until = None
            self._cancel_timer()
        if intent is None:
            return
        if desired == reported:
            self._matched = True
            self._failure = self._response_until = None
            self._cancel_timer()
            return
        if self._task is not None:
            return
        now = self._now()
        if self._response_until is not None:
            if now < self._response_until:
                self._schedule("awaiting_switch_report", self._response_until)
                return
            self._response_until = None
            self._cancel_timer()
        if self._failure and not self._retried:
            action, delay = "retry", max(RETRY_DELAY, self.delays[desired])
        elif self._failure:
            return
        elif self._matched and not self._corrected:
            action, delay = "correction", self.delays[desired]
        elif not self._initial and not self._matched:
            action, delay = "transition", self.delays[desired]
        else:
            return
        if self._pending != action:
            self._schedule(action, (self._intent_since if action == "transition" else now) + delay)
        assert self._deadline is not None
        if now < self._deadline:
            return
        self._cancel_timer()
        self._task = self.entry.async_create_task(
            self.hass, self._submit(intent, self._generation, action),
            "Ally window coordination", eager_start=False,
        )

    async def _submit(self, intent: tuple[str, str], generation: int, action: str) -> None:
        target, desired = intent
        try:
            current, reported, issue = self.native()
            if (self._closed or generation != self._generation or issue or current != target
                or self._contacts()[3] != desired or reported == desired):
                return
            self._initial |= action == "transition"
            self._corrected |= action == "correction"
            self._retried |= action == "retry"
            self._failure = None
            self.last_attempt = dt_util.utcnow().isoformat()
            try:
                await self.hass.services.async_call(
                    "switch", "turn_on" if desired == "on" else "turn_off", {"entity_id": target}, blocking=True,
                )
            except (HomeAssistantError, OSError):
                if generation == self._generation:
                    self._failure = "service_failed"
            else:
                self.last_submission = dt_util.utcnow().isoformat()
                if (generation == self._generation and self.native()[1] != desired
                    and (not self._matched or self._corrected)):
                    self._response_until = self._now() + RESPONSE_WAIT
        finally:
            self._task = None
            self.reconcile()

    @callback
    def close(self) -> None:
        """Cancel work without clearing a native suspension request."""
        self._closed = True
        self._cancel_timer()
        if self._untrack:
            self._untrack()
            self._untrack = None
        if self._task:
            self._task.cancel()

    def diagnostics(self) -> dict:
        """Return a snapshot without exposing identifiers or reconciling."""
        opened, closed, unknown, desired = self._contacts()
        _, reported, issue = self.native()
        if desired is None:
            status, reason = "suspended", "contacts_indeterminate"
        elif issue:
            status, reason = "suspended", issue
        elif desired == reported:
            status, reason = "matched", None
        elif self._task is not None or self._pending:
            status, reason = "pending", self._failure
        else:
            status, reason = "mismatch", self._failure or "switch_state_mismatch"
        internal = self.internal()
        if internal not in ("quarantine", "closed", "hold", "open", "external_open"):
            internal = None
        return {
            "enabled": True, "status": status, "reason": reason,
            "configured_contacts": len(self.contacts), "open_contacts": opened,
            "closed_contacts": closed, "unknown_contacts": unknown,
            "aggregate_contact_state": {"on": "open", "off": "closed"}.get(desired, "indeterminate"),
            "desired_external_state": desired, "reported_external_state": reported,
            "reported_internal_status": internal,
            "native_internal_suspension_reported": internal in ("open", "external_open"),
            "physical_suspension_confirmed": False,
            "pending_transition": self._pending or ("submitting" if self._task else None),
            "remaining_delay_seconds": max(0, self._deadline - self._now()) if self._deadline is not None else None,
            "last_command_attempt": self.last_attempt, "last_successful_submission": self.last_submission,
            "retry_used": self._retried, "correction_used": self._corrected,
        }
