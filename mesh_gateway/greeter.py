"""Optional greeter for neighbors heard directly on the public LongFast channel.

One instance belongs to one plugin registration, so it outlives adapter and link
replacements. It watches packets the adapter already receives, learns who is
around, and counts whom it would greet. Only the separate public-greetings
setting lets it write and submit a greeting. It never opens an agent turn.

Time is kept twice. ``observed`` counts only seconds spent listening to a
verified LongFast channel, and survives restarts. Absence, learning, cooldown and
the hourly cap use it, so downtime or a clock change cannot look like a week of
silence or reset a limit.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
import logging
import random
import re
import threading
import time
from typing import Any, Callable, Mapping

from .config_schema import ConfigValidationError, normalize_node_id
from .longfast import (
    MAX_PACKET_AGE_SECONDS,
    LongFastRadio,
    Received,
    advertised_name,
    channel_load,
    direct_rf_problem,
    plain_name,
    receive_time_problem,
    verify_longfast,
    was_received,
)
from .transport import MeshtasticTransport, SendNotAttempted, SendOutcomeIndeterminate

logger = logging.getLogger(__name__)

SETTING_PREFIX = "longfast_greeter_"
_STATE_KEY = "longfast_greeter"
_STATE_VERSION = 1

_TICK_SECONDS = 60.0
_SAVE_SECONDS = 300.0
# A shorter pause in listening is ignored; a longer one is followed by silence.
_GAP_SECONDS = 600.0
_LOAD_MAX_AGE_SECONDS = 600.0
_NAME_WAIT_SECONDS = 1800.0
# Share of the return period that must have been spent listening.
_ABSENCE_COVERAGE = 0.9
_MAX_NEIGHBORS = 2000
_MAX_UNNAMED = 64
_MAX_RECENT_PACKETS = 256

_MODEL_TIMEOUT_SECONDS = 15.0
_MODEL_MAX_TOKENS = 200
_MAX_GREETING_BYTES = 180
_DEFAULT_STATION = "Hermes"
# The neighbor's name is added here, locally. The model never sees it, nor
# whether the neighbor is new or returning. Only a first greeting introduces the
# station and says it is automated. Even with the longest names, every opening
# fits one packet together with any authored line below.
_OPENINGS = {
    "new": (
        "{name}, welcome to the neighborhood. {station} here, your automated local ears.",
        "Hey {name}, welcome to the area. {station} here, the automated neighbor with an antenna.",
        "Welcome to the neighborhood, {name}. I'm {station}, your automated radio lookout.",
        "{name}, pull up a chair and welcome to the area. This is {station}, an automated radio.",
        "Howdy {name}, welcome to our little neighborhood. {station} here, automated and all ears.",
    ),
    "returning": (
        "{name}, good to hear you on this stretch of the mesh again.",
        "Well, look who's on the air. Good to hear you again, {name}.",
        "Hey {name}, always nice to have a good neighbor on the air again.",
        "The neighborhood sounds better with you in it, {name}.",
        "That's a familiar call. Good to have you on the local airwaves again, {name}.",
    ),
}
_PROMPT = (
    "You are the friendly operator of an unattended radio station on a public mesh. "
    "A neighbor has just been greeted by name. Write only the short parting wish that follows, "
    "warm, plainspoken and lightly playful, like a local radio operator. "
    "One plain sentence of at most ten words, using only letters and basic punctuation. "
    "Do not greet or welcome again. Do not mention names, call signs, numbers, places, travel, "
    "times, weather, signals, reception, channels or yourself. Do not ask a question, "
    "offer help or invite a reply. Return only the line."
)
_AUTHORED_LINES = (
    "We'll leave the porch light on.",
    "May your batteries stay full.",
    "Stay curious and keep tinkering.",
    "Take it easy out there.",
    "Happy packets all around.",
)
_LINE = re.compile(r"[A-Z][A-Za-z ,'-]{7,78}[.!]")
# A closing line must also not greet twice, introduce the station, or claim
# something about reception, travel or weather that nobody observed.
_UNWANTED = re.compile(
    r"\b(?:second|minute|hour|day|night|week|month|year|mile|kilomet(?:er|re)|block|street|town|"
    r"cit(?:y|ie)|count(?:y|ie)|location|position)s?\b"
    r"|\b(?:ago|away|since|north|south|east|west|nearby|reply|respond|answer|ask|help|call me|"
    r"message me|password|click|visit)\b"
    r"|\b(?:welcome|hello|hi|hey|howdy|greetings|glad|(?:good|nice|great) to|meet|new|again|back|"
    r"area|local|neighbou?r\w*|familiar)\b"
    r"|\b(?:automat\w*|unattended|stations?|bots?|robots?|machines?|computers?|ai)\b"
    r"|\b(?:long[ -]?fast|presets?|channels?|frequency|hear\w*|cop(?:y|ies|ied|ying)|signals?|"
    r"loud|clear|strong|recei\w*|reception|reading|range)\b"
    r"|\b(?:travel\w*|trips?|journeys?|roads?|trails?|arriv\w*|return\w*|weather|morning|"
    r"afternoon|evening|today|tonight)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class GreeterSettings:
    """Plugin settings; each is stored under ``longfast_greeter_<field>``."""

    enabled: bool = False
    public_greetings: bool = False
    learning_hours: float = 24
    return_days: float = 7
    cooldown_minutes: float = 15
    max_per_hour: int = 2
    max_channel_utilization: float = 20

    @property
    def mode(self) -> str:
        if not self.enabled:
            return "off"
        return "active" if self.public_greetings else "passive"


_RANGES = {
    "learning_hours": (1, 720),
    "return_days": (1, 365),
    "cooldown_minutes": (5, 1440),
    "max_per_hour": (1, 6),
    "max_channel_utilization": (1, 25),
}


def parse_settings(read: Callable[[str, Any], Any]) -> GreeterSettings:
    """Validate the settings strictly; one bad value turns the whole greeter off."""

    values: dict[str, Any] = {}
    for item in fields(GreeterSettings):
        key = SETTING_PREFIX + item.name
        value = read(key, item.default)
        if item.name not in _RANGES:
            if not isinstance(value, bool):
                raise ConfigValidationError(f"{key} must be true or false")
        else:
            low, high = _RANGES[item.name]
            whole = item.name == "max_per_hour"
            valid_type = type(value) is int or (type(value) is float and not whole)
            if not valid_type or not low <= value <= high:
                raise ConfigValidationError(
                    f"{key} must be a {'whole ' if whole else ''}number from {low} to {high}"
                )
        values[item.name] = value
    return GreeterSettings(**values)


@dataclass
class GreeterState:
    """What survives a restart: node IDs, two timestamps each, and totals."""

    observed: float = 0.0
    seen_at: float = 0.0
    quiet_until: float = 0.0
    local_node: int = 0
    status: str = "not_started"
    # Canonical node ID -> [last heard (epoch), last heard (observed seconds)].
    neighbors: dict[str, list[float]] = field(default_factory=dict)
    # Observed seconds of recent greetings, real or (when passive) counterfactual.
    greetings: list[float] = field(default_factory=list)
    totals: dict[str, int] = field(default_factory=dict)
    suppressed: dict[str, int] = field(default_factory=dict)
    ignored: dict[str, int] = field(default_factory=dict)
    outcomes: dict[str, int] = field(default_factory=dict)
    load: dict[str, float] = field(default_factory=dict)

    @classmethod
    def from_json(cls, raw: Any) -> GreeterState:
        """Rebuild saved state, refusing anything this version did not write."""

        if raw is None:
            return cls()
        if not isinstance(raw, Mapping) or raw.get("version") != _STATE_VERSION:
            raise ValueError("unsupported saved state")
        names = {item.name for item in fields(cls)}
        if set(raw) != names | {"version"}:
            raise ValueError("incomplete saved state")
        state = cls(**{name: raw[name] for name in names})
        numbers = [state.observed, state.seen_at, state.quiet_until, state.local_node]
        numbers += state.greetings
        for table in (
            state.totals, state.suppressed, state.ignored, state.outcomes, state.load
        ):
            numbers += table.values()
        for node, heard in state.neighbors.items():
            if normalize_node_id(node) != node or len(heard) != 2:
                raise ValueError("malformed neighbor")
            numbers += heard
        if any(type(value) not in (int, float) or not value >= 0 for value in numbers):
            raise ValueError("malformed number")
        return state

    def to_json(self) -> dict[str, Any]:
        return {"version": _STATE_VERSION, **asdict(self)}


def _count(table: dict[str, int], key: str) -> None:
    table[key] = table.get(key, 0) + 1


class LongFastGreeter:
    """Observe direct LongFast neighbors and, when allowed, greet a few of them."""

    def __init__(self, ctx: Any, home: Any) -> None:
        self._ctx = ctx
        self._home = home
        self._settings = GreeterSettings()
        self._state: GreeterState | None = None
        self._settings_problem: str | None = None
        self._state_problem: str | None = None
        self._transport: MeshtasticTransport | None = None
        self._station = _DEFAULT_STATION
        self._max_bytes = _MAX_GREETING_BYTES
        self._tasks: set[asyncio.Task[None]] = set()
        self._save_lock = asyncio.Lock()
        self._save_due = False
        self._saved_at = 0.0
        # A cancelled save leaves its thread running. Copies of the state are
        # numbered, so that such a thread cannot replace a newer one.
        self._write_lock = threading.Lock()
        self._copies_taken = 0
        self._copy_stored = 0
        # Monotonic time of the last check that found us listening, if we still are.
        self._listening_at: float | None = None
        # The connection in use. What the radio reported on another one is void.
        self._link: Any = None
        # (channel utilization percent, when the radio reported it)
        self._load: tuple[float, Received] | None = None
        self._recent: OrderedDict[tuple[int, int], None] = OrderedDict()
        # Node ID -> (kind, observed deadline) while no advertised name is known.
        self._unnamed: dict[str, tuple[str, float]] = {}
        # What last went on the air. Each part is kept from repeating on its own.
        self._last_opening = ""
        self._last_line = ""

    # Lifecycle -----------------------------------------------------------------

    async def start(
        self, transport: MeshtasticTransport, *, station: str | None, max_bytes: int
    ) -> None:
        """Follow a connected transport. Settings are reread while it runs."""

        await self.stop()
        self._transport = transport
        self._station = plain_name(station) or _DEFAULT_STATION
        self._max_bytes = min(max_bytes, _MAX_GREETING_BYTES)
        self._save_lock = asyncio.Lock()
        await self._refresh()
        self._spawn(self._run())

    async def stop(self, transport: MeshtasticTransport | None = None) -> None:
        """Stop following; a late stop from a replaced adapter changes nothing."""

        if transport is not None and transport is not self._transport:
            return
        self._transport = None
        self._listening_at = None
        self._load = None
        self._unnamed.clear()
        tasks = [task for task in self._tasks if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._save()

    def _spawn(self, work: Any) -> None:
        task = asyncio.get_running_loop().create_task(work, name="meshtastic-longfast-greeter")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(_TICK_SECONDS)
            await self._refresh()

    async def _refresh(self) -> None:
        """Keep up with settings, time and storage. Never fails the caller."""

        try:
            await self._catch_up()
        except Exception:
            logger.exception("LongFast greeter could not refresh")

    async def _catch_up(self) -> None:
        """Reread settings, account for time spent listening, and save when due."""

        await self._reload_settings()
        if self._settings.enabled and self._state is None:
            try:
                self._state = await asyncio.to_thread(self._load_state)
                self._state_problem = None
            except Exception as exc:
                # Without its memory every regular would look new. Stay silent.
                if self._state_problem is None:
                    logger.error("LongFast greeter is idle: saved state is unreadable (%s)", exc)
                self._state_problem = "state_unreadable"
        listening = self._advance() is not None
        state = self._state
        if state is None:
            return
        if self._quiet_seconds(state, self._settings) > 0:
            # A longer learning period has begun. Whoever still waits is learned silently.
            self._unnamed.clear()
        for node, (_, deadline) in list(self._unnamed.items()):
            if state.observed >= deadline:
                del self._unnamed[node]
                _count(state.suppressed, "no_name")
        if self._save_due or (listening and time.monotonic() - self._saved_at >= _SAVE_SECONDS):
            await self._save()

    async def _reload_settings(self) -> None:
        settings, problem = GreeterSettings(), None
        try:
            settings = await asyncio.to_thread(self._read_settings)
        except ConfigValidationError as exc:
            problem = f"invalid_settings: {exc}"
        except Exception as exc:
            problem = "settings_unreadable"
            logger.debug("LongFast greeter settings unreadable", exc_info=exc)
        if problem and problem != self._settings_problem:
            logger.warning("LongFast greeter is off: %s", problem)
        if settings.mode != self._settings.mode:
            # Whoever was counted in one mode is not greeted in another.
            self._unnamed.clear()
        self._settings, self._settings_problem = settings, problem

    def _read_settings(self) -> GreeterSettings:
        from agent.runtime_scope import bind_profile_scope
        from hermes_cli.config import cfg_get, load_config_readonly

        with bind_profile_scope(self._home, hydrate_secrets=False):
            # Disabling the plugin stops greetings before the gateway restarts.
            config = load_config_readonly()
            enabled = cfg_get(config, "plugins", "enabled", default=[])
            disabled = cfg_get(config, "plugins", "disabled", default=[])
            plugin = self._ctx.plugin_id
            if not isinstance(enabled, list) or plugin not in enabled:
                return GreeterSettings()
            if isinstance(disabled, list) and plugin in disabled:
                return GreeterSettings()
            return parse_settings(self._ctx.get_config)

    def _load_state(self) -> GreeterState:
        from agent.runtime_scope import bind_profile_scope

        with bind_profile_scope(self._home, hydrate_secrets=False):
            return GreeterState.from_json(self._ctx.state.get(_STATE_KEY))

    async def _save(self) -> bool:
        """Write the newest state and say whether it is stored."""

        async with self._save_lock:
            if self._state is None:
                return False
            snapshot = self._state.to_json()
            self._copies_taken += 1
            self._save_due = False
            try:
                await asyncio.to_thread(self._write_state, snapshot, self._copies_taken)
            except Exception as exc:
                self._save_due = True
                self._state_problem = "state_not_saved"
                logger.error("LongFast greeter could not save its state: %s", exc)
                return False
            self._state_problem = None
            self._saved_at = time.monotonic()
            return True

    def _write_state(self, snapshot: dict[str, Any], number: int) -> None:
        from agent.runtime_scope import bind_profile_scope

        with self._write_lock:
            if number < self._copy_stored:
                return  # only a cancelled save can come this late
            with bind_profile_scope(self._home, hydrate_secrets=False):
                self._ctx.state.set(_STATE_KEY, snapshot)
            self._copy_stored = number

    # Observation ---------------------------------------------------------------

    def observe(self, packet: Mapping[str, Any]) -> None:
        """Learn from one received packet. Never raises into message handling."""

        try:
            self._observe(packet)
        except Exception:
            logger.exception("LongFast greeter could not process a packet")

    def _observe(self, packet: Mapping[str, Any]) -> None:
        listening = self._advance()
        state = self._state
        if listening is None or state is None:
            return
        radio, client, connected_at = listening
        now = time.time()
        if packet.get("from") == radio.node_num:
            self._note_load(packet, now=now, connected_at=connected_at)
            return

        problem = direct_rf_problem(packet, radio, now=now, connected_at=connected_at)
        if problem is None:
            key = (packet["from"], packet["id"])
            problem = "repeated" if key in self._recent else None
            self._recent[key] = None
            while len(self._recent) > _MAX_RECENT_PACKETS:
                self._recent.popitem(last=False)
        if problem is not None:
            _count(state.ignored, problem)
            return
        _count(state.totals, "direct_packets")
        self._heard(packet, radio, client, now)

    def _advance(self) -> tuple[LongFastRadio, Any, float] | None:
        """Extend observed time if listening, and go quiet after any interruption."""

        state = self._state
        link = self._transport.live_link() if self._transport is not None else None
        if not self._settings.enabled or state is None or link is None:
            self._listening_at = None
            if state is not None:
                state.status = "link_down" if self._settings.enabled else "off"
            return None
        client, connected_at = link
        radio, state.status = verify_longfast(client)
        if radio is None:
            self._listening_at = None
            return None

        physical = self._transport.physical_link()
        if physical is not self._link:
            self._link, self._load = physical, None

        now, tick = time.time(), time.monotonic()
        step = 0.0 if self._listening_at is None else tick - self._listening_at
        self._listening_at = tick
        # Time that passed without us listening, or a jump of the host's clock.
        gap = now - state.seen_at - step if state.seen_at else 0.0
        state.observed += step
        state.seen_at = now
        if self._fresh_load(now, tick) is not None:
            state.load["known_seconds"] = state.load.get("known_seconds", 0.0) + step

        learning = self._settings.learning_hours * 3600
        quiet = 0.0
        if state.local_node != radio.node_num:
            # Another radio has other neighbors. Nobody is new until it has learned.
            quiet = learning if state.local_node else 0.0
            state.local_node = radio.node_num
        elif abs(gap) > _GAP_SECONDS:
            quiet = learning if gap < 0 else min(gap, learning)
        if quiet:
            state.quiet_until = max(state.quiet_until, state.observed + quiet)
            self._unnamed.clear()
            self._save_due = True
        return radio, client, connected_at

    @staticmethod
    def _quiet_seconds(state: GreeterState, settings: GreeterSettings) -> float:
        """Listening time left before anyone can count as new or returning."""

        learning = settings.learning_hours * 3600
        return max(0.0, max(learning, state.quiet_until) - state.observed)

    def _note_load(self, packet: Mapping[str, Any], *, now: float, connected_at: float) -> None:
        state, report = self._state, channel_load(packet)
        if state is None or report is None:
            return
        if was_received(packet):
            # Anyone can transmit under our number. Only the radio itself knows its load.
            _count(state.ignored, "channel_load_not_local")
            return
        if receive_time_problem(packet, now=now, connected_at=connected_at) is not None:
            _count(state.ignored, "stale_channel_load")
            return
        utilization, air_time = report
        self._load = (utilization, Received.date(packet, now=now, tick=time.monotonic()))
        load = state.load
        load["samples"] = load.get("samples", 0) + 1
        load["sum"] = load.get("sum", 0.0) + utilization
        load["max"] = max(load.get("max", 0.0), utilization)
        load["busy"] = load.get("busy", 0) + int(
            utilization >= self._settings.max_channel_utilization
        )
        load["latest"], load["latest_at"] = utilization, now
        if air_time is not None:
            load["latest_air_time"] = air_time

    def _fresh_load(self, now: float, tick: float) -> float | None:
        load = self._load  # also read from the submitting thread
        if load is None or not load[1].within(_LOAD_MAX_AGE_SECONDS, now=now, tick=tick):
            return None
        return load[0]

    def _heard(
        self, packet: Mapping[str, Any], radio: LongFastRadio, client: Any, now: float
    ) -> None:
        """Record a neighbor and decide, once, whether hearing it deserves a greeting."""

        state = self._state
        assert state is not None
        node = f"!{packet['from']:08x}"
        previous = state.neighbors.get(node)
        if previous is None and not self._make_room(state, now):
            _count(state.ignored, "neighbor_store_full")
            return
        state.neighbors[node] = [now, state.observed]
        if previous is None:
            self._save_due = True
        candidate = self._unnamed.pop(node, None) or self._candidate(state, previous, now)
        if candidate is None:
            return
        kind, name_deadline = candidate
        self._save_due = True

        name = advertised_name(packet, client)
        if state.observed >= name_deadline:
            _count(state.suppressed, "no_name")
            return
        if name is None:
            self._await_name(state, node, candidate)
            return
        held = self._hold_reason(state)
        if held is not None:
            _count(state.suppressed, held)
            return
        state.greetings.append(state.observed)
        _count(state.totals, "would_greet")
        if self._settings.public_greetings and self._transport is not None:
            # This packet, not the one that began a wait for a name, must still be recent
            # when the greeting is written. Nothing after this point restarts its age.
            heard = Received.date(packet, now=now, tick=time.monotonic())
            self._spawn(self._greet(kind, name, heard, radio, self._transport, self._link))

    def _candidate(
        self, state: GreeterState, previous: list[float] | None, now: float
    ) -> tuple[str, float] | None:
        """Say how a neighbor just heard would be greeted, and until when it may give a name."""

        if self._quiet_seconds(state, self._settings) > 0:
            return None
        if previous is None:
            kind = "new"
        elif self._was_absent(state, previous, now):
            kind = "returning"
        else:
            return None
        _count(state.totals, f"{kind}_neighbors")
        return kind, state.observed + _NAME_WAIT_SECONDS

    def _was_absent(self, state: GreeterState, heard: list[float], now: float) -> bool:
        """Away for the return period, nearly all of which was spent listening."""

        period = self._settings.return_days * 86400
        return (
            now - heard[0] >= period and state.observed - heard[1] >= period * _ABSENCE_COVERAGE
        )

    def _make_room(self, state: GreeterState, now: float) -> bool:
        """Forget only a neighbor gone so long that it would be greeted again anyway."""

        if len(state.neighbors) < _MAX_NEIGHBORS:
            return True
        oldest = min(state.neighbors, key=lambda node: state.neighbors[node][0])
        if not self._was_absent(state, state.neighbors[oldest], now):
            return False
        del state.neighbors[oldest]
        return True

    def _await_name(self, state: GreeterState, node: str, candidate: tuple[str, float]) -> None:
        if len(self._unnamed) >= _MAX_UNNAMED:
            _count(state.suppressed, "no_name")
            return
        self._unnamed[node] = candidate

    def _hold_reason(self, state: GreeterState) -> str | None:
        held = self._load_problem(self._settings)
        if held is not None:
            return held
        cooldown = self._settings.cooldown_minutes * 60
        state.greetings = [
            at for at in state.greetings if state.observed - at < max(3600.0, cooldown)
        ]
        ages = [state.observed - at for at in state.greetings]
        if any(age < cooldown for age in ages):
            return "cooldown"
        if sum(age < 3600 for age in ages) >= self._settings.max_per_hour:
            return "hourly_cap"
        return None

    def _load_problem(self, settings: GreeterSettings) -> str | None:
        utilization = self._fresh_load(time.time(), time.monotonic())
        if utilization is None:
            return "channel_load_unknown"
        return "channel_busy" if utilization >= settings.max_channel_utilization else None

    # Greeting ------------------------------------------------------------------

    async def _greet(
        self,
        kind: str,
        name: str,
        heard: Received,
        radio: LongFastRadio,
        transport: MeshtasticTransport,
        link: Any,
    ) -> None:
        """Submit one greeting at most once; every uncertainty ends in silence."""

        # The neighbor is already on record. Persist that first, so a crash at any
        # later point costs a greeting instead of repeating one.
        outcome = "not_saved"
        if await self._save():
            template = _another(_OPENINGS[kind], self._last_opening)
            opening = template.format(name=name, station=self._station)
            outcome = self._futile(opening, heard, transport)
            if outcome is None:
                line = await self._write_line()
                text = self._fit(opening, line)
                self._advance()  # notice an interruption during the model wait
                outcome = await self._submit(text, heard, radio, transport, link)
                if outcome in ("submitted", "unconfirmed"):
                    self._last_opening = template
                    if text.endswith(line):
                        self._last_line = line
        if self._state is not None:
            _count(self._state.outcomes, outcome)
            self._save_due = True
        logger.info("LongFast greeting for a %s neighbor: %s", kind, outcome)

    def _futile(
        self, opening: str, heard: Received, transport: MeshtasticTransport
    ) -> str | None:
        """Spare the model a greeting that is already certain not to go out."""

        if not self._is_recent(heard):
            return "withdrawn_stale"
        if not transport.sends_greetings:
            logger.warning(
                "LongFast greeting not sent: the %s transport cannot send greetings",
                transport.transport_name,
            )
            return "not_sent"
        if len(opening.encode("utf-8")) > self._max_bytes:
            logger.warning(
                "LongFast greeting not sent: the opening exceeds the text_chunk_bytes limit of %d",
                self._max_bytes,
            )
            return "not_sent"
        return None

    @staticmethod
    def _is_recent(heard: Received) -> bool:
        return heard.within(MAX_PACKET_AGE_SECONDS, now=time.time(), tick=time.monotonic())

    def _fit(self, opening: str, line: str) -> str:
        text = f"{opening} {line}"
        return text if len(text.encode("utf-8")) <= self._max_bytes else opening

    def _withdrawal(
        self, radio: LongFastRadio, transport: MeshtasticTransport, link: Any
    ) -> str | None:
        """Check everything that may have changed since the neighbor was heard.

        Runs in the submitting thread. Only the transport's own checks, the age of
        the hearing and the write itself come after.
        """

        try:
            settings = self._read_settings()
        except Exception:
            settings = GreeterSettings()  # the next refresh reports the problem
        if settings.mode != "active":
            return "withdrawn_disabled"
        live = transport.live_link()
        if (
            transport is not self._transport
            or transport.physical_link() is not link
            or live is None
            or verify_longfast(live[0])[0] != radio
        ):
            return "withdrawn_destination"
        state = self._state
        if state is None or self._quiet_seconds(state, settings) > 0:
            return "withdrawn_learning"
        return "withdrawn_channel_load" if self._load_problem(settings) else None

    async def _submit(
        self,
        text: str,
        heard: Received,
        radio: LongFastRadio,
        transport: MeshtasticTransport,
        link: Any,
    ) -> str:
        loop = asyncio.get_running_loop()
        withdrawn: list[str] = []

        def still_wanted() -> bool:
            reason = self._withdrawal(radio, transport, link)
            if reason == "withdrawn_learning":
                # Nobody waits for a name through learning, even if the setting is
                # lowered again before the next refresh could see it.
                loop.call_soon_threadsafe(self._unnamed.clear)
            if reason is not None:
                withdrawn.append(reason)
            return reason is None

        def still_recent() -> bool:
            recent = self._is_recent(heard)
            if not recent:
                withdrawn.append("withdrawn_stale")
            return recent

        try:
            await transport.send_to_direct_neighbors(
                text=text,
                channel_index=radio.channel_index,
                link=link,
                still_wanted=still_wanted,
                still_recent=still_recent,
            )
        except SendNotAttempted as exc:
            if withdrawn:
                return withdrawn[0]
            logger.warning("LongFast greeting not sent: %s", exc)
            return "not_sent"
        except SendOutcomeIndeterminate as exc:
            logger.warning("LongFast greeting unconfirmed, not repeated: %s", exc)
            return "unconfirmed"
        return "submitted"

    async def _write_line(self) -> str:
        """Ask the profile's model for one line; use an authored one if it disappoints."""

        line = None
        try:
            line = _on_air_line(await self._complete())
        except Exception as exc:
            logger.warning("LongFast greeting model unavailable (%s)", type(exc).__name__)
        if line is None or _words(line) == _words(self._last_line):
            line = _another(_AUTHORED_LINES, self._last_line)
        return line

    async def _complete(self) -> str:
        from agent.runtime_scope import bind_profile_scope

        async with asyncio.timeout(_MODEL_TIMEOUT_SECONDS):
            with bind_profile_scope(self._home):
                result = await self._ctx.llm.acomplete(
                    [{"role": "user", "content": _PROMPT}],
                    max_tokens=_MODEL_MAX_TOKENS,
                    timeout=_MODEL_TIMEOUT_SECONDS,
                    purpose="longfast-greeting",
                )
        return result.text

    # Diagnostics ---------------------------------------------------------------

    def report(self) -> dict[str, Any]:
        """Aggregate local evidence. It names no neighbor."""

        problem = self._settings_problem or self._state_problem
        return build_report(self._settings, self._state, problem)

    def saved_report(self) -> dict[str, Any]:
        """The same report from saved state, for a process without the radio link."""

        settings, state, problem = GreeterSettings(), None, None
        try:
            settings = self._read_settings()
        except ConfigValidationError as exc:
            problem = f"invalid_settings: {exc}"
        try:
            state = self._load_state()
        except Exception:
            problem = problem or "state_unreadable"
        return build_report(settings, state, problem)


def _words(text: str) -> list[str]:
    """Reduce text to its wording, so new punctuation does not hide a repeat."""

    return re.findall(r"[a-z']+", text.lower())


def _another(options: tuple[str, ...], last: str) -> str:
    """Pick any option except the one that was on the air last."""

    return random.choice([option for option in options if _words(option) != _words(last)])


def _on_air_line(text: Any) -> str | None:
    """Accept one harmless plain sentence, or nothing."""

    line = " ".join(str(text or "").split()).strip("\"'")
    return line if _LINE.fullmatch(line) and not _UNWANTED.search(line) else None


def build_report(
    settings: GreeterSettings, state: GreeterState | None, problem: str | None
) -> dict[str, Any]:
    report: dict[str, Any] = {"mode": settings.mode, "problem": problem}
    if state is None or not state.seen_at:
        return {**report, "status": state.status if state else "no_state", "observed_hours": 0.0}

    load, observed = state.load, state.observed
    samples = load.get("samples", 0)
    learning = settings.learning_hours * 3600
    return {
        **report,
        "status": state.status,
        "last_observed_at": _iso(state.seen_at),
        "observed_hours": round(observed / 3600, 2),
        "silent_learning_hours_left": round(
            max(0.0, max(learning, state.quiet_until) - observed) / 3600, 2
        ),
        "distinct_neighbors": len(state.neighbors),
        "neighbors_last_24h": sum(
            state.seen_at - heard[0] < 86400 for heard in state.neighbors.values()
        ),
        **{
            key: state.totals.get(key, 0)
            for key in ("direct_packets", "new_neighbors", "returning_neighbors", "would_greet")
        },
        "suppressed": dict(state.suppressed),
        "greeting_outcomes": dict(state.outcomes),
        "ignored_packets": dict(state.ignored),
        "channel_load": {
            "latest_percent": load.get("latest"),
            "latest_at": _iso(load.get("latest_at")),
            "latest_transmit_air_time_percent": load.get("latest_air_time"),
            "mean_percent": round(load["sum"] / samples, 2) if samples else None,
            "max_percent": load.get("max"),
            "samples": samples,
            "samples_at_or_over_limit": load.get("busy", 0),
            "known_share_of_observed_time": (
                round(load.get("known_seconds", 0.0) / observed, 3) if observed else 0.0
            ),
        },
        "limits": {
            item.name: getattr(settings, item.name)
            for item in fields(settings)
            if item.name in _RANGES
        },
    }


def _iso(value: float | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, tz=timezone.utc).isoformat(timespec="seconds")
