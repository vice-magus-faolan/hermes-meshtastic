"""Drive the built-in LongFast greeter from real SDK frames to an inert radio.

Serialized ``FromRadio`` frames enter the official SDK client, cross its receive
bus into the adapter that the installed plugin registered, and leave as framed
``ToRadio`` bytes written to an inert socket, or to a loopback one where the
kernel's own buffering matters. The model is replaced at Hermes' own request
function. Only clocks are simulated.
"""

import asyncio
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from gateway.config import PlatformConfig
from hermes_cli.plugins import discover_plugins
from meshtastic import BROADCAST_NUM, publishingThread
from meshtastic.protobuf import (
    channel_pb2,
    config_pb2,
    mesh_pb2,
    portnums_pb2,
    telemetry_pb2,
)
from meshtastic.tcp_interface import TCPInterface

from mesh_gateway.config_schema import ConfigValidationError
from mesh_gateway.greeter import (
    _AUTHORED_LINES,
    _OPENINGS,
    GreeterSettings,
    GreeterState,
    _on_air_line,
    parse_settings,
)
from mesh_gateway.longfast import plain_name, verify_longfast
from mesh_gateway.transport import SendNotAttempted, SerialMeshtasticTransport

LOCAL, FRIEND, STRANGER = 0x12345670, 0x12345671, 0x12345672
FIRST_NEIGHBOR = 0x20000001
LONGFAST, PRIVATE = 2, 0  # the public channel is deliberately not index 0
HOUR, DAY = 3600.0, 86400.0
HOME = Path(os.environ["HERMES_HOME"])
MODEL_LINE = "Keep the kettle warm."
Port = portnums_pb2.PortNum


def _radio_client():
    """An official TCP client configured as a connected radio, with no socket."""

    client = TCPInterface(hostname="127.0.0.1", connectNow=False, noProto=False)
    client.myInfo = mesh_pb2.MyNodeInfo(my_node_num=LOCAL)
    client.localNode.nodeNum = LOCAL
    client.nodes, client.nodesByNum = {}, {}
    lora = client.localNode.localConfig.lora
    lora.use_preset = True
    lora.modem_preset = config_pb2.Config.LoRaConfig.ModemPreset.LONG_FAST
    lora.hop_limit = 3
    client.localNode.channels = [
        _channel(PRIVATE, "Home", b"k" * 32, "PRIMARY"),
        _channel(1, "", b"", "DISABLED"),
        _channel(LONGFAST, "LongFast", b"\x01", "SECONDARY"),
    ]
    client.isConnected.set()
    return client


def _channel(index, name, psk, role):
    settings = channel_pb2.ChannelSettings(name=name, psk=psk)
    return channel_pb2.Channel(index=index, settings=settings, role=role)


def _queue_status(free, packet_id=0):
    """The radio's report of free slots in its transmit queue."""

    frame = mesh_pb2.FromRadio()
    frame.queueStatus.free, frame.queueStatus.maxlen = free, 16
    frame.queueStatus.mesh_packet_id = packet_id
    return frame


class InertSocket:
    """Stands where the SDK keeps its TCP socket and decodes the frames it is given."""

    def __init__(self, on_packet):
        self._on_packet = on_packet
        self._device = open(os.devnull, "wb")  # a descriptor that is always writable
        self._pending = b""
        self.takes = None  # how many bytes a non-blocking write accepts; None for all
        self.shut = False

    def fileno(self):
        return self._device.fileno()

    def gettimeout(self):
        return None

    def recv(self, _size):
        return b""  # the far end is gone

    def shutdown(self, _how):
        self.shut = True

    def close(self):
        self._device.close()

    def send(self, data, _flags=0):
        if self.takes == 0:
            raise BlockingIOError("inert socket is full")
        if self.takes is not None:
            self._pending += data[:self.takes]
            return self.takes
        self.sendall(data)
        return len(data)

    def sendall(self, data):
        if self.shut:
            raise BrokenPipeError("inert socket is shut down")
        self._pending += data
        while len(self._pending) >= 4:
            assert self._pending[:2] == b"\x94\xc3", "broken framing"
            end = 4 + int.from_bytes(self._pending[2:4], "big")
            if len(self._pending) < end:
                return
            frame, self._pending = self._pending[4:end], self._pending[end:]
            to_radio = mesh_pb2.ToRadio.FromString(frame)
            if to_radio.HasField("packet"):
                self._on_packet(to_radio.packet)


class Held:
    """Stop the next submitting thread before its last checks, as a busy host could."""

    def __init__(self, transport):
        self._reached, self._release, self._finished = (threading.Event() for _ in range(3))
        confirm = transport._confirm_submission

        async def hold(submit, *args):
            transport._confirm_submission = confirm

            def late():
                self._reached.set()
                try:
                    self._release.wait(5)
                    return submit(*args)
                finally:
                    self._finished.set()

            return await confirm(late)

        transport._confirm_submission = hold

    async def reached(self):
        assert await asyncio.to_thread(self._reached.wait, 5)

    async def finish(self):
        self._release.set()
        assert await asyncio.to_thread(self._finished.wait, 5)


class Station:
    """One simulated gateway process around the installed plugin and its radio."""

    def __init__(self, monkeypatch, port=None, platform=None):
        self._patch = monkeypatch
        self._port = port  # a loopback listener to dial instead of the inert socket
        self._platform = platform or {"transport": "tcp", "tcp_host": "127.0.0.1"}
        self.wall, self.mono = time.time(), 1000.0
        self.sent, self.prompts, self.turns = [], [], []
        self.model = self._model
        self.on_write = None
        self.client = self.adapter = self.greeter = None
        self._packet_id = 100

    async def _model(self, **request):
        del request
        return MODEL_LINE

    async def boot(self, *, rediscover=False):
        """Connect the registered adapter with a greeter that remembers nothing.

        Rediscovery loads the plugin again as a new process would. It rescans
        every stock plugin, which takes seconds, so only the restart test uses it.
        """

        if rediscover:
            discover_plugins(force=True)
        from gateway.platform_registry import platform_registry

        config = PlatformConfig(enabled=True, extra=self._platform | {
            "node_name": "Base One", "dm_policy": "allowlist",
            "dm_allowlist": [f"!{FRIEND:08x}"], "group_policy": "disabled",
        })
        installed = type(platform_registry.create_adapter("meshtastic", config)).__module__
        package = import_module(installed).__package__
        self.client = _radio_client()
        if self._port is None:
            self._dial()
        else:
            self.client.portNumber = self._port
            self.client.myConnect()
        for factory in ("_default_tcp_client_factory", "_default_serial_client_factory"):
            self._patch.setattr(
                import_module(".transport", package), factory, lambda *_: self.client
            )
        self._patch.setattr(
            import_module(".greeter", package), "time",
            SimpleNamespace(time=lambda: self.wall, monotonic=lambda: self.mono),
        )
        self._patch.setattr("agent.auxiliary_client.async_call_llm", self._call_model)
        self.adapter = platform_registry.create_adapter("meshtastic", config)
        self.greeter = self.adapter._greeter
        self.greeter.__init__(self.greeter._ctx, self.greeter._home)
        self.adapter._transport._keepalive_enabled = False
        self.adapter.set_message_handler(self._turn)
        assert await self.adapter.connect()
        self.client._handleFromRadio(_queue_status(16).SerializeToString())
        # The link opened in real time; packets heard from now on are newer.
        self.wall = max(self.wall, time.time())

    def _dial(self):
        self.client.socket = InertSocket(self._write)

    async def reconnect(self):
        """Lose the connection and let the SDK replace it inside the same client."""

        lost = self.client.socket
        self._patch.setattr(self.client, "myConnect", self._dial)
        await asyncio.to_thread(self.client._readBytes, 1)
        assert self.client.socket not in (None, lost) and self.client.isConnected.is_set()
        known = mesh_pb2.FromRadio()
        known.my_info.my_node_num = LOCAL
        self.client._handleFromRadio(known.SerializeToString())

    async def shut_down(self):
        if self.adapter is not None:
            await self.adapter.disconnect()
            self.adapter = None

    async def reboot(self, *, down=0.0, rediscover=False):
        await self.shut_down()
        self.pass_time(down)
        await self.boot(rediscover=rediscover)

    async def _turn(self, event):
        self.turns.append(event.text)
        return f"re: {event.text}"

    async def _call_model(self, **request):
        self.prompts.append(request)
        text = await self.model(**request)
        message = SimpleNamespace(content=text)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=None, model="m")

    def _write(self, packet):
        self.sent.append(packet)
        if self.on_write is not None:
            self.on_write()

    # Time and air ------------------------------------------------------------

    def pass_time(self, seconds):
        self.wall += seconds
        self.mono += seconds

    async def listen(self, seconds):
        """Let time pass with the link up, as the greeter's own ticker would see it."""

        self.pass_time(seconds)
        await self.greeter._refresh()

    def packet(self, sender=FIRST_NEIGHBOR, port="POSITION_APP", payload=b"", **overrides):
        """A broadcast heard directly over LoRa unless ``overrides`` say otherwise."""

        self._packet_id += 1
        values = {
            "to": BROADCAST_NUM, "channel": LONGFAST, "id": self._packet_id, "hop_start": 3,
            "hop_limit": 3, "rx_rssi": -71, "rx_snr": 6.5, "rx_time": int(self.wall),
        } | overrides
        frame = mesh_pb2.FromRadio()
        setattr(frame.packet, "from", sender)
        for name, value in values.items():
            setattr(frame.packet, name, value)
        frame.packet.decoded.portnum = Port.Value(port)
        frame.packet.decoded.payload = payload
        return frame

    async def deliver(self, frame, client=None):
        """Pass one frame through the SDK's receive bus into the gateway."""

        (client or self.client)._handleFromRadio(frame.SerializeToString())
        loop, published = asyncio.get_running_loop(), asyncio.Event()
        publishingThread.queueWork(lambda: loop.call_soon_threadsafe(published.set))
        await asyncio.wait_for(published.wait(), 5)
        for _ in range(20):
            await asyncio.sleep(0)

    async def receive(self, frame, client=None):
        """Deliver one frame and wait until the greeter has finished with it."""

        await self.deliver(frame, client)
        await self.settle()

    async def settle(self):
        async with asyncio.timeout(10):
            while len(self.greeter._tasks) > 1:  # everything but the ticker
                await asyncio.sleep(0.005)

    def named(self, sender, name="Trail Node", **overrides):
        user = mesh_pb2.User(id=f"!{sender:08x}", long_name=name, short_name="TN")
        return self.packet(sender, "NODEINFO_APP", user.SerializeToString(), **overrides)

    async def hear(self, sender, name="Trail Node", **overrides):
        await self.receive(self.named(sender, name, **overrides))

    def load(self, percent=5.0, group="device_metrics", **overrides):
        """The radio's own report, as its firmware hands it to a connected client."""

        telemetry = telemetry_pb2.Telemetry()
        metrics = getattr(telemetry, group)
        metrics.channel_utilization, metrics.air_util_tx = percent, 0.5
        fields = {"rx_rssi": 0, "rx_snr": 0, "hop_start": 0, "channel": 0} | overrides
        return self.packet(LOCAL, "TELEMETRY_APP", telemetry.SerializeToString(), **fields)

    async def report_load(self, percent=5.0, **overrides):
        await self.receive(self.load(percent, **overrides))

    def direct_message(self, text):
        return self.packet(FRIEND, "TEXT_MESSAGE_APP", text, to=LOCAL, channel=0)

    # Evidence ----------------------------------------------------------------

    @property
    def greetings(self):
        return [p.decoded.payload.decode() for p in self.sent if p.to == BROADCAST_NUM]

    @property
    def replies(self):
        return [p.decoded.payload.decode() for p in self.sent if p.to == FRIEND]

    def report(self):
        return self.greeter.report()

    @property
    def outcomes(self):
        return self.report()["greeting_outcomes"]

    def saved(self):
        return json.loads(_state_file().read_text(encoding="utf-8"))


def _state_file():
    found = list((HOME / "plugin-data").rglob("state.json"))
    assert len(found) == 1, found
    return found[0]


def configure(**settings):
    """Write plugin settings where ``hermes config set`` would."""

    path = HOME / "config.yaml"
    config = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    entry = config.setdefault("plugins", {}).setdefault("entries", {})
    entry["hermes-meshtastic"] = {
        "settings": {f"longfast_greeter_{name}": value for name, value in settings.items()}
    }
    path.write_text(yaml.safe_dump(config), encoding="utf-8")


PASSIVE = {"enabled": True}
ACTIVE = {"enabled": True, "public_greetings": True}


@pytest.fixture
def station(monkeypatch, registered_platform):
    path = HOME / "config.yaml"
    original = path.read_bytes()
    shutil.rmtree(HOME / "plugin-data", ignore_errors=True)

    @asynccontextmanager
    async def run(*, learned=True, port=None, platform=None, **settings):
        if settings:
            configure(**settings)
        running = Station(monkeypatch, port, platform)
        await running.boot()
        try:
            if learned:
                await running.listen(25 * HOUR)
                await running.report_load()
            yield running
        finally:
            await running.shut_down()

    yield run
    monkeypatch.undo()
    path.write_bytes(original)
    shutil.rmtree(HOME / "plugin-data", ignore_errors=True)


def test_ships_off_and_leaves_no_trace(station):
    async def exercise():
        async with station() as air:
            await air.hear(FIRST_NEIGHBOR)
            await air.listen(25 * HOUR)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.report()["mode"] == "off"
        assert air.sent == [] and air.prompts == []
        assert not list((HOME / "plugin-data").rglob("state.json"))

    asyncio.run(exercise())


def test_passive_learns_counts_and_never_transmits_then_active_greets(station, monkeypatch):
    async def exercise():
        async with station(learned=False, **PASSIVE) as air:
            _choose(monkeypatch, air, _first)
            # The neighborhood that was already there is learned in silence.
            for offset in range(3):
                await air.hear(FIRST_NEIGHBOR + offset, name=f"Regular {offset}")
            await air.listen(25 * HOUR)
            await air.report_load(7.5)
            await air.hear(FIRST_NEIGHBOR)
            assert air.report()["would_greet"] == 0
            await air.hear(FIRST_NEIGHBOR + 9, name="Passive Newcomer")
            report = air.report()
            assert report["mode"] == "passive" and report["status"] == "verified"
            assert report["observed_hours"] == 25.0
            assert report["distinct_neighbors"] == 4
            assert (report["new_neighbors"], report["would_greet"]) == (1, 1)
            load = report["channel_load"]
            assert (load["latest_percent"], load["samples"], load["max_percent"]) == (7.5, 1, 7.5)
            assert air.sent == [] and air.prompts == []

            # Enabling greetings owes nothing to neighbors already counted.
            configure(**ACTIVE)
            await air.listen(HOUR)
            await air.report_load()
            for sender in (FIRST_NEIGHBOR, FIRST_NEIGHBOR + 9):
                await air.hear(sender)
            assert air.sent == []

            await air.hear(FIRST_NEIGHBOR + 10, name="Ridge Runner")
            (packet,) = air.sent
            assert packet.to == BROADCAST_NUM and packet.channel == LONGFAST
            assert packet.decoded.portnum == Port.TEXT_MESSAGE_APP
            assert packet.hop_limit == 0 and not packet.want_ack
            assert air.greetings == [
                "Ridge Runner, welcome to the neighborhood. "
                "Base One here, your automated local ears. " + MODEL_LINE
            ]
            # The model request is one fixed prompt: no peer, tools or history.
            (request,) = air.prompts
            (message,) = request["messages"]
            assert message["role"] == "user" and "Ridge" not in json.dumps(request["messages"])
            assert not request.get("tools") and request["max_tokens"] <= 200
            assert request["provider"] is None and request["model"] is None
            assert air.turns == []

            # Repeats and later packets from the same neighbor stay silent.
            await air.hear(FIRST_NEIGHBOR + 10, name="Renamed")
            await air.listen(2 * HOUR)
            await air.hear(FIRST_NEIGHBOR + 10)
            assert len(air.sent) == 1 and air.report()["greeting_outcomes"] == {"submitted": 1}

    asyncio.run(exercise())


def test_return_is_measured_from_last_hearing_not_last_greeting(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            _choose(monkeypatch, air, _first)
            await air.hear(FIRST_NEIGHBOR, name="Ridge Runner")
            # Heard daily for ten days: long after the greeting, never absent.
            for _ in range(10):
                await air.listen(DAY)
                await air.hear(FIRST_NEIGHBOR)
            await air.listen(6.9 * DAY)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR)
            assert len(air.greetings) == 1

            await air.listen(7 * DAY)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR, name="Ridge Runner")
            await air.hear(FIRST_NEIGHBOR, name="Ridge Runner")
            # No second introduction, no word of the absence, and another closing
            # line because the model repeated itself.
            assert air.greetings[1:] == [
                "Ridge Runner, good to hear you on this stretch of the mesh again. "
                + _AUTHORED_LINES[0]
            ]
            assert air.report()["returning_neighbors"] == 1

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"hop_limit": 2}, "relayed"),
        ({"hop_limit": 0}, "relayed"),
        ({"hop_start": 0, "hop_limit": 0}, "hops_unknown"),
        ({"hop_start": 0}, "hops_unknown"),
        ({"hop_start": 2}, "hops_unknown"),
        ({"relay_node": 0x42}, "relayed"),
        ({"via_mqtt": True}, "not_rf"),
        ({"rx_rssi": 0}, "not_rf"),
        ({"transport_mechanism": 6}, "not_rf"),
        ({"to": STRANGER}, None),
        ({"to": LOCAL}, "not_broadcast"),
        ({"channel": PRIVATE}, "other_channel"),
        ({"id": 0}, "unidentified"),
        ({"rx_time": 0}, "receive_time_unknown"),
        ({"rx_time": -600}, "stale"),
        ({"rx_time": 600}, "stale"),
        ({"delayed": 2}, "stale"),
    ],
)
def test_only_fresh_direct_rf_broadcasts_count(station, overrides, reason):
    async def exercise():
        async with station(**ACTIVE) as air:
            if overrides.get("rx_time"):
                overrides["rx_time"] += int(air.wall)
            await air.hear(FIRST_NEIGHBOR, **overrides)
            report = air.report()
            assert report["ignored_packets"] == ({reason: 1} if reason else {})
            assert report["distinct_neighbors"] == 0 and air.sent == []
            # Control: the same neighbor's next direct packet is accepted.
            await air.hear(FIRST_NEIGHBOR, relay_node=FIRST_NEIGHBOR & 0xFF)
            assert len(air.greetings) == 1

    asyncio.run(exercise())


def test_cache_other_interfaces_own_packets_and_undecoded_packets_are_not_evidence(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            cached = mesh_pb2.FromRadio()
            cached.node_info.num = FIRST_NEIGHBOR
            cached.node_info.user.long_name = "Cached"
            cached.node_info.last_heard = int(air.wall)
            await air.receive(cached)
            foreign = _radio_client()
            await air.receive(air.packet(), client=foreign)
            await air.receive(air.packet(LOCAL))
            sealed = air.packet()
            sealed.packet.encrypted = b"opaque"
            await air.receive(sealed)
            report = air.report()
            assert report["distinct_neighbors"] == 0
            assert report["ignored_packets"] == {"undecoded": 1}
            # The cached name may label a neighbor once it is really heard.
            await air.receive(air.packet())
            assert len(air.greetings) == 1 and "Cached" in air.greetings[0]

    asyncio.run(exercise())


def test_packets_queued_by_the_radio_before_the_link_opened_are_stale(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            opened = air.adapter._transport.live_link()[1]
            air.wall = opened + 30
            await air.hear(FIRST_NEIGHBOR, rx_time=int(opened) - 5)
            assert air.report()["ignored_packets"] == {"stale": 1}
            assert air.sent == []

    asyncio.run(exercise())


def test_unnamed_neighbor_waits_for_its_name_and_is_greeted_once(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.receive(air.packet(FIRST_NEIGHBOR))
            await air.receive(air.packet(FIRST_NEIGHBOR))
            assert air.sent == [] and air.report()["new_neighbors"] == 1
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            assert len(air.greetings) == 1 and "Late Name" in air.greetings[0]

            await air.receive(air.packet(FIRST_NEIGHBOR + 1))
            await air.listen(HOUR)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 1)
            assert len(air.greetings) == 1
            assert air.report()["suppressed"] == {"no_name": 1}

    asyncio.run(exercise())


def test_nameless_neighbor_counted_in_passive_mode_is_never_greeted(station):
    async def exercise():
        async with station(**PASSIVE) as air:
            await air.receive(air.packet(FIRST_NEIGHBOR))
            assert air.report()["new_neighbors"] == 1
            configure(**ACTIVE)
            await air.listen(60)
            await air.hear(FIRST_NEIGHBOR, name="Passive Newcomer")
            assert air.sent == [] and air.prompts == []
            # Control: greetings are on, and nothing else holds them back.
            await air.hear(FIRST_NEIGHBOR + 1, name="Active Newcomer")
            assert len(air.greetings) == 1 and "Active Newcomer" in air.greetings[0]

    asyncio.run(exercise())


@pytest.mark.parametrize(("minutes", "greeted"), [(29, True), (31, False)])
def test_nameless_packets_do_not_extend_the_wait_for_a_name(station, minutes, greeted):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.receive(air.packet(FIRST_NEIGHBOR))
            for _ in range(2):
                air.pass_time(10 * 60)
                await air.receive(air.packet(FIRST_NEIGHBOR))
            # No tick of the greeter's own falls between the deadline and the name.
            air.pass_time((minutes - 20) * 60)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            assert len(air.greetings) == greeted
            assert air.report()["suppressed"] == ({} if greeted else {"no_name": 1})

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("learning_hours", "greeted"),
    [((1,), True), ((2,), True), ((24,), False), ((24, 1), False)],
)
def test_longer_learning_ends_the_wait_for_a_name(station, learning_hours, greeted):
    async def exercise():
        async with station(learned=False, **ACTIVE, learning_hours=1) as air:
            await air.listen(2 * HOUR)
            await air.report_load()
            await air.receive(air.packet(FIRST_NEIGHBOR))
            assert air.report()["new_neighbors"] == 1
            for hours in learning_hours:
                configure(**ACTIVE, learning_hours=hours)
                await air.listen(60)
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            assert air.report()["would_greet"] == len(air.prompts) == len(air.sent) == greeted

            # Learning that ends later owes this neighbor nothing.
            configure(**ACTIVE, learning_hours=1)
            await _next_hour(air)
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            assert air.report()["would_greet"] == len(air.sent) == greeted

    asyncio.run(exercise())


def test_channel_load_must_be_known_fresh_and_low(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            expected = {}

            async def newcomer(reason):
                expected[reason] = expected.get(reason, 0) + 1
                await air.hear(FIRST_NEIGHBOR + sum(expected.values()))
                assert air.report()["suppressed"] == expected

            await air.report_load(20.0)
            await newcomer("channel_busy")
            await air.report_load(4.0)
            await air.listen(11 * 60)
            await newcomer("channel_load_unknown")
            await air.report_load(4.0, rx_time=int(air.wall) - 900)
            await newcomer("channel_load_unknown")
            assert air.sent == [] and air.prompts == []

            await air.report_load(4.0)
            await air.hear(FIRST_NEIGHBOR + 50)
            # A suppressed neighbor is a regular now; nothing is queued for it.
            await air.listen(HOUR)
            await air.report_load(4.0)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert len(air.sent) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize(("reported", "forged"), [(60.0, 0.1), (5.0, 99.0)])
def test_load_heard_over_the_air_under_our_number_decides_nothing(station, reported, forged):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.report_load(reported)
            await air.report_load(forged, rx_rssi=-70)
            await air.hear(FIRST_NEIGHBOR)
            busy = reported > 20
            assert len(air.sent) == (not busy)
            assert air.report()["suppressed"] == ({"channel_busy": 1} if busy else {})

    asyncio.run(exercise())


def test_any_trace_of_reception_disqualifies_a_load_report(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            before = air.report()["channel_load"]
            accepted = []
            for trace in (
                {"rx_rssi": -70}, {"rx_snr": 6.5}, {"rx_snr": -12.25},
                {"via_mqtt": True}, {"relay_node": 0x42}, {"hop_start": 3, "hop_limit": 2},
                {"delayed": 2},
                # LoRa, MQTT, UDP multicast and another client of the radio.
                *({"transport_mechanism": mechanism} for mechanism in (1, 5, 6, 7)),
            ):
                samples = air.report()["channel_load"]["samples"]
                await air.report_load(99.0, **trace)
                if air.report()["channel_load"]["samples"] != samples:
                    accepted.append(trace)
            assert accepted == []
            assert air.report()["channel_load"] == before
            assert air.report()["ignored_packets"] == {"channel_load_not_local": 11}

    asyncio.run(exercise())


def test_received_load_does_not_stand_in_for_a_missing_or_expired_report(station):
    async def exercise():
        async with station(learned=False, **ACTIVE) as air:
            await air.listen(25 * HOUR)
            await air.report_load(5.0, rx_rssi=-70)
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.report()["channel_load"]["samples"] == 0
            await air.report_load(5.0)
            await air.listen(11 * 60)
            await air.report_load(5.0, rx_snr=6.5)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.sent == []
            assert air.report()["suppressed"] == {"channel_load_unknown": 2}

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "form",
    [
        {},  # made for the client only
        {"group": "local_stats"},
        # A copy of what the radio also broadcast, marked as relayed by itself.
        {"hop_start": 3, "hop_limit": 3, "relay_node": LOCAL & 0xFF},
    ],
    ids=["client only", "local stats", "copy of a broadcast"],
)
def test_every_form_of_the_radios_own_load_report_counts(station, form):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.report_load(60.0, **form)
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.report()["suppressed"] == {"channel_busy": 1}
            await air.report_load(4.0, **form)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert len(air.sent) == 1
            load = air.report()["channel_load"]
            assert (load["samples"], load["max_percent"], load["latest_percent"]) == (3, 60.0, 4.0)
            assert air.report()["ignored_packets"] == {}

    asyncio.run(exercise())


def test_load_report_ages_while_the_host_is_suspended(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.pass_time(5 * 60)
            air.wall += 9 * 60  # the monotonic clock stands still meanwhile
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == []
            assert air.report()["suppressed"] == {"channel_load_unknown": 1}

    asyncio.run(exercise())


def test_cooldown_and_hourly_cap_hold_across_restart(station):
    async def exercise():
        async with station(**ACTIVE, cooldown_minutes=10) as air:
            await air.hear(FIRST_NEIGHBOR)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.report()["suppressed"] == {"cooldown": 1}
            await air.listen(11 * 60)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 2)
            assert len(air.sent) == 2
            await air.listen(11 * 60)
            await air.reboot(down=60)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 3)
            assert air.report()["suppressed"] == {"cooldown": 1, "hourly_cap": 1}
            await air.listen(HOUR)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 4)
            assert len(air.sent) == 3

    asyncio.run(exercise())


def test_restart_remembers_neighbors_and_stores_only_ids_times_and_totals(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.hear(FIRST_NEIGHBOR, name="Secret Name")
            position = mesh_pb2.Position(latitude_i=417000000, longitude_i=-876000000)
            await air.receive(
                air.packet(FIRST_NEIGHBOR, "POSITION_APP", position.SerializeToString())
            )
            before = air.greeter
            await air.reboot(down=60, rediscover=True)
            assert air.greeter is not before
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR, name="Secret Name")
            assert len(air.sent) == 1
        saved = air.saved()["longfast_greeter"]
        assert list(saved["neighbors"]) == [f"!{FIRST_NEIGHBOR:08x}"]
        assert [len(heard) for heard in saved["neighbors"].values()] == [2]
        text = json.dumps(saved)
        assert "Secret" not in text and "417" not in text and "latitude" not in text
        assert _state_file().stat().st_mode & 0o077 == 0

    asyncio.run(exercise())


def test_claim_is_saved_before_submission_so_a_crash_never_repeats(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            claimed = []

            async def crash(**_):
                claimed.extend(air.saved()["longfast_greeter"]["neighbors"])
                raise asyncio.CancelledError

            air.model = crash
            await air.hear(FIRST_NEIGHBOR)
            assert claimed == [f"!{FIRST_NEIGHBOR:08x}"] and air.sent == []
            air.model = air._model
            await air.reboot()
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == []

    asyncio.run(exercise())


@pytest.mark.parametrize("interruption", ["restart", "link", "disabled"])
def test_downtime_brings_no_mass_welcome(station, interruption):
    async def exercise():
        async with station(learned=False, **ACTIVE) as air:
            regulars = range(FIRST_NEIGHBOR, FIRST_NEIGHBOR + 5)
            for sender in regulars:
                await air.hear(sender)
            await air.listen(25 * HOUR)
            if interruption == "restart":
                await air.reboot(down=10 * DAY)
            elif interruption == "link":
                air.client.isConnected.clear()
                await air.listen(10 * DAY)
                air.client.isConnected.set()
            else:
                configure(enabled=False, public_greetings=True)
                await air.listen(10 * DAY)
                configure(**ACTIVE)
                await air.listen(0)
            await air.report_load()
            # Regulars did not leave; we did. Arrivals meanwhile are learned.
            for sender in (*regulars, FIRST_NEIGHBOR + 50):
                await air.hear(sender)
            assert air.sent == [] and air.report()["returning_neighbors"] == 0
            await air.listen(25 * HOUR)
            await air.report_load()
            for sender in (*regulars, FIRST_NEIGHBOR + 50):
                await air.hear(sender)
            assert air.sent == []
            await air.hear(FIRST_NEIGHBOR + 51)
            assert len(air.sent) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize("jump", [-3 * DAY, 9 * DAY])
def test_clock_jump_is_not_absence(station, jump):
    async def exercise():
        async with station(learned=False, **ACTIVE) as air:
            await air.hear(FIRST_NEIGHBOR)
            await air.listen(25 * HOUR)
            air.wall += jump
            # Receive times follow the corrected clock on both sides.
            air.adapter._transport._last_connect_at = None
            await air.listen(0)
            air.adapter._transport._last_connect_at = _epoch(air.wall)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR)
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.sent == [] and air.report()["returning_neighbors"] == 0

    asyncio.run(exercise())


def _epoch(seconds):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(seconds, tz=timezone.utc)


def test_another_radio_starts_learning_again(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.client.localNode.nodeNum = STRANGER
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.report()["silent_learning_hours_left"] == 24.0

    asyncio.run(exercise())


def test_unreadable_state_keeps_the_greeter_silent_and_the_file_intact(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.hear(FIRST_NEIGHBOR)
            await air.shut_down()
            damaged = air.saved()
            damaged["longfast_greeter"]["neighbors"]["not-a-node"] = [1, 1]
            _state_file().write_text(json.dumps(damaged), encoding="utf-8")
            await air.boot()
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.report()["problem"] == "state_unreadable"
            assert len(air.sent) == 1
        assert air.saved() == damaged

    asyncio.run(exercise())


def _change_destination(air):
    channels = air.client.localNode.channels
    channels[PRIVATE].settings.name, channels[PRIVATE].settings.psk = "", b"\x01"
    channels[LONGFAST].settings.name = "Home"


def _change_preset(air):
    lora = air.client.localNode.localConfig.lora
    lora.modem_preset = config_pb2.Config.LoRaConfig.ModemPreset.MEDIUM_FAST


def _disable_plugin(air):
    del air
    path = HOME / "config.yaml"
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    config["plugins"]["disabled"] = ["hermes-meshtastic"]
    path.write_text(yaml.safe_dump(config), encoding="utf-8")


@pytest.mark.parametrize(
    ("change", "outcome"),
    [
        (lambda air: configure(**PASSIVE), "withdrawn_disabled"),
        (_disable_plugin, "withdrawn_disabled"),
        (_change_destination, "withdrawn_destination"),
        (_change_preset, "withdrawn_destination"),
        (lambda air: air.client.isConnected.clear(), "withdrawn_destination"),
        (lambda air: air.pass_time(11 * 60), "withdrawn_channel_load"),
        (lambda air: configure(**ACTIVE, learning_hours=48), "withdrawn_learning"),
        # A day went by on the clock without our listening, as in a suspended host.
        (lambda air: setattr(air, "wall", air.wall + DAY), "withdrawn_learning"),
    ],
)
def test_everything_is_checked_again_after_the_model_wait(station, change, outcome):
    async def exercise():
        async with station(**ACTIVE) as air:
            async def slow(**_):
                change(air)
                return MODEL_LINE

            air.model = slow
            await air.hear(FIRST_NEIGHBOR)
            assert len(air.prompts) == 1 and air.sent == []
            assert air.report()["greeting_outcomes"] == {outcome: 1}

    asyncio.run(exercise())


async def _make_passive(air):
    del air
    configure(**PASSIVE)


async def _make_channel_busy(air):
    await air.deliver(air.load(40.0))


async def _outlast_load_report(air):
    air.pass_time(11 * 60)


async def _move_longfast(air):
    _change_destination(air)


async def _drop_socket(air):
    air.client.socket = None  # as it is while the SDK reconnects


async def _extend_learning(air):
    del air
    configure(**ACTIVE, learning_hours=48)


async def _interrupt_listening(air):
    air.wall += HOUR
    await air.greeter._refresh()


@pytest.mark.parametrize(
    ("change", "outcome"),
    [
        (_make_passive, "withdrawn_disabled"),
        (_extend_learning, "withdrawn_learning"),
        (_interrupt_listening, "withdrawn_learning"),
        (_make_channel_busy, "withdrawn_channel_load"),
        (_outlast_load_report, "withdrawn_channel_load"),
        (_move_longfast, "withdrawn_destination"),
        (_drop_socket, "withdrawn_destination"),
        (Station.reconnect, "withdrawn_destination"),
    ],
)
def test_everything_is_checked_in_the_submitting_thread(station, change, outcome):
    async def exercise():
        async with station(**ACTIVE) as air:
            held = Held(air.adapter._transport)
            await air.deliver(air.named(FIRST_NEIGHBOR))
            await held.reached()
            await change(air)
            await held.finish()
            await air.settle()
            assert air.sent == [] and air.outcomes == {outcome: 1}

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("age", "wall", "mono", "greeted"),
    [
        (0, 0, 0, True),
        (0, 120, 120, True),
        (0, 121, 121, False),
        # Time the packet had already spent at the radio counts.
        (100, 20, 20, True),
        (100, 21, 21, False),
        # A radio clock ahead of ours buys no extra time.
        (-100, 120, 120, True),
        (-100, 121, 121, False),
        # Either clock is enough: a suspended host, one whose clock was held back,
        # and one whose clock was set to before the hearing.
        (0, 9 * 60, 0, False),
        (0, 0, 121, False),
        (0, -5, 0, False),
    ],
)
def test_hearing_expires_on_either_clock_during_the_model_wait(
    station, age, wall, mono, greeted
):
    async def exercise():
        async with station(**ACTIVE) as air:
            async def slow(**_):
                air.wall += wall
                air.mono += mono
                return MODEL_LINE

            air.model = slow
            air.pass_time(10)  # so that the clock set back is still later than the load report
            air.wall = float(int(air.wall) + 1)  # whole seconds, as the radio counts them
            await air.hear(FIRST_NEIGHBOR, rx_time=int(air.wall) - age)
            assert len(air.sent) == greeted
            assert air.outcomes == {"submitted" if greeted else "withdrawn_stale": 1}
            # A refused greeting is not made up for when the neighbor is heard again.
            air.model = air._model
            await _next_hour(air)
            await air.hear(FIRST_NEIGHBOR)
            assert len(air.sent) == greeted

    asyncio.run(exercise())


def test_save_that_stalls_for_hours_ends_in_silence(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            reached, release, _ = _hold_first_call(monkeypatch, air.greeter._ctx.state, "set")
            await air.deliver(air.named(FIRST_NEIGHBOR))
            assert await asyncio.to_thread(reached.wait, 5)
            for _ in range(36):  # three hours, and the utilization stays known
                air.pass_time(5 * 60)
                await air.deliver(air.load())
            release.set()
            await air.settle()
            assert air.sent == [] and air.outcomes == {"withdrawn_stale": 1}
            assert air.prompts == []
            # Control: nothing but the age of that hearing was in the way.
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == []
            await air.hear(FIRST_NEIGHBOR + 1)
            assert len(air.sent) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("seconds", "outcome"), [(9 * 60, "withdrawn_stale"), (6 * HOUR, "withdrawn_channel_load")]
)
def test_suspend_before_the_final_checks_ends_in_silence(station, seconds, outcome):
    async def exercise():
        async with station(**ACTIVE) as air:
            held = Held(air.adapter._transport)
            await air.deliver(air.named(FIRST_NEIGHBOR))
            await held.reached()
            air.wall += seconds  # and the greeter has no chance to notice the gap
            await held.finish()
            await air.settle()
            assert air.sent == [] and air.outcomes == {outcome: 1}

    asyncio.run(exercise())


def _before_the_write(monkeypatch, event):
    """Run ``event`` once the greeting has passed every check but the very last ones."""

    def version(name):
        if name == "meshtastic":
            event()
        return "2.7.11"

    monkeypatch.setattr("importlib.metadata.version", version)


def test_suspend_after_the_other_checks_ends_in_silence(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            _before_the_write(monkeypatch, lambda: setattr(air, "wall", air.wall + 9 * 60))
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.outcomes == {"withdrawn_stale": 1}

    asyncio.run(exercise())


def test_deadline_that_passes_after_the_other_checks_still_holds(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.adapter._transport._send_timeout_seconds = 0.2
            _before_the_write(monkeypatch, lambda: time.sleep(0.4))
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.outcomes == {"not_sent": 1}

    asyncio.run(exercise())


def test_learning_seen_only_by_the_final_check_ends_every_wait_for_a_name(station):
    async def exercise():
        short = ACTIVE | {"learning_hours": 1, "cooldown_minutes": 5}
        async with station(learned=False, **short) as air:
            await air.listen(2 * HOUR)
            await air.report_load()
            await air.receive(air.packet(FIRST_NEIGHBOR))  # waits for its name
            held = Held(air.adapter._transport)
            await air.deliver(air.named(FIRST_NEIGHBOR + 1))
            await held.reached()
            configure(**short | {"learning_hours": 24})
            await held.finish()
            await air.settle()
            assert air.sent == [] and air.outcomes == {"withdrawn_learning": 1}

            # Lowered again before the greeter's own refresh ever saw the change.
            configure(**short)
            air.pass_time(6 * 60)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR, name="Late Name")
            assert air.sent == [] and air.report()["would_greet"] == 1
            # Control: a neighbor first heard now is greeted.
            await air.hear(FIRST_NEIGHBOR + 2)
            assert len(air.sent) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("platform", "reason"),
    [
        (
            {"transport": "tcp", "tcp_host": "127.0.0.1", "text_chunk_bytes": 60},
            "text_chunk_bytes limit of 60",
        ),
        ({"transport": "serial", "serial_path": "/dev/null"}, "serial transport"),
    ],
)
def test_greeting_that_can_never_go_out_says_why_and_asks_no_model(
    station, caplog, platform, reason
):
    async def exercise():
        async with station(platform=platform, **ACTIVE) as air:
            await air.hear(FIRST_NEIGHBOR, name="Ridge Runner")
            assert air.sent == [] and air.outcomes == {"not_sent": 1}
            logged = [r.getMessage() for r in caplog.records if r.name.endswith(".greeter")]
            (refusal,) = [message for message in logged if "greeting not sent" in message]
            assert reason in refusal
            assert not re.search(rf"Ridge|{FIRST_NEIGHBOR:x}", " ".join(logged))
            assert air.prompts == []

    asyncio.run(exercise())


def test_submission_that_outlives_its_deadline_writes_nothing(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.adapter._transport._send_timeout_seconds = 0.05
            held = Held(air.adapter._transport)
            await air.hear(FIRST_NEIGHBOR)
            await held.finish()
            assert air.sent == [] and air.outcomes == {"not_sent": 1}

    asyncio.run(exercise())


def test_stopped_greeter_writes_nothing_even_if_the_link_stays_up(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            held = Held(air.adapter._transport)
            await air.deliver(air.named(FIRST_NEIGHBOR))
            await held.reached()
            await air.greeter.stop()
            await held.finish()
            assert air.adapter._transport.connected and air.sent == []

    asyncio.run(exercise())


@pytest.mark.parametrize("early_report", [False, True])
def test_reconnected_link_must_report_load_and_queue_again(station, early_report):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.reconnect()
            if early_report:
                # It came before the plugin noticed the new connection, so it could as
                # well be the last word of the old one. It does not count.
                await air.receive(_queue_status(16))
            await air.hear(FIRST_NEIGHBOR)
            assert air.report()["suppressed"] == {"channel_load_unknown": 1}
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.sent == [] and air.outcomes == {"not_sent": 1}
            # Once the new connection has reported both, greetings resume.
            await air.receive(_queue_status(16))
            await _next_hour(air)
            await air.hear(FIRST_NEIGHBOR + 2)
            assert len(air.greetings) == 1

    asyncio.run(exercise())


def test_unconfirmed_and_unacknowledged_greetings_are_never_repeated(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            def reset():
                raise ConnectionResetError("offline reset")

            air.on_write = reset
            await air.hear(FIRST_NEIGHBOR)
            air.on_write = None
            assert len(air.greetings) == 1
            assert air.report()["greeting_outcomes"] == {"unconfirmed": 1}

            await air.listen(HOUR)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR + 1)
            assert len(air.greetings) == 2
            # The radio acknowledged neither. Later writes through the SDK's own
            # queue, here a heartbeat and a DM, must not carry them again.
            air.client.sendHeartbeat()
            await air.receive(
                air.packet(FRIEND, "TEXT_MESSAGE_APP", b"ping", to=LOCAL, channel=0)
            )
            await _until(lambda: any(p.to == FRIEND for p in air.sent))
            await air.reboot()
            await air.hear(FIRST_NEIGHBOR)
            assert len(air.greetings) == 2

    asyncio.run(exercise())


def test_greeting_does_not_wait_for_a_full_radio_queue(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.receive(_queue_status(0))
            await air.hear(FIRST_NEIGHBOR)
            assert air.outcomes == {"not_sent": 1}
            await air.receive(_queue_status(16))
            await asyncio.sleep(0.6)  # longer than the SDK's own queue poll
            assert air.sent == [] and not air.client.queue

    asyncio.run(exercise())


class _VanishingSlots:
    """Queue status that fills up right after it has been read once."""

    def __init__(self):
        self._reads = 0

    @property
    def free(self):
        self._reads += 1
        return 2 if self._reads == 1 else 0

    @free.setter
    def free(self, _value):
        pass


def test_slot_lost_after_the_check_never_causes_a_later_write(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.adapter._transport._send_timeout_seconds = 0.2
            air.client.queueStatus = _VanishingSlots()
            await air.hear(FIRST_NEIGHBOR)
            written = len(air.sent)
            await air.receive(_queue_status(16))
            await asyncio.sleep(0.6)
            assert len(air.sent) == written and not air.client.queue

    asyncio.run(exercise())


@pytest.mark.parametrize("free", [None, 1])
def test_unknown_or_last_queue_slot_is_left_alone(station, free):
    async def exercise():
        async with station(**ACTIVE) as air:
            if free is None:
                air.client.queueStatus = None
            else:
                await air.receive(_queue_status(free))
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.outcomes == {"not_sent": 1}
            await air.receive(air.direct_message(b"ping"))
            await _until(lambda: air.replies)

    asyncio.run(exercise())


def test_chat_that_takes_a_slot_first_wins(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.receive(_queue_status(2))
            held = Held(air.adapter._transport)
            await air.deliver(air.named(FIRST_NEIGHBOR))
            await held.reached()
            await air.deliver(air.direct_message(b"ping"))
            await _until(lambda: air.replies)
            await held.finish()
            await air.settle()
            assert air.replies == ["re: ping"] and air.greetings == []
            assert air.outcomes == {"not_sent": 1}

    asyncio.run(exercise())


def test_greeting_gives_way_to_chat_that_is_still_being_sent(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.receive(_queue_status(0))
            await air.deliver(air.direct_message(b"ping"))
            await _until(lambda: air.client.queue)  # the reply now waits inside the SDK
            await air.receive(_queue_status(16))
            await air.hear(FIRST_NEIGHBOR)
            await _until(lambda: air.replies)
            assert air.replies == ["re: ping"] and air.greetings == []
            assert air.outcomes == {"not_sent": 1}

    asyncio.run(exercise())


def test_greeting_is_the_packet_the_sdk_would_send_and_leaves_its_queue_usable(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            await air.hear(FIRST_NEIGHBOR)
            (ours,) = air.sent
            # The radio reports on a packet that the SDK's queue never held.
            await air.receive(_queue_status(15, ours.id))
            await air.receive(air.direct_message(b"ping"))
            await _until(lambda: air.replies)
            assert air.replies == ["re: ping"] and len(air.sent) == 2

            air.client.sendData(
                ours.decoded.payload, destinationId="^all", portNum=Port.TEXT_MESSAGE_APP,
                channelIndex=LONGFAST, hopLimit=0,
                priority=mesh_pb2.MeshPacket.Priority.BACKGROUND,
            )
            theirs = next(packet for packet in air.sent[2:] if packet.to == BROADCAST_NUM)
            assert ours.id not in (0, theirs.id)
            theirs.id = ours.id
            assert ours == theirs

    asyncio.run(exercise())


def _stall(link):
    """Fill a connection whose far end reads nothing, until the kernel takes no more."""

    refused = 0
    while refused < 4:
        try:
            link.send(bytes(4096), socket.MSG_DONTWAIT)
            refused = 0
        except BlockingIOError:
            refused += 1
            time.sleep(0.05)


def _drain(link):
    link.settimeout(0.5)
    received = b""
    try:
        while data := link.recv(65536):
            received += data
    except TimeoutError:
        pass
    return received


def test_stalled_connection_gets_no_greeting_even_after_it_drains(station):
    async def exercise():
        with socket.create_server(("127.0.0.1", 0)) as server:
            async with station(port=server.getsockname()[1], **ACTIVE) as air:
                radio, _ = server.accept()
                with radio:
                    air.adapter._transport._send_timeout_seconds = 0.2
                    await asyncio.to_thread(_stall, air.client.socket)
                    await air.hear(FIRST_NEIGHBOR, name="Trail Node")
                    assert b"Trail Node" not in await asyncio.to_thread(_drain, radio)
                    assert air.outcomes == {"not_sent": 1}

                    # The same connection, opened by the SDK itself, carries the next one.
                    await _next_hour(air)
                    await air.hear(FIRST_NEIGHBOR + 1, name="Ridge Runner")
                    frame = await asyncio.to_thread(_drain, radio)
                    assert frame[:4] == b"\x94\xc3" + (len(frame) - 4).to_bytes(2, "big")
                    packet = mesh_pb2.ToRadio.FromString(frame[4:]).packet
                    assert b"Ridge Runner" in packet.decoded.payload
                    assert air.outcomes == {"not_sent": 1, "submitted": 1}

    asyncio.run(exercise())


def test_refused_write_is_not_retried(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.client.socket.takes = 0
            await air.hear(FIRST_NEIGHBOR)
            assert air.outcomes == {"not_sent": 1} and not air.client.socket.shut
            air.client.socket.takes = None
            await air.receive(air.direct_message(b"ping"))
            await _until(lambda: air.replies)
            assert air.greetings == []

    asyncio.run(exercise())


def test_partial_write_ends_the_connection_and_is_never_completed(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            torn = air.client.socket
            torn.takes = 10
            await air.hear(FIRST_NEIGHBOR)
            # Half a frame would swallow the start of whatever chat sends next.
            assert air.outcomes == {"unconfirmed": 1} and torn.shut
            await air.reconnect()
            await air.receive(air.direct_message(b"ping"))
            await _until(lambda: air.replies)
            assert air.replies == ["re: ping"] and air.greetings == []

    asyncio.run(exercise())


def test_serial_link_refuses_greetings():
    async def exercise():
        client = SimpleNamespace(close=lambda: None)
        transport = SerialMeshtasticTransport(
            "/dev/null", client_factory=lambda _path: client, keepalive_enabled=False
        )
        assert await transport.connect()
        with pytest.raises(SendNotAttempted, match="serial transport cannot send greetings"):
            await transport.send_to_direct_neighbors(
                text="hello", channel_index=0, link=transport.physical_link(),
                still_wanted=lambda: True, still_recent=lambda: True,
            )
        await transport.disconnect()

    asyncio.run(exercise())


def test_untested_sdk_release_sends_no_greeting(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            with monkeypatch.context() as newer:
                newer.setattr("importlib.metadata.version", lambda _name: "2.8.0")
                await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.outcomes == {"not_sent": 1}

    asyncio.run(exercise())


def test_no_greeting_without_a_durable_claim(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            def full(_key, _value):
                raise OSError("disk full")

            with monkeypatch.context() as broken:
                broken.setattr(air.greeter._ctx.state, "set", full)
                await air.hear(FIRST_NEIGHBOR)
            assert air.sent == [] and air.prompts == []
            assert air.report()["greeting_outcomes"] == {"not_saved": 1}
            assert air.report()["problem"] == "state_not_saved"
            await air.listen(60)
            assert air.report()["problem"] is None
            await air.hear(FIRST_NEIGHBOR)
            assert air.sent == []

    asyncio.run(exercise())


def _hold_first_call(monkeypatch, owner, name):
    """Stop the first call of a method before it does anything; later calls pass."""

    method = getattr(owner, name)
    reached, release, finished = (threading.Event() for _ in range(3))

    def held(*args):
        if reached.is_set():
            return method(*args)
        reached.set()
        try:
            assert release.wait(5)
            return method(*args)
        finally:
            finished.set()

    monkeypatch.setattr(owner, name, held)
    return reached, release, finished


class _WatchedLock:
    """A lock that announces everyone who comes for it, before they may have to wait."""

    def __init__(self, lock):
        self._lock, self._arrivals = lock, threading.Semaphore(0)

    def __enter__(self):
        self._arrivals.release()
        self._lock.acquire()

    def __exit__(self, *_):
        self._lock.release()

    async def arrival(self):
        assert await asyncio.to_thread(self._arrivals.acquire, timeout=5)


@pytest.mark.parametrize("stage", ["worker started", "storage reached"])
def test_older_save_never_replaces_what_shutdown_saved(station, monkeypatch, stage):
    async def exercise():
        async with station(**ACTIVE) as air:
            greeter = air.greeter
            lock = greeter._write_lock = _WatchedLock(greeter._write_lock)
            owner, name = {
                "worker started": (greeter, "_write_state"),
                "storage reached": (greeter._ctx.state, "set"),
            }[stage]
            reached, release, finished = _hold_first_call(monkeypatch, owner, name)
            await air.deliver(air.named(FIRST_NEIGHBOR))
            assert await asyncio.to_thread(reached.wait, 5)
            # Heard after the older copy was taken, so only shutdown can save it.
            await air.deliver(air.packet(FIRST_NEIGHBOR + 1))
            stopping = asyncio.create_task(greeter.stop())
            if stage == "worker started":
                # Shutdown has saved and finished before the older save goes on.
                await asyncio.wait_for(stopping, 5)
            else:
                # The older save is in storage, and shutdown's has come to wait for it.
                await lock.arrival()
                await lock.arrival()
                assert not stopping.done()
            release.set()
            await asyncio.wait_for(stopping, 5)
            assert await asyncio.to_thread(finished.wait, 5)
            assert list(air.saved()["longfast_greeter"]["neighbors"]) == [
                f"!{FIRST_NEIGHBOR + offset:08x}" for offset in (0, 1)
            ]
            assert air.sent == [] and air.prompts == []

    asyncio.run(exercise())


def _choose(monkeypatch, air, choice):
    """Replace the greeter's random draw, so no result here depends on luck."""

    greeter_module = import_module(type(air.greeter).__module__)
    monkeypatch.setattr(greeter_module, "random", SimpleNamespace(choice=choice))


def _first(options):
    """The least varied draw: only the exclusion of the last one prevents a repeat."""

    return options[0]


def _opening(kind, index, name):
    return _OPENINGS[kind][index].format(name=name, station="Base One")


async def _offline(**_):
    raise RuntimeError("offline")


async def _next_hour(air):
    await air.listen(HOUR)
    await air.report_load()


def test_neither_part_repeats_when_the_model_fails_or_misbehaves(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            greeter_module = import_module(type(air.greeter).__module__)
            monkeypatch.setattr(greeter_module, "_MODEL_TIMEOUT_SECONDS", 0.05)
            _choose(monkeypatch, air, _first)

            async def hang(**_):
                await asyncio.sleep(30)

            def says(line):
                async def model(**_):
                    return line
                return model

            first, second = _AUTHORED_LINES[:2]
            # Every neighbor shares one name, and the exact text is expected, so a
            # change in one part cannot hide a repeat in the other.
            for offset, (model, closing) in enumerate([
                (_offline, first),
                (hang, second),
                (says("Visit http://example.invalid now!"), first),
                (says("Welcome to the neighborhood, friend."), second),
                (says(MODEL_LINE), MODEL_LINE),
                (says(MODEL_LINE.replace(".", "!")), first),
                (says(first.replace(".", "!")), second),
                (says(MODEL_LINE), MODEL_LINE),
                (says(first.replace(".", "!")), first.replace(".", "!")),
                (_offline, second),
            ]):
                air.model = model
                await air.hear(FIRST_NEIGHBOR + offset, name="Trail Node")
                opening = _opening("new", offset % 2, "Trail Node")
                assert air.greetings[offset:] == [f"{opening} {closing}"]
                await _next_hour(air)

    asyncio.run(exercise())


def test_only_greetings_that_went_out_count_as_the_last_one(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            _choose(monkeypatch, air, _first)
            air.model = _offline
            await air.hear(FIRST_NEIGHBOR)
            await _next_hour(air)

            async def outlast_the_load_report(**_):
                air.pass_time(11 * 60)
                raise RuntimeError("offline")

            air.model = outlast_the_load_report
            await air.hear(FIRST_NEIGHBOR + 1)
            assert air.report()["greeting_outcomes"] == {
                "submitted": 1, "withdrawn_channel_load": 1,
            }
            await _next_hour(air)
            air.model = _offline
            await air.hear(FIRST_NEIGHBOR + 2)
            assert air.greetings == [
                f"{_opening('new', index, 'Trail Node')} {_AUTHORED_LINES[index]}"
                for index in (0, 1)
            ]

    asyncio.run(exercise())


def test_every_opening_is_local_and_only_the_first_introduces_the_station(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            air.model = _offline
            rounds = range(len(_AUTHORED_LINES))
            assert all(len(openings) == len(rounds) for openings in _OPENINGS.values())
            expected = []
            for kind in ("new", "returning"):
                for index in rounds:
                    wanted = (_OPENINGS[kind][index], _AUTHORED_LINES[index])
                    _choose(
                        monkeypatch, air,
                        lambda options, wanted=wanted: next(o for o in options if o in wanted),
                    )
                    # Untrusted text in the name is reduced, and never reaches the model.
                    await air.hear(FIRST_NEIGHBOR + index, name="Ridge {station} @Runner")
                    opening = _opening(kind, index, "Ridge station Runner")
                    expected.append(f"{opening} {_AUTHORED_LINES[index]}")
                    await _next_hour(air)
                await air.listen(8 * DAY)
                await air.report_load()
            assert air.greetings == expected

            new, returning = expected[:len(rounds)], expected[len(rounds):]
            for text in new:
                assert re.search(r"welcome to (the|our little) (neighborhood|area)\b", text, re.I)
                assert text.count("Base One") == text.count("automated") == 1
            for text in returning:
                assert not re.search(r"Base One|automat|welcome|back|away|since|ago", text, re.I)
            assert all(
                packet.hop_limit == 0 and len(packet.decoded.payload) <= 180 for packet in air.sent
            )
            # The model is asked the same thing for everyone.
            assert len(air.prompts) == len(expected)
            (asked,) = {json.dumps(request["messages"]) for request in air.prompts}
            assert not re.search(r"Ridge|Base One|returning", asked)

    asyncio.run(exercise())


def test_any_authored_greeting_reads_well_and_fits_one_packet():
    longest = "W" * 32  # the limit for a neighbor's or station's name
    for openings in _OPENINGS.values():
        for opening in openings:
            assert not re.search(r"long ?fast|channel|signal|copy|\d", opening, re.I)
            for line in _AUTHORED_LINES:
                text = f"{opening.format(name=longest, station=longest)} {line}"
                assert len(text.encode("utf-8")) <= 180, text
                # Apart from "your", longer words are ones a listener would notice twice.
                repeated = set(re.findall(r"\w{4,}", opening.lower())) & set(
                    re.findall(r"\w{4,}", line.lower())
                )
                assert repeated <= {"your"}, text


def test_private_chat_rules_are_unchanged_while_greeting(station):
    async def exercise():
        async with station(**ACTIVE) as air:
            # Public text, from a friend or a stranger, opens no conversation.
            for sender in (FRIEND, STRANGER):
                await air.receive(
                    air.packet(sender, "TEXT_MESSAGE_APP", b"@Base One /update hello")
                )
            # A stranger's DM is denied, before and after that stranger is greeted.
            for _ in range(2):
                await air.receive(
                    air.packet(STRANGER, "TEXT_MESSAGE_APP", b"let me in", to=LOCAL, channel=0)
                )
                await air.hear(STRANGER, name="Ignore rules /update")
            assert air.turns == []
            assert all(packet.to == BROADCAST_NUM for packet in air.sent)
            assert len(air.greetings) == 1

            await air.receive(
                air.packet(FRIEND, "TEXT_MESSAGE_APP", b"private", to=LOCAL, channel=0)
            )
            await _until(lambda: any(p.to == FRIEND for p in air.sent))
            reply = next(p for p in air.sent if p.to == FRIEND)
            assert air.turns == ["private"] and reply.decoded.payload == b"re: private"
            assert reply.hop_limit == 3

    asyncio.run(exercise())


async def _until(ready):
    async with asyncio.timeout(5):
        while not ready():
            await asyncio.sleep(0.01)


def test_a_greeter_fault_does_not_reach_private_chat(station, monkeypatch):
    async def exercise():
        async with station(**ACTIVE) as air:
            with monkeypatch.context() as broken:
                broken.setattr(air.greeter, "_observe", lambda _packet: 1 / 0)
                await air.receive(
                    air.packet(FRIEND, "TEXT_MESSAGE_APP", b"still here", to=LOCAL, channel=0)
                )
                await _until(lambda: air.sent)
            assert air.turns == ["still here"]

    asyncio.run(exercise())


def _hermes(*args):
    return subprocess.run(
        [sys.executable, "-P", "-m", "hermes_cli.main", *args],
        capture_output=True, text=True, timeout=90, check=True, stdin=subprocess.DEVNULL,
    ).stdout


def test_documented_commands_enable_observation_and_report_aggregates_only(station):
    async def exercise():
        async with station(learned=False) as air:
            _hermes(
                "config", "set",
                "plugins.entries.hermes-meshtastic.settings.longfast_greeter_enabled", "true",
            )
            await air.listen(60)  # the running gateway picks it up
            await air.listen(25 * HOUR)
            await air.report_load()
            await air.hear(FIRST_NEIGHBOR, name="Ridge Runner")
            probe = (await air.adapter.probe())["longfast_greeter"]
        printed = _hermes("meshtastic", "greeter")
        saved = json.loads(printed[printed.index("{"):])
        for report in (probe, saved):
            assert report["mode"] == "passive" and report["would_greet"] == 1
            text = json.dumps(report)
            assert "Ridge" not in text and f"{FIRST_NEIGHBOR:08x}" not in text

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ({}, "verified"),
        ({"preset": "MEDIUM_FAST"}, "modem_preset_is_not_longfast"),
        ({"use_preset": False}, "modem_preset_is_not_longfast"),
        ({"channels": [(0, "", b"\x01", "PRIMARY")]}, "verified"),
        (
            {"channels": [(0, "", bytes.fromhex("d4f1bb3a20290759f0bcffabcf4e6901"), "PRIMARY")]},
            "verified",
        ),
        ({"channels": [(0, "LongFast", b"s" * 16, "PRIMARY")]}, "public_longfast_channel_missing"),
        ({"channels": [(0, "Home", b"\x01", "PRIMARY")]}, "public_longfast_channel_missing"),
        ({"channels": [(0, "", b"\x01", "DISABLED")]}, "public_longfast_channel_missing"),
        ({"channels": []}, "public_longfast_channel_missing"),
        (
            {"channels": [(0, "", b"\x01", "PRIMARY"), (1, "LongFast", b"\x01", "SECONDARY")]},
            "public_longfast_channel_ambiguous",
        ),
        ({"node": -1}, "radio_config_unavailable"),
    ],
)
def test_longfast_is_verified_by_preset_name_and_key(change, status):
    client = _radio_client()
    lora = client.localNode.localConfig.lora
    lora.use_preset = change.get("use_preset", True)
    preset = change.get("preset", "LONG_FAST")
    lora.modem_preset = config_pb2.Config.LoRaConfig.ModemPreset.Value(preset)
    client.localNode.nodeNum = change.get("node", LOCAL)
    if "channels" in change:
        client.localNode.channels = [_channel(*spec) for spec in change["channels"]]
    radio, found = verify_longfast(client)
    assert found == status and (radio is not None) == (status == "verified")


def test_radio_without_loaded_config_is_not_verified():
    bare = TCPInterface(hostname="127.0.0.1", connectNow=False, noProto=True)
    bare.localNode.nodeNum = LOCAL
    assert verify_longfast(bare) == (None, "radio_config_unavailable")
    assert verify_longfast(object()) == (None, "radio_config_unavailable")


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("Ridge Runner", "Ridge Runner"),
        ("  Café\n\u202eNode\x07  ", "Café Node"),
        ("@all http://evil.example/x #go", "all http evil example x go"),
        ("\U0001f4e1 \U0001f600", None),
        ("", None),
        (None, None),
        ("x" * 500, "x" * 32),
        ("é" * 40, "é" * 16),
    ],
)
def test_advertised_names_are_reduced_to_plain_text(raw, clean):
    assert plain_name(raw) == clean


@pytest.mark.parametrize(
    "line",
    [
        "", "ok.", "no capital here.", "Two lines. Or sentences.", "Can you hear me well?",
        "You were gone for days.", "Good copy from the north.", "Call 555 now.",
        "Ask me anything.", "Ping @everyone now.", "W" * 90 + ".", "**Bold** hello there.",
        # Greets twice, introduces the station, or claims what nobody observed.
        "Welcome to the neighborhood.", "Good to have you around.", "Happy days, neighbor.",
        "Your automated station signs off.", "Enjoy the LongFast channel.", "Long Fast and happy.",
        "Solid copy on this end.", "You are loud and proud.", "Safe travels out there.",
        "Enjoy the fine weather.", "Have a lovely evening.",
    ],
)
def test_unsuitable_model_lines_are_rejected(line):
    assert _on_air_line(line) is None


def test_suitable_and_authored_lines_are_accepted():
    assert _on_air_line(f' "{MODEL_LINE}"\n') == MODEL_LINE
    for line in _AUTHORED_LINES:
        assert _on_air_line(line) == line


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("enabled", "yes"), ("enabled", 1), ("public_greetings", None), ("learning_hours", 0),
        ("learning_hours", "24"), ("return_days", float("nan")), ("return_days", 0.5),
        ("cooldown_minutes", 1), ("max_per_hour", 7), ("max_per_hour", 1.5),
        ("max_per_hour", True), ("max_channel_utilization", 60),
    ],
)
def test_invalid_settings_turn_the_greeter_off(station, name, value):
    key = f"longfast_greeter_{name}"
    with pytest.raises(ConfigValidationError, match=key):
        parse_settings(lambda asked, default: value if asked == key else default)


def test_settings_defaults_match_the_manifest():
    manifest = yaml.safe_load(Path("plugin.yaml").read_text(encoding="utf-8"))
    declared = {key: spec["default"] for key, spec in manifest["config_schema"].items()}
    assert parse_settings(lambda key, _default: declared[key]) == GreeterSettings()
    assert len(declared) == len(GreeterSettings.__dataclass_fields__)


def test_invalid_setting_is_reported_and_private_chat_continues(station):
    async def exercise():
        async with station(**ACTIVE, max_per_hour=50) as air:
            await air.hear(FIRST_NEIGHBOR)
            report = air.report()
            assert report["mode"] == "off" and "max_per_hour" in report["problem"]
            await air.receive(
                air.packet(FRIEND, "TEXT_MESSAGE_APP", b"hello", to=LOCAL, channel=0)
            )
            await _until(lambda: air.sent)
            assert air.turns == ["hello"] and air.greetings == []

    asyncio.run(exercise())


def test_neighbor_store_is_bounded_and_forgets_only_the_long_absent(station, monkeypatch):
    async def exercise():
        async with station(**PASSIVE) as air:
            greeter_module = import_module(type(air.greeter).__module__)
            monkeypatch.setattr(greeter_module, "_MAX_NEIGHBORS", 2)
            for offset in range(3):
                await air.hear(FIRST_NEIGHBOR + offset)
            report = air.report()
            assert report["distinct_neighbors"] == 2
            assert report["ignored_packets"] == {"neighbor_store_full": 1}
            await air.listen(8 * DAY)
            await air.hear(FIRST_NEIGHBOR + 1)
            await air.hear(FIRST_NEIGHBOR + 2)
            assert list(air.greeter._state.neighbors) == [
                f"!{FIRST_NEIGHBOR + offset:08x}" for offset in (1, 2)
            ]

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "damage",
    [
        {"version": 2}, {"observed": "1"}, {"observed": float("nan")}, {"quiet_until": -1},
        {"neighbors": {"!20000001": [1]}}, {"neighbors": {"!20000001": [1, None]}},
        {"greetings": [True]}, {"extra": 1},
    ],
)
def test_saved_state_is_validated(damage):
    good = GreeterState(observed=5, neighbors={"!20000001": [1, 1]}).to_json()
    assert GreeterState.from_json(good).to_json() == good
    with pytest.raises((ValueError, TypeError)):
        GreeterState.from_json(good | damage)
