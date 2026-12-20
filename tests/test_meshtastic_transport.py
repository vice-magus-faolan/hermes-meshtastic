from __future__ import annotations

import asyncio
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event
from types import ModuleType, SimpleNamespace
from typing import cast

import requests
import requests.adapters
import pytest

from meshtastic.protobuf import mesh_pb2, portnums_pb2

from mesh_gateway import adapter
from mesh_gateway.transport import (
    HttpMeshtasticTransport,
    MeshtasticTransport,
    SendOutcomeIndeterminate,
    SerialMeshtasticTransport,
    TcpMeshtasticTransport,
    make_transport,
)
from tests.meshtastic_harness import (
    StubAdapterTransport,
    StubSendTransport,
    cfg,
    valid_serial_extra,
    valid_tcp_extra,
)


class DummyTransport(MeshtasticTransport):
    def __init__(self, *, open_failures: int = 0, probe_failures: int = 0) -> None:
        super().__init__(
            transport_name="dummy",
            address="dummy://transport",
            keepalive_enabled=True,
            keepalive_interval_seconds=0.02,
        )
        self._open_failures_remaining = open_failures
        self._probe_failures_remaining = probe_failures
        self.open_count = 0
        self.close_count = 0

    def _open_client(self) -> object:
        self.open_count += 1
        if self._open_failures_remaining > 0:
            self._open_failures_remaining -= 1
            raise RuntimeError("open boom")
        return object()

    def _close_client(self, client: object) -> None:
        del client
        self.close_count += 1

    def _probe_client(self, client: object) -> dict[str, object]:
        del client
        if self._probe_failures_remaining > 0:
            self._probe_failures_remaining -= 1
            raise RuntimeError("probe boom")
        return {"healthy": True}

    def _send_text_client(
        self,
        client: object,
        text: str,
        destination_id: str | None,
        channel_index: int | None,
    ) -> dict[str, object]:
        del client, text, destination_id, channel_index
        return {"id": "dummy"}


class _FakeResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        self.content = b""
        self.text = ""

    def json(self) -> object:
        raise ValueError("response has no JSON body")


class _FakeSession:
    def __init__(self, status_codes: list[int]) -> None:
        self._status_codes = list(status_codes)
        self.closed = False

    def get(self, url: str, timeout: float) -> _FakeResponse:
        del url, timeout
        if not self._status_codes:
            raise AssertionError("fake session exhausted status codes")
        return _FakeResponse(self._status_codes.pop(0))

    def close(self) -> None:
        self.closed = True


class _FakeHttpSession:
    def __init__(self) -> None:
        self.closed = False
        self.put_calls: list[dict[str, object]] = []

    def get(self, url: str, timeout: float) -> _FakeResponse:
        del url, timeout
        return _FakeResponse(200)

    def put(
        self,
        url: str,
        *,
        data: bytes,
        headers: dict[str, str],
        timeout: float,
        allow_redirects: bool = True,
    ) -> _FakeResponse:
        self.put_calls.append(
            {
                "url": url,
                "data": data,
                "headers": headers,
                "timeout": timeout,
                "allow_redirects": allow_redirects,
            }
        )
        return _FakeResponse(204)

    def close(self) -> None:
        self.closed = True


class _SessionFactory:
    def __init__(self, session_status_codes: list[list[int]]) -> None:
        self._session_status_codes = [list(codes) for codes in session_status_codes]
        self.created_sessions: list[_FakeSession] = []

    def __call__(self) -> requests.Session:
        if not self._session_status_codes:
            raise AssertionError("no fake sessions remaining")
        session = _FakeSession(self._session_status_codes.pop(0))
        self.created_sessions.append(session)
        return cast(requests.Session, session)


class _FakePubSub:
    def __init__(self) -> None:
        self.subscriptions: list[tuple[object, str]] = []

    def subscribe(self, callback: object, topic: str) -> None:
        self.subscriptions.append((callback, topic))

    def unsubscribe(self, callback: object, topic: str) -> None:
        self.subscriptions.remove((callback, topic))


class _BrokenPubSub(_FakePubSub):
    def subscribe(self, callback: object, topic: str) -> None:
        del callback, topic
        raise RuntimeError("subscribe boom")


class _FakeSerialClient:
    def __init__(self) -> None:
        self.closed = False
        self.localNode = SimpleNamespace(nodeNum=1234)

    def close(self) -> None:
        self.closed = True

    def sendText(self, text: str, **kwargs: object) -> dict[str, object]:
        return {"text": text, **kwargs}


class _FakeTcpClient(_FakeSerialClient):
    def __init__(self) -> None:
        super().__init__()
        self.isConnected = Event()
        self.isConnected.set()
        self.nodes = {"!43b64008": {"num": 1136017416}}


def _sdk_broadcast(text: str) -> dict[str, object]:
    return {
        "from": 0x89ABCDEF,
        "to": 0xFFFFFFFF,
        "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": text},
    }


def test_transport_connect_disconnect_success() -> None:
    async def _scenario() -> None:
        transport = DummyTransport()
        assert await transport.connect() is True
        assert transport.connected is True

        status_after_connect = transport.status()
        assert status_after_connect.connected is True
        assert status_after_connect.last_connect_at is not None

        await transport.disconnect()
        status_after_disconnect = transport.status()
        assert status_after_disconnect.connected is False
        assert status_after_disconnect.last_disconnect_at is not None

    asyncio.run(_scenario())


def test_transport_reconnect_retries_until_success() -> None:
    async def _scenario() -> None:
        transport = DummyTransport(open_failures=1)

        assert await transport.connect() is False
        status = transport.status()
        assert status.connected is False
        assert status.last_error is not None

        assert await transport.reconnect() is True
        status = transport.status()
        assert status.connected is True
        assert transport.open_count >= 2

        await transport.disconnect()

    asyncio.run(_scenario())


def test_concurrent_reconnects_share_one_lifecycle() -> None:
    async def _scenario() -> None:
        transport = DummyTransport()
        assert await transport.connect() is True
        assert await asyncio.gather(transport.reconnect(), transport.reconnect()) == [True, True]
        assert transport.connected is True
        assert transport.open_count == 2
        await transport.disconnect()

    asyncio.run(_scenario())


def test_explicit_reconnect_replaces_an_existing_connection() -> None:
    async def _scenario() -> None:
        transport = DummyTransport()
        assert await transport.connect() is True

        assert await transport.reconnect() is True
        assert transport.open_count == 2
        assert transport.close_count == 1

        await transport.disconnect()

    asyncio.run(_scenario())


def test_keepalive_task_is_recreated_after_an_unexpected_crash() -> None:
    async def _scenario() -> None:
        transport = DummyTransport()
        transport._keepalive_interval_seconds = 0.01
        crashed = True

        async def probe_once() -> dict[str, object]:
            nonlocal crashed
            if crashed:
                crashed = False
                raise RuntimeError("keepalive crash")
            return {"ok": True}

        transport.probe = probe_once  # type: ignore[method-assign]
        assert await transport.connect() is True
        original_task = transport._keepalive_task
        assert original_task is not None

        await asyncio.sleep(0.06)

        replacement_task = transport._keepalive_task
        assert replacement_task is not None
        assert replacement_task is not original_task
        assert not replacement_task.done()

        await transport.disconnect()

    asyncio.run(_scenario())


def test_keepalive_failures_trigger_reconnect_without_leaking_loop() -> None:
    async def _scenario() -> None:
        transport = DummyTransport(probe_failures=2)

        assert await transport.connect() is True
        await asyncio.sleep(0.12)

        keepalive_name = "meshtastic-dummy-keepalive"
        keepalive_tasks = [
            task
            for task in asyncio.all_tasks()
            if task.get_name() == keepalive_name and not task.done()
        ]

        status = transport.status()
        assert status.connected is True
        assert status.reconnect_attempts >= 1
        assert len(keepalive_tasks) == 1

        await transport.disconnect()
        await asyncio.sleep(0)

        keepalive_tasks = [
            task
            for task in asyncio.all_tasks()
            if task.get_name() == keepalive_name and not task.done()
        ]
        assert keepalive_tasks == []

    asyncio.run(_scenario())


def test_serial_transport_subscribes_inbound_pubsub_packets() -> None:
    async def _scenario() -> None:
        fake_pubsub = _FakePubSub()
        fake_client = _FakeSerialClient()
        transport = SerialMeshtasticTransport(
            "/dev/ttyUSB0",
            client_factory=lambda _: fake_client,
            pubsub_bus=fake_pubsub,
            keepalive_enabled=False,
        )

        received: list[dict[str, object]] = []
        delivered = asyncio.Event()

        async def fake_inbound_handler(payload: dict[str, object]) -> bool:
            received.append(payload)
            delivered.set()
            return True

        transport.set_inbound_handler(fake_inbound_handler)

        assert await transport.connect() is True
        assert len(fake_pubsub.subscriptions) == 1
        callback, topic = fake_pubsub.subscriptions[0]
        assert topic == "meshtastic.receive"
        assert callable(callback)

        packet = _sdk_broadcast("bridge me")
        callback(packet, fake_client)
        await asyncio.wait_for(delivered.wait(), timeout=1.0)

        assert received == [dict(packet, is_group=True, channel_index=0)]

        await transport.disconnect()
        assert fake_pubsub.subscriptions == []
        assert fake_client.closed is True

    asyncio.run(_scenario())


def test_serial_transport_ignores_packets_from_other_interface() -> None:
    async def _scenario() -> None:
        fake_pubsub = _FakePubSub()
        fake_client = _FakeSerialClient()
        other_client = _FakeSerialClient()
        transport = SerialMeshtasticTransport(
            "/dev/ttyUSB0",
            client_factory=lambda _: fake_client,
            pubsub_bus=fake_pubsub,
            keepalive_enabled=False,
        )

        received: list[dict[str, object]] = []

        async def fake_inbound_handler(payload: dict[str, object]) -> bool:
            received.append(payload)
            return True

        transport.set_inbound_handler(fake_inbound_handler)

        assert await transport.connect() is True
        callback, _topic = fake_pubsub.subscriptions[0]
        assert callable(callback)

        callback(_sdk_broadcast("ignore me"), other_client)
        await asyncio.sleep(0.05)
        assert received == []

        packet = _sdk_broadcast("accept me")
        callback(packet, fake_client)
        await asyncio.sleep(0.05)
        assert received == [dict(packet, is_group=True, channel_index=0)]

        await transport.disconnect()

    asyncio.run(_scenario())


def test_serial_transport_connect_failure_closes_client_when_subscription_fails() -> None:
    async def _scenario() -> None:
        fake_client = _FakeSerialClient()
        transport = SerialMeshtasticTransport(
            "/dev/ttyUSB0",
            client_factory=lambda _: fake_client,
            pubsub_bus=_BrokenPubSub(),
            keepalive_enabled=False,
        )

        transport.set_inbound_handler(lambda payload: True)

        assert await transport.connect() is False
        assert transport.connected is False
        assert fake_client.closed is True
        assert transport.status().last_error == "connect failed: subscribe boom"

    asyncio.run(_scenario())


def test_tcp_transport_subscribes_inbound_pubsub_packets_and_reports_probe_details() -> None:
    async def _scenario() -> None:
        fake_pubsub = _FakePubSub()
        fake_client = _FakeTcpClient()
        transport = TcpMeshtasticTransport(
            "192.0.2.10",
            port=4403,
            client_factory=lambda host, port: fake_client,
            pubsub_bus=fake_pubsub,
            keepalive_enabled=False,
        )

        received: list[dict[str, object]] = []
        delivered = asyncio.Event()

        async def fake_inbound_handler(payload: dict[str, object]) -> bool:
            received.append(payload)
            delivered.set()
            return True

        transport.set_inbound_handler(fake_inbound_handler)

        assert await transport.connect() is True
        assert len(fake_pubsub.subscriptions) == 1
        callback, topic = fake_pubsub.subscriptions[0]
        assert topic == "meshtastic.receive"
        assert callable(callback)

        packet = _sdk_broadcast("bridge over tcp")
        callback(packet, fake_client)
        await asyncio.wait_for(delivered.wait(), timeout=1.0)

        assert received == [dict(packet, is_group=True, channel_index=0)]

        probe = await transport.probe()
        assert probe["ok"] is True
        assert probe["mode"] == "tcp"
        assert probe["local_node"] == 1234
        assert probe["node_count"] == 1

        await transport.disconnect()
        assert fake_pubsub.subscriptions == []
        assert fake_client.closed is True

    asyncio.run(_scenario())


def test_tcp_send_text_always_preserves_destination_and_channel() -> None:
    class StrictTcpClient(_FakeTcpClient):
        def __init__(self) -> None:
            super().__init__()
            self.send_calls: list[dict[str, object]] = []

        def sendText(
            self,
            text: str,
            *,
            destinationId: str,
            channelIndex: int,
        ) -> dict[str, object]:
            call = {
                "text": text,
                "destinationId": destinationId,
                "channelIndex": channelIndex,
            }
            self.send_calls.append(call)
            return call

    async def _scenario() -> None:
        client = StrictTcpClient()
        transport = TcpMeshtasticTransport(
            "192.0.2.10",
            client_factory=lambda host, port: client,
            keepalive_enabled=False,
        )
        assert await transport.connect() is True

        await transport.send_text(text="broadcast", destination_id=None, channel_index=None)
        await transport.send_text(
            text="private",
            destination_id="!89abcdef",
            channel_index=3,
        )

        assert client.send_calls == [
            {"text": "broadcast", "destinationId": "^all", "channelIndex": 0},
            {"text": "private", "destinationId": "!89abcdef", "channelIndex": 3},
        ]
        await transport.disconnect()

    asyncio.run(_scenario())


def test_send_timeout_reports_an_indeterminate_outcome_without_retry() -> None:
    class SlowSendTransport(DummyTransport):
        def _send_text_client(
            self,
            client: object,
            text: str,
            destination_id: str | None,
            channel_index: int | None,
        ) -> dict[str, object]:
            del client, text, destination_id, channel_index
            time.sleep(0.05)
            return {"id": "late"}

    async def _scenario() -> None:
        transport = SlowSendTransport()
        transport._send_timeout_seconds = 0.001
        assert await transport.connect() is True

        with pytest.raises(SendOutcomeIndeterminate, match="indeterminate"):
            await transport.send_text(text="hello")

        await transport.disconnect()

    asyncio.run(_scenario())


def test_adapter_tcp_runtime_uses_official_library_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _scenario() -> None:
        fake_pubsub = _FakePubSub()
        meshtastic_pkg = ModuleType("meshtastic")
        meshtastic_pkg.__path__ = []  # type: ignore[attr-defined]
        tcp_module = ModuleType("meshtastic.tcp_interface")
        pubsub_module = ModuleType("pubsub")

        class FakeOfficialTcpInterface:
            created: list["FakeOfficialTcpInterface"] = []

            def __init__(self, *, hostname: str, portNumber: int) -> None:
                self.hostname = hostname
                self.portNumber = portNumber
                self.localNode = SimpleNamespace(nodeNum=1234)
                self.isConnected = Event()
                self.isConnected.set()
                self.nodes = {"!43b64008": {"num": 1136017416}}
                self.closed = False
                self.send_calls: list[dict[str, object]] = []
                type(self).created.append(self)

            def close(self) -> None:
                self.closed = True

            def sendText(
                self,
                text: str,
                *,
                destinationId: str,
                channelIndex: int,
            ) -> dict[str, object]:
                call = {
                    "text": text,
                    "destinationId": destinationId,
                    "channelIndex": channelIndex,
                }
                self.send_calls.append(call)
                return {"id": f"pkt-{len(self.send_calls)}", **call}

        setattr(tcp_module, "TCPInterface", FakeOfficialTcpInterface)
        setattr(pubsub_module, "pub", fake_pubsub)
        monkeypatch.setitem(sys.modules, "meshtastic", meshtastic_pkg)
        monkeypatch.setitem(sys.modules, "meshtastic.tcp_interface", tcp_module)
        monkeypatch.setitem(sys.modules, "pubsub", pubsub_module)

        meshtastic = adapter.MeshtasticAdapter(cfg(valid_tcp_extra(tcp_port=None)))

        assert await meshtastic.connect() is True
        assert len(FakeOfficialTcpInterface.created) == 1
        client = FakeOfficialTcpInterface.created[0]
        assert client.hostname == "192.0.2.10"
        assert client.portNumber == 4403
        assert len(fake_pubsub.subscriptions) == 1

        probe = await meshtastic.probe()
        assert probe["transport_connected"] is True
        assert probe["transport"] == "tcp"
        assert probe["transport_address"] == "192.0.2.10:4403"
        assert probe["transport_probe"]["mode"] == "tcp"
        assert probe["transport_probe"]["node_count"] == 1

        result = await meshtastic.send("node/89abcdef", "hello over tcp")
        assert result.success is True
        assert result.message_id == "pkt-1"
        assert result.raw_response is not None
        assert result.raw_response["chunk_count"] == 1
        assert client.send_calls == [
            {
                "text": "hello over tcp",
                "destinationId": "!89abcdef",
                "channelIndex": 0,
            }
        ]

        await meshtastic.disconnect()
        assert fake_pubsub.subscriptions == []
        assert client.closed is True

    asyncio.run(_scenario())


def test_make_transport_builds_tcp_transport() -> None:
    transport = make_transport(
        transport=valid_tcp_extra()["transport"],
        serial_path=None,
        http_base_url=None,
        tcp_host=valid_tcp_extra()["tcp_host"],
        tcp_port=valid_tcp_extra()["tcp_port"],
    )
    assert isinstance(transport, TcpMeshtasticTransport)
    assert transport.address == "192.0.2.10:4403"


def test_http_probe_5xx_is_unhealthy() -> None:
    async def _scenario() -> None:
        session = cast(requests.Session, _FakeSession([200, 500]))
        transport = HttpMeshtasticTransport(
            "http://mesh.local",
            session_factory=lambda: session,
            keepalive_enabled=False,
        )

        assert await transport.connect() is True

        probe = await transport.probe()
        assert probe["ok"] is False
        assert "HTTP 500" in str(probe.get("error"))

        status = transport.status()
        assert status.last_probe_at is not None
        assert status.last_probe_result is not None
        assert status.last_probe_result.get("ok") is False

        await transport.disconnect()

    asyncio.run(_scenario())


def test_http_send_uses_official_toradio_protobuf_put_contract() -> None:
    async def _scenario() -> None:
        session = _FakeHttpSession()
        transport = HttpMeshtasticTransport(
            "http://mesh.local/mesh/",
            session_factory=lambda: cast(requests.Session, session),
            keepalive_enabled=False,
        )

        assert await transport.connect() is True
        receipt = await transport.send_text(
            text="hello over http",
            destination_id="!89abcdef",
            channel_index=2,
        )

        assert receipt.raw_response["status_code"] == 204
        assert len(session.put_calls) == 1
        call = session.put_calls[0]
        assert call["url"] == "http://mesh.local/mesh/api/v1/toradio"
        assert call["headers"] == {"Content-Type": "application/x-protobuf"}
        assert call["timeout"] == transport._send_timeout_seconds
        assert call["allow_redirects"] is False

        to_radio = mesh_pb2.ToRadio()
        to_radio.ParseFromString(cast(bytes, call["data"]))
        assert to_radio.HasField("packet")
        assert to_radio.packet.to == int("89abcdef", 16)
        assert to_radio.packet.channel == 2
        assert to_radio.packet.decoded.portnum == portnums_pb2.TEXT_MESSAGE_APP
        assert to_radio.packet.decoded.payload == b"hello over http"

        await transport.disconnect()

    asyncio.run(_scenario())


class _ToRadioServer(ThreadingHTTPServer):
    """Inert loopback node: healthy GET; every PUT body is read, then redirected."""

    def __init__(self) -> None:
        self.bodies: list[bytes] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 - http.server hook
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_PUT(self) -> None:  # noqa: N802 - http.server hook
                server.bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(307)
                self.send_header("Location", f"{_REDIRECT_HOP}/api/v1/toradio")
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        super().__init__(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server_address[1]}/"


_REDIRECT_HOP = "http://redirect-hop.invalid"


class _ConnectTimeoutHop(requests.adapters.HTTPAdapter):
    """A hop whose TCP connect never completes; records every request routed to it."""

    def __init__(self) -> None:
        super().__init__()
        self.requests: list[str] = []

    def send(self, request: requests.PreparedRequest, **kwargs: object) -> requests.Response:
        del kwargs
        self.requests.append(f"{request.method} {request.url}")
        raise requests.exceptions.ConnectTimeout("inert hop: connect timed out", request=request)


@pytest.mark.parametrize("hop", ["first", "redirect"])
def test_http_connect_timeout_is_unsent_only_before_any_submission(hop: str) -> None:
    """A PUT already read by the node must never be reported as not attempted."""

    server = _ToRadioServer()
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    timeout_hop = _ConnectTimeoutHop()

    async def _scenario() -> SimpleNamespace:
        session = requests.Session()
        transport = HttpMeshtasticTransport(
            server.url, session_factory=lambda: session, keepalive_enabled=False
        )
        meshtastic = adapter.MeshtasticAdapter(
            cfg(_base_http_extra(server.url)), transport=transport
        )
        assert await meshtastic.connect() is True
        session.mount(server.url if hop == "first" else _REDIRECT_HOP, timeout_hop)
        try:
            return SimpleNamespace(result=await meshtastic.send("node/!89abcdef", "hello"))
        finally:
            await meshtastic.disconnect()

    try:
        outcome = asyncio.run(_scenario())
    finally:
        server.shutdown()
        server.server_close()
        worker.join(5)

    result = outcome.result
    assert result.success is False
    if hop == "first":
        # Positive control: the connection never opened, so nothing was submitted.
        assert server.bodies == [] and len(timeout_hop.requests) == 1
        assert result.retryable is True and result.raw_response["outcome"] == "failed"
        return
    # The node read the whole packet. Its fate is unknown, and no hop follows.
    assert len(server.bodies) == 1 and timeout_hop.requests == []
    assert result.retryable is False
    assert result.raw_response["outcome"] == "indeterminate"
    assert result.raw_response["sent_chunks"] == 0


def _base_http_extra(url: str) -> dict[str, object]:
    return {
        "transport": "http",
        "http_base_url": url,
        "dm_policy": "allowlist",
        "dm_allowlist": ["!89ABCDEF"],
        "group_policy": "disabled",
    }


def test_http_keepalive_5xx_triggers_reconnect() -> None:
    async def _scenario() -> None:
        session_factory = _SessionFactory(
            [
                [200, 500, 500],
                [200, 200, 200, 200, 200, 200],
            ]
        )
        transport = HttpMeshtasticTransport(
            "http://mesh.local",
            session_factory=session_factory,
            keepalive_enabled=True,
        )
        transport._keepalive_interval_seconds = 0.02

        assert await transport.connect() is True
        await asyncio.sleep(0.14)

        status = transport.status()
        assert status.connected is True
        assert status.reconnect_attempts >= 1
        assert len(session_factory.created_sessions) >= 2

        await transport.disconnect()

    asyncio.run(_scenario())


def test_adapter_connect_accepts_gateway_reconnect_keyword() -> None:
    transport = StubAdapterTransport(connect_ok=True)
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    assert asyncio.run(meshtastic.connect(is_reconnect=True)) is True


def test_adapter_send_timeout_is_not_retryable() -> None:
    class TimeoutTransport(StubSendTransport):
        async def send_text(
            self,
            *,
            text: str,
            destination_id: str | None,
            channel_index: int | None,
        ):
            del text, destination_id, channel_index
            raise SendOutcomeIndeterminate("send outcome is indeterminate")

    meshtastic = adapter.MeshtasticAdapter(
        cfg(valid_serial_extra()), transport=TimeoutTransport()
    )

    result = asyncio.run(meshtastic.send("channel/0", "hello"))

    assert result.success is False
    assert result.retryable is False
    assert result.raw_response is not None
    assert result.raw_response["outcome"] == "indeterminate"

def test_adapter_successful_connect_does_not_set_fatal_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = StubAdapterTransport(connect_ok=True)
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    def mark_fatal(code: str, message: str, *, retryable: bool) -> None:
        del code, message, retryable
        meshtastic._running = False

    monkeypatch.setattr(meshtastic, "_set_fatal_error", mark_fatal)

    assert asyncio.run(meshtastic.connect()) is True
    assert meshtastic._running is True


def test_adapter_connect_disconnect_uses_transport() -> None:
    transport = StubAdapterTransport(connect_ok=True)
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    assert asyncio.run(meshtastic.connect()) is True
    probe = asyncio.run(meshtastic.probe())
    assert isinstance(probe["running"], bool)
    assert probe["transport"] == "stub"
    assert probe["transport_address"] == "stub://addr"
    assert probe["transport_connected"] is True

    asyncio.run(meshtastic.disconnect())
    probe = asyncio.run(meshtastic.probe())
    assert probe["running"] is False
    assert probe["transport_connected"] is False


def test_adapter_connect_failure_sets_probe_error() -> None:
    transport = StubAdapterTransport(connect_ok=False)
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    assert asyncio.run(meshtastic.connect()) is False
    probe = asyncio.run(meshtastic.probe())
    assert probe["last_error"] == "forced failure"


def test_adapter_send_chunks_and_paces(monkeypatch: pytest.MonkeyPatch) -> None:
    extra = valid_serial_extra()
    extra["text_chunk_bytes"] = 10
    extra["chunk_delay_seconds"] = 0.25

    transport = StubSendTransport()
    meshtastic = adapter.MeshtasticAdapter(cfg(extra), transport=transport)

    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(adapter.asyncio, "sleep", fake_sleep)

    result = asyncio.run(meshtastic.send("channel/0", "alpha beta gamma delta"))

    assert result.success is True
    assert result.raw_response is not None
    assert result.raw_response["chunk_count"] == len(transport.calls)
    assert len(transport.calls) > 1
    assert len(sleeps) == len(transport.calls) - 1
    assert sleeps == [0.25] * (len(transport.calls) - 1)
    assert meshtastic._last_outbound_activity is not None

    for call in transport.calls:
        assert len(call["text"].encode("utf-8")) <= 10
        assert call["channel_index"] == 0
        assert call["destination_id"] is None


def test_adapter_send_rejects_non_text_payload_kwargs() -> None:
    transport = StubSendTransport()
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    result = asyncio.run(
        meshtastic.send(
            "node/89abcdef",
            "hello",
            attachments=[{"url": "https://example.invalid/image.png"}],
        )
    )

    assert result.success is False
    assert "plain-text" in str(result.error)
    assert transport.calls == []


def test_adapter_send_partial_failure_is_non_retryable() -> None:
    extra = valid_serial_extra()
    extra["text_chunk_bytes"] = 10
    transport = StubSendTransport(fail_on_call=2)
    meshtastic = adapter.MeshtasticAdapter(cfg(extra), transport=transport)

    result = asyncio.run(meshtastic.send("channel/0", "alpha beta gamma delta"))

    assert result.success is False
    assert result.retryable is False
    assert "chunk 2/" in str(result.error)
    assert result.raw_response is not None
    assert result.raw_response["sent_chunks"] == 1
    assert result.raw_response["total_chunks"] >= 2


def test_adapter_send_normalizes_meshtastic_prefixed_node_target() -> None:
    transport = StubSendTransport()
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()), transport=transport)

    result = asyncio.run(meshtastic.send("meshtastic:node/89ABCDEF", "hello"))

    assert result.success is True
    assert len(transport.calls) == 1
    assert transport.calls[0]["destination_id"] == "!89abcdef"
    assert transport.calls[0]["channel_index"] is None


def test_adapter_send_chunks_utf8_without_splitting_characters() -> None:
    extra = valid_serial_extra(text_chunk_bytes=6, chunk_delay_seconds=0.01)
    transport = StubSendTransport()
    meshtastic = adapter.MeshtasticAdapter(cfg(extra), transport=transport)

    result = asyncio.run(meshtastic.send("channel/0", "ééééé"))

    assert result.success is True
    assert len(transport.calls) == 2
    assert transport.calls[0]["text"] == "ééé"
    assert transport.calls[1]["text"] == "éé"
