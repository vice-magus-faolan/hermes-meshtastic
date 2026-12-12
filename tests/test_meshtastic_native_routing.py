"""Exercise serialized radio packets in an isolated native Hermes test process."""

import asyncio
import shutil
from importlib import import_module
from pathlib import Path
from threading import Event

import pytest
from meshtastic import BROADCAST_NUM
from meshtastic.protobuf import mesh_pb2, portnums_pb2
from meshtastic.tcp_interface import TCPInterface
from pubsub import pub

_LOCAL = 0x12345670
_PEER = 0x12345671
_OTHER = 0x12345672
_PEER_ID = f"!{_PEER:08x}"
_DM = (f"node/{_PEER_ID}", "dm", None, _PEER_ID, 0)


def _offline_client() -> TCPInterface:
    client = TCPInterface(hostname="127.0.0.1", connectNow=False, noProto=True)
    client.localNode.nodeNum = _LOCAL
    client.myInfo = mesh_pb2.MyNodeInfo(my_node_num=_LOCAL)
    client.nodes = {}
    client.nodesByNum = {}
    client.isConnected.set()
    return client


def _receive(
    client: TCPInterface, packet_id: int, sender: int, destination: int, channel: int, text: str
) -> None:
    frame = mesh_pb2.FromRadio()
    packet = frame.packet
    setattr(packet, "from", sender)
    packet.to = destination
    packet.channel = channel
    packet.id = packet_id
    packet.decoded.portnum = portnums_pb2.TEXT_MESSAGE_APP
    packet.decoded.payload = text.encode("utf-8")
    client._handleFromRadio(frame.SerializeToString())


@pytest.fixture(scope="module")
def native_adapter(tmp_path_factory):
    home = tmp_path_factory.mktemp("native-hermes")
    with pytest.MonkeyPatch.context() as env:
        env.setenv("HERMES_HOME", str(home))
        pytest.importorskip("gateway", reason="requires native Hermes; no fallback adapter")
        from gateway.config import PlatformConfig
        from gateway.platform_registry import platform_registry
        from gateway.platforms.base import BasePlatformAdapter
        from hermes_cli.plugins import discover_plugins

        plugin = Path("plugins/platforms/meshtastic")
        shutil.copytree(Path(__file__).resolve().parents[1] / plugin, home / plugin)
        (home / "config.yaml").write_text(
            "plugins:\n  enabled: [meshtastic-platform, platforms/meshtastic]\n", encoding="utf-8"
        )
        discover_plugins()

        def make_adapter(client_factory, *, keepalive=False, **extra):
            settings = {
                "transport": "tcp",
                "tcp_host": "127.0.0.1",
                "dm_policy": "allowlist",
                "dm_allowlist": [_PEER_ID],
                "group_policy": "disabled",
            }
            cfg = PlatformConfig(enabled=True, extra=settings | extra)
            registered = platform_registry.create_adapter("meshtastic", cfg)
            assert isinstance(registered, BasePlatformAdapter)
            adapter_module = import_module(type(registered).__module__)
            transport_module = import_module(".transport", adapter_module.__package__)
            transport = transport_module.TcpMeshtasticTransport(
                "127.0.0.1", client_factory=client_factory, keepalive_enabled=keepalive
            )
            return adapter_module.MeshtasticAdapter(cfg, transport=transport), transport

        yield make_adapter


def test_decoded_packets_route_only_to_authorized_sessions(native_adapter, monkeypatch):
    async def exercise(groups_enabled):
        client, foreign = _offline_client(), _offline_client()
        adapter, _ = native_adapter(
            lambda *_: client,
            group_policy="allowlist" if groups_enabled else "disabled",
            allowed_channels=[0, 2],
            group_sender_allowlist=[_PEER_ID],
            require_mention=False,
        )

        loop = asyncio.get_running_loop()
        publications = asyncio.Queue()
        replies = asyncio.Queue()
        arrivals = []
        routes = []
        native_handle = adapter.handle_message
        publish = pub.sendMessage

        async def observe_ingress(event):
            arrivals.append(event.message_id)
            await native_handle(event)

        async def reply(event):
            source = event.source
            assert source.user_id == _PEER_ID
            routes.append((event.text, source.chat_id, source.chat_type, source.thread_id))
            return f"reply to {event.text}"

        def record_send(text, *, destinationId, channelIndex):
            loop.call_soon_threadsafe(replies.put_nowait, (text, destinationId, channelIndex))
            return {"id": 1}

        def observe_publication(topicName, **kwargs):
            publish(topicName, **kwargs)
            # Acknowledge only after the real bus has invoked its listeners.
            packet = kwargs.get("packet")
            if topicName.startswith("meshtastic.receive") and isinstance(packet, dict):
                observation = (packet["id"], packet.get("to"), packet.get("channel"))
                loop.call_soon_threadsafe(publications.put_nowait, observation)

        adapter.set_message_handler(reply)
        with monkeypatch.context() as observe:
            observe.setattr(adapter, "handle_message", observe_ingress)
            observe.setattr(client, "sendText", record_send)
            observe.setattr(pub, "sendMessage", observe_publication)
            try:
                assert await adapter.connect()
                group_thread = f"sender/{_PEER_ID}"
                primary = ("channel/0", "group", group_thread, "^all", 0) if groups_enabled else None
                other = ("channel/2", "group", group_thread, "^all", 2) if groups_enabled else None
                cases = [
                    (client, _PEER, _LOCAL, 0, "private", _DM),
                    (client, _PEER, BROADCAST_NUM, 0, "primary", primary),
                    (client, _PEER, BROADCAST_NUM, 2, "secondary", other),
                    (client, _PEER, _OTHER, 0, "wrong destination", None),
                    (client, _PEER, 0, 0, "missing destination", None),
                    (client, _OTHER, _LOCAL, 0, "unlisted DM sender", None),
                    (foreign, _PEER, _LOCAL, 0, "other interface", None),
                ]
                if groups_enabled:
                    cases += [
                        (client, _PEER, BROADCAST_NUM, 1, "unlisted channel", None),
                        (client, _OTHER, BROADCAST_NUM, 2, "unlisted group sender", None),
                    ]
                expected_arrivals = []
                expected_routes = []
                for packet_id, (radio, sender, to, channel, text, target) in enumerate(cases, 1):
                    _receive(radio, packet_id, sender, to, channel, text)
                    assert await asyncio.wait_for(publications.get(), 3) == (
                        packet_id, to, channel or None
                    )
                    if target is not None:
                        chat_id, chat_type, thread_id, destination, reply_channel = target
                        assert await asyncio.wait_for(replies.get(), 3) == (
                            f"reply to {text}", destination, reply_channel
                        )
                        expected_arrivals.append(str(packet_id))
                        expected_routes.append((text, chat_id, chat_type, thread_id))
                    assert arrivals == expected_arrivals
                    assert routes == expected_routes
                    assert replies.empty()
            finally:
                await adapter.disconnect()
                foreign.close()

    asyncio.run(exercise(groups_enabled=False))
    asyncio.run(exercise(groups_enabled=True))


@pytest.mark.parametrize("fault", ["partial-reset", "first-timeout", "not-attempted", "none"])
def test_native_final_reply_retry_respects_delivery_boundary(native_adapter, monkeypatch, fault):
    head, tail = "A" * 200, "B" * 22
    expected = [(head, _PEER_ID, 0), (tail, _PEER_ID, 0)]
    attempted, accepted = [], []
    release, settled = Event(), Event()

    async def exercise():
        client = _offline_client()
        adapter, transport = native_adapter(
            lambda *_: client, text_chunk_bytes=200, chunk_delay_seconds=0.01
        )
        if fault == "first-timeout":
            transport._send_timeout_seconds = 0.05

        def send(text, *, destinationId, channelIndex):
            attempt = (text, destinationId, channelIndex)
            attempted.append(attempt)
            if fault == "partial-reset" and len(attempted) == 2:
                raise ConnectionResetError("offline reset")
            if fault == "first-timeout" and len(attempted) == 1:
                if not release.wait(3):
                    raise RuntimeError("test did not release send worker")
                accepted.append(attempt)
                settled.set()
            else:
                accepted.append(attempt)
            return {"id": len(attempted)}

        monkeypatch.setattr(client, "sendText", send)
        assert await adapter.connect()
        if fault == "not-attempted":
            # Fail before the SDK send call. The next native attempt can acquire
            # the same still-live link without risking duplicate delivery.
            ensure_connected = transport.ensure_connected
            checks = []

            async def acquire_link():
                checks.append(None)
                return len(checks) > 1 and await ensure_connected()

            monkeypatch.setattr(transport, "ensure_connected", acquire_link)
        try:
            result = await adapter._send_with_retry(
                f"node/{_PEER_ID}", head + tail, max_retries=1, base_delay=0.01
            )
            if fault == "first-timeout":
                assert not settled.is_set()
                release.set()
                assert await asyncio.to_thread(settled.wait, 2)
                assert attempted == accepted == expected[:1]
            elif fault == "partial-reset":
                assert attempted == expected
                assert accepted == expected[:1]
            else:
                assert attempted == accepted == expected
            if fault in {"partial-reset", "first-timeout"}:
                assert result.success is False and result.retryable is False
                assert result.raw_response["sent_chunks"] == int(fault == "partial-reset")
                assert result.raw_response["outcome"] == "indeterminate"
            else:
                assert result.success is True
                assert result.raw_response["chunk_count"] == 2
        finally:
            release.set()
            await adapter.disconnect()

    asyncio.run(exercise())


def test_cached_tcp_link_loss_recovers_one_native_reply(native_adapter, monkeypatch):
    async def exercise():
        old, replacement = _offline_client(), _offline_client()
        old.nodes["cached"] = {"num": _PEER}
        opens, arrivals = [], []
        rebound = asyncio.Event()
        loop = asyncio.get_running_loop()
        replies = asyncio.Queue()

        def open_client(*_):
            opens.append(None)
            if len(opens) == 1:
                return old
            if len(opens) == 2:
                raise ConnectionRefusedError("offline first reconnect failure")
            if len(opens) == 3:
                loop.call_soon_threadsafe(rebound.set)
                return replacement
            raise AssertionError("more than the expected bounded reconnect attempts")

        def send(text, *, destinationId, channelIndex):
            loop.call_soon_threadsafe(replies.put_nowait, (text, destinationId, channelIndex))
            return {"id": 1}

        async def reply(event):
            arrivals.append(event.message_id)
            assert event.source.chat_id == f"node/{_PEER_ID}"
            return "recovered"

        adapter, transport = native_adapter(open_client, keepalive=True)
        transport._keepalive_interval_seconds = 0.1
        monkeypatch.setattr(replacement, "sendText", send)
        adapter.set_message_handler(reply)

        assert await adapter.connect()
        stale_callback = transport._pubsub_callback
        try:
            healthy = await adapter.probe()
            assert healthy["transport_probe"]["node_count"] == 1
            old._disconnected()
            assert not old.isConnected.is_set() and old.nodes
            unhealthy = await adapter.probe()
            assert unhealthy["transport_probe"]["ok"] is False
            assert unhealthy["transport_connected"] is False
            assert unhealthy["running"] is False

            await asyncio.wait_for(rebound.wait(), 4)
            async with asyncio.timeout(2):
                while not transport.connected:
                    await asyncio.sleep(0.01)
            recovered = await adapter.probe()
            assert recovered["running"] and recovered["transport_probe"]["ok"]
            assert recovered["reconnect_attempts"] == 2
            stale_packet = {"id": 41, "from": _PEER, "to": _LOCAL, "text": "stale"}
            stale_callback(stale_packet, old)
            _receive(old, 42, _PEER, _LOCAL, 0, "old client")
            _receive(replacement, 43, _PEER, _LOCAL, 0, "fresh private DM")
            assert await asyncio.wait_for(replies.get(), 3) == ("recovered", _PEER_ID, 0)
            assert arrivals == ["43"]
        finally:
            await adapter.disconnect()

        _receive(replacement, 44, _PEER, _LOCAL, 0, "after shutdown")
        await asyncio.sleep(0.25)  # two watchdog ticks would be enough to reconnect
        assert arrivals == ["43"] and replies.empty()
        assert len(opens) == 3 and not transport.connected
        assert not any(t.get_name() == "meshtastic-tcp-keepalive" for t in asyncio.all_tasks())

    asyncio.run(exercise())
