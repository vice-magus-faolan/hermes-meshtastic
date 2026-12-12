"""Exercise serialized radio packets in an isolated native Hermes test process."""

import asyncio
import shutil
from importlib import import_module
from pathlib import Path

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


def test_decoded_packets_route_only_to_authorized_sessions(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    pytest.importorskip("gateway", reason="requires native Hermes; no fallback adapter")
    from gateway.config import PlatformConfig
    from gateway.platform_registry import platform_registry
    from gateway.platforms.base import BasePlatformAdapter
    from hermes_cli.plugins import discover_plugins

    plugin = Path("plugins/platforms/meshtastic")
    shutil.copytree(Path(__file__).resolve().parents[1] / plugin, tmp_path / plugin)
    (tmp_path / "config.yaml").write_text(
        "plugins:\n  enabled: [meshtastic-platform, platforms/meshtastic]\n", encoding="utf-8"
    )
    discover_plugins()

    async def exercise(groups_enabled):
        cfg = PlatformConfig(enabled=True, extra={
            "transport": "tcp",
            "tcp_host": "127.0.0.1",
            "dm_policy": "allowlist",
            "dm_allowlist": [_PEER_ID],
            "group_policy": "allowlist" if groups_enabled else "disabled",
            "allowed_channels": [0, 2],
            "group_sender_allowlist": [_PEER_ID],
            "require_mention": False,
        })
        registered = platform_registry.create_adapter("meshtastic", cfg)
        assert isinstance(registered, BasePlatformAdapter)
        adapter_module = import_module(type(registered).__module__)
        transport_module = import_module(".transport", adapter_module.__package__)
        client, foreign = _offline_client(), _offline_client()
        transport = transport_module.TcpMeshtasticTransport(
            "127.0.0.1", client_factory=lambda *_: client, keepalive_enabled=False
        )
        adapter = adapter_module.MeshtasticAdapter(cfg, transport=transport)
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
                        packet_id, to or None, channel or None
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
