"""Use the installed platform with real Hermes gateway config and dispatch."""

import asyncio
import os
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from gateway.config import Platform, load_gateway_config
from gateway.platforms.base import SendResult
from gateway.run import GatewayRunner
from hermes_cli.config import load_config
from hermes_cli.tools_config import _get_platform_tools
from model_tools import get_tool_definitions

PEER = "!89abcdef"
OTHER = "!12345678"
PLATFORM = "meshtastic"


@pytest.fixture(params=["yaml", "env"])
def configured_gateway(request, monkeypatch, registered_platform):
    config_path = Path(os.environ["HERMES_HOME"]) / "config.yaml"
    original = config_path.read_bytes()
    config = """\
plugins:
  enabled: [hermes-meshtastic]
platform_toolsets:
  meshtastic: []
"""
    for name in tuple(os.environ):
        if name.startswith("MESHTASTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("MESHTASTIC_DM_ALLOWLIST", PEER)
    if request.param == "yaml":
        config += """\nplatforms:
  meshtastic:
    enabled: true
    extra:
      transport: tcp
      tcp_host: 127.0.0.1
      dm_policy: allowlist
      dm_allowlist: ["0x89ABCDEF"]
      group_policy: disabled
"""
    else:
        monkeypatch.setenv("MESHTASTIC_TRANSPORT", "tcp")
        monkeypatch.setenv("MESHTASTIC_TCP_HOST", "127.0.0.1")
        monkeypatch.setenv("MESHTASTIC_GROUP_POLICY", "disabled")

    try:
        config_path.write_text(config, encoding="utf-8")
        gateway_config = load_gateway_config()
        platform = Platform(PLATFORM)
        configured = gateway_config.platforms[platform]
        assert configured.enabled and configured.extra["tcp_host"] == "127.0.0.1"
        # The gateway starts only connected (configured) platforms.
        assert platform in gateway_config.get_connected_platforms()
        adapter = registered_platform.create_adapter(PLATFORM, configured)
        assert adapter is not None
        assert adapter._cfg.dm_allowlist == (PEER,)
        assert adapter._cfg.group_policy == "disabled"
        yield gateway_config, platform, adapter
    finally:
        config_path.write_bytes(original)


def test_private_chat_admission_and_no_admin_dispatch(configured_gateway, monkeypatch):
    config, platform, adapter = configured_gateway

    async def exercise():
        runner = GatewayRunner(config=config)
        runner.adapters[platform] = adapter
        turn = AsyncMock(return_value={"final_response": "offline reply", "messages": []})
        external_action = Mock(side_effect=AssertionError("host subprocess must not run"))
        monkeypatch.setattr(runner, "_run_agent", turn)
        monkeypatch.setattr(subprocess, "Popen", external_action)
        monkeypatch.setattr(asyncio, "create_subprocess_exec", external_action)
        monkeypatch.setattr(asyncio, "create_subprocess_shell", external_action)
        # Inert sink at both outbound entry points (direct sends and the stock
        # final-reply hook): records every reply and notice, reaches no radio.
        sent = AsyncMock(return_value=SendResult(success=True, message_id="inert"))
        monkeypatch.setattr(adapter, "send", sent)
        monkeypatch.setattr(adapter, "_send_with_retry", sent)

        def event(sender, text):
            return adapter.build_inbound_event({"sender_node_id": sender, "text": text})

        stranger = event(OTHER, "not admitted")
        await runner._handle_message(stranger)
        turn.assert_not_awaited()
        await runner._handle_message(event(PEER, "/update"))
        turn.assert_not_awaited()
        external_action.assert_not_called()
        sent.assert_not_awaited()

        # Ordinary conversation and a mention of a command are both chat.
        for text in ("hello", "Please explain what the text /update means."):
            admitted = event(PEER, text)
            assert admitted.source.chat_id == f"node/{PEER}"
            assert admitted.source.chat_type == "dm" and admitted.source.user_id == PEER
            turn.reset_mock()
            assert await runner._handle_message(admitted) == "offline reply"
            turn.assert_awaited_once()
        external_action.assert_not_called()
        # Replies and stock notices (v1.0.8 announces a missing home channel)
        # go only to the admitted peer; nothing ever reaches the stranger.
        targets = {
            call.kwargs["chat_id"] if "chat_id" in call.kwargs else call.args[0]
            for call in sent.await_args_list
        }
        assert targets <= {f"node/{PEER}"}

    asyncio.run(exercise())


def test_chat_only_platform_exposes_no_model_tools(configured_gateway):
    _, _, adapter = configured_gateway
    selected = _get_platform_tools(load_config(), PLATFORM)
    assert not get_tool_definitions(enabled_toolsets=selected, skip_tool_search_assembly=True)
    dm = asyncio.run(adapter.get_chat_info("meshtastic:node/89ABCDEF"))
    group = asyncio.run(adapter.get_chat_info("meshtastic:channel/02"))
    assert (dm["id"], group["id"]) == (f"node/{PEER}", "channel/2")
