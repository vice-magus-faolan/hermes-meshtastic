from __future__ import annotations

import asyncio

import pytest

from mesh_gateway import adapter
from mesh_gateway.config_schema import (
    ConfigValidationError,
    normalize_node_id,
    normalize_outbound_target,
    parse_extra,
    validate_config,
)
from tests.meshtastic_harness import cfg, valid_serial_extra, valid_tcp_extra


def _valid_http_extra(**overrides: object) -> dict[str, object]:
    extra: dict[str, object] = {
        "transport": "http",
        "http_base_url": "http://192.0.2.11:4403",
        "dm_policy": "allowlist",
        "group_policy": "allowlist",
        "dm_allowlist": ["!89abcdef"],
        "allowed_channels": [0],
    }
    extra.update(overrides)
    return extra


def test_normalize_node_id_accepts_canonical_and_variants() -> None:
    assert normalize_node_id("!89ABCDEF") == "!89abcdef"
    assert normalize_node_id("89abcdef") == "!89abcdef"
    assert normalize_node_id("0x89abcdef") == "!89abcdef"


def test_normalize_node_id_rejects_invalid() -> None:
    with pytest.raises(ConfigValidationError):
        normalize_node_id("!1234")


def test_normalize_target_node_with_prefix() -> None:
    target = normalize_outbound_target("meshtastic:node/89abcdef")
    assert target.kind == "node"
    assert target.value == "!89abcdef"
    assert target.canonical == "node/!89abcdef"


def test_normalize_target_channel() -> None:
    target = normalize_outbound_target("channel/7")
    assert target.kind == "channel"
    assert target.value == "7"


def test_normalize_target_rejects_ambiguous_format() -> None:
    with pytest.raises(ConfigValidationError):
        normalize_outbound_target("!89abcdef")


def test_parse_serial_config_ok() -> None:
    parsed = parse_extra(valid_serial_extra())
    assert parsed.transport == "serial"
    assert parsed.serial_path == "/dev/ttyUSB0"
    assert parsed.dm_allowlist == ("!89abcdef",)


def test_parse_http_config_ok() -> None:
    parsed = parse_extra(
        {
            "transport": "http",
            "http_base_url": "http://192.0.2.11:4403",
            "dm_policy": "allowlist",
            "group_policy": "allowlist",
            "dm_allowlist": ["!89abcdef"],
            "allowed_channels": [0],
        }
    )
    assert parsed.transport == "http"
    assert parsed.http_base_url == "http://192.0.2.11:4403"


def test_parse_tcp_config_ok() -> None:
    parsed = parse_extra(valid_tcp_extra())
    assert parsed.transport == "tcp"
    assert parsed.tcp_host == "192.0.2.10"
    assert parsed.tcp_port == 4403


def test_parse_tcp_alias_normalizes_to_tcp() -> None:
    parsed = parse_extra(valid_tcp_extra(transport="meshtastic_tcp"))
    assert parsed.transport == "tcp"
    assert parsed.tcp_host == "192.0.2.10"
    assert parsed.tcp_port == 4403


def test_parse_tcp_defaults_port_4403() -> None:
    parsed = parse_extra(valid_tcp_extra(tcp_port=None))
    assert parsed.transport == "tcp"
    assert parsed.tcp_port == 4403


@pytest.mark.parametrize("raw_tcp_port", [4403.0, "04403"])
@pytest.mark.parametrize("extra_factory", [valid_serial_extra, _valid_http_extra])
def test_parse_non_tcp_accepts_default_equivalent_tcp_port_values(
    extra_factory, raw_tcp_port: object
) -> None:
    parsed = parse_extra(extra_factory(tcp_port=raw_tcp_port))
    assert parsed.tcp_port == 4403


@pytest.mark.parametrize("raw_tcp_port", [4404.0, "04404"])
@pytest.mark.parametrize("extra_factory", [valid_serial_extra, _valid_http_extra])
def test_parse_non_tcp_rejects_non_default_tcp_port_values(
    extra_factory, raw_tcp_port: object
) -> None:
    with pytest.raises(ConfigValidationError, match="extra\\.tcp_port"):
        parse_extra(extra_factory(tcp_port=raw_tcp_port))


def test_parse_rejects_transport_mismatch_fields() -> None:
    extra = valid_serial_extra()
    extra["http_base_url"] = "http://192.0.2.11:4403"
    with pytest.raises(ConfigValidationError):
        parse_extra(extra)


def test_parse_rejects_allowlist_policy_without_allowlist() -> None:
    extra = valid_serial_extra()
    extra["dm_allowlist"] = []
    with pytest.raises(ConfigValidationError):
        parse_extra(extra)


def test_parse_rejects_group_allowlist_without_channels() -> None:
    extra = valid_serial_extra()
    extra["allowed_channels"] = []
    with pytest.raises(ConfigValidationError):
        parse_extra(extra)


def test_parse_rejects_chunk_size_above_v0_cap() -> None:
    extra = valid_serial_extra()
    extra["text_chunk_bytes"] = 201
    with pytest.raises(ConfigValidationError):
        parse_extra(extra)


def test_validate_config_result_shape() -> None:
    ok = validate_config(cfg(valid_serial_extra()))
    assert ok.valid is True
    assert ok.errors == ()

    bad = validate_config(cfg({"transport": "serial"}))
    assert bad.valid is False
    assert bad.errors


def test_adapter_is_connected_reports_configuration_and_fails_closed() -> None:
    # Hermes reads is_connected as "configured"; it must not depend on a live link.
    config = cfg(valid_serial_extra())
    assert adapter.validate_config(config) is True
    assert adapter.is_connected(config) is True
    for extra in ({}, {"transport": "serial"}, {"transport": "tcp"}):
        assert adapter.is_connected(cfg(extra)) is False


def test_requirements_report_missing_sdk(monkeypatch, caplog):
    original = adapter.importlib.import_module

    def import_module(name):
        if name == "meshtastic.tcp_interface":
            raise ModuleNotFoundError("offline missing SDK fixture", name=name)
        return original(name)

    monkeypatch.setattr(adapter.importlib, "import_module", import_module)
    assert adapter.check_requirements() is False
    assert "meshtastic.tcp_interface is unavailable; enable via Hermes PM" in caplog.text


def test_adapter_get_chat_info_scaffold_shape() -> None:
    meshtastic = adapter.MeshtasticAdapter(cfg(valid_serial_extra()))

    dm_info = asyncio.run(meshtastic.get_chat_info("node/89abcdef"))
    assert dm_info["id"] == "node/!89abcdef"
    assert dm_info["name"] == "Meshtastic node !89abcdef"
    assert dm_info["type"] == "dm"

    channel_info = asyncio.run(meshtastic.get_chat_info("channel/7"))
    assert channel_info["id"] == "channel/7"
    assert channel_info["name"] == "Meshtastic channel 7"
    assert channel_info["type"] == "channel"


def test_env_enablement_serial(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MESHTASTIC_TRANSPORT", "serial")
    monkeypatch.setenv("MESHTASTIC_SERIAL_PATH", "/dev/ttyUSB0")
    monkeypatch.setenv("MESHTASTIC_DM_ALLOWLIST", "89abcdef")
    seed = adapter._env_enablement()
    assert seed is not None
    assert seed["transport"] == "serial"
    assert seed["serial_path"] == "/dev/ttyUSB0"
    assert seed["dm_allowlist"] == "89abcdef"


def test_env_enablement_http_with_home_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MESHTASTIC_TRANSPORT", "http")
    monkeypatch.setenv("MESHTASTIC_HTTP_BASE_URL", "http://localhost:4403")
    monkeypatch.setenv("MESHTASTIC_HOME_CHANNEL", "channel/0")
    seed = adapter._env_enablement()
    assert seed is not None
    assert seed["transport"] == "http"
    assert seed["http_base_url"] == "http://localhost:4403"
    assert seed["home_channel"]["chat_id"] == "channel/0"


def test_env_enablement_tcp_with_explicit_port(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MESHTASTIC_TRANSPORT", "tcp")
    monkeypatch.setenv("MESHTASTIC_TCP_HOST", "192.0.2.10")
    monkeypatch.setenv("MESHTASTIC_TCP_PORT", "4403")
    seed = adapter._env_enablement()
    assert seed is not None
    assert seed["transport"] == "tcp"
    assert seed["tcp_host"] == "192.0.2.10"
    assert seed["tcp_port"] == "4403"


def test_env_enablement_tcp_defaults_port_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MESHTASTIC_TRANSPORT", "tcp")
    monkeypatch.setenv("MESHTASTIC_TCP_HOST", "192.0.2.10")
    monkeypatch.delenv("MESHTASTIC_TCP_PORT", raising=False)

    seed = adapter._env_enablement()

    assert seed is not None
    assert seed["transport"] == "tcp"
    assert seed["tcp_host"] == "192.0.2.10"
    assert seed["tcp_port"] == "4403"
