"""Discover the PM-installed platform in the verifier's disposable home."""

import os
from importlib import import_module
from pathlib import Path

import pytest

PEER_ID = "!12345671"


def pytest_configure():
    # The gateway-policy tests write config.yaml. Fail before collection if a
    # standalone pytest invocation could resolve an operator's Hermes home.
    home = Path(os.environ.get("HERMES_HOME", "."))
    installed = home / "plugins" / "hermes-meshtastic"
    if home.resolve() != Path("/scratch/hermes") or not installed.is_dir() or installed.is_symlink():
        raise pytest.UsageError("Run the installed-platform suite with bash scripts/verify")


@pytest.fixture(scope="session", autouse=True)
def registered_platform():
    from gateway.platform_registry import platform_registry
    from hermes_cli.plugins import discover_plugins

    discover_plugins()
    assert platform_registry.get("meshtastic") is not None
    return platform_registry


@pytest.fixture
def native_adapter(registered_platform):
    """Build the discovered (installed) adapter around an offline SDK client."""
    from gateway.config import PlatformConfig
    from gateway.platforms.base import BasePlatformAdapter

    def make_adapter(client_factory, *, keepalive=False, **extra):
        settings = {
            "transport": "tcp",
            "tcp_host": "127.0.0.1",
            "dm_policy": "allowlist",
            "dm_allowlist": [PEER_ID],
            "group_policy": "disabled",
        }
        cfg = PlatformConfig(enabled=True, extra=settings | extra)
        registered = registered_platform.create_adapter("meshtastic", cfg)
        assert isinstance(registered, BasePlatformAdapter)
        adapter_module = import_module(type(registered).__module__)
        transport_module = import_module(".transport", adapter_module.__package__)
        transport = transport_module.TcpMeshtasticTransport(
            "127.0.0.1", client_factory=client_factory, keepalive_enabled=keepalive
        )
        return adapter_module.MeshtasticAdapter(cfg, transport=transport), transport

    return make_adapter
