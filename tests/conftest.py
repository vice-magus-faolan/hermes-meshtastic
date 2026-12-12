"""Discover the PM-installed platform in the verifier's disposable home."""

import os
from pathlib import Path

import pytest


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
