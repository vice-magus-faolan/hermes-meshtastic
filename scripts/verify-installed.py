"""Read back native discovery in a separate process, outside the source tree."""

import importlib
import importlib.metadata
import inspect
import os
import sys
from pathlib import Path

from packaging.requirements import Requirement

from gateway.config import PlatformConfig
from gateway.platform_registry import platform_registry
from gateway.platforms.base import BasePlatformAdapter
from hermes_cli.plugins import discover_plugins


def main(state, expected_python):
    actual_python = f"{sys.version_info.major}.{sys.version_info.minor}"
    assert actual_python == expected_python, (actual_python, expected_python)
    discover_plugins()
    entry = platform_registry.get("meshtastic")
    if state == "disabled":
        assert entry is None, "--no-enable registered an adapter"
        return
    assert state == "enabled" and entry is not None
    assert entry.check_fn(), "PM-installed adapter dependencies are not importable"
    settings = PlatformConfig(enabled=True, extra={
        "transport": "tcp", "tcp_host": "127.0.0.1", "dm_policy": "allowlist",
        "dm_allowlist": ["!12345671"], "group_policy": "disabled",
    })
    adapter = platform_registry.create_adapter("meshtastic", settings)
    assert isinstance(adapter, BasePlatformAdapter)
    installed = Path(os.environ["HERMES_HOME"]) / "plugins" / "hermes-meshtastic"
    assert Path(inspect.getfile(type(adapter))).resolve().is_relative_to(installed.resolve())
    for specifier, module in (
        ("meshtastic>=2.7,<3", "meshtastic.tcp_interface"),
        ("pypubsub>=4,<5", "pubsub"),
        ("requests>=2.31,<3", "requests"),
    ):
        requirement = Requirement(specifier)
        version = importlib.metadata.version(requirement.name)
        assert version in requirement.specifier, (requirement.name, version)
        origin = Path(importlib.import_module(module).__file__).resolve()
        assert origin.is_relative_to(Path(sys.prefix).resolve()), (module, origin, sys.prefix)
        print(f"PM runtime resolved {requirement.name} {version}", flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
