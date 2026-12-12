"""Discover the real platform in a disposable Hermes home for adapter tests."""

import shutil
from pathlib import Path

import pytest


@pytest.fixture(scope="session", autouse=True)
def registered_platform(tmp_path_factory):
    home = tmp_path_factory.mktemp("native-hermes")
    source = Path(__file__).resolve().parents[1]
    plugin = home / "plugins" / "hermes-meshtastic"
    shutil.copytree(source / "mesh_gateway", plugin / "mesh_gateway")
    for filename in ("__init__.py", "plugin.yaml"):
        shutil.copyfile(source / filename, plugin / filename)
    (home / "config.yaml").write_text(
        "plugins:\n  enabled: [hermes-meshtastic]\n", encoding="utf-8"
    )
    with pytest.MonkeyPatch.context() as env:
        env.setenv("HERMES_HOME", str(home))
        from gateway.platform_registry import platform_registry
        from hermes_cli.plugins import discover_plugins

        discover_plugins()
        assert platform_registry.get("meshtastic") is not None
        yield platform_registry
