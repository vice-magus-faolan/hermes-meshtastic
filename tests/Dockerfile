# Build only the test runtime. Candidate files never enter the online build.
# scripts/verify passes the stock release tag and its full upstream commit.
ARG PYTHON_VERSION=3.14
FROM python:${PYTHON_VERSION}-slim
ARG HERMES_TAG
ARG HERMES_COMMIT

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash build-essential ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
ENV HERMES_RUNTIME_DIR=/opt/hermes/tools
WORKDIR /opt/hermes
# One fail-fast layer prepares the stock runtime, warms its shipped uv cache and
# assigns ownership. Splitting these steps made the final recursive chown copy
# the whole install and cache into a second layer.
#
# Cache warming goes through the release's own plugin admission. Newer PM
# releases re-lock core plus plugin dependencies when a plugin is enabled, which
# needs every Git source in core's universal lock. A candidate-free stand-in
# declaring the same requirements runs install and enable online here; its
# throwaway home points its machine cache at the shipped seed, then is removed.
RUN set -eu; \
    test -n "$HERMES_TAG"; test -n "$HERMES_COMMIT"; \
    git clone --depth 1 --branch "$HERMES_TAG" https://github.com/NousResearch/hermes-agent.git .; \
    test "$(git rev-parse HEAD)" = "$HERMES_COMMIT"; \
    python -m pm.build_env --source /opt/hermes --export-requirements /opt/requirements.txt \
        --cache /opt/hermes/uv-cache; \
    python -m pm.build_env --source /opt/hermes --requirements /opt/requirements.txt \
        --lock /opt/hermes/uv.lock --out /opt/runtime --cache /opt/hermes/uv-cache; \
    ln -s /opt/runtime /opt/hermes/.venv; \
    ln -s /scratch/source /source; \
    python -m pm.build_env --out /opt/pm-seed --cache /opt/hermes/uv-cache \
        --requirement setuptools==84.1.0 --requirement wheel==0.48.0 \
        --requirement meshtastic==2.7.11 --requirement pypubsub==4.0.7 \
        --requirement 'requests>=2.31,<3'; \
    python -m pip install --no-cache-dir --target /opt/check-tools pytest==9.2.0 ruff==0.16.9; \
    warm=/opt/warm; mkdir -p "$warm/home/cache" "$warm/plugin"; \
    ln -s /opt/hermes/uv-cache "$warm/home/cache/uv"; \
    printf '%s\n' 'name: warm-cache' 'version: 0.0.0' 'manifest_version: 2' 'api_version: 1' \
        'description: Test-image cache warm-up.' 'python_dependencies:' \
        '  - "meshtastic>=2.7,<3"' '  - "pypubsub>=4,<5"' '  - "requests>=2.31,<3"' \
        > "$warm/plugin/plugin.yaml"; \
    printf 'def register(ctx):\n    pass\n' > "$warm/plugin/__init__.py"; \
    git -C "$warm/plugin" init --quiet --initial-branch=main; \
    git -C "$warm/plugin" add --all; \
    git -C "$warm/plugin" -c user.name=warm -c user.email=warm@example.invalid \
        commit --quiet -m warm; \
    HERMES_HOME="$warm/home" PYTHONPATH=/opt/hermes \
        /opt/runtime/bin/python -P -m hermes_cli.main plugins install "file://$warm/plugin" \
        --yes-deps --no-enable </dev/null; \
    HERMES_HOME="$warm/home" PYTHONPATH=/opt/hermes \
        /opt/runtime/bin/python -P -m hermes_cli.main plugins enable warm-cache </dev/null; \
    rm -rf "$warm"; \
    chown -R 65532:65532 /opt/hermes

# The real plugin ships a pyproject.toml, which always makes it a uv workspace
# member. The metadata-only stand-in above had its requirements met by its own
# install, so it never ran that solve. Warm it with the real plugin's shape.
# Online, uv reads GitHub Git metadata over HTTP without cloning, so the solve
# alone leaves no repository for an offline re-lock; clone core's lock-listed
# Git sources explicitly with the release's pinned uv. Run
# as the owner so new cache entries need no recursive chown: this layer holds
# only the cache delta and the tiny stand-in source; its throwaway home and
# generation are removed.
USER 65532:65532
RUN set -eu; \
    plugin=/tmp/warm-plugin; warm=$(mktemp -d /tmp/warm.XXXXXX); \
    mkdir -p "$plugin" "$warm/home/cache"; \
    ln -s /opt/hermes/uv-cache "$warm/home/cache/uv"; \
    printf '%s\n' 'name: warm-workspace' 'version: 0.0.0' 'manifest_version: 2' 'api_version: 1' \
        'description: Test-image workspace cache warm-up.' 'python_dependencies:' \
        '  - "meshtastic>=2.7,<3"' '  - "pypubsub>=4,<5"' '  - "requests>=2.31,<3"' \
        > "$plugin/plugin.yaml"; \
    printf '%s\n' '[project]' 'name = "warm-workspace"' 'version = "0.0.0"' \
        'requires-python = ">=3.11"' \
        'dependencies = ["meshtastic>=2.7,<3", "requests>=2.31,<3", "pypubsub>=4,<5"]' \
        '[tool.setuptools]' 'packages = []' > "$plugin/pyproject.toml"; \
    printf 'def register(ctx):\n    pass\n' > "$plugin/__init__.py"; \
    git -C "$plugin" init --quiet --initial-branch=main; \
    git -C "$plugin" add --all; \
    git -C "$plugin" -c user.name=warm -c user.email=warm@example.invalid commit --quiet -m warm; \
    export HOME="$warm" XDG_CACHE_HOME="$warm/xdg" HERMES_HOME="$warm/home" \
        PYTHONPATH=/opt/hermes PYTHONDONTWRITEBYTECODE=1; \
    /opt/runtime/bin/python -P -m hermes_cli.main plugins install "file://$plugin" \
        --yes-deps --no-enable </dev/null; \
    /opt/runtime/bin/python -P -m hermes_cli.main plugins enable warm-workspace </dev/null; \
    /opt/runtime/bin/python -I -c 'import tomllib; lock = tomllib.load(open("/opt/hermes/uv.lock", "rb")); [print(p["name"] + " @ git+" + p["source"]["git"].split("?")[0] + "@" + p["source"]["git"].rpartition("#")[2]) for p in lock["package"] if "git" in p.get("source", {})]' \
        > "$warm/git-sources.txt"; \
    uv=$(/opt/runtime/bin/python -P -c 'from pm._uv import _toolchain; print(_toolchain(realize=False)[0])'); \
    UV_CACHE_DIR=/opt/hermes/uv-cache UV_NO_GITHUB_FAST_PATH=1 UV_PYTHON_DOWNLOADS=never \
        "$uv" pip compile --no-config --no-deps --universal --python /opt/runtime/bin/python \
        --output-file /dev/null "$warm/git-sources.txt"; \
    rm -rf "$warm"

ENV PATH=/opt/runtime/bin:/usr/local/bin:/usr/bin:/bin \
    PYTHONPATH=/opt/hermes:/opt/check-tools PYTHONDONTWRITEBYTECODE=1 \
    HOME=/scratch HERMES_HOME=/scratch/hermes TMPDIR=/scratch \
    XDG_CACHE_HOME=/scratch/cache UV_OFFLINE=1 PIP_NO_INDEX=1
# Rehearse the tests' offline admission before any candidate runs: a fresh home
# under the test environment, no network, PM seeding its machine cache from the
# shipped payload. A gap in the warm-up fails here with uv's own diagnosis.
RUN --network=none set -eu; \
    rehearsal=$(mktemp -d /tmp/offline.XXXXXX); \
    export TMPDIR=/tmp HOME="$rehearsal" XDG_CACHE_HOME="$rehearsal/xdg" \
        HERMES_HOME="$rehearsal/hermes"; \
    python -P -m hermes_cli.main plugins install file:///tmp/warm-plugin \
        --yes-deps --no-enable </dev/null; \
    python -P -m hermes_cli.main plugins enable warm-workspace </dev/null; \
    rm -rf "$rehearsal" /tmp/warm-plugin
WORKDIR /scratch
