# Build only the test runtime. Candidate files never enter the online build.
# scripts/verify passes the stock release tag and its full upstream commit.
# The read-only lock check warms uv's cache with every source the universal
# lock names (v1.0.7 pins an Android-only psutil Git commit); plugin enablement
# re-resolves that lock offline.
ARG PYTHON_VERSION=3.14
FROM python:${PYTHON_VERSION}-slim
ARG HERMES_TAG
ARG HERMES_COMMIT

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash build-essential ca-certificates git
ENV HERMES_RUNTIME_DIR=/opt/hermes/tools
WORKDIR /opt/hermes
RUN test -n "$HERMES_TAG" && test -n "$HERMES_COMMIT" \
    && git clone --depth 1 --branch "$HERMES_TAG" https://github.com/NousResearch/hermes-agent.git . \
    && test "$(git rev-parse HEAD)" = "$HERMES_COMMIT" \
    && python -m pm.build_env --source /opt/hermes --export-requirements /opt/requirements.txt \
       --cache /opt/hermes/uv-cache \
    && python -m pm.build_env --source /opt/hermes --check-lock --cache /opt/hermes/uv-cache \
    && python -m pm.build_env --source /opt/hermes --requirements /opt/requirements.txt \
       --lock /opt/hermes/uv.lock --out /opt/runtime --cache /opt/hermes/uv-cache \
    && ln -s /opt/runtime /opt/hermes/.venv \
    && ln -s /scratch/source /source \
    && python -m pm.build_env --out /opt/pm-seed --cache /opt/hermes/uv-cache \
       --requirement setuptools==84.1.0 --requirement wheel==0.48.0 \
       --requirement meshtastic==2.7.11 --requirement pypubsub==4.0.7 \
       --requirement 'requests>=2.31,<3' \
    && python -m pip install --no-cache-dir --target /opt/check-tools pytest==9.2.0 ruff==0.16.9 \
    && chown -R 65532:65532 /opt/hermes

ENV PATH=/opt/runtime/bin:/usr/local/bin:/usr/bin:/bin \
    PYTHONPATH=/opt/hermes:/opt/check-tools PYTHONDONTWRITEBYTECODE=1 \
    HOME=/scratch HERMES_HOME=/scratch/hermes TMPDIR=/scratch \
    XDG_CACHE_HOME=/scratch/cache UV_OFFLINE=1 PIP_NO_INDEX=1
USER 65532:65532
WORKDIR /scratch
