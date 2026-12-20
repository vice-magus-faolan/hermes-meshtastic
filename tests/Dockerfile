# Tool base only: Python, Git, a compiler and the check tools. Stock Hermes is
# not baked in; scripts/verify-in-container clones the pinned release and
# builds its runtime with the release's own PM inside disposable tmpfs mounts.
ARG PYTHON_VERSION=3.14
FROM python:${PYTHON_VERSION}-slim
RUN set -eu; \
    apt-get update; \
    apt-get install -y --no-install-recommends bash build-essential ca-certificates git; \
    rm -rf /var/lib/apt/lists/*; \
    python -m pip install --no-cache-dir --target /opt/check-tools pytest==9.2.0 ruff==0.16.9; \
    mkdir -p /opt/hermes /opt/runtime; \
    chown 65532:65532 /opt/hermes /opt/runtime; \
    ln -s /scratch/source /source
USER 65532:65532
WORKDIR /scratch
