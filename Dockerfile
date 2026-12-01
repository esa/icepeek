# syntax=docker/dockerfile:1

# --- Build stage: resolve and install dependencies into an isolated prefix ---
FROM python:3.11-slim-bookworm AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build

COPY pyproject.toml ./
COPY src ./src

# Installed into /install (not the system site-packages) so the runtime stage
# can copy just the finished artifacts, leaving pip/setuptools/wheel behind.
RUN pip install --no-cache-dir --root-user-action=ignore --prefix=/install .

# --- Runtime stage: no compilers, no package manager, no build cache ---
FROM python:3.11-slim-bookworm AS runtime

# libgomp1 is a runtime dependency of pyarrow's compute kernels (used by
# pyiceberg); everything else pyarrow needs is bundled in its wheel.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 1000 icepeek \
    && useradd --uid 1000 --gid icepeek --home-dir /app --shell /usr/sbin/nologin --no-create-home icepeek

COPY --from=builder /install /usr/local

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ICEPEEK_CATALOG_CONFIG=/app/config.yaml \
    ICEPEEK_HOST=0.0.0.0 \
    ICEPEEK_PORT=8080

WORKDIR /app

# Writable location for `store.mode: file`; config.yaml is expected to be
# bind-mounted or otherwise supplied at run time (it is not baked into the
# image, since it typically points at host-specific data paths).
RUN mkdir -p /app/store && chown -R icepeek:icepeek /app

USER icepeek

EXPOSE 8080

# Points at /healthz, not /readyz: Docker/Swarm has only one combined
# health signal (no separate liveness/readiness), and a large table's
# initial load can legitimately take far longer than any reasonable
# HEALTHCHECK timeout — use a real readinessProbe against /readyz in
# Kubernetes (which ignores this HEALTHCHECK) for that instead.
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import os,urllib.request,sys; \
urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"ICEPEEK_PORT\"]}/healthz', timeout=2)" \
    || exit 1

ENTRYPOINT ["icepeek"]
