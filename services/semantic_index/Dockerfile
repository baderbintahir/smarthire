# Build context is the REPO ROOT (see docker-compose.yml), because we need libs/ too.
FROM python:3.12-slim

# uv: installed from PyPI at a pinned version (same as local dev). The official
# ghcr.io/astral-sh/uv image is the usual alternative, but pulls from ghcr.io stalled here.
RUN pip install --no-cache-dir uv==0.12.23

# PYTHONUNBUFFERED: logs appear immediately; no .pyc files in the image
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    UV_LINK_MODE=copy UV_COMPILE_BYTECODE=0

# Same relative layout as the repo, so the "../../libs/..." path in pyproject.toml resolves
WORKDIR /app/services/semantic_index

# Layer 1 (changes rarely): the shared library and dependency manifests
COPY libs/smarthire_common /app/libs/smarthire_common
COPY services/semantic_index/pyproject.toml services/semantic_index/uv.lock ./
# --frozen: install exactly what uv.lock says; --no-dev: no test tools in the image
RUN uv sync --frozen --no-dev

# Layer 2 (changes often): the service code. Editing code does not reinstall packages.
COPY services/semantic_index/ ./

# Run as an unprivileged user: a compromised app is not root inside the container
RUN useradd --system --uid 10001 --no-create-home app \
    # The embedding model's cache (the `embeddingmodels` volume is mounted here). Created owned by `app`: Docker
    # copies this ownership into a NEW empty volume, otherwise it is root's and the download fails
    && mkdir /models && chown app /models
USER app

# HF_HOME: the model downloader's own cache. Its default is under $HOME, which this user doesn't have
ENV PATH="/app/services/semantic_index/.venv/bin:$PATH" PORT=8009 HF_HOME=/models/huggingface
EXPOSE 8009

# --factory: call create_app() to build the app (so tests can pass their own settings).
# `exec`: uvicorn REPLACES the shell as process 1, so it receives Docker's stop signal (SIGTERM) and
# shuts down gracefully (consumers leave their group, background tasks stop). Without exec, sh gets the
# signal, doesn't pass it on, and Docker kills everything 10 s later.
CMD ["sh", "-c", "exec uvicorn app.main:create_app --factory --host 0.0.0.0 --port ${PORT}"]
