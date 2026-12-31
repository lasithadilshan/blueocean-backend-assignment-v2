# syntax=docker/dockerfile:1.7

FROM python:3.12-slim-bookworm AS base
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

FROM base AS builder
WORKDIR /build
COPY requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip wheel --wheel-dir /wheels -r requirements.txt

FROM base AS runtime
WORKDIR /app
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid 10001 --create-home app
COPY --from=builder /wheels /wheels
COPY requirements.txt .
RUN pip install --no-index --find-links=/wheels -r requirements.txt && rm -rf /wheels
COPY services ./services
USER app
# Exec form without an init wrapper: Python runs directly as PID 1 so
# docker kill -s STOP / KILL reaches the real process.
ENTRYPOINT ["python", "-m"]

FROM runtime AS test
USER root
COPY requirements-dev.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements-dev.txt
COPY pyproject.toml .
COPY tests ./tests
COPY harness ./harness
COPY incumbent ./incumbent
RUN chown -R app:app /app/tests
USER app
ENTRYPOINT ["pytest"]
CMD ["-v"]
