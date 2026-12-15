# syntax=docker/dockerfile:1

FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN groupadd --gid 10001 appgroup && \
    useradd --uid 10001 \
    --gid 10001 \
    --create-home \
    --shell /usr/sbin/nologin \
    appuser

RUN --mount=type=bind,source=requirements.txt,target=requirements.txt \
    --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --no-compile -r requirements.txt && \
    python -m pip check

COPY src/ /app/src/
COPY contracts/ /app/contracts/

USER 10001:10001

LABEL org.opencontainers.image.title="Creator Intelligence Ingestion" \
    org.opencontainers.image.source="https://github.com/JakLit00/realtime-creator-intelligence-platform"

CMD ["python", "-c", "from src.ingestion.gateway import run_gateway; print('Gateway runtime import: PASS')"]
