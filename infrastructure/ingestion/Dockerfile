# syntax=docker/dockerfile:1

FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HF_HOME=/app/hf \
    HF_HUB_OFFLINE=1 \
    HF_HUB_DISABLE_TELEMETRY=1 \
    TOKENIZERS_PARALLELISM=false

RUN groupadd --gid 10001 appgroup && \
    useradd --uid 10001 \
    --gid 10001 \
    --create-home \
    --shell /usr/sbin/nologin \
    appuser

RUN --mount=type=bind,source=requirements-ml.txt,target=requirements-ml.txt \
    --mount=type=bind,source=requirements.txt,target=requirements.txt \
    --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --no-compile \
    torch==2.14.1+cpu \
    --index-url https://download.pytorch.org/whl/cpu && \
    python -m pip install --no-compile \
    -r requirements.txt \
    -r requirements-ml.txt && \
    python -m pip check

COPY src/ /app/src/
COPY contracts/ /app/contracts/

USER 10001:10001

LABEL org.opencontainers.image.title="Creator Intelligence Ingestion" \
    org.opencontainers.image.source="https://github.com/JakLit00/realtime-creator-intelligence-platform"

CMD ["python", "-c", "from src.ingestion.gateway import run_gateway; from src.nlp.gateway_classifier import GatewayClassifier; print('Gateway ML runtime import: PASS')"]
