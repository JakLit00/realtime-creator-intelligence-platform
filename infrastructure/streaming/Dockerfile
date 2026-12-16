# syntax=docker/dockerfile:1

FROM python:3.12.16-slim-bookworm

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYSPARK_PYTHON=/usr/local/bin/python \
    SPARK_LOCAL_IP=127.0.0.1

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    ca-certificates \
    procps && \
    rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 10001 appgroup && \
    useradd --uid 10001 \
    --gid 10001 \
    --create-home \
    --shell /usr/sbin/nologin \
    appuser && \
    install -d -o 10001 -g 10001 /app/checkpoints

RUN --mount=type=bind,source=requirements-streaming.txt,target=requirements-streaming.txt \
    --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --no-compile \
    -r requirements-streaming.txt && \
    python -m pip check

USER 10001:10001

LABEL org.opencontainers.image.title="Creator Intelligence Streaming" \
    org.opencontainers.image.source="https://github.com/JakLit00/realtime-creator-intelligence-platform"

CMD ["python", "-c", "import pyspark; print(pyspark.__version__)"]
