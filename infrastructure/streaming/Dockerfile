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

RUN mkdir -p /opt/spark-kafka /opt/spark-conf && \
    printf '%s\n' \
    '<ivysettings>' \
    '  <settings defaultResolver="central"/>' \
    '  <resolvers>' \
    '    <ibiblio name="central" m2compatible="true" root="https://repo.maven.apache.org/maven2"/>' \
    '  </resolvers>' \
    '</ivysettings>' \
    > /tmp/ivysettings.xml && \
    printf '%s\n' \
    'print("Kafka connector dependencies resolved.")' \
    > /tmp/resolve-kafka.py && \
    spark-submit \
    --master local[1] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4 \
    --conf spark.jars.ivy=/tmp/spark-ivy \
    --conf spark.jars.ivySettings=/tmp/ivysettings.xml \
    /tmp/resolve-kafka.py && \
    test -n "$(find /tmp/spark-ivy/jars -name '*spark-sql-kafka-0-10_2.13-4.0.4.jar' -print -quit)" && \
    cp /tmp/spark-ivy/jars/*.jar /opt/spark-kafka/ && \
    printf 'spark.jars %s\n' \
    "$(find /opt/spark-kafka -type f -name '*.jar' | sort | paste -sd ',' -)" \
    > /opt/spark-conf/spark-defaults.conf && \
    rm -rf /tmp/spark-ivy /tmp/ivysettings.xml /tmp/resolve-kafka.py

ENV SPARK_CONF_DIR=/opt/spark-conf \
    PYTHONPATH=/app

COPY src/__init__.py /app/src/__init__.py
COPY src/common/ /app/src/common/
COPY src/streaming/ /app/src/streaming/
COPY src/serving/ /app/src/serving/
COPY contracts/ /app/contracts/

USER 10001:10001

LABEL org.opencontainers.image.title="Creator Intelligence Streaming" \
    org.opencontainers.image.source="https://github.com/JakLit00/realtime-creator-intelligence-platform"

CMD ["python", "-m", "src.streaming.main", "--check"]
