FROM python:3.11-slim

WORKDIR /app

ENV PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=5

# python:3.11-slim rebased to Debian 13 (trixie), which ships OpenJDK 21
# instead of 17. Spark 3.5.x supports Java 8/11/17/21. default-jre-headless
# tracks whatever JRE the active Debian release ships (currently 21).
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

COPY services/detection_engine/pyproject.toml ./pyproject.toml
COPY shared/ ./shared/

# Install gameguard-common from shared/ (its pyproject.toml lives there,
# alongside the gameguard_common/ package source directory)
RUN pip install --no-cache-dir ./shared && rm -rf ./shared

# Install remaining dependencies via poetry
RUN pip install --no-cache-dir poetry && \
    poetry config virtualenvs.create false && \
    poetry install --no-interaction --no-ansi --no-root

COPY services/detection_engine/detectors/ ./detectors/
COPY services/detection_engine/risk/ ./risk/
COPY services/detection_engine/streaming/ ./streaming/
COPY services/detection_engine/batch/ ./batch/

ENV PYTHONPATH=/app

CMD ["python", "detectors/batch/spark_batch_detect.py"]
