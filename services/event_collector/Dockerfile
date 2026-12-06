FROM python:3.11-slim

WORKDIR /app

ENV PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=5

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy dependency manifests
# Use pre-downloaded Apache Spark 3.5.8 (mounted from ./infra/spark/)
ENV SPARK_VERSION=3.5.8
ENV SPARK_HOME=/opt/spark
ENV PATH=${PATH}:${SPARK_HOME}/bin

# Container will mount ./infra/spark/spark-3.5.8-bin-hadoop3 to /opt/spark
# No need to download inside Dockerfile (faster rebuilds + shared cache)

# Configure pip to use Tsinghua mirror for fast downloads in this region
RUN mkdir -p /etc/pip && \
    printf '[global]\nindex-url = https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple/\ntrusted-host = mirrors.tuna.tsinghua.edu.cn\ntimeout = 120\nretries = 5\n' > /etc/pip/pip.conf

COPY services/event_collector/pyproject.toml ./pyproject.toml
COPY shared/ ./shared/

# Install gameguard-common from shared/ (its pyproject.toml lives there,
# alongside the gameguard_common/ package source directory)
RUN pip install --no-cache-dir ./shared && rm -rf ./shared

# Install remaining dependencies via poetry (gameguard-common already satisfied)
RUN pip install --no-cache-dir poetry && \
    poetry config virtualenvs.create false && \
    poetry install --no-interaction --no-ansi --no-root

# Copy application code
COPY services/event_collector/app/ ./app/

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
