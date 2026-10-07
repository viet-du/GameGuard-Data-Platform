FROM python:3.11-slim

WORKDIR /app

ENV PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=5

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

COPY services/synthetic_generator/pyproject.toml ./pyproject.toml
COPY shared/ ./shared/

# Install gameguard-common from shared/ (its pyproject.toml lives there,
# alongside the gameguard_common/ package source directory)
RUN pip install --no-cache-dir ./shared && rm -rf ./shared

# Install remaining dependencies via poetry
RUN pip install --no-cache-dir poetry && \
    poetry config virtualenvs.create false && \
    poetry install --no-interaction --no-ansi --no-root

COPY services/synthetic_generator/generator/ ./generator/

ENV PYTHONPATH=/app

# Default: idle daemon so container stays alive. Run on-demand via:
#   docker compose run --rm synthetic-generator python -m generator.main --scale 1m --rate 500
CMD ["python", "-c", "import time; time.sleep(86400)"]
