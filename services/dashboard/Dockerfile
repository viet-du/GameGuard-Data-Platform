FROM python:3.11-slim

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc libpq-dev curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install Docker CLI (for `docker ps` used by container health widget)
# Static binary — works without Docker daemon inside container
ARG DOCKER_VERSION=24.0.7
RUN curl -fsSL "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_VERSION}.tgz" \
        | tar -xz -C /tmp \
    && mv /tmp/docker/docker /usr/local/bin/docker \
    && chmod +x /usr/local/bin/docker \
    && rm -rf /tmp/docker

WORKDIR /app

# Install Python deps first (cache layer)
COPY services/dashboard/pyproject.toml ./pyproject.toml
RUN pip install --no-cache-dir \
        streamlit>=1.30.0 \
        pandas>=2.0.0 \
        numpy>=1.24.0 \
        plotly>=5.18.0 \
        psycopg2-binary>=2.9.9 \
        SQLAlchemy>=2.0.0 \
        requests>=2.31.0 \
        python-dotenv>=1.0.0

# Copy app
COPY services/dashboard/app.py ./
COPY services/dashboard/_dashboard_lib.py ./
COPY services/dashboard/pages/ ./pages/

# Streamlit config (use heredoc to avoid printf escape issues)
RUN mkdir -p /root/.streamlit
RUN cat > /root/.streamlit/config.toml <<'TOML'
[server]
headless = true
port = 8501
address = "0.0.0.0"
enableCORS = false
enableXsrfProtection = false

[theme]
base = "dark"
primaryColor = "#EF553B"
backgroundColor = "#0E1117"
secondaryBackgroundColor = "#1E1E2E"
textColor = "#FAFAFA"
font = "sans serif"
TOML

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD curl -f http://localhost:8501/_stcore/health || exit 1

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
