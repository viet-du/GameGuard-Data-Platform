FROM python:3.11-slim

WORKDIR /app

ENV PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=5

RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

# Use pre-downloaded Apache Spark 3.5.8 (mounted from ./infra/spark/)
ENV SPARK_VERSION=3.5.8
ENV SPARK_HOME=/opt/spark
ENV PATH=${PATH}:${SPARK_HOME}/bin

# Container will mount ./infra/spark/spark-3.5.8-bin-hadoop3 to /opt/spark
# No need to download inside Dockerfile (faster rebuilds + shared cache)

COPY services/bronze_ingest/pyproject.toml ./pyproject.toml
COPY shared/ shared/

# Install gameguard-common from shared/ (its pyproject.toml lives there,
# alongside the gameguard_common/ package source directory)
RUN pip install --no-cache-dir ./shared && rm -rf ./shared

# Install remaining dependencies via poetry
RUN pip install --no-cache-dir poetry && \
    poetry config virtualenvs.create false && \
    poetry install --no-interaction --no-ansi --no-root

# Bake Apache Spark so the image is fully self-contained.
COPY infra/spark/spark-3.5.8-bin-hadoop3 /opt/spark
COPY infra/spark/extra_jars/ /tmp/extra_jars/
RUN PYSPARK_JARS_DIR=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    mkdir -p "$PYSPARK_JARS_DIR" && \
    cp /tmp/extra_jars/*.jar "$PYSPARK_JARS_DIR/" && \
    rm -rf /tmp/extra_jars

COPY services/bronze_ingest/jobs/ ./jobs/

ENV PYTHONPATH=/app

# Chạy qua ``spark-submit`` thay vì ``python`` để ``--driver-memory`` có tác
# dụng. PySpark launcher (``python jobs/...``) bỏ qua ``spark.driver.memory``
# nên JVM tự tính heap theo RAM của container (768 MB với mem_limit=3g) và
# bị kernel OOM-kill giữa lúc xử lý batch — biểu hiện là
# "Py4JNetworkError: Answer from Java side is empty".
ENV SPARK_DRIVER_MEMORY=3g
ENV SPARK_DRIVER_MAX_RESULT_SIZE=1g

# Cấu hình S3A (endpoint / access key / path style) được set trong
# create_spark_session() của từng job từ StorageSettings — không khai báo ở
# đây để tránh hai nguồn cấu hình mâu thuẫn nhau. Nếu truyền --conf ở đây
# với biến rỗng thì S3A sẽ dùng credential rỗng và mọi lệnh đọc/ghi
# object storage trả về "AmazonS3Exception: Forbidden (403)".
CMD ["sh", "-c", "exec /opt/spark/bin/spark-submit \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --conf spark.driver.maxResultSize=${SPARK_DRIVER_MAX_RESULT_SIZE} \
    jobs/kafka_to_bronze.py"]
