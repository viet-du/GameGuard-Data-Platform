#!/usr/bin/env bash
# Tải các JAR phụ trợ cho Spark (S3A / Kafka / PostgreSQL).
#
# JAR aws-java-sdk-bundle vượt giới hạn 100MB của GitHub nên không commit
# được — script này tải về lại khi bootstrap dự án.
#
# Usage: bash scripts/fetch_spark_jars.sh
set -euo pipefail

JARS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../infra/spark/extra_jars" && pwd)"
mkdir -p "$JARS_DIR"

MAVEN_CENTRAL="https://repo1.maven.org/maven2"

JARS=(
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
  "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
  "org/apache/kafka/kafka-clients/3.6.1/kafka-clients-3.6.1.jar"
  "org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar"
  "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar"
  "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar"
  # AWS SDK bundle — file lớn (~280MB), không commit vào git
  "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
)

for jar in "${JARS[@]}"; do
  filename="$(basename "$jar")"
  target="$JARS_DIR/$filename"

  if [[ -f "$target" ]]; then
    echo "✓ Đã có: $filename"
    continue
  fi

  echo "↓ Đang tải: $filename"
  curl -fsSL --retry 3 --retry-delay 2 \
    -o "$target" \
    "$MAVEN_CENTRAL/$jar"
  echo "  → $target"
done

echo ""
echo "Hoàn tất. Các JAR nằm tại: $JARS_DIR"
ls -lh "$JARS_DIR"
