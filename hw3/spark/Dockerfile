FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY --from=eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7 /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
RUN apt-get update && apt-get install -y --no-install-recommends curl procps && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/spark-jars && \
    curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark-jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar && \
    test -s /opt/spark-jars/hadoop-aws-3.3.4.jar && \
    test -s /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar
COPY requirements.lock /requirements.lock
RUN curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors \
      "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt" \
      -o /tmp/airflow-constraints.txt && \
    grep -vE '^(apache-airflow-providers-apache-spark|grpcio|grpcio-status|protobuf|mlflow|mlflow-skinny|scikit-learn|numpy|scipy|pandas|pyarrow|joblib|boto3|botocore|s3transfer|psycopg2-binary|requests)==' /tmp/airflow-constraints.txt > /tmp/constraints.txt && \
    grep -v '^apache-airflow-providers-apache-spark==' /requirements.lock > /tmp/req-main.txt && \
    pip install --no-cache-dir --retries 10 --timeout 60 \
      --constraint /tmp/constraints.txt \
      -r /tmp/req-main.txt && \
    pip install --no-cache-dir --retries 10 --timeout 60 \
      --no-deps apache-airflow-providers-apache-spark==4.11.3 && \
    rm -f /tmp/airflow-constraints.txt /tmp/constraints.txt /tmp/req-main.txt
COPY src /opt/airflow/src
COPY config /opt/airflow/config
COPY requirements.lock /opt/airflow/requirements.lock
