FROM apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79
USER root
COPY --from=eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7 /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
RUN mkdir -p /opt/spark-jars && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark-jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar && \
    test -s /opt/spark-jars/hadoop-aws-3.3.4.jar && \
    test -s /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar
USER airflow
COPY requirements.lock /requirements.lock
RUN pip install --no-cache-dir --retries 10 --timeout 60 -r /requirements.lock
COPY airflow/dags /opt/airflow/dags
COPY src /opt/airflow/src
COPY config /opt/airflow/config
COPY requirements.lock /opt/airflow/requirements.lock
