# Airflow + Spark (local mode) image.
# Spark runs as a separate process launched by Airflow tasks, with the S3A and
# PostgreSQL JDBC jars baked in so that no dependency is downloaded at runtime.
ARG AIRFLOW_VERSION=2.10.5
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

ARG AIRFLOW_VERSION=2.10.5
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.4

USER root
# default-jre-headless = OpenJDK 17 on Debian bookworm, and provides the
# architecture-independent /usr/lib/jvm/default-java path (amd64 & arm64).
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

RUN set -eux; \
    SPARK_JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    MAVEN=https://repo1.maven.org/maven2; \
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -o "${SPARK_JARS}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -o "${SPARK_JARS}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -o "${SPARK_JARS}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
        "${MAVEN}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

# Code is also bind-mounted by docker-compose (live edits); copying it makes the image self-contained.
COPY --chown=airflow:root src /opt/airflow/src
COPY --chown=airflow:root seeds /opt/airflow/seeds
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/airflow/src
