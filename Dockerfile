# Build one target at a time, for example docker build --target api -t payments-api .
FROM ghcr.io/astral-sh/uv:0.9.26 AS uv
FROM python:3.11-slim AS api
WORKDIR /opt/payments
COPY --from=uv /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev
COPY apps apps
COPY shared shared
USER 10001
CMD [".venv/bin/uvicorn", "apps.api:app", "--host", "0.0.0.0", "--port", "8000"]

FROM spark:4.0.1-scala2.13-java17-python3-ubuntu AS base
FROM base AS spark
USER root
COPY --from=uv /uv /usr/local/bin/uv
ENV PYTHONPATH=/opt/payments PYSPARK_PYTHON=/usr/local/bin/python3.11
RUN UV_PYTHON_INSTALL_DIR=/opt/python uv python install 3.11 --install-dir /opt/python \
    && ln -s /opt/python/cpython-3.11.*/bin/python3.11 /usr/local/bin/python3.11
# Bake connectors into the image so the cluster needs no Maven access.
RUN set -eu; cd /opt/spark/jars; for path in \
    org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.1/iceberg-spark-runtime-4.0_2.13-1.10.1 \
    org/apache/iceberg/iceberg-aws-bundle/1.10.1/iceberg-aws-bundle-1.10.1 \
    org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1 \
    software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6 \
    org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1 \
    org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1 \
    org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1 \
    org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0; do \
    curl --retry 3 -fsSLO "https://repo.maven.apache.org/maven2/$path.jar"; done
COPY jobs /opt/payments/jobs
COPY shared /opt/payments/shared
COPY sql /opt/payments/sql
COPY infra/spark/submit.sh infra/spark/spark-defaults.conf /opt/payments/infra/
USER 185

FROM apache/airflow:3.1.7-python3.11 AS airflow
COPY --from=base /opt/java/openjdk /opt/java/openjdk
COPY --from=base /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYTHONPATH=/opt/payments
COPY infra/spark/submit.sh infra/spark/spark-defaults.conf /opt/payments/infra/
COPY shared /opt/payments/shared
COPY dags /opt/airflow/dags
