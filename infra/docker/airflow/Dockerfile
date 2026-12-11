# Airflow with the pipeline's jobs: PySpark 4.1.4 and the Python package in one virtualenv, dbt in
# another, so neither has to agree with Airflow's own dependencies.
FROM apache/airflow:3.2.2-python3.12

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

USER root
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/pipeline /opt/dbt /data \
    && chown airflow /opt/pipeline /opt/dbt /data

USER airflow
RUN python -m venv /opt/pipeline/venv \
    && /opt/pipeline/venv/bin/pip install --no-cache-dir \
        pyspark==4.1.4 fastavro==1.14.0 faker==39.1.0 pymssql==2.4.6 \
        'confluent-kafka>=2.11,<3' psycopg[binary]==3.3.9 pyarrow==24.0.0 \
    && python -m venv /opt/dbt/venv \
    && /opt/dbt/venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0

# The PostgreSQL JDBC driver for the staging load, verified by checksum (same as the Spark image).
# hadolint ignore=DL3003
RUN cd /opt/pipeline/venv/lib/python3.12/site-packages/pyspark/jars \
    && curl -fsSL --retry 5 --retry-delay 10 -O \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    && echo '9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881  postgresql-42.7.15.jar' \
        | sha256sum -c -
