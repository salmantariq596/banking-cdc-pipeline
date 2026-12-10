# PySpark 4.1.4 (Java 17, Python 3.12) with the Kafka source connector and the PostgreSQL JDBC driver,
# jars verified by checksum.
FROM python:3.12.14-slim-bookworm

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==4.1.4 fastavro==1.14.0

# Versions match the spark-sql-kafka-0-10 4.1.4 POM.
# The jar directory depends on the installed Python path, so a cd is clearer than WORKDIR.
# hadolint ignore=DL3003
RUN jars="$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')/jars" \
    && cd "$jars" \
    && for path in \
        org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar \
        org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar \
        org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
        org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar \
        org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    ; do curl -fsSL --retry 5 --retry-delay 10 -O "https://repo1.maven.org/maven2/$path"; done \
    && printf '%s\n' \
        '94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710  spark-sql-kafka-0-10_2.13-4.1.4.jar' \
        'b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716  spark-token-provider-kafka-0-10_2.13-4.1.4.jar' \
        '7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9  kafka-clients-3.9.1.jar' \
        '5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef  commons-pool2-2.12.1.jar' \
        '9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881  postgresql-42.7.15.jar' \
        | sha256sum -c -

RUN useradd --create-home --uid 1000 spark && mkdir -p /data && chown spark /data
USER 1000
WORKDIR /app
ENV PYTHONPATH=/app/src
ENTRYPOINT ["spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/src/banking_cdc/bronze/ingest.py"]
