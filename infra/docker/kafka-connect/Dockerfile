# Kafka Connect worker = Confluent Connect (ships the Avro converter) + Debezium SQL Server connector.
# See docs/adr/0001-local-platform-and-versions.md.
FROM confluentinc/cp-kafka-connect:8.4.1

ARG DEBEZIUM_VERSION=3.7.1.Final
ARG DEBEZIUM_SHA256=4d2f78192067ba605ae612117e9cb77f780008f3bf34a0882ab4d818f6b73a05

# pipefail: a failed step inside a pipe must fail the build.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

USER root
RUN set -eux; \
    mkdir -p /opt/connectors; \
    curl -fsSL -o /tmp/debezium-sqlserver.tar.gz \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-sqlserver/${DEBEZIUM_VERSION}/debezium-connector-sqlserver-${DEBEZIUM_VERSION}-plugin.tar.gz"; \
    echo "${DEBEZIUM_SHA256}  /tmp/debezium-sqlserver.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/debezium-sqlserver.tar.gz -C /opt/connectors; \
    rm -f /tmp/debezium-sqlserver.tar.gz; \
    chown -R appuser:appuser /opt/connectors
USER appuser
