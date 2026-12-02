# Kafka Connect worker = Confluent Connect (ships the Avro converter) + Debezium SQL Server connector.
# See docs/adr/0001-local-platform-and-versions.md.
#
# The Confluent 8.x images are built on UBI 9 Micro: no package manager, curl, tar or gzip.
# So the plugin is downloaded, checksum-verified and unpacked in a builder stage, then copied in.

FROM alpine:3.22.8 AS debezium

ARG DEBEZIUM_VERSION=3.7.1.Final
ARG DEBEZIUM_SHA256=4d2f78192067ba605ae612117e9cb77f780008f3bf34a0882ab4d818f6b73a05

# pipefail: a failed step inside a pipe must fail the build.
SHELL ["/bin/ash", "-o", "pipefail", "-c"]

RUN set -eux; \
    wget -q -O /tmp/debezium-sqlserver.tar.gz \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-sqlserver/${DEBEZIUM_VERSION}/debezium-connector-sqlserver-${DEBEZIUM_VERSION}-plugin.tar.gz"; \
    echo "${DEBEZIUM_SHA256}  /tmp/debezium-sqlserver.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/connectors; \
    tar -xzf /tmp/debezium-sqlserver.tar.gz -C /opt/connectors; \
    rm -f /tmp/debezium-sqlserver.tar.gz

FROM confluentinc/cp-kafka-connect:8.4.1

# uid/gid 1000 is the image's non-root runtime user.
COPY --from=debezium --chown=1000:1000 /opt/connectors /opt/connectors
USER 1000
