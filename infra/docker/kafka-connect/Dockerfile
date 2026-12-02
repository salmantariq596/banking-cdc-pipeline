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

# Maven Central occasionally drops a connection. Retry up to 5 times with backoff; the checksum
# is re-verified on every attempt, so a truncated or corrupted download is retried as well.
RUN set -eu; \
    url="https://repo1.maven.org/maven2/io/debezium/debezium-connector-sqlserver/${DEBEZIUM_VERSION}/debezium-connector-sqlserver-${DEBEZIUM_VERSION}-plugin.tar.gz"; \
    file=/tmp/debezium-sqlserver.tar.gz; \
    max_attempts=5; \
    attempt=1; \
    until wget -T 60 -O "$file" "$url" && echo "${DEBEZIUM_SHA256}  $file" | sha256sum -c -; do \
      if [ "$attempt" -ge "$max_attempts" ]; then \
        echo "Debezium download failed after $max_attempts attempts" >&2; \
        exit 1; \
      fi; \
      echo "Download attempt $attempt failed; retrying in $((attempt * 5))s" >&2; \
      rm -f "$file"; \
      sleep $((attempt * 5)); \
      attempt=$((attempt + 1)); \
    done; \
    mkdir -p /opt/connectors; \
    tar -xzf /tmp/debezium-sqlserver.tar.gz -C /opt/connectors; \
    rm -f /tmp/debezium-sqlserver.tar.gz

FROM confluentinc/cp-kafka-connect:8.4.1

# uid/gid 1000 is the image's non-root runtime user.
COPY --from=debezium --chown=1000:1000 /opt/connectors /opt/connectors
USER 1000
