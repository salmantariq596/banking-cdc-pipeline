# 0001. Local platform: KRaft Kafka, SQL Server 2022, Debezium on Confluent Connect

- Status: Accepted
- Date: 2026-12-03
- Deciders: Salman Tariq

## Context
The Task 1 scaffold used ZooKeeper-based Kafka (`cp-kafka:7.5.0`), `debezium/connect:2.4` and SQL
Server 2019. ZooKeeper was removed in Kafka 4.0 and Confluent 8.x is KRaft-only. The Debezium image
lacks the Confluent Avro converter the design requires, and Docker Hub `debezium/*` images are no
longer published. The stack must run on a 16 GB laptop (R-21.1, R-21.3).

## Options considered
1. Keep the scaffold versions: works short-term, but teaches a deprecated setup and Connect fails
   without extra jars.
2. Debezium image + manually added Avro jars: fragile (the Avro converter has many transitive jars).
3. Confluent `cp-kafka-connect` (ships Avro) + Debezium SQL Server plugin tarball from Maven Central.

## Decision
Option 3, with a single-node KRaft broker. Pinned versions: SQL Server `2022-CU28-ubuntu-22.04`,
Confluent Platform `8.4.1` (Kafka, Schema Registry, Connect), Debezium `3.7.1.Final`, PostgreSQL
`17.12`, Prometheus `v3.16.0`, kafka-exporter `v1.11.0`.

## Consequences
- One fewer container (no ZooKeeper); current Kafka operations knowledge.
- A small custom image to build (`infra/docker/kafka-connect/Dockerfile`).
- Version bumps go through Dependabot PRs (docker ecosystem) and are tested separately.
