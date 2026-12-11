# 0019. Observability: Grafana over the warehouse and Prometheus

- Status: Proposed
- Date: 2026-12-12
- Amends: Task 28

## Context
Task 28 lists JMX and StatsD exporters, a Pushgateway, four custom metrics, four dashboards, four
alert rules, JSON logging and Loki. The stack runs on one laptop (about 6 GB for Docker), and the
pipeline already writes its health and reconciliation results to the warehouse (Tasks 17-23).

## Decisions
1. **Grafana reads the warehouse** through a read-only login `grafana` (a member of `analyst`, so no
   stored PII), for connector state, consumer lag samples, reconciliation results and fraud
   findings. This replaces custom Prometheus metrics for those facts: the data already exists and
   keeps its history.
2. **Prometheus** keeps the broker side (kafka-exporter): throughput and consumer-group lag, with
   alert rules for lag above 10,000 for 5 minutes and for the exporter being down.
3. **Three dashboards** are provisioned from files: CDC pipeline, Reconciliation, Fraud analysis.
4. **Not done**: the Data Quality dashboard (the quality job's counts are files in the lake, not in
   the warehouse), JMX, StatsD and Pushgateway exporters, Loki, and the alerts for connector state
   and reconciliation difference in Grafana. Those two are alerted by the Airflow monitoring DAG
   and the reconciliation alert channels instead. Logs are already one JSON object per line
   (`logging_setup`); Java services were not changed.

## Consequences
The dashboards need the warehouse up and, for lag history, the monitoring DAG unpaused. Task 28
stays open until the items under "Not done" are built or dropped by the maintainer.
