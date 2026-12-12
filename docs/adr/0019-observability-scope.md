# 0019. Observability: Grafana over the warehouse and Prometheus

- Status: Proposed (amended 2026-12-12, see the end)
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

## Amendment (2026-12-12): Data Quality dashboard, exporter, Loki, alerts
Built after the first version:
- **`pipeline-exporter`** (`banking_cdc.monitoring.exporter`, stdlib HTTP server + psycopg, read-only
  `grafana` login) serves `cdc_connector_up`, `cdc_connector_state`, `reconciliation_diff_pct`,
  `reconciliation_checks_failing`, `data_quality_acceptance_rate`, `data_quality_rejected_rows` and
  `pipeline_source_up`. Every scrape reads the current state, so nothing is pushed and nothing is
  lost on restart. This replaces the Pushgateway, which suits short jobs that push on exit, not
  state that already lives in the warehouse and the lake.
- **Recording rules** `cdc_events_processed_total`, `fraud_alerts_topic_end_offset` (renamed from the task's
  `fraud_alerts_generated_total`: it is a log-end offset and counts exactly-once markers) and
  `cdc_events_per_second`, derived from kafka-exporter offsets.
- **Alert rules**: connector down (critical, 30 s), reconciliation difference above 5 % (critical),
  any full-day reconciliation check not PASS in 7 days (critical; partial intraday runs are excluded by `vw_latest_rec_status`), acceptance below 90 % (warning), exporter
  source unreadable (warning), plus the two broker rules.
- **Dashboards** Data Quality and Logs (five in total).
- **Loki and Promtail** (container stdout, 14 days), in the opt-in `logging` profile: while they ran, the Kafka broker on this host was fenced and re-elected leaders repeatedly, and it settled when they were stopped (observed once, not isolated further). Python jobs log JSON already; the two Java apps
  now log JSON through Log4j2 (`log4j2.xml`, `JsonTemplateLayout`).

Still not built: JMX exporters for Kafka and Connect, a StatsD exporter for Airflow (Airflow 3 has
no Prometheus endpoint without extra configuration), and Grafana-managed alerting (Prometheus rules
are evaluated but no Alertmanager routes them anywhere; they appear in the Prometheus and Grafana UIs).
