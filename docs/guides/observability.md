# Observability

Design: [ADR-0019](../adr/0019-observability-scope.md).

```bash
# GRAFANA_DB_PASSWORD and GRAFANA_ADMIN_PASSWORD in .env: letters and digits only
make up               # recreates postgres with the new variable; data is kept
make warehouse-init   # creates the read-only `grafana` login
make up-monitoring    # Prometheus, kafka-exporter, pipeline-exporter and Grafana
                      # on http://localhost:3000 (GRAFANA_PORT)
```

Connector alerts need more than Grafana: run `make airflow`, unpause `monitoring_pipeline` in the
Airflow UI, and set at least one alert channel (`REC_SLACK_WEBHOOK_URL` or the `REC_SMTP_*` and
`REC_ALERT_TO` variables, see `.env.example`). With no channel set, a failure is only logged. Set the variables in `.env` before `make airflow`;
after changing them, recreate the container (`make airflow` again). Alertmanager reads
`REC_SLACK_WEBHOOK_URL` only at startup (and only an `https://` URL): run `make up-monitoring`
again after changing it, because `make airflow` does not recreate Alertmanager.

Sign in as `admin` with `GRAFANA_ADMIN_PASSWORD`. Dashboards (folder "General"): CDC pipeline,
Reconciliation, Fraud analysis, Data Quality, Logs. Consumer lag history appears once `monitoring_pipeline` has run and
the fraud and masking apps have committed offsets.

Prometheus (http://localhost:9090) holds the Kafka metrics and the rules in
`infra/monitoring/prometheus/alerts.yml`. To test the lag alert, stop a consumer and produce more
than 10,000 messages; it fires after 5 minutes.

## Metrics and alerts (Task 28)

`pipeline-exporter` (port 9400 inside the network) reads the connector state from Kafka Connect, the
latest reconciliation results from the warehouse and the newest `dq.json` from the lake, on every
scrape. kafka-exporter offsets become `cdc_events_processed_total`, `fraud_alerts_topic_end_offset`
and `cdc_events_per_second` through `infra/monitoring/prometheus/recording.yml`.

| Alert | Condition | Severity |
|---|---|---|
| CdcConnectorDown | `cdc_connector_up == 0` for 30 s | critical |
| ReconciliationDifferenceHigh | `max(reconciliation_diff_pct) > 5` | critical |
| ReconciliationCheckFailing | a latest check of the last 7 days is not PASS | critical |
| DataQualityAcceptanceLow | `min(data_quality_acceptance_rate) < 90` | warning |
| KafkaConsumerLagHigh | lag above 10,000 for 5 minutes | warning |
| DataQualityReportStale | no verdict written for 48 h | warning |
| DataQualityReportMissing | no verdict exists at all for 1 h | warning |
| PipelineExporterSourceDown | the exporter cannot read a source | warning |

Limits: `ReconciliationCheckFailing` and the difference alert read only full-day results
(`vw_latest_rec_status`), so a failed intraday run does not trigger them; watch the Reconciliation
dashboard and the DAG alert for that. If a quality rerun fails after deleting its verdict, the
newest partition has no `dq.json` and the exporter reports the quality source down instead of
reusing an older day. `fraud_alerts_topic_end_offset` is a log-end offset: with exactly-once the
producer's transaction markers take offsets, so it can exceed the number of alerts.

Prometheus evaluates the rules and sends firing alerts to Alertmanager (http://localhost:9093),
which groups them by alert name and posts them to Slack when `REC_SLACK_WEBHOOK_URL` is set (the
same webhook as the reconciliation alerts; the container writes it to a private file, so it is not in
the config). Without it, alerts stay visible in Alertmanager and are not sent. E-mail is not routed
from Alertmanager; the Airflow DAG alerts and the reconciliation channels also notify a person.

Test the connector alert: `curl -X PUT localhost:8083/connectors/banking-sqlserver-connector/pause`,
watch http://localhost:9090/alerts (firing after about 55 s), then `.../resume`.

## Logs

`make up-logging` starts Loki and Promtail; they are opt-in because on the author's laptop (6 GB for Docker,
slow disk) running them next to Kafka made the broker miss heartbeats and re-elect leaders. Promtail ships the stdout of every container on `banking-network` to Loki. The Python jobs and the
two Java apps write one JSON object per line, so in Grafana (Explore, Loki) you can query
`{container="banking-pipeline-exporter", level="ERROR"} | json`. Retention is 14 days.
