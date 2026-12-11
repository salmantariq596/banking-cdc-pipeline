# Observability

Design: [ADR-0019](../adr/0019-observability-scope.md).

```bash
# GRAFANA_DB_PASSWORD and GRAFANA_ADMIN_PASSWORD in .env: letters and digits only
make up               # recreates postgres with the new variable; data is kept
make warehouse-init   # creates the read-only `grafana` login
make up-monitoring    # Prometheus, kafka-exporter and Grafana on http://localhost:3000 (GRAFANA_PORT)
```

Connector alerts need more than Grafana: run `make airflow`, unpause `monitoring_pipeline` in the
Airflow UI, and set at least one alert channel (`REC_SLACK_WEBHOOK_URL` or the `REC_SMTP_*` and
`REC_ALERT_TO` variables, see `.env.example`). With no channel set, a failure is only logged. Set the variables in `.env` before `make airflow`;
after changing them, recreate the container (`make airflow` again).

Sign in as `admin` with `GRAFANA_ADMIN_PASSWORD`. Dashboards (folder "General"): CDC pipeline,
Reconciliation, Fraud analysis. Consumer lag history appears once `monitoring_pipeline` has run and
the fraud and masking apps have committed offsets.

Prometheus (http://localhost:9090) holds the Kafka metrics and the rules in
`infra/monitoring/prometheus/alerts.yml`. To test the lag alert, stop a consumer and produce more
than 10,000 messages; it fires after 5 minutes.
