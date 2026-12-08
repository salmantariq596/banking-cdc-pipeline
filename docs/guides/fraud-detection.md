# Real-time fraud detection

A Kafka Streams app (`fraud-detection-streams/`) reads the `TRANSACTIONS` topic and writes alerts to
`banking.fraud.alerts`. Rules are defined in [ADR-0007](../adr/0007-realtime-fraud-rules.md).

## Run

With the stack up and the connector deployed:

```bash
make fraud         # builds (and unit tests) in Docker, then starts; no local Java needed
make fraud-alerts  # print alerts
docker logs -f banking-fraud-detection
```

On first start it reads the whole topic to build account history (about 4 minutes for 450,000
events here). It also raises alerts for past streamed transactions that broke a rule.

## Reset and rebuild

The app keeps its input position and account state in Kafka. Deleting only `banking.fraud.alerts`
does **not** bring old alerts back. To rebuild everything:

```bash
(
  set -euo pipefail  # stop at the first failure; the brackets keep your shell open
  kafka() { docker exec banking-kafka "$@" --bootstrap-server kafka:29092; }
  docker stop -t 60 banking-fraud-detection || true  # may already be gone

  # Input position first: if it cannot be deleted, no topic is touched.
  groups=$(kafka kafka-consumer-groups --list)
  if grep -qx fraud-detection <<<"$groups"; then
    kafka kafka-consumer-groups --delete --group fraud-detection | grep "was successful"
  fi

  topics=$(kafka kafka-topics --list)
  for topic in banking.fraud.alerts fraud-detection-by-account-repartition fraud-detection-account-activity-changelog; do
    if grep -qx "$topic" <<<"$topics"; then
      kafka kafka-topics --delete --topic "$topic"
    fi
  done

  docker rm -f banking-fraud-detection  # clears the local state
  make fraud
)
```

If anything fails, the app stays stopped: fix the cause and run the whole block again. It skips what
is already deleted. "The group is not empty" means its membership has not expired yet: wait a minute.

This rebuilds only from what the source topic still holds (7 days), so older history is lost.

## Alert fields

`account_id`, `transaction_id`, `rule_name` (`VELOCITY`, `ANOMALY`), `risk_score` (0-100),
`timestamp` (transaction time), `count_1h`, `count_24h`, `count_7d`, `z_score` (anomaly only).
Alerts carry no PII and no amounts. Read them with `isolation.level=read_committed`.

## Latency measured (single laptop broker)

- Commit in SQL Server to alert received: 0.4-1.7 s with a warmed-up consumer (R-13.5: under 5 s).
- Of that, transaction event to alert: mostly under 0.6 s. Task 7 asks for under 100 ms, which this
  does not meet.
