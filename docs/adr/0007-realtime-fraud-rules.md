# 0007. Real-time fraud rules: definitions and state

- Status: Proposed
- Date: 2026-12-08
- Deciders: Salman Tariq
- Amends: Task 7, design review B16

## Context
R-13.2 says more than 5 transactions per hour; Task 7 says more than 5 transfers per 5 minutes. A
session window cannot hold a running mean and deviation. Debezium delivers at least once, and the
source topic is keyed by transaction, so one account's events arrive out of order.

## Decision
1. **Counted:** new `DEPOSIT`, `WITHDRAWAL` and `TRANSFER_DR` rows. Incoming transfer legs,
   reversals, updates and deletes are not customer behaviour. A transaction id counts once.
2. **Velocity:** more than 5 in any one-hour window containing the transaction (R-13.2), by
   transaction time. Looking only backwards missed a burst whose events arrived out of order.
3. **Anomaly:** amount size above mean + 3 standard deviations of the account's earlier history
   (Welford), once there are at least 10 transactions and some variation.
4. **Windows (R-13.7):** every alert carries 1 h, 24 h and 7 d counts. Only the 1 h count has a rule.
5. **Snapshot rows** build history and never raise alerts.
6. One processor with a per-account RocksDB store replaces separate windowed aggregations.
   Amounts use `BigDecimal`; the z-score in the alert is a ratio.
7. **Geographic rule (R-13.4):** not built, because the source has no location data.
8. Exactly-once (`exactly_once_v2`). A record that cannot be processed stops the app.

Thresholds live in `Rules.java` and can be set with `FRAUD_*` environment variables.

## Consequences
- Every transaction over the velocity limit raises its own alert, so consumers must group them.
- Arrival order can change which transaction of a burst carries the alert, and what history an
  anomaly is compared with.
- Reversed transactions stay in the history.
- Transaction ids are remembered for 14 days (at most 10,000 per account). A redelivery older than
  that, for example after a connector re-snapshot, enters the statistics again: reset the app then.
- Past 10,000 retained transactions an account's oldest ones are dropped, so its window counts are
  a lower bound. The velocity rule still fires; the counts in the alert are then incomplete.
- Rebuilding state from scratch needs the source topic, which keeps 7 days.
