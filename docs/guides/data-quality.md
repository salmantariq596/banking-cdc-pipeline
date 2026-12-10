# Data quality (Silver to Clean and Quarantine)

```bash
make silver DATE=2026-12-03    # first: typed change events
make quality DATE=2026-12-03   # then: validate, deduplicate, split
make test-spark                # includes the data quality tests
```

Outputs, all partitioned by `event_date`:

| Path | Content |
|---|---|
| `data/clean/<TABLE>/` | rows that passed every rule, same columns as Silver |
| `data/quarantine/<TABLE>/` | rows that failed, plus `dq_errors` (the names of the broken rules) |
| `data/dq/event_date=<DATE>/dq.json` | `failed_tables` (empty when the day passed) and per table: received, duplicates removed, accepted, rejected, acceptance %, rejected per rule |

Decisions and differences from the task text: [ADR-0009](../adr/0009-silver-quality-rules.md).

## Rules

Defined in `src/banking_cdc/quality/spec.py` and `data_quality.py`; they follow the source DDL.

- Required columns are present (text also non-empty).
- Allowed values: account type and status, transaction type and channel, transfer status.
- Currency is an active ISO 4217 code (after upper-casing).
- Timestamps are between 2000-01-01 and the end of the processed day.
- Amounts: transaction amount is not zero and its sign matches the type; transfer and reversal
  amounts are positive; credit limit and balance floor as in the source constraints.
- Links: transfer legs have a `transfer_id`; only reversals have `reversal_of_transaction_id`;
  `posting_date` is the date of `transaction_date`.
- Foreign keys exist in Silver: account to customer; transaction to account, transfer and the
  reversed transaction; transfer to both accounts; reversal to both transactions.

## Behaviour

- Redelivered copies of one change event are removed; distinct changes of one record are all kept.
- A rerun replaces that date's Clean and Quarantine partitions and the metrics file.
- The job exits with an error when a table rejects more than 5% of its rows (`--max-rejected-pct`),
  after writing everything, so a scheduler can stop the downstream load. Consumers of `data/clean`
  must check `failed_tables` in `dq.json`: the Clean files of a failed day exist.
- `dq.json` is removed before the first write and written last, so `make stage` refuses a half-written day.
- If the job dies while writing, some tables hold new output and others the previous run's: rerun.
- One run per day at a time: the job creates `data/dq/event_date=<DATE>/quality.lock` and removes
  it when it ends. A killed container can leave the file behind; make sure no run is active, then
  delete it.
- Text is trimmed except identifiers and keys (`customer_number`, the `*_reference` columns).
- Process Silver days in date order: a transaction whose account is only in a later, unprocessed
  day is rejected as an orphan. Reprocess the date once the parent day exists.
- Quarantine rows hold the same masked values as Silver; no clear PII.
