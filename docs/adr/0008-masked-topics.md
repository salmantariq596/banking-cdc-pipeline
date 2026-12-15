# 0008. Masked CDC topics

- Status: Proposed
- Date: 2026-12-09
- Deciders: Salman Tariq
- Amends: Task 8; builds on ADR-0004

## Context
Task 8 hashes with a fixed salt, which ADR-0004 rejects. Its topic name,
`banking.dbo.customers.masked`, predates Debezium 3.x naming, and any name under
`banking.BankingDB.dbo.` is picked up by the Bronze job, which stops on an unknown table. Account
numbers live in `ACCOUNTS`, which the task does not mask. Kafka here has no authentication, so ACLs
cannot be enforced.

## Decision
1. Topics `banking.masked.CUSTOMERS` and `banking.masked.ACCOUNTS`, same keys and Avro types.
2. `full_name`, `national_id`, `address`: keyed HMAC-SHA256, the same value Bronze produces.
   `email`: `j***@e***.com`. `phone_number`, `account_number`: `****` and the last four (nothing under eight characters, or if the last four are not digits). An email that is not a plain
   address, or whose ending is not on a fixed list (`com`, `ae` and so on), becomes `***`.
   `date_of_birth`: null.
3. Fail closed: unlisted columns are masked (text) or nulled; a required non-text one stops the app.
4. A second main class in the `fraud-detection-streams` Maven project, run as its own service.
5. **Kafka ACLs are not implemented on the local broker.** They need SASL for every client and an authorizer.
   *Amended 2026-12-15:* the AWS reference (ADR-0018) uses MSK with IAM authentication, where
   access rules are IAM policies, not Kafka ACLs. `terraform/modules/msk` defines them: a
   masked reader (`banking.masked.*` only, consumer groups `analyst-*`) and an admin reader
   (every topic, groups `admin-*`), exported as `kafka_masked_reader_policy_arn` and
   `kafka_admin_reader_policy_arn` for the organisation's analyst and admin roles. Validated
   with `terraform validate`; never applied (no AWS account). The local stack stays open.

## Consequences
- On the local broker, anyone who can reach it can also read the unmasked source topics.
- Nothing stops another broker client writing to the masked topics, so do not rely on them as
  masked until ACLs restrict writers. Records already there stay: start those topics afresh then.
- Format-preserving masks reveal a few characters and are not unique, so do not join on them.
- `TRANSACTIONS` and the other topics have no masked copy.
- Keys are forwarded unchanged, so decode them by their embedded schema id; there is no `-key`
  subject for the masked topics.
- Masked emails, phones and dates differ from Bronze, which pseudonymizes them.
