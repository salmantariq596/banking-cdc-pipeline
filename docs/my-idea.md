Project 4: Banking CDC and reconciliation pipeline

What to build: Simulate a core-banking system in PostgreSQL or SQL Server (accounts, customers, transactions, transfers, reversals; you know this domain from Vino). Capture every change with Debezium into Kafka and land it in a warehouse. Build SCD Type 2 customer history, a daily balance snapshot table, and a reconciliation job that proves the warehouse matches the source (counts, sums, balances). Add a simple rule-based fraud flag (for example, many transfers in a short window).

Concepts you prove: Change Data Capture, handling updates and deletes, slowly changing dimensions, reconciliation and auditability, idempotent upserts (MERGE), PII masking (account numbers, phone numbers).

Tools: SQL Server or PostgreSQL, Debezium, Kafka Connect, Kafka, dbt or Spark, Airflow.

Which jobs and companies: banks and fintechs (Emirates NBD, Al Rajhi, QNB, Tabby, Tamara), and any regulated industry. On your CV, this project plus your Vino experience tells a strong story: "I understand banking data from the API side and the data side."
