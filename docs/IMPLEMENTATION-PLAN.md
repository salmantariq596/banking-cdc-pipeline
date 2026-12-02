# Banking CDC and Reconciliation Pipeline - Complete Implementation Plan

## 📑 Table of Contents
- [Problem Statement](#problem-statement)
- [Requirements](#requirements)
- [Technology Stack & Architecture](#technology-stack--architecture)
- [Data Models](#data-models)
- [Project Structure](#project-structure)
- [Implementation Tasks](#implementation-tasks)
- [Timeline & Effort](#timeline--effort)
- [Success Criteria](#success-criteria)
- [Resources](#resources)

---

## 🎯 Problem Statement

Build an **end-to-end Change Data Capture (CDC) pipeline** that:
- Simulates a core banking system with realistic data
- Captures all database changes in real-time using Debezium
- Processes data through streaming (Kafka Streams) and batch (Spark/dbt) architectures
- Maintains historical data integrity with SCD Type 2
- Implements multi-layered reconciliation (4 layers)
- Demonstrates both static and dynamic PII masking
- Includes fraud detection (hybrid: stream + batch)
- Proves enterprise-grade data engineering patterns used in regulated industries

**Business Value:**
- Portfolio project targeting banks and fintechs (Emirates NBD, Al Rajhi, QNB, Tabby, Tamara)
- Demonstrates real-time data integration capabilities
- Proves data integrity and auditability for regulatory compliance
- Shows ability to handle sensitive PII data appropriately
- Implements fraud detection patterns used in production banking systems

---

## 📋 Requirements

### Functional Requirements

| # | Requirement | Description |
|---|-------------|-------------|
| 1 | **Core Banking Simulation** | SQL Server with accounts, customers, transactions, transfers, reversals |
| 2 | **Change Data Capture** | Debezium capturing all DB changes to Kafka topics |
| 3 | **Data Warehousing** | PostgreSQL with Snowflake design patterns (staging → intermediate → marts) |
| 4 | **Historical Tracking** | SCD Type 2 for customer dimension with effective dates |
| 5 | **Daily Snapshots** | Point-in-time balance snapshot tables |
| 6 | **Multi-Layer Reconciliation** | 4 layers: Source→CDC, CDC→Landing, Landing→Warehouse, Balance Proof |
| 7 | **Fraud Detection** | Hybrid approach (real-time stream + batch analysis) |
| 8 | **PII Masking** | Static (CDC-level hash) + Dynamic (query-level views) |
| 9 | **Idempotency** | MERGE-based upserts to handle replay scenarios |
| 10 | **Progressive Complexity** | Start simple, add advanced features incrementally |

### Non-Functional Requirements

| Category | Requirement |
|----------|-------------|
| **Modularity** | Clear separation: source, CDC, streaming, batch, warehouse layers |
| **Observability** | Logging, metrics, monitoring at each layer (Prometheus + Grafana) |
| **Testability** | Unit tests, integration tests, performance tests |
| **Cloud-Ready** | Local Docker development, cloud deployment patterns |
| **Performance** | 1000+ TPS throughput, <5 min end-to-end latency |
| **Data Quality** | >95% acceptance rate with automated checks |
| **Documentation** | README, architecture diagrams, runbooks |

---

## 🏗️ Technology Stack & Architecture

### Technology Stack

| Component | Technology | Justification |
|-----------|-----------|---------------|
| **Source Database** | SQL Server 2019+ | Banking industry standard, native CDC support |
| **CDC Tool** | Debezium SQL Server Connector | Mature, proven, strong community support |
| **Message Broker** | Apache Kafka + Kafka Connect | De facto standard for event streaming |
| **Stream Processing** | Kafka Streams | Native integration, lightweight, stateful |
| **Batch Processing** | Apache Spark (PySpark) | Heavy transformations, large-scale data |
| **Analytics Transform** | dbt Core | SQL-based, testable, version-controlled |
| **Orchestration** | Apache Airflow | Industry standard, flexible, Python-based |
| **Target Warehouse** | PostgreSQL | Local dev, Snowflake design patterns |
| **Containerization** | Docker Compose | Local development and testing |
| **Monitoring** | Prometheus + Grafana | Open-source, flexible metrics |

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     BANKING CDC & RECONCILIATION PIPELINE                    │
└─────────────────────────────────────────────────────────────────────────────┘

                            ┌──────────────────┐
                            │   SQL SERVER     │
                            │  Core Banking    │
                            │  - customers     │
                            │  - accounts      │
                            │  - transactions  │
                            │  - transfers     │
                            │  - reversals     │
                            └────────┬─────────┘
                                     │ CDC Events
                                     ▼
                            ┌──────────────────┐
                            │   DEBEZIUM       │
                            │   Connector      │
                            └────────┬─────────┘
                                     │
                                     ▼
                   ┌──────────────────────────────────────┐
                   │          KAFKA TOPICS                │
                   │  - banking.dbo.customers             │
                   │  - banking.dbo.accounts              │
                   │  - banking.dbo.transactions          │
                   │  - banking.dbo.transfers             │
                   │  - banking.dbo.reversals             │
                   └────────┬─────────────────────────────┘
                            │
              ┌─────────────┴───────────────┐
              │                             │
              ▼                             ▼
   ┌──────────────────┐          ┌────────────────────┐
   │  KAFKA STREAMS   │          │  KAFKA CONNECT     │
   │  - Fraud Rules   │          │  - File Sink       │
   │  - PII Masking   │          │  - Landing Zone    │
   └──────────────────┘          └────────┬───────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │  BRONZE LAYER   │
                                 │  (Parquet Files)│
                                 └────────┬────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │   SPARK JOBS    │
                                 │  - CDC Process  │
                                 │  - Data Quality │
                                 │  - Cleansing    │
                                 └────────┬────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │  SILVER LAYER   │
                                 │  (Clean Data)   │
                                 └────────┬────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │  POSTGRESQL     │
                                 │  - staging.*    │
                                 └────────┬────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │   DBT MODELS    │
                                 │  - staging      │
                                 │  - intermediate │
                                 │  - marts        │
                                 └────────┬────────┘
                                          │
                                          ▼
                                 ┌─────────────────┐
                                 │   GOLD LAYER    │
                                 │  - dim_customer │
                                 │  - dim_account  │
                                 │  - fct_trans    │
                                 │  - fct_balances │
                                 └─────────────────┘

                   ┌────────────────────────────┐
                   │   APACHE AIRFLOW           │
                   │  Orchestrates:             │
                   │  - Spark jobs              │
                   │  - dbt runs                │
                   │  - Reconciliation          │
                   │  - Monitoring              │
                   └────────────────────────────┘

                   ┌────────────────────────────┐
                   │  PROMETHEUS + GRAFANA      │
                   │  - Metrics Collection      │
                   │  - Dashboards              │
                   │  - Alerting                │
                   └────────────────────────────┘
```

### Design Patterns

1. **Lambda Architecture**: Stream (Kafka Streams) + Batch (Spark/dbt) layers
2. **Medallion Architecture**: Bronze (raw CDC) → Silver (cleaned) → Gold (business marts)
3. **SCD Type 2**: Effective dating with start_date, end_date, is_current flag
4. **Idempotent Upserts**: MERGE statements with business keys
5. **Schema Evolution**: Debezium schema registry integration

---

## 📊 Data Models

### Source System (SQL Server)

```sql
-- CUSTOMERS
customer_id (PK)
customer_number (UK)
full_name
email
phone_number
national_id
date_of_birth
address
created_at
updated_at

-- ACCOUNTS
account_id (PK)
account_number (UK)
customer_id (FK)
account_type (savings, current, credit)
currency
current_balance
status
opened_at
updated_at

-- TRANSACTIONS
transaction_id (PK)
transaction_reference (UK)
account_id (FK)
transaction_type (deposit, withdrawal, fee, interest)
amount
balance_after
transaction_date
posting_date
description
channel

-- TRANSFERS
transfer_id (PK)
transfer_reference (UK)
source_account_id (FK)
target_account_id (FK)
amount
currency
initiated_at
completed_at
status
description

-- REVERSALS
reversal_id (PK)
reversal_reference (UK)
original_transaction_id (FK)
amount
reversed_at
reason
approved_by
```

### Warehouse Model (PostgreSQL - Star Schema)

```sql
-- DIMENSION: Customer (SCD Type 2)
customer_key (Surrogate PK)
customer_id (Natural Key)
customer_number
full_name
email_masked
phone_number_masked
date_of_birth
address
effective_start_date
effective_end_date
is_current
dw_insert_timestamp
dw_update_timestamp

-- DIMENSION: Account
account_key (Surrogate PK)
account_id (Natural Key)
account_number_masked
customer_key (FK)
account_type
currency
status
opened_at
account_age_days

-- DIMENSION: Date
date_key (PK)
date_actual
day_of_week
day_of_month
week_of_year
month_number
month_name
quarter
year
is_weekend
is_holiday

-- FACT: Transactions
transaction_key (Surrogate PK)
transaction_id (Natural Key)
account_key (FK)
customer_key (FK)
transaction_date_key (FK)
transaction_type
amount
balance_after
is_reversal
is_fraud_flagged
channel

-- FACT: Daily Balances (Snapshot)
balance_key (Surrogate PK)
account_key (FK)
date_key (FK)
opening_balance
closing_balance
total_debits
total_credits
transaction_count
```

---

## 📁 Project Structure

```
banking-cdc-pipeline/
├── README.md
├── Makefile
├── .env.example
├── .gitignore
│
├── docker/
│   ├── docker-compose.yml
│   ├── sqlserver/
│   │   ├── Dockerfile
│   │   └── init-scripts/
│   ├── kafka/
│   │   └── connect/
│   │       └── debezium-connector-config.json
│   ├── spark/
│   │   └── Dockerfile
│   └── airflow/
│       └── Dockerfile
│
├── source-db/
│   ├── schema/
│   │   ├── 01_create_tables.sql
│   │   ├── 02_enable_cdc.sql
│   │   └── 03_create_indexes.sql
│   └── data-generator/
│       ├── requirements.txt
│       ├── generate_customers.py
│       ├── generate_accounts.py
│       ├── generate_transactions.py
│       └── simulate_banking_activity.py
│
├── kafka-streams/
│   ├── fraud-detection/
│   │   ├── src/main/java/
│   │   │   └── com/banking/fraud/
│   │   │       ├── FraudDetectionStream.java
│   │   │       ├── FraudRule.java
│   │   │       └── AlertProducer.java
│   │   └── pom.xml
│   └── pii-masking/
│       └── MaskingUDF.java
│
├── spark-jobs/
│   ├── landing_to_silver/
│   │   ├── cdc_processor.py
│   │   ├── pii_static_masking.py
│   │   └── data_quality_checks.py
│   ├── silver_to_warehouse/
│   │   ├── load_dimensions.py
│   │   └── load_facts.py
│   ├── common/
│   │   ├── spark_utils.py
│   │   ├── data_quality.py
│   │   └── config.py
│   └── requirements.txt
│
├── dbt-project/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   ├── stg_customers.sql
│   │   │   ├── stg_accounts.sql
│   │   │   ├── stg_transactions.sql
│   │   │   ├── stg_transfers.sql
│   │   │   └── stg_reversals.sql
│   │   ├── intermediate/
│   │   │   ├── int_customer_scd2.sql
│   │   │   ├── int_transaction_enriched.sql
│   │   │   └── int_account_summary.sql
│   │   ├── marts/
│   │   │   ├── dim_customer.sql
│   │   │   ├── dim_account.sql
│   │   │   ├── dim_date.sql
│   │   │   ├── fct_transactions.sql
│   │   │   ├── fct_transfers.sql
│   │   │   ├── fct_daily_balances.sql
│   │   │   └── secure/
│   │   │       ├── dim_customer_masked.sql
│   │   │       └── dim_account_masked.sql
│   │   └── reconciliation/
│   │       └── rec_balance_proof.sql
│   ├── tests/
│   ├── macros/
│   │   ├── generate_surrogate_key.sql
│   │   ├── scd2_merge.sql
│   │   └── apply_pii_mask.sql
│   └── dbt_project.yml
│
├── airflow/
│   ├── dags/
│   │   ├── daily_cdc_pipeline.py
│   │   ├── reconciliation_pipeline.py
│   │   ├── fraud_batch_analysis.py
│   │   └── monitoring_pipeline.py
│   ├── plugins/
│   │   └── custom_operators/
│   └── config/
│
├── reconciliation/
│   ├── layer1_source_cdc.py
│   ├── layer2_cdc_landing.py
│   ├── layer3_landing_warehouse.py
│   ├── layer4_balance_proof.py
│   └── common/
│       └── rec_utils.py
│
├── monitoring/
│   ├── prometheus/
│   │   └── prometheus.yml
│   └── grafana/
│       └── dashboards/
│           ├── cdc_pipeline_overview.json
│           ├── data_quality.json
│           ├── reconciliation.json
│           └── fraud_detection.json
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── performance/
│
└── docs/
    ├── architecture.md
    ├── setup-guide.md
    ├── runbook.md
    ├── developer-guide.md
    └── IMPLEMENTATION-PLAN.md (this file)
```

---

## 🚀 Implementation Tasks

### Phase 1: Foundation & Core Banking System (18 hours)

#### Task 1: Project Setup and Infrastructure Bootstrap (4 hours)

**Objective**: Set up foundational project structure and Docker Compose environment

**Steps**:
1. Create project directory structure
2. Initialize Git repository with `.gitignore`
3. Create Docker Compose file with services:
   - SQL Server 2019
   - Zookeeper
   - Kafka broker
   - Schema Registry
   - Kafka Connect
   - PostgreSQL (warehouse)
4. Configure networks and volumes
5. Create `.env.example` with environment variables
6. Create `Makefile` with commands: up, down, logs, clean

**Acceptance Criteria**:
- ✅ All Docker containers start successfully
- ✅ Services can communicate
- ✅ Volumes persist data
- ✅ `make up` brings entire stack online

**Testing**:
```bash
make up
docker ps  # All services healthy
```

---

#### Task 2: SQL Server Core Banking Schema (6 hours)

**Objective**: Design and implement source banking database schema with CDC enabled

**Steps**:
1. Create `01_create_tables.sql`:
   - CUSTOMERS, ACCOUNTS, TRANSACTIONS, TRANSFERS, REVERSALS tables
   - Primary keys, foreign keys, unique constraints
2. Create `02_enable_cdc.sql`:
   - Enable CDC on SQL Server instance
   - Enable CDC on each table
   - Configure CDC retention
3. Create `03_create_indexes.sql`:
   - Indexes on business keys
   - Foreign key indexes
4. Create stored procedures:
   - `sp_process_transaction`
   - `sp_process_transfer`
   - `sp_create_account`

**Acceptance Criteria**:
- ✅ All tables created with constraints
- ✅ CDC enabled (verify with `sys.change_tracking_tables`)
- ✅ Stored procedures execute successfully
- ✅ Foreign key relationships enforced

**Testing**:
```sql
-- Verify CDC enabled
SELECT name, is_tracked_by_cdc
FROM sys.tables
WHERE is_tracked_by_cdc = 1;
```

---

#### Task 3: Banking Data Generator (8 hours)

**Objective**: Build Python scripts to generate realistic banking test data

**Steps**:
1. Create `generate_customers.py`:
   - Use Faker library
   - Generate 10,000 customers
   - Realistic names, emails, phone numbers, addresses
2. Create `generate_accounts.py`:
   - 2-3 accounts per customer
   - Mix of types (savings, current, credit)
   - Different currencies
3. Create `generate_transactions.py`:
   - Initial 90-day history
   - Realistic patterns
4. Create `simulate_banking_activity.py`:
   - Continuous simulation
   - Configurable TPS
   - Transactions, transfers, reversals
   - Customer updates (for SCD testing)

**Acceptance Criteria**:
- ✅ 10,000 customers generated
- ✅ 20,000-30,000 accounts created
- ✅ Initial transaction history populated
- ✅ Simulation runs continuously
- ✅ No orphaned records

**Testing**:
```bash
python generate_customers.py
python generate_accounts.py
python simulate_banking_activity.py --tps 10
```

---

### Phase 2: CDC Pipeline - Bronze Layer (17 hours)

#### Task 4: Debezium SQL Server Connector Configuration (6 hours)

**Objective**: Set up Debezium to capture changes from SQL Server

**Steps**:
1. Create Debezium connector config JSON:
   - SQL Server connection details
   - Table whitelist
   - Snapshot mode: `initial`
   - Avro converter with Schema Registry
   - Topic naming: `banking.dbo.<table>`
2. Deploy connector via Kafka Connect REST API
3. Configure tombstones for deletes
4. Set performance parameters

**Acceptance Criteria**:
- ✅ Connector deployed successfully
- ✅ Kafka topics created
- ✅ Initial snapshot completed
- ✅ CDC events flowing
- ✅ Schema Registry has Avro schemas

**Testing**:
```bash
# Deploy
curl -X POST -H "Content-Type: application/json" \
  --data @debezium-connector-config.json \
  http://localhost:8083/connectors

# Verify
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic banking.dbo.customers --from-beginning
```

---

#### Task 5: Landing Zone - Kafka to Object Storage Sink (5 hours)

**Objective**: Persist Kafka CDC events to file-based landing zone

**Steps**:
1. Create landing directory structure:
   ```
   landing/bronze/banking/<table>/year=YYYY/month=MM/day=DD/
   ```
2. Configure Kafka Connect File/S3 Sink:
   - Parquet format
   - Date-based partitioning
   - File rotation (100MB or 1 hour)
3. Configure schema evolution
4. Set compression (Snappy)

**Acceptance Criteria**:
- ✅ Parquet files created
- ✅ Proper date partitioning
- ✅ Files contain CDC envelope
- ✅ Schema preserved
- ✅ File rotation working

**Testing**:
```bash
tree landing/bronze/banking/
parquet-tools head landing/bronze/banking/customers/year=2024/month=01/day=15/file.parquet
```

---

#### Task 6: Reconciliation Layer 1 - Source to CDC (6 hours)

**Objective**: Verify CDC completeness by comparing source DB with Kafka

**Steps**:
1. Create Python script `layer1_source_cdc.py`
2. Query SQL Server CDC change tables for counts
3. Query Kafka Consumer API for message counts
4. Compare and identify gaps
5. Store results in PostgreSQL reconciliation table
6. Generate report (JSON/CSV)

**Acceptance Criteria**:
- ✅ Script queries both source and Kafka
- ✅ Counts match
- ✅ Results logged to database
- ✅ Report generated

**Testing**:
```bash
python reconciliation/layer1_source_cdc.py --date 2024-01-15
```

---

### Phase 3: Stream Processing - Real-Time Fraud Detection (16 hours)

#### Task 7: Kafka Streams Topology for Fraud Detection (10 hours)

**Objective**: Implement real-time fraud detection rules

**Steps**:
1. Create Kafka Streams Java application
2. Set up topology:
   - Source: transactions, transfers topics
   - KTable for accounts/customers (state)
3. Implement fraud rules:
   - **Rule 1**: >5 transfers in 5-min window
   - **Rule 2**: Transaction >3x 30-day average
   - **Rule 3**: Geographic anomaly (channel-based)
4. Use windowed aggregations
5. Maintain RocksDB state
6. Publish to `banking.fraud.alerts` topic

**Acceptance Criteria**:
- ✅ Kafka Streams app starts
- ✅ All fraud rules implemented
- ✅ Alerts published
- ✅ State stores working
- ✅ <100ms processing latency

**Testing**:
```bash
mvn clean package
java -jar target/fraud-detection-1.0.jar
python simulate_fraud_patterns.py
```

---

#### Task 8: PII Masking UDF for Kafka Streams (6 hours)

**Objective**: Implement static PII masking at stream level

**Steps**:
1. Create Kafka Streams UDF for masking
2. Implement masking functions:
   - Account numbers: `****1234`
   - Phone: SHA-256 hash
   - National ID: SHA-256 hash
   - Email: Tokenize `a***@example.com`
3. Apply to customer CDC stream
4. Create two topics: original + masked
5. Configure Kafka ACLs

**Acceptance Criteria**:
- ✅ Masking UDF works
- ✅ Masked data in separate topic
- ✅ Hashing is deterministic
- ✅ Original data preserved
- ✅ ACLs configured

**Testing**:
```bash
# Compare topics
kafka-console-consumer --topic banking.dbo.customers --max-messages 1
kafka-console-consumer --topic banking.dbo.customers.masked --max-messages 1
```

---

### Phase 4: Batch Processing - Silver Layer (22 hours)

#### Task 9: Spark Job - CDC Event Processing (8 hours)

**Objective**: Process CDC events from landing zone

**Steps**:
1. Create PySpark job `cdc_processor.py`
2. Read Parquet from bronze layer
3. Parse Debezium envelope (before, after, op, ts_ms)
4. Handle operation types: c, u, d, r
5. Flatten nested structure
6. Add processing metadata
7. Write to Silver layer (Delta/Parquet)
8. Implement incremental processing with watermarking

**Acceptance Criteria**:
- ✅ Processes all CDC event types
- ✅ Flattened data in Silver layer
- ✅ Metadata columns added
- ✅ Incremental processing works
- ✅ 10k events/second throughput

**Testing**:
```bash
spark-submit spark-jobs/landing_to_silver/cdc_processor.py --date 2024-01-15
```

---

#### Task 10: Spark Job - Data Quality and Cleansing (8 hours)

**Objective**: Apply data quality rules and cleansing

**Steps**:
1. Create PySpark job with Great Expectations
2. Define data quality rules:
   - NOT NULL checks
   - Balance >= 0
   - Future dates check
   - Referential integrity
   - Valid enum values
3. Quarantine invalid records with reasons
4. Apply cleansing:
   - Standardize phone numbers
   - Trim whitespace
   - Uppercase account numbers
5. Deduplicate on business keys
6. Calculate DQ metrics
7. Write to `silver/clean/`

**Acceptance Criteria**:
- ✅ All DQ rules implemented
- ✅ Invalid records quarantined
- ✅ Cleansing applied
- ✅ Metrics calculated
- ✅ >95% acceptance rate

**Testing**:
```python
pytest tests/unit/test_data_quality.py
```

---

#### Task 11: Spark Job - Load to Warehouse Staging (6 hours)

**Objective**: Load cleansed Silver data into PostgreSQL

**Steps**:
1. Create PySpark job `silver_to_warehouse.py`
2. Connect to PostgreSQL via JDBC
3. Create staging schema and tables
4. Implement MERGE (upsert) strategy
5. Add audit columns
6. Handle late-arriving data
7. Optimize with batch inserts and indexing

**Acceptance Criteria**:
- ✅ Data loaded to PostgreSQL staging
- ✅ Upsert works (no duplicates)
- ✅ Late-arriving data handled
- ✅ Audit columns populated
- ✅ Loads 100k records in <2 min

**Testing**:
```bash
spark-submit spark-jobs/silver_to_warehouse/load_dimensions.py
psql -h localhost -U warehouse_user -d banking_dw
```

---

### Phase 5: Data Warehouse - Gold Layer with dbt (41 hours)

#### Task 12: dbt Project Setup and Staging Models (6 hours)

**Objective**: Initialize dbt project with Snowflake-style architecture

**Steps**:
1. Initialize: `dbt init banking_analytics`
2. Configure `profiles.yml` for PostgreSQL
3. Configure `dbt_project.yml` (materialization, schema)
4. Create source definitions in `sources.yml`
5. Create staging models:
   - `stg_customers.sql`
   - `stg_accounts.sql`
   - `stg_transactions.sql`
6. Add dbt tests: unique, not_null, relationships
7. Add documentation in `schema.yml`

**Acceptance Criteria**:
- ✅ dbt project initialized
- ✅ PostgreSQL connection working
- ✅ Staging models build
- ✅ dbt tests pass
- ✅ Docs generated

**Testing**:
```bash
dbt debug
dbt run --models staging
dbt test
dbt docs generate && dbt docs serve
```

---

#### Task 13: dbt SCD Type 2 Implementation for Customer Dimension (10 hours)

**Objective**: Build slowly changing dimension tracking customer changes

**Steps**:
1. Create intermediate model `int_customer_scd2.sql`
2. Implement SCD Type 2 logic:
   - Add `customer_key` (surrogate key)
   - Add `effective_start_date`, `effective_end_date`, `is_current`
   - Track changes in: name, email, phone, address
3. Use dbt incremental materialization with merge
4. Set `unique_key = ['customer_id', 'effective_start_date']`
5. Create reusable macro `scd2_merge.sql`
6. Handle edge cases: late arrivals, out-of-order updates

**Acceptance Criteria**:
- ✅ SCD Type 2 logic correct
- ✅ Customer changes tracked with dates
- ✅ Incremental builds work
- ✅ Multiple versions for changed customers
- ✅ dbt tests pass

**Testing**:
```sql
-- Update customer
UPDATE staging.stg_customers_raw SET full_name = 'New Name' WHERE customer_id = 123;

-- Run dbt
dbt run --models int_customer_scd2

-- Verify versions
SELECT * FROM analytics.int_customer_scd2 WHERE customer_id = 123 ORDER BY effective_start_date;
```

---

#### Task 14: dbt Dimension and Fact Models (8 hours)

**Objective**: Build final dimension and fact tables

**Steps**:
1. Create `dim_customer.sql` from SCD2 model
2. Create `dim_account.sql` with account attributes
3. Create `dim_date.sql` (2020-2030)
4. Create `fct_transactions.sql`:
   - Grain: one row per transaction
   - FKs: customer_key, account_key, date_key
   - Measures: amount, balance_after
   - Flags: is_reversal, is_fraud_flagged
5. Create `fct_transfers.sql`
6. Apply star schema design

**Acceptance Criteria**:
- ✅ All dimensions built
- ✅ Facts join correctly to dimensions
- ✅ Referential integrity maintained
- ✅ dbt tests pass
- ✅ Query performance acceptable

**Testing**:
```sql
-- Test star schema
SELECT c.full_name, a.account_number, SUM(f.amount)
FROM analytics.fct_transactions f
JOIN analytics.dim_customer c ON f.customer_key = c.customer_key
JOIN analytics.dim_account a ON f.account_key = a.account_key
WHERE c.is_current = TRUE
GROUP BY 1, 2;
```

---

#### Task 15: dbt Daily Balance Snapshot Model (6 hours)

**Objective**: Create point-in-time daily balance snapshot

**Steps**:
1. Create `fct_daily_balances.sql`
2. Implement snapshot strategy:
   - Grain: one row per account per day
   - Calculate EOD balance from transactions
   - Handle accounts with no activity (carry forward)
   - Add: opening_balance, closing_balance, total_debits, total_credits, transaction_count
3. Use dbt incremental model
4. Use window functions for balance calculations
5. Add dbt test: `closing_balance = opening_balance + credits - debits`

**Acceptance Criteria**:
- ✅ Daily balances calculated correctly
- ✅ Inactive accounts handled
- ✅ Incremental builds work
- ✅ Balance reconciliation test passes
- ✅ Builds in <5 min for 1M transactions

**Testing**:
```sql
-- Verify balance continuity
SELECT * FROM analytics.fct_daily_balances WHERE account_key = 100 ORDER BY balance_date;

-- Run dbt test
dbt test --models fct_daily_balances
```

---

#### Task 16: Dynamic PII Masking Views (5 hours)

**Objective**: Implement query-level PII masking using PostgreSQL views

**Steps**:
1. Create masked views in `models/marts/secure/`
2. Create `dim_customer_masked.sql`:
   ```sql
   CASE
     WHEN current_user IN ('admin_role') THEN email
     ELSE REGEXP_REPLACE(email, '(.{1})(.*)(@.*)', '\1***\3')
   END as email
   ```
3. Create `dim_account_masked.sql` (mask account number)
4. Create dbt macro `apply_pii_mask.sql`
5. Configure PostgreSQL roles: `analyst_role`, `admin_role`
6. Grant permissions

**Acceptance Criteria**:
- ✅ Masked views created
- ✅ Role-based masking works
- ✅ Analysts see masked data
- ✅ Admins see full data
- ✅ No performance overhead

**Testing**:
```sql
-- Test as analyst
SET ROLE analyst_role;
SELECT * FROM analytics.dim_customer_masked LIMIT 10;

-- Test as admin
SET ROLE admin_role;
SELECT * FROM analytics.dim_customer_masked LIMIT 10;
```

---

### Phase 6: Reconciliation Framework (26 hours)

#### Task 17: Reconciliation Layer 2 - CDC to Landing (6 hours)

**Objective**: Verify message delivery from Kafka to landing zone

**Steps**:
1. Create `layer2_cdc_landing.py`
2. Query Kafka offsets using AdminClient
3. Count records in Parquet files using PyArrow
4. Group by partition and date
5. Identify missing partitions
6. Store in `warehouse.reconciliation.cdc_to_landing`
7. Generate exception report

**Acceptance Criteria**:
- ✅ Kafka offsets queried correctly
- ✅ Parquet counts accurate
- ✅ Per-partition breakdown
- ✅ Missing data identified
- ✅ Results logged

**Testing**:
```bash
python reconciliation/layer2_cdc_landing.py --date 2024-01-15
```

---

#### Task 18: Reconciliation Layer 3 - Landing to Warehouse (6 hours)

**Objective**: Verify transformation accuracy

**Steps**:
1. Create `layer3_landing_warehouse.py`
2. Count records in Silver layer
3. Count records in warehouse staging
4. Compare and identify gaps
5. Check quarantine table
6. Calculate acceptance rate
7. Log to `warehouse.reconciliation.landing_to_warehouse`

**Acceptance Criteria**:
- ✅ Counts match
- ✅ Quarantine accounted for
- ✅ Acceptance rate >95%
- ✅ Gaps reported
- ✅ Tracked over time

**Testing**:
```bash
python reconciliation/layer3_landing_warehouse.py --date 2024-01-15
```

---

#### Task 19: Reconciliation Layer 4 - Balance Proof (8 hours)

**Objective**: Prove warehouse matches source balances

**Steps**:
1. Create dbt model `rec_balance_proof.sql`
2. Calculate balances from source (SQL Server)
3. Calculate balances from warehouse
4. Compare balances:
   ```sql
   SELECT
     account_id,
     source_balance,
     warehouse_balance,
     source_balance - warehouse_balance as difference
   FROM comparison
   ```
5. Root cause analysis for discrepancies
6. Add dbt test: `balance_difference = 0`

**Acceptance Criteria**:
- ✅ Balance proof model runs
- ✅ All accounts reconcile
- ✅ Discrepancies identified
- ✅ dbt test passes
- ✅ Report materialized

**Testing**:
```bash
dbt run --models rec_balance_proof
dbt test --models rec_balance_proof
```

---

#### Task 20: Reconciliation Audit Trail and Alerting (6 hours)

**Objective**: Build comprehensive reconciliation tracking

**Steps**:
1. Create PostgreSQL schema `reconciliation`:
   - `rec_runs` table
   - `rec_results` table
   - `rec_exceptions` table
2. Create dashboard views
3. Implement alerting:
   - Slack/email notifications
   - Thresholds: >1% = warning, >5% = critical
4. Create `rec_alerting.py` module
5. Add retention policy

**Acceptance Criteria**:
- ✅ Audit trail tables created
- ✅ All results tracked
- ✅ Dashboard views functional
- ✅ Alerting works
- ✅ Historical trends visible

**Testing**:
```bash
python tests/create_test_discrepancy.py
python reconciliation/layer4_balance_proof.py
# Check Slack/email
```

---

### Phase 7: Orchestration with Airflow (30 hours)

#### Task 21: Airflow Setup and DAG Structure (6 hours)

**Objective**: Set up Airflow with best practices

**Steps**:
1. Configure Airflow in Docker Compose:
   - Webserver, Scheduler, Worker, Metadata DB, Redis
2. Create `airflow/dags/` structure
3. Set up connections: PostgreSQL (source & warehouse), Kafka
4. Configure variables
5. Create base DAG template
6. Implement custom operators:
   - `SparkSubmitOperator`
   - `DbtOperator`
   - `ReconciliationOperator`

**Acceptance Criteria**:
- ✅ Airflow UI accessible
- ✅ Connections configured
- ✅ Variables set
- ✅ Custom operators available
- ✅ Example DAG runs

**Testing**:
```bash
# Access http://localhost:8080
# Test connections in UI
airflow dags trigger example_dag
```

---

#### Task 22: Daily CDC Pipeline DAG (8 hours)

**Objective**: Orchestrate daily batch processing

**Steps**:
1. Create `daily_cdc_pipeline.py` with schedule `@daily`
2. Define task dependencies:
   ```
   check_source_data_ready >> spark_process_cdc >> spark_data_quality
   >> spark_load_staging >> dbt_run_staging >> dbt_run_dimensions
   >> dbt_run_facts >> dbt_test >> [reconciliation_layer3, reconciliation_layer4]
   ```
3. Implement task branching
4. Add SLA monitoring
5. Configure failure callbacks

**Acceptance Criteria**:
- ✅ DAG in Airflow UI
- ✅ All tasks with correct dependencies
- ✅ Manual trigger works
- ✅ Scheduled runs work
- ✅ Failure handling works

**Testing**:
```bash
python airflow/dags/daily_cdc_pipeline.py  # Syntax check
airflow dags trigger daily_cdc_pipeline
```

---

#### Task 23: Real-Time Monitoring and Alerting DAG (6 hours)

**Objective**: Monitor streaming pipeline health

**Steps**:
1. Create `monitoring_pipeline.py` (every 5 min)
2. Implement tasks:
   - `check_kafka_lag`
   - `check_debezium_status`
   - `check_stream_processing`
   - `reconciliation_layer1`
   - `reconciliation_layer2`
3. Alert on thresholds:
   - Kafka lag >10k = warning
   - Connector down = critical
4. Log metrics to PostgreSQL

**Acceptance Criteria**:
- ✅ Runs every 5 min
- ✅ Kafka lag checked
- ✅ Debezium status verified
- ✅ Alerts sent on threshold breach
- ✅ Metrics logged

**Testing**:
```bash
airflow dags trigger monitoring_pipeline
# Simulate lag, verify alert
```

---

#### Task 24: Fraud Batch Analysis DAG (10 hours)

**Objective**: Run nightly batch fraud analysis

**Steps**:
1. Create `fraud_batch_analysis.py` (daily at 2 AM)
2. Create Spark job for advanced patterns:
   - Multi-day velocity
   - Peer group analysis
   - Behavioral anomalies
   - Circular transfers (A→B→C→A)
3. Implement complex rules:
   - Dormancy + large transaction
   - Unusual timing patterns
4. Create dbt models: `fct_fraud_analysis`
5. Generate daily report
6. Update account risk scores

**Acceptance Criteria**:
- ✅ Fraud DAG runs successfully
- ✅ Advanced patterns detected
- ✅ Fraud marts populated
- ✅ Daily report generated
- ✅ Risk scores updated

**Testing**:
```bash
python tests/generate_fraud_scenarios.py
airflow dags trigger fraud_batch_analysis
```

---

### Phase 8: Advanced Features and Cloud Readiness (34 hours)

#### Task 25: Schema Evolution Handling (6 hours)

**Objective**: Handle source schema changes without breakage

**Steps**:
1. Add column to SQL Server: `ALTER TABLE customers ADD risk_rating VARCHAR(20);`
2. Configure Debezium schema evolution (Avro compatibility: FORWARD)
3. Update Spark: `df = spark.read.option("mergeSchema", "true").parquet(path)`
4. Update dbt: `on_schema_change: 'sync_all_columns'`
5. Test backward compatibility
6. Document procedure in runbook

**Acceptance Criteria**:
- ✅ New column added to source
- ✅ Debezium captures change
- ✅ Spark processes new schema
- ✅ dbt syncs column
- ✅ Pipeline continues without restart

**Testing**:
```sql
ALTER TABLE customers ADD risk_rating VARCHAR(20);
-- Verify pipeline continues
```

---

#### Task 26: Incremental Processing Optimization (8 hours)

**Objective**: Optimize for large-scale processing

**Steps**:
1. Implement watermarking in Spark:
   ```python
   df.withWatermark("event_time", "10 minutes")
   ```
2. Add dbt incremental predicates:
   ```sql
   incremental_predicates=[
     "DBT_INTERNAL_DEST.transaction_date >= dateadd(day, -7, current_date)"
   ]
   ```
3. Use Spark dynamic partition pruning
4. Implement clustering on warehouse tables
5. Add Spark caching for frequently accessed datasets
6. Optimize dbt (partial parsing, state files)
7. Implement file compaction

**Acceptance Criteria**:
- ✅ Incremental 10x faster than full refresh
- ✅ Query performance 5x improved
- ✅ Partition pruning working
- ✅ dbt builds only changed models
- ✅ Benchmarks documented

**Testing**:
```bash
time spark-submit cdc_processor.py  # Before/after benchmark
EXPLAIN ANALYZE SELECT ...  # Query plan analysis
```

---

#### Task 27: Cloud Deployment Configuration - AWS (10 hours)

**Objective**: Make pipeline cloud-ready with IaC

**Steps**:
1. Create Terraform modules for AWS:
   - RDS SQL Server (source)
   - MSK (Managed Kafka)
   - S3 (landing zone)
   - EMR (Spark)
   - Redshift (warehouse)
   - MWAA (Managed Airflow)
2. Parameterize for environments (dev/staging/prod)
3. Implement secrets management (AWS Secrets Manager)
4. Configure IAM roles and policies
5. Set up VPC, security groups
6. Document deployment procedure

**Note**: Implementation uses local Docker but provides cloud-ready architecture

**Acceptance Criteria**:
- ✅ Terraform plans validate
- ✅ All AWS resources defined
- ✅ IAM policies follow least privilege
- ✅ Network security configured
- ✅ Deployment docs complete

**Testing**:
```bash
terraform init
terraform plan -var-file=dev.tfvars
# Validation only - no actual deployment
```

---

#### Task 28: Observability and Monitoring Stack (10 hours)

**Objective**: Implement comprehensive monitoring

**Steps**:
1. Deploy Prometheus:
   - Kafka JMX exporter
   - Airflow StatsD exporter
   - Custom Python metrics
2. Configure Prometheus scrape configs
3. Deploy Grafana with dashboards:
   - **CDC Pipeline Overview**: latency, throughput, lag
   - **Data Quality**: acceptance rates, quarantine
   - **Reconciliation**: balance proof, discrepancies
   - **Fraud Detection**: alerts, patterns
4. Configure alerting rules
5. Implement distributed tracing (Jaeger - optional)
6. Add structured logging (JSON)

**Acceptance Criteria**:
- ✅ Prometheus collecting from all services
- ✅ Grafana dashboards functional
- ✅ Alerting rules firing
- ✅ Logs centralized
- ✅ End-to-end observability

**Testing**:
```bash
# Access Grafana http://localhost:3000
# Verify metrics flow
# Trigger alert, verify notification
```

---

### Phase 9: Testing and Documentation (22 hours)

#### Task 29: Comprehensive Testing Suite (12 hours)

**Objective**: Build automated test suite

**Steps**:
1. **Unit Tests** (pytest):
   ```python
   def test_parse_debezium_envelope():
       pass


   def test_pii_masking():
       pass
   ```
2. **dbt tests**: unique, not_null, relationships, custom
3. **Java tests** (JUnit): Kafka Streams topology
4. **Integration tests**:
   - E2E CDC flow
   - Schema evolution scenarios
   - Failure recovery
5. **Performance tests**: throughput, latency
6. **Data quality tests**: Great Expectations
7. Create fixtures and test data
8. Implement CI/CD (GitHub Actions)

**Acceptance Criteria**:
- ✅ >80% code coverage
- ✅ All dbt tests pass
- ✅ Integration tests run
- ✅ Performance benchmarks documented
- ✅ CI/CD configured

**Testing**:
```bash
pytest tests/ -v --cov=.
dbt test
pytest tests/integration/ -v
```

---

#### Task 30: Documentation and Runbooks (10 hours)

**Objective**: Create comprehensive documentation

**Steps**:
1. **Architecture Documentation** (`architecture.md`):
   - System overview with diagrams
   - Data flow
   - Technology justification
   - Design decisions
   - Security considerations
2. **Setup Guide** (`setup-guide.md`):
   - Prerequisites
   - Installation steps
   - Configuration
   - Troubleshooting
   - FAQ
3. **Runbooks** (`runbook.md`):
   - Operational procedures (start/stop, backup/restore)
   - Monitoring playbook
   - Incident response:
     - Kafka lag spike
     - Debezium failure
     - Data quality issues
     - Reconciliation discrepancies
   - Schema change procedure
   - Disaster recovery
4. **Developer Guide** (`developer-guide.md`):
   - Dev environment setup
   - Contribution guidelines
   - Testing procedures
   - CI/CD pipeline
   - Code standards
5. **API Documentation**: Custom operators, UDFs, macros
6. Add inline comments and docstrings
7. Create README.md with quick start

**Acceptance Criteria**:
- ✅ All docs complete
- ✅ Diagrams accurate
- ✅ Code examples work
- ✅ Setup guide validated
- ✅ Runbook procedures tested

**Testing**:
```bash
# Follow setup guide on clean machine
# Test runbook procedures
```

---

## ⏱️ Timeline & Effort

### Summary by Phase

| Phase | Tasks | Hours | Days (8h/day) | Days (4h/day) |
|-------|-------|-------|---------------|---------------|
| **Phase 1**: Foundation & Core Banking | 1-3 | 18 | 2.5 | 5 |
| **Phase 2**: CDC Pipeline - Bronze | 4-6 | 17 | 2 | 4.5 |
| **Phase 3**: Stream Processing | 7-8 | 16 | 2 | 4 |
| **Phase 4**: Batch Processing - Silver | 9-11 | 22 | 3 | 5.5 |
| **Phase 5**: Warehouse - Gold (dbt) | 12-16 | 41 | 5 | 10.5 |
| **Phase 6**: Reconciliation | 17-20 | 26 | 3.5 | 6.5 |
| **Phase 7**: Orchestration (Airflow) | 21-24 | 30 | 4 | 7.5 |
| **Phase 8**: Advanced Features | 25-28 | 34 | 4.5 | 8.5 |
| **Phase 9**: Testing & Docs | 29-30 | 22 | 3 | 5.5 |
| **TOTAL** | **30 tasks** | **226** | **~30** | **~60** |

### Recommended Approach

**Option 1: Full-Time Focus (8 hours/day)**
- Complete in **1 month** (30 working days)
- Best for dedicated portfolio project
- Allows deep learning and experimentation

**Option 2: Part-Time (4 hours/day)**
- Complete in **2 months** (60 working days)
- Sustainable alongside job search
- Good balance of learning and applying

**Option 3: Weekend Project (8 hours/week)**
- Complete in **7-8 months**
- Gradual learning approach
- Less intense but longer commitment

---

## ✅ Success Criteria

### Technical Success

1. **Pipeline Functionality**:
   - ✅ End-to-end CDC flow operational
   - ✅ All data layers implemented (Bronze, Silver, Gold)
   - ✅ Real-time and batch processing working
   - ✅ Reconciliation passing with 100% accuracy

2. **Performance**:
   - ✅ Throughput: 1000+ TPS
   - ✅ Latency: <5 minutes source to warehouse
   - ✅ Query performance: <2 seconds for analytical queries
   - ✅ Pipeline uptime: >99% during testing

3. **Data Quality**:
   - ✅ Acceptance rate: >95%
   - ✅ All dbt tests passing
   - ✅ Zero balance discrepancies
   - ✅ PII masking working correctly

4. **Observability**:
   - ✅ All metrics collected and visible
   - ✅ Dashboards functional
   - ✅ Alerting working
   - ✅ Logs centralized

### Portfolio Success

1. **GitHub Repository**:
   - ✅ Clean commit history
   - ✅ Comprehensive README
   - ✅ All code documented
   - ✅ Architecture diagrams

2. **Demonstration Capability**:
   - ✅ Can demo end-to-end in 15 minutes
   - ✅ Can explain architecture decisions
   - ✅ Can show fraud detection live
   - ✅ Can demonstrate reconciliation

3. **Resume Talking Points**:
   - ✅ "Built enterprise-grade CDC pipeline with Debezium and Kafka"
   - ✅ "Implemented multi-layered reconciliation ensuring 100% data accuracy"
   - ✅ "Designed hybrid fraud detection (stream + batch)"
   - ✅ "Applied SCD Type 2 for customer history tracking"
   - ✅ "Demonstrated static and dynamic PII masking techniques"

---

## 📚 Resources

### Official Documentation
- [Debezium SQL Server Connector](https://debezium.io/documentation/reference/stable/connectors/sqlserver.html)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka Streams](https://kafka.apache.org/documentation/streams/)
- [Apache Spark](https://spark.apache.org/docs/latest/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Apache Airflow](https://airflow.apache.org/docs/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### Design Patterns
- [Slowly Changing Dimensions](https://en.wikipedia.org/wiki/Slowly_changing_dimension)
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [Lambda Architecture](http://lambda-architecture.net/)

### Community Resources
- [dbt Discourse Community](https://discourse.getdbt.com/)
- [Debezium User Group](https://groups.google.com/g/debezium)
- [Confluent Community](https://forum.confluent.io/)
- [r/dataengineering](https://www.reddit.com/r/dataengineering/)

---

## 🚀 Next Steps

1. ✅ **Review and Approve Plan** - Confirm this meets your goals
2. 📁 **Set Up Development Environment** - Start with Phase 1, Task 1
3. 💻 **Create GitHub Repository** - Initialize with README and structure
4. 🔨 **Begin Implementation** - Follow task breakdown sequentially
5. 📊 **Track Progress** - Use GitHub Projects or similar
6. 📝 **Document as You Go** - Don't wait until the end
7. 🧪 **Test Incrementally** - Test each component before moving on

---

**Document Version**: 1.0  
**Created**: January 2024  
**Status**: Ready for Implementation  
**Estimated Completion**: 30 days (full-time) / 60 days (part-time)
