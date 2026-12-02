# Design Document

## Overview

This design document specifies the architecture, components, data models, and integration patterns for the Banking CDC and Reconciliation Pipeline. The system implements a real-time change data capture pipeline with multi-layer reconciliation, fraud detection, and PII masking capabilities using industry-standard technologies including Debezium, Apache Kafka, Spark, dbt, and Airflow.

The design follows a medallion architecture (Bronze/Silver/Gold layers) combined with a lambda architecture pattern (stream + batch processing) to deliver both real-time fraud detection and comprehensive analytical capabilities. All design decisions prioritize simplicity, idempotency, and testability following Karpathy's principle of minimum code with maximum impact.

**Key Design Goals:**
- Real-time CDC from SQL Server to data warehouse with <5 minute end-to-end latency
- Multi-layer reconciliation ensuring data accuracy at each processing stage
- Hybrid fraud detection (real-time streaming + batch analytics)
- PII masking (static and dynamic) for security compliance
- Idempotent processing supporting safe replay and recovery
- Comprehensive observability and monitoring

## Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           BANKING CDC PIPELINE                               │
└─────────────────────────────────────────────────────────────────────────────┘

┌──────────────┐      ┌──────────────┐      ┌──────────────────────────────┐
│              │      │              │      │                              │
│  SQL Server  │─────▶│   Debezium   │─────▶│      Apache Kafka           │
│  (Banking    │ CDC  │  SQL Server  │ Avro │  - banking.dbo.customers    │
│   System)    │      │  Connector   │      │  - banking.dbo.accounts     │
│              │      │              │      │  - banking.dbo.transactions │
└──────────────┘      └──────────────┘      └──────────────┬───────────────┘
                                                            │
                            ┌───────────────────────────────┼────────────────┐
                            │                               │                │
                            ▼                               ▼                ▼
                   ┌─────────────────┐          ┌─────────────────┐  ┌──────────────┐
                   │  Kafka Streams  │          │  Spark Batch    │  │   Bronze     │
                   │  (Real-Time)    │          │  Processing     │  │   Layer      │
                   │  - Fraud Detect │          │  - CDC Process  │  │   (Parquet)  │
                   │  - PII Masking  │          │  - Data Quality │  │              │
                   └────────┬────────┘          └────────┬────────┘  └──────┬───────┘
                            │                            │                   │
                            ▼                            ▼                   │
                   ┌─────────────────┐          ┌─────────────────┐         │
                   │  Fraud Alerts   │          │  Silver Layer   │         │
                   │     Topic       │          │  (Cleansed)     │         │
                   └─────────────────┘          └────────┬────────┘         │
                                                         │                   │
                                                         ▼                   │
                                                ┌─────────────────┐          │
                                                │   dbt Core      │          │
                                                │  - Staging      │          │
                                                │  - Dimensions   │          │
                                                │  - Facts        │          │
                                                └────────┬────────┘          │
                                                         │                   │
                                                         ▼                   │
                                                ┌─────────────────┐          │
                                                │  PostgreSQL     │          │
                                                │  Data Warehouse │          │
                                                │  (Star Schema)  │◀─────────┘
                                                └────────┬────────┘
                                                         │
                                                         ▼
                                                ┌─────────────────┐
                                                │ Reconciliation  │
                                                │  Engine (4      │
                                                │  Layers)        │
                                                └─────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                        ORCHESTRATION & MONITORING                            │
│                                                                              │
│  Airflow: Pipeline orchestration, scheduling, dependency management          │
│  Prometheus + Grafana: Metrics collection, visualization, alerting           │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Architecture Patterns

**Medallion Architecture:**
- **Bronze Layer**: Immutable raw CDC events in Parquet format, partitioned by table and date
- **Silver Layer**: Cleansed, validated, deduplicated data with Great Expectations quality checks
- **Gold Layer**: Business-ready star schema with SCD Type 2 dimensions and transaction facts

**Lambda Architecture:**
- **Stream Processing**: Kafka Streams for real-time fraud detection and PII masking (seconds latency)
- **Batch Processing**: Spark for heavy transformations and dbt for analytical models (minutes latency)

**Design Rationale**: This combination provides both real-time alerting capabilities and comprehensive analytical processing. The medallion architecture enables data quality gates at each layer, while lambda architecture balances latency requirements with processing complexity.

## Technology Stack

### Core Technologies

| Component | Technology | Version | Rationale |
|-----------|------------|---------|-----------|
| Source DB | SQL Server | 2019+ | Banking standard, native CDC support, representative of enterprise banking systems |
| CDC Engine | Debezium SQL Server Connector | 2.5+ | Mature, production-proven, handles schema evolution, supports multiple serialization formats |
| Message Broker | Apache Kafka | 3.6+ | Industry standard, proven at banking scale, strong ordering guarantees, durable storage |
| Schema Registry | Confluent Schema Registry | 7.5+ | Avro schema management, forward compatibility support |
| Stream Processing | Kafka Streams | 3.6+ | Native Kafka integration, stateful processing, exactly-once semantics |
| Batch Processing | Apache Spark (PySpark) | 3.5+ | Distributed processing, rich transformation APIs, Great Expectations integration |
| Analytics Layer | dbt Core | 1.7+ | SQL-based, version controlled, testable transformations, strong community |
| Data Warehouse | PostgreSQL | 15+ | Local development friendly, mature, supports SCD patterns, cloud-portable patterns |
| Orchestration | Apache Airflow | 2.8+ | Industry standard, Python-based, complex dependency management, monitoring |
| Monitoring | Prometheus + Grafana | Latest | Time-series metrics, rich visualization, alerting capabilities |
| Containerization | Docker Compose | 2.x | Local development, reproducible environments, cloud-portable |

**Cloud Readiness**: While this design uses PostgreSQL locally, the patterns translate directly to Snowflake, Redshift, or BigQuery. Infrastructure-as-code with Terraform enables deployment to AWS (RDS, MSK, S3, EMR, Redshift, MWAA).

### Programming Languages

- **Python 3.11+**: Spark processing, Airflow DAGs, dbt macros, testing
- **SQL**: dbt models, warehouse queries, reconciliation logic
- **Java 17+**: Kafka Streams applications (JVM-native performance)

## Data Models

### Source System Schema (SQL Server)

**Customers Table:**
```sql
CREATE TABLE CUSTOMERS (
    customer_id BIGINT PRIMARY KEY IDENTITY(1,1),
    customer_number VARCHAR(50) UNIQUE NOT NULL,
    full_name NVARCHAR(200) NOT NULL,
    email VARCHAR(255) NOT NULL,
    phone_number VARCHAR(20),
    national_id VARCHAR(50),
    date_of_birth DATE,
    address NVARCHAR(500),
    created_at DATETIME2 DEFAULT GETDATE(),
    updated_at DATETIME2 DEFAULT GETDATE()
);
```

**Accounts Table:**
```sql
CREATE TABLE ACCOUNTS (
    account_id BIGINT PRIMARY KEY IDENTITY(1,1),
    account_number VARCHAR(50) UNIQUE NOT NULL,
    customer_id BIGINT NOT NULL,
    account_type VARCHAR(20) NOT NULL CHECK (account_type IN ('SAVINGS', 'CURRENT', 'CREDIT')),
    currency CHAR(3) NOT NULL,
    current_balance DECIMAL(18,2) NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    opened_at DATETIME2 DEFAULT GETDATE(),
    updated_at DATETIME2 DEFAULT GETDATE(),
    FOREIGN KEY (customer_id) REFERENCES CUSTOMERS(customer_id)
);
```

**Transactions Table:**
```sql
CREATE TABLE TRANSACTIONS (
    transaction_id BIGINT PRIMARY KEY IDENTITY(1,1),
    transaction_reference VARCHAR(100) UNIQUE NOT NULL,
    account_id BIGINT NOT NULL,
    transaction_type VARCHAR(20) NOT NULL CHECK (transaction_type IN ('DEPOSIT', 'WITHDRAWAL', 'TRANSFER_DR', 'TRANSFER_CR', 'REVERSAL')),
    amount DECIMAL(18,2) NOT NULL,
    balance_after DECIMAL(18,2) NOT NULL,
    transaction_date DATETIME2 NOT NULL,
    posting_date DATE NOT NULL,
    description NVARCHAR(500),
    channel VARCHAR(20) CHECK (channel IN ('ATM', 'ONLINE', 'BRANCH', 'MOBILE', 'POS')),
    FOREIGN KEY (account_id) REFERENCES ACCOUNTS(account_id)
);
```

**Transfers Table:**
```sql
CREATE TABLE TRANSFERS (
    transfer_id BIGINT PRIMARY KEY IDENTITY(1,1),
    transfer_reference VARCHAR(100) UNIQUE NOT NULL,
    source_account_id BIGINT NOT NULL,
    target_account_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    currency CHAR(3) NOT NULL,
    initiated_at DATETIME2 NOT NULL,
    completed_at DATETIME2,
    status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED', 'REVERSED')),
    description NVARCHAR(500),
    FOREIGN KEY (source_account_id) REFERENCES ACCOUNTS(account_id),
    FOREIGN KEY (target_account_id) REFERENCES ACCOUNTS(account_id)
);
```

**Reversals Table:**
```sql
CREATE TABLE REVERSALS (
    reversal_id BIGINT PRIMARY KEY IDENTITY(1,1),
    reversal_reference VARCHAR(100) UNIQUE NOT NULL,
    original_transaction_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    reversed_at DATETIME2 NOT NULL,
    reason NVARCHAR(500),
    approved_by VARCHAR(100),
    FOREIGN KEY (original_transaction_id) REFERENCES TRANSACTIONS(transaction_id)
);
```

### Data Warehouse Schema (PostgreSQL - Star Schema)

**Dimension: dim_customer (SCD Type 2):**
```sql
CREATE TABLE dim_customer (
    customer_key BIGSERIAL PRIMARY KEY,  -- Surrogate key
    customer_id BIGINT NOT NULL,         -- Natural key
    customer_number VARCHAR(50) NOT NULL,
    full_name VARCHAR(200),              -- Masked in non-prod
    email_masked VARCHAR(255),           -- Format-preserving mask
    phone_masked VARCHAR(20),            -- Format-preserving mask
    national_id_hash VARCHAR(64),        -- SHA-256 hash
    date_of_birth DATE,
    address TEXT,
    effective_start_date TIMESTAMP NOT NULL,
    effective_end_date TIMESTAMP,        -- NULL for current version
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    dw_insert_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dw_update_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (customer_id, effective_start_date)
);

CREATE INDEX idx_dim_customer_natural_key ON dim_customer(customer_id);
CREATE INDEX idx_dim_customer_current ON dim_customer(customer_id, is_current) WHERE is_current = TRUE;
```

**Dimension: dim_account:**
```sql
CREATE TABLE dim_account (
    account_key BIGSERIAL PRIMARY KEY,
    account_id BIGINT NOT NULL UNIQUE,
    account_number_masked VARCHAR(50),   -- Last 4 digits visible
    customer_key BIGINT REFERENCES dim_customer(customer_key),
    account_type VARCHAR(20) NOT NULL,
    currency CHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    opened_at TIMESTAMP NOT NULL,
    account_age_days INTEGER GENERATED ALWAYS AS (EXTRACT(DAY FROM CURRENT_TIMESTAMP - opened_at)) STORED,
    dw_insert_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dw_update_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_account_customer ON dim_account(customer_key);
```

**Dimension: dim_date:**
```sql
CREATE TABLE dim_date (
    date_key INTEGER PRIMARY KEY,        -- Format: YYYYMMDD
    date_actual DATE NOT NULL UNIQUE,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(10) NOT NULL,
    month_number INTEGER NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    quarter INTEGER NOT NULL,
    year INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN NOT NULL DEFAULT FALSE
);
```

**Fact: fct_transactions:**
```sql
CREATE TABLE fct_transactions (
    transaction_key BIGSERIAL PRIMARY KEY,
    transaction_id BIGINT NOT NULL UNIQUE,
    transaction_reference VARCHAR(100) NOT NULL,
    account_key BIGINT REFERENCES dim_account(account_key),
    customer_key BIGINT REFERENCES dim_customer(customer_key),
    date_key INTEGER REFERENCES dim_date(date_key),
    transaction_type VARCHAR(20) NOT NULL,
    amount NUMERIC(18,2) NOT NULL,
    balance_after NUMERIC(18,2) NOT NULL,
    transaction_date TIMESTAMP NOT NULL,
    posting_date DATE NOT NULL,
    is_reversal BOOLEAN DEFAULT FALSE,
    is_fraud_flagged BOOLEAN DEFAULT FALSE,
    channel VARCHAR(20),
    description TEXT,
    dw_insert_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_fct_transactions_account ON fct_transactions(account_key, date_key);
CREATE INDEX idx_fct_transactions_customer ON fct_transactions(customer_key, date_key);
CREATE INDEX idx_fct_transactions_date ON fct_transactions(date_key);
CREATE INDEX idx_fct_transactions_fraud ON fct_transactions(is_fraud_flagged) WHERE is_fraud_flagged = TRUE;
```

**Fact: fct_daily_balances:**
```sql
CREATE TABLE fct_daily_balances (
    balance_key BIGSERIAL PRIMARY KEY,
    account_key BIGINT REFERENCES dim_account(account_key),
    date_key INTEGER REFERENCES dim_date(date_key),
    opening_balance NUMERIC(18,2) NOT NULL,
    closing_balance NUMERIC(18,2) NOT NULL,
    total_debits NUMERIC(18,2) NOT NULL DEFAULT 0,
    total_credits NUMERIC(18,2) NOT NULL DEFAULT 0,
    transaction_count INTEGER NOT NULL DEFAULT 0,
    currency CHAR(3) NOT NULL,
    dw_insert_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (account_key, date_key)
);

CREATE INDEX idx_fct_daily_balances_account_date ON fct_daily_balances(account_key, date_key);
CREATE INDEX idx_fct_daily_balances_date ON fct_daily_balances(date_key);
```

### CDC Event Schema (Debezium Avro)

**Debezium Envelope Structure:**
```json
{
  "schema": { ... },
  "payload": {
    "before": {
      "customer_id": 12345,
      "full_name": "John Doe",
      "email": "john.doe@email.com",
      "updated_at": 1700000000000
    },
    "after": {
      "customer_id": 12345,
      "full_name": "John M. Doe",
      "email": "john.doe@email.com",
      "updated_at": 1700000100000
    },
    "source": {
      "version": "2.5.0.Final",
      "connector": "sqlserver",
      "name": "banking",
      "ts_ms": 1700000100123,
      "snapshot": "false",
      "db": "BankingDB",
      "schema": "dbo",
      "table": "CUSTOMERS",
      "change_lsn": "00000027:00000b18:0003",
      "commit_lsn": "00000027:00000b18:0004"
    },
    "op": "u",
    "ts_ms": 1700000100456,
    "transaction": null
  }
}
```

**Operation Types:**
- `c`: Create (INSERT)
- `u`: Update (UPDATE)
- `d`: Delete (DELETE)
- `r`: Read (Initial snapshot)

## Components and Interfaces

### 1. CDC Pipeline (Debezium)

**Debezium Connector Configuration:**
```json
{
  "name": "banking-sqlserver-connector",
  "config": {
    "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
    "tasks.max": "4",
    "database.hostname": "sqlserver",
    "database.port": "1433",
    "database.user": "sa",
    "database.password": "${SQL_PASSWORD}",
    "database.names": "BankingDB",
    "database.encrypt": "false",
    "topic.prefix": "banking",
    "table.include.list": "dbo.CUSTOMERS,dbo.ACCOUNTS,dbo.TRANSACTIONS,dbo.TRANSFERS,dbo.REVERSALS",
    "snapshot.mode": "initial",
    "snapshot.isolation.mode": "read_committed",
    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "http://schema-registry:8081",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081",
    "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
    "schema.history.internal.kafka.topic": "banking.schema.history",
    "poll.interval.ms": "500",
    "max.batch.size": "2048",
    "max.queue.size": "8192",
    "provide.transaction.metadata": "true",
    "tombstones.on.delete": "true"
  }
}
```

**Key Design Decisions:**
- **Snapshot Mode**: `initial` captures existing data on first run, then switches to streaming
- **Avro Serialization**: Type safety, schema evolution support, compact binary format
- **Schema Registry**: Centralized schema management with FORWARD compatibility mode
- **Transaction Metadata**: Preserves transactional boundaries for consistency validation

**Topic Naming Convention:**
- `banking.dbo.CUSTOMERS`
- `banking.dbo.ACCOUNTS`
- `banking.dbo.TRANSACTIONS`
- `banking.dbo.TRANSFERS`
- `banking.dbo.REVERSALS`
- `banking.schema.history` (internal)

### 2. Message Broker (Kafka)

**Kafka Configuration:**
```properties
# Server
num.partitions=6
default.replication.factor=1  # 3 in production
min.insync.replicas=1         # 2 in production

# Retention
log.retention.hours=168       # 7 days
log.retention.bytes=-1        # Unlimited
log.segment.bytes=1073741824  # 1GB segments

# Performance
compression.type=lz4
batch.size=65536
linger.ms=10
max.in.flight.requests.per.connection=5

# Reliability
acks=all
enable.idempotence=true
```

**Topic Configuration Strategy:**
- **Partitions**: 6 partitions per topic for parallel consumption (align with consumer group size)
- **Retention**: 7 days for replay capability and reconciliation lookback
- **Compression**: LZ4 for balance between compression ratio and CPU usage
- **Ordering**: Partition by entity ID (customer_id, account_id, transaction_id) for ordering guarantees

**Consumer Group Strategy:**
- **bronze-layer-consumer**: Writes to Parquet (6 consumers, 1 per partition)
- **fraud-detection-stream**: Real-time fraud analysis (stateful processing)
- **reconciliation-consumer**: Batch reconciliation jobs

### 3. Bronze Layer (Parquet Landing)

**Spark Streaming Job:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, get_json_object

spark = (
    SparkSession.builder.appName("BronzeLayerIngestion")
    .config("spark.sql.shuffle.partitions", "6")
    .getOrCreate()
)

# Read from Kafka
df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "banking.dbo.*")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

# Extract CDC payload
bronze_df = df.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("key").cast("string").alias("record_key"),
    col("value").cast("string").alias("cdc_payload"),
)


# Partition by table and date
def write_bronze_partition(batch_df, batch_id):
    batch_df.write.mode("append").partitionBy("table_name", "event_date").parquet("/data/bronze")


query = (
    bronze_df.withColumn("table_name", split(col("topic"), "\\.")[2])
    .withColumn("event_date", to_date(col("kafka_timestamp")))
    .writeStream.foreachBatch(write_bronze_partition)
    .outputMode("append")
    .option("checkpointLocation", "/checkpoints/bronze")
    .trigger(processingTime="1 minute")
    .start()
)
```

**Directory Structure:**
```
/data/bronze/
├── table_name=CUSTOMERS/
│   ├── event_date=2024-01-15/
│   │   ├── part-00000.parquet
│   │   └── part-00001.parquet
│   └── event_date=2024-01-16/
├── table_name=ACCOUNTS/
└── table_name=TRANSACTIONS/
```

**Key Design Decisions:**
- **Idempotency**: Checkpoint-based exactly-once processing with Kafka offsets
- **Partitioning**: By table and date for efficient reconciliation queries
- **Preservation**: Complete CDC envelope retained for audit and replay
- **Trigger**: 1-minute micro-batches balance latency and file size

### 4. Silver Layer (Cleansing & Validation)

**Spark Batch Processing:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, regexp_replace, upper
from pyspark.sql.types import StructType, StructField, StringType, LongType, DecimalType
from great_expectations.dataset import SparkDFDataset


def process_silver_layer(table_name, event_date):
    # Read Bronze Parquet
    bronze_df = spark.read.parquet(f"/data/bronze/table_name={table_name}/event_date={event_date}")

    # Parse CDC payload
    schema = get_table_schema(table_name)
    parsed_df = bronze_df.select(
        from_json(col("cdc_payload"), schema).alias("data"), col("kafka_timestamp"), col("offset")
    ).select("data.*", "kafka_timestamp", "offset")

    # Apply transformations
    cleaned_df = (
        parsed_df.withColumn("currency", upper(col("currency")))
        .withColumn("email", regexp_replace(col("email"), r"\s+", ""))
        .withColumn("transaction_date", col("transaction_date").cast("timestamp"))
    )

    # Data Quality Validation
    ge_df = SparkDFDataset(cleaned_df)

    validation_results = (
        ge_df.expect_column_values_to_not_be_null("customer_id")
        .expect_column_values_to_be_in_set("account_type", ["SAVINGS", "CURRENT", "CREDIT"])
        .expect_column_values_to_be_between("amount", min_value=0.01, max_value=1000000)
        .expect_column_values_to_match_regex(
            "email", r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
        )
    )

    # Quarantine failed records
    validation_column = "dq_pass"
    validated_df = cleaned_df.withColumn(
        validation_column, when(all_validations_pass(), True).otherwise(False)
    )

    # Write to Silver
    validated_df.filter(col(validation_column) == True).drop(validation_column).write.mode(
        "overwrite"
    ).partitionBy("event_date").parquet(f"/data/silver/{table_name}")

    # Write quarantined records
    validated_df.filter(col(validation_column) == False).write.mode("append").parquet(
        f"/data/quarantine/{table_name}"
    )

    return validation_results
```

**Data Quality Rules:**
- **Required Fields**: customer_id, account_id, transaction_id, amount, transaction_date
- **Type Validation**: Numeric fields are valid decimals, dates are parseable
- **Range Validation**: Amounts > 0 and < 1,000,000; dates between 2000-01-01 and tomorrow
- **Format Validation**: Email regex, phone format, ISO 4217 currency codes
- **Referential Integrity**: Foreign keys exist in dimension tables

**Deduplication Strategy:**
```python
# Window function for deduplication
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.partitionBy("transaction_id").orderBy(col("kafka_timestamp").desc())

deduped_df = (
    silver_df.withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)
```

### 5. Gold Layer (Dimensional Model - dbt)

**dbt Project Structure:**
```
dbt_project/
├── models/
│   ├── staging/
│   │   ├── stg_customers.sql
│   │   ├── stg_accounts.sql
│   │   └── stg_transactions.sql
│   ├── intermediate/
│   │   ├── int_customer_history.sql
│   │   └── int_transaction_enriched.sql
│   └── marts/
│       ├── dim_customer.sql
│       ├── dim_account.sql
│       ├── dim_date.sql
│       ├── fct_transactions.sql
│       └── fct_daily_balances.sql
├── macros/
│   ├── generate_surrogate_key.sql
│   └── mask_pii.sql
├── tests/
│   ├── generic/
│   └── singular/
└── dbt_project.yml
```

**Staging Model - stg_customers.sql:**
```sql
{{
  config(
    materialized='view',
    tags=['staging', 'pii']
  )
}}

WITH source AS (
    SELECT *
    FROM {{ source('silver', 'customers') }}
),

staged AS (
    SELECT
        customer_id,
        customer_number,
        full_name,
        email,
        phone_number,
        national_id,
        date_of_birth,
        address,
        created_at,
        updated_at,
        kafka_timestamp AS source_timestamp,
        CURRENT_TIMESTAMP AS dbt_loaded_at
    FROM source
)

SELECT * FROM staged
```

**SCD Type 2 Dimension - dim_customer.sql:**
```sql
{{
  config(
    materialized='incremental',
    unique_key='customer_key',
    on_schema_change='fail',
    tags=['dimension', 'scd2']
  )
}}

WITH source_data AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

{% if is_incremental() %}

-- Identify changed records
changes AS (
    SELECT
        s.*,
        t.customer_key,
        t.effective_start_date,
        t.is_current
    FROM source_data s
    LEFT JOIN {{ this }} t
        ON s.customer_id = t.customer_id
        AND t.is_current = TRUE
    WHERE t.customer_key IS NULL  -- New records
       OR (  -- Changed records
           s.full_name <> t.full_name
           OR s.email <> t.email
           OR s.address <> t.address
       )
),

-- Close current versions
closed_records AS (
    SELECT
        customer_key,
        customer_id,
        full_name,
        email,
        phone_number,
        national_id,
        date_of_birth,
        address,
        effective_start_date,
        source_timestamp AS effective_end_date,
        FALSE AS is_current,
        dbt_loaded_at AS dw_update_ts
    FROM changes
    WHERE customer_key IS NOT NULL
),

-- Create new versions
new_records AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['customer_id', 'source_timestamp']) }} AS customer_key,
        customer_id,
        full_name,
        {{ mask_pii_email('email') }} AS email_masked,
        {{ mask_pii_phone('phone_number') }} AS phone_masked,
        {{ hash_pii('national_id') }} AS national_id_hash,
        date_of_birth,
        address,
        source_timestamp AS effective_start_date,
        NULL AS effective_end_date,
        TRUE AS is_current,
        CURRENT_TIMESTAMP AS dw_insert_ts,
        CURRENT_TIMESTAMP AS dw_update_ts
    FROM changes
)

SELECT * FROM closed_records
UNION ALL
SELECT * FROM new_records

{% else %}

-- Initial load
SELECT
    {{ dbt_utils.generate_surrogate_key(['customer_id', 'source_timestamp']) }} AS customer_key,
    customer_id,
    full_name,
    {{ mask_pii_email('email') }} AS email_masked,
    {{ mask_pii_phone('phone_number') }} AS phone_masked,
    {{ hash_pii('national_id') }} AS national_id_hash,
    date_of_birth,
    address,
    source_timestamp AS effective_start_date,
    NULL AS effective_end_date,
    TRUE AS is_current,
    CURRENT_TIMESTAMP AS dw_insert_ts,
    CURRENT_TIMESTAMP AS dw_update_ts
FROM source_data

{% endif %}
```

**Transaction Fact - fct_transactions.sql:**
```sql
{{
  config(
    materialized='incremental',
    unique_key='transaction_id',
    on_schema_change='fail',
    tags=['fact']
  )
}}

WITH transactions AS (
    SELECT * FROM {{ ref('stg_transactions') }}
    {% if is_incremental() %}
    WHERE source_timestamp > (SELECT MAX(dw_insert_ts) FROM {{ this }})
    {% endif %}
),

accounts AS (
    SELECT account_key, account_id FROM {{ ref('dim_account') }}
),

customers AS (
    SELECT customer_key, customer_id
    FROM {{ ref('dim_customer') }}
    WHERE is_current = TRUE
),

dates AS (
    SELECT date_key, date_actual FROM {{ ref('dim_date') }}
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['t.transaction_id']) }} AS transaction_key,
    t.transaction_id,
    t.transaction_reference,
    a.account_key,
    c.customer_key,
    d.date_key,
    t.transaction_type,
    t.amount,
    t.balance_after,
    t.transaction_date,
    t.posting_date,
    CASE WHEN t.transaction_type = 'REVERSAL' THEN TRUE ELSE FALSE END AS is_reversal,
    FALSE AS is_fraud_flagged,  -- Updated by fraud detection
    t.channel,
    t.description,
    CURRENT_TIMESTAMP AS dw_insert_ts
FROM transactions t
INNER JOIN accounts a ON t.account_id = a.account_id
INNER JOIN customers c ON a.customer_id = c.customer_id
INNER JOIN dates d ON t.posting_date = d.date_actual
```

**Daily Balance Snapshot - fct_daily_balances.sql:**
```sql
{{
  config(
    materialized='incremental',
    unique_key=['account_key', 'date_key'],
    on_schema_change='fail',
    tags=['fact', 'snapshot']
  )
}}

WITH transactions AS (
    SELECT
        account_key,
        date_key,
        SUM(CASE WHEN amount < 0 THEN ABS(amount) ELSE 0 END) AS total_debits,
        SUM(CASE WHEN amount > 0 THEN amount ELSE 0 END) AS total_credits,
        COUNT(*) AS transaction_count
    FROM {{ ref('fct_transactions') }}
    {% if is_incremental() %}
    WHERE date_key > (SELECT MAX(date_key) FROM {{ this }})
    {% endif %}
    GROUP BY account_key, date_key
),

balances AS (
    SELECT
        t.account_key,
        t.date_key,
        LAG(t.balance_after, 1, a.opening_balance)
            OVER (PARTITION BY t.account_key ORDER BY d.date_actual) AS opening_balance,
        t.balance_after AS closing_balance,
        a.currency
    FROM {{ ref('fct_transactions') }} t
    INNER JOIN {{ ref('dim_account') }} a ON t.account_key = a.account_key
    INNER JOIN {{ ref('dim_date') }} d ON t.date_key = d.date_key
    {% if is_incremental() %}
    WHERE t.date_key > (SELECT MAX(date_key) FROM {{ this }})
    {% endif %}
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['b.account_key', 'b.date_key']) }} AS balance_key,
    b.account_key,
    b.date_key,
    b.opening_balance,
    b.closing_balance,
    COALESCE(t.total_debits, 0) AS total_debits,
    COALESCE(t.total_credits, 0) AS total_credits,
    COALESCE(t.transaction_count, 0) AS transaction_count,
    b.currency,
    CURRENT_TIMESTAMP AS dw_insert_ts
FROM balances b
LEFT JOIN transactions t
    ON b.account_key = t.account_key
    AND b.date_key = t.date_key
```

**dbt Tests:**
```yaml
# models/marts/schema.yml
version: 2

models:
  - name: dim_customer
    description: "SCD Type 2 customer dimension"
    columns:
      - name: customer_key
        description: "Surrogate key"
        tests:
          - unique
          - not_null
      - name: customer_id
        description: "Natural key from source system"
        tests:
          - not_null
      - name: effective_start_date
        tests:
          - not_null
      - name: is_current
        tests:
          - accepted_values:
              values: [true, false]
    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns:
            - customer_id
            - effective_start_date

  - name: fct_transactions
    description: "Transaction fact table"
    columns:
      - name: transaction_key
        tests:
          - unique
          - not_null
      - name: account_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_account')
              field: account_key
      - name: customer_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_customer')
              field: customer_key
      - name: amount
        tests:
          - not_null

  - name: fct_daily_balances
    tests:
      - dbt_utils.expression_is_true:
          expression: "closing_balance = opening_balance + total_credits - total_debits"
```

### 6. Stream Processing (Kafka Streams - Fraud Detection)

**Kafka Streams Topology (Java):**
```java
public class FraudDetectionStream {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detection-stream");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);

        StreamsBuilder builder = new StreamsBuilder();

        // Input stream from transactions topic
        KStream<String, Transaction> transactions = builder.stream(
            "banking.dbo.TRANSACTIONS",
            Consumed.with(Serdes.String(), transactionSerde())
        );

        // Velocity-based fraud detection (5+ transactions per hour)
        KTable<Windowed<String>, Long> velocityCounts = transactions
            .groupBy((key, txn) -> txn.getAccountId().toString(),
                    Grouped.with(Serdes.String(), transactionSerde()))
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)))
            .count();

        KStream<String, FraudAlert> velocityAlerts = velocityCounts
            .toStream()
            .filter((windowedKey, count) -> count > 5)
            .map((windowedKey, count) -> {
                FraudAlert alert = new FraudAlert();
                alert.setAccountId(windowedKey.key());
                alert.setRuleType("VELOCITY");
                alert.setRiskScore(calculateVelocityRisk(count));
                alert.setDetectedAt(Instant.now());
                alert.setDetails("Detected " + count + " transactions in 1 hour");
                return KeyValue.pair(windowedKey.key(), alert);
            });

        // Anomaly detection (3+ standard deviations)
        KTable<String, TransactionStats> accountStats = transactions
            .groupBy((key, txn) -> txn.getAccountId().toString(),
                    Grouped.with(Serdes.String(), transactionSerde()))
            .aggregate(
                TransactionStats::new,
                (accountId, txn, stats) -> stats.update(txn.getAmount()),
                Materialized.<String, TransactionStats, KeyValueStore<Bytes, byte[]>>as("account-stats-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(statsSerde())
            );

        KStream<String, FraudAlert> anomalyAlerts = transactions
            .leftJoin(accountStats,
                (txn, stats) -> new TxnWithStats(txn, stats),
                Joined.with(Serdes.String(), transactionSerde(), statsSerde()))
            .filter((key, pair) -> {
                if (pair.stats == null) return false;
                double zScore = pair.stats.calculateZScore(pair.txn.getAmount());
                return Math.abs(zScore) > 3.0;
            })
            .map((key, pair) -> {
                FraudAlert alert = new FraudAlert();
                alert.setAccountId(pair.txn.getAccountId().toString());
                alert.setRuleType("ANOMALY");
                alert.setRiskScore(calculateAnomalyRisk(pair.stats.calculateZScore(pair.txn.getAmount())));
                alert.setDetectedAt(Instant.now());
                alert.setDetails("Transaction amount is " + pair.stats.calculateZScore(pair.txn.getAmount()) + " std devs from mean");
                return KeyValue.pair(key, alert);
            });

        // Merge alerts and output
        velocityAlerts
            .merge(anomalyAlerts)
            .to("banking.fraud.alerts", Produced.with(Serdes.String(), fraudAlertSerde()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
```

**PII Masking Stream:**
```java
public class PiiMaskingStream {

    public static void main(String[] args) {
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, Customer> customers = builder.stream("banking.dbo.CUSTOMERS");

        KStream<String, Customer> maskedCustomers = customers.mapValues(customer -> {
            Customer masked = new Customer(customer);

            // Static masking for non-production
            if (!isProduction()) {
                masked.setFullName(hashSHA256(customer.getFullName()));
                masked.setEmail(maskEmail(customer.getEmail()));
                masked.setPhoneNumber(maskPhone(customer.getPhoneNumber()));
                masked.setNationalId(hashSHA256(customer.getNationalId()));
            }

            return masked;
        });

        maskedCustomers.to("banking.dbo.customers.masked");

        KafkaStreams streams = new KafkaStreams(builder.build(), getConfig());
        streams.start();
    }

    private static String maskEmail(String email) {
        // Format-preserving: user@domain.com -> u***@d*****.com
        String[] parts = email.split("@");
        String local = parts[0].charAt(0) + "***";
        String domain = parts[1].split("\\.")[0].charAt(0) + "*****." + parts[1].split("\\.")[1];
        return local + "@" + domain;
    }

    private static String maskPhone(String phone) {
        // Format-preserving: 555-123-4567 -> ***-***-4567
        return phone.replaceAll("\\d(?=\\d{4})", "*");
    }
}
```

### 7. Reconciliation Engine

**Reconciliation Architecture:**
```
Layer 1: Source → Kafka     (CDC Completeness)
Layer 2: Kafka → Bronze      (Message Delivery)
Layer 3: Bronze → Warehouse  (Transformation Accuracy)
Layer 4: Balance Proof       (Financial Integrity)
```

**Layer 1 Reconciliation (SQL Server → Kafka):**
```python
def reconcile_layer1(table_name: str, reconciliation_date: date) -> ReconciliationResult:
    """
    Compares source table counts with Kafka message counts.
    """
    # Count source records
    source_query = f"""
        SELECT COUNT(*) as row_count
        FROM {table_name}
        WHERE CAST(updated_at AS DATE) = ?
    """
    source_count = execute_sqlserver_query(source_query, [reconciliation_date])

    # Count Kafka messages
    kafka_query = f"""
        SELECT COUNT(*) as message_count
        FROM kafka_offset_monitoring
        WHERE topic = ? AND event_date = ?
    """
    kafka_count = execute_query(kafka_query, [f"banking.dbo.{table_name}", reconciliation_date])

    # Calculate discrepancy
    discrepancy = abs(source_count - kafka_count)
    discrepancy_pct = (discrepancy / source_count * 100) if source_count > 0 else 0

    result = ReconciliationResult(
        layer=1,
        table_name=table_name,
        reconciliation_date=reconciliation_date,
        source_count=source_count,
        target_count=kafka_count,
        discrepancy=discrepancy,
        discrepancy_pct=discrepancy_pct,
        status="PASS" if discrepancy_pct < 0.1 else "FAIL",
        reconciled_at=datetime.now(),
    )

    # Alert if threshold exceeded
    if discrepancy_pct >= 0.1:
        send_alert(
            f"Layer 1 reconciliation failed: {discrepancy_pct:.2f}% discrepancy for {table_name}"
        )

    # Store result in audit table
    store_reconciliation_result(result)

    return result
```

**Layer 2 Reconciliation (Kafka → Bronze):**
```python
def reconcile_layer2(table_name: str, reconciliation_date: date) -> ReconciliationResult:
    """
    Compares Kafka message counts with Bronze Parquet record counts.
    """
    # Count Kafka messages from offset topic
    kafka_count = get_kafka_message_count(f"banking.dbo.{table_name}", reconciliation_date)

    # Count Bronze Parquet records
    bronze_path = f"/data/bronze/table_name={table_name}/event_date={reconciliation_date}"
    bronze_df = spark.read.parquet(bronze_path)
    bronze_count = bronze_df.count()

    discrepancy = abs(kafka_count - bronze_count)
    discrepancy_pct = (discrepancy / kafka_count * 100) if kafka_count > 0 else 0

    # Identify missing ranges if discrepancy exists
    missing_ranges = []
    if discrepancy > 0:
        kafka_offsets = get_kafka_offsets(f"banking.dbo.{table_name}", reconciliation_date)
        bronze_offsets = bronze_df.select("offset").rdd.flatMap(lambda x: x).collect()
        missing_ranges = find_missing_ranges(kafka_offsets, bronze_offsets)

    result = ReconciliationResult(
        layer=2,
        table_name=table_name,
        reconciliation_date=reconciliation_date,
        source_count=kafka_count,
        target_count=bronze_count,
        discrepancy=discrepancy,
        discrepancy_pct=discrepancy_pct,
        status="PASS" if discrepancy == 0 else "FAIL",
        missing_ranges=missing_ranges,
        reconciled_at=datetime.now(),
    )

    if discrepancy > 0:
        send_alert(
            f"Layer 2 reconciliation failed: Missing {discrepancy} messages for {table_name}"
        )

    store_reconciliation_result(result)
    return result
```

**Layer 3 Reconciliation (Bronze → Warehouse):**
```python
def reconcile_layer3(table_name: str, reconciliation_date: date) -> ReconciliationResult:
    """
    Compares Bronze counts with warehouse counts and validates key metrics.
    """
    # Count Bronze records
    bronze_df = spark.read.parquet(
        f"/data/bronze/table_name={table_name}/event_date={reconciliation_date}"
    )
    bronze_count = bronze_df.count()

    # Count warehouse records
    warehouse_query = f"""
        SELECT COUNT(*) as row_count,
               SUM(CASE WHEN table_name = 'TRANSACTIONS' THEN amount ELSE 0 END) as total_amount
        FROM fct_transactions
        WHERE posting_date = ?
    """
    warehouse_result = execute_warehouse_query(warehouse_query, [reconciliation_date])
    warehouse_count = warehouse_result["row_count"]
    warehouse_amount = warehouse_result["total_amount"]

    # Calculate acceptance rate (accounting for quarantined records)
    quarantine_count = get_quarantine_count(table_name, reconciliation_date)
    acceptance_rate = ((warehouse_count / bronze_count) * 100) if bronze_count > 0 else 0

    # Compare metrics
    bronze_amount = (
        bronze_df.agg({"amount": "sum"}).collect()[0][0] if "amount" in bronze_df.columns else 0
    )
    metric_diff_pct = (
        abs(bronze_amount - warehouse_amount) / bronze_amount * 100 if bronze_amount > 0 else 0
    )

    result = ReconciliationResult(
        layer=3,
        table_name=table_name,
        reconciliation_date=reconciliation_date,
        source_count=bronze_count,
        target_count=warehouse_count,
        quarantine_count=quarantine_count,
        acceptance_rate=acceptance_rate,
        metric_diff_pct=metric_diff_pct,
        status="PASS" if acceptance_rate >= 95 and metric_diff_pct < 0.01 else "FAIL",
        reconciled_at=datetime.now(),
    )

    if acceptance_rate < 95:
        send_alert(
            f"Layer 3 reconciliation warning: Acceptance rate {acceptance_rate:.2f}% for {table_name}"
        )

    if metric_diff_pct >= 0.01:
        send_alert(
            f"Layer 3 reconciliation failed: Metric difference {metric_diff_pct:.4f}% for {table_name}"
        )

    store_reconciliation_result(result)
    return result
```

**Layer 4 Reconciliation (Balance Proof):**
```python
def reconcile_layer4(reconciliation_date: date) -> ReconciliationResult:
    """
    Validates balance calculations and accounting equation.
    """
    # Calculate expected balances from transactions
    calculated_balances_query = """
        SELECT
            a.account_key,
            a.currency,
            SUM(CASE WHEN t.amount > 0 THEN t.amount ELSE 0 END) as total_credits,
            SUM(CASE WHEN t.amount < 0 THEN ABS(t.amount) ELSE 0 END) as total_debits,
            (opening.balance +
             SUM(CASE WHEN t.amount > 0 THEN t.amount ELSE 0 END) -
             SUM(CASE WHEN t.amount < 0 THEN ABS(t.amount) ELSE 0 END)) as calculated_closing_balance
        FROM fct_transactions t
        INNER JOIN dim_account a ON t.account_key = a.account_key
        LEFT JOIN fct_daily_balances opening
            ON t.account_key = opening.account_key
            AND opening.date_key = ?
        WHERE t.date_key = ?
        GROUP BY a.account_key, a.currency, opening.balance
    """

    calculated_df = execute_warehouse_query(
        calculated_balances_query,
        [get_date_key(reconciliation_date - timedelta(days=1)), get_date_key(reconciliation_date)],
    )

    # Compare with stored snapshots
    snapshot_query = """
        SELECT account_key, closing_balance, total_credits, total_debits, currency
        FROM fct_daily_balances
        WHERE date_key = ?
    """
    snapshot_df = execute_warehouse_query(snapshot_query, [get_date_key(reconciliation_date)])

    # Join and compare
    comparison_df = calculated_df.merge(
        snapshot_df, on=["account_key", "currency"], suffixes=("_calc", "_snap")
    )

    mismatches = comparison_df[
        (abs(comparison_df["calculated_closing_balance"] - comparison_df["closing_balance"]) > 0.01)
        | (abs(comparison_df["total_credits_calc"] - comparison_df["total_credits"]) > 0.01)
        | (abs(comparison_df["total_debits_calc"] - comparison_df["total_debits"]) > 0.01)
    ]

    # Validate accounting equation (debits = credits)
    daily_totals_query = """
        SELECT
            currency,
            SUM(CASE WHEN amount > 0 THEN amount ELSE 0 END) as total_credits,
            SUM(CASE WHEN amount < 0 THEN ABS(amount) ELSE 0 END) as total_debits
        FROM fct_transactions t
        INNER JOIN dim_date d ON t.date_key = d.date_key
        WHERE d.date_actual = ?
        GROUP BY currency
    """
    daily_totals = execute_warehouse_query(daily_totals_query, [reconciliation_date])

    accounting_balanced = all(
        abs(row["total_credits"] - row["total_debits"]) < 0.01 for row in daily_totals
    )

    result = ReconciliationResult(
        layer=4,
        reconciliation_date=reconciliation_date,
        total_accounts=len(comparison_df),
        mismatched_accounts=len(mismatches),
        accounting_balanced=accounting_balanced,
        balance_accuracy=(1 - len(mismatches) / len(comparison_df)) * 100
        if len(comparison_df) > 0
        else 100,
        status="PASS" if len(mismatches) == 0 and accounting_balanced else "FAIL",
        reconciled_at=datetime.now(),
    )

    if len(mismatches) > 0:
        send_alert(
            f"Layer 4 balance proof failed: {len(mismatches)} accounts with balance discrepancies"
        )

    if not accounting_balanced:
        send_alert(f"Layer 4 accounting equation violation: Debits do not equal credits")

    store_reconciliation_result(result)
    return result
```

**Reconciliation Audit Schema:**
```sql
CREATE TABLE rec_runs (
    run_id BIGSERIAL PRIMARY KEY,
    layer INTEGER NOT NULL,
    reconciliation_date DATE NOT NULL,
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    status VARCHAR(20),
    total_tables INTEGER
);

CREATE TABLE rec_results (
    result_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT REFERENCES rec_runs(run_id),
    layer INTEGER NOT NULL,
    table_name VARCHAR(100),
    reconciliation_date DATE NOT NULL,
    source_count BIGINT,
    target_count BIGINT,
    discrepancy BIGINT,
    discrepancy_pct NUMERIC(10,4),
    acceptance_rate NUMERIC(10,4),
    metric_diff_pct NUMERIC(10,4),
    status VARCHAR(20) NOT NULL,
    reconciled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE rec_exceptions (
    exception_id BIGSERIAL PRIMARY KEY,
    result_id BIGINT REFERENCES rec_results(result_id),
    exception_type VARCHAR(50),
    details JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### 8. Orchestration (Airflow)

**Main Pipeline DAG:**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "data-engineering",
    "depends_on_past": True,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    "daily_cdc_pipeline",
    default_args=default_args,
    description="End-to-end CDC data pipeline with reconciliation",
    schedule_interval="0 2 * * *",  # 2 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdc", "etl", "banking"],
) as dag:
    # Process CDC events from Bronze to Silver
    process_customers = SparkSubmitOperator(
        task_id="silver_process_customers",
        application="/opt/spark/jobs/silver_layer.py",
        application_args=["--table", "CUSTOMERS", "--date", "{{ ds }}"],
        conf={
            "spark.sql.shuffle.partitions": "6",
            "spark.executor.memory": "4g",
            "spark.executor.cores": "2",
        },
    )

    process_accounts = SparkSubmitOperator(
        task_id="silver_process_accounts",
        application="/opt/spark/jobs/silver_layer.py",
        application_args=["--table", "ACCOUNTS", "--date", "{{ ds }}"],
    )

    process_transactions = SparkSubmitOperator(
        task_id="silver_process_transactions",
        application="/opt/spark/jobs/silver_layer.py",
        application_args=["--table", "TRANSACTIONS", "--date", "{{ ds }}"],
    )

    # Data quality validation
    validate_data_quality = SparkSubmitOperator(
        task_id="validate_data_quality",
        application="/opt/spark/jobs/data_quality.py",
        application_args=["--date", "{{ ds }}"],
    )

    # Load to staging tables
    load_staging = SparkSubmitOperator(
        task_id="load_staging_to_postgres",
        application="/opt/spark/jobs/load_staging.py",
        application_args=["--date", "{{ ds }}"],
    )

    # dbt transformations
    dbt_staging = BashOperator(
        task_id="dbt_staging_models",
        bash_command='cd /opt/dbt && dbt run --models staging --vars \'{"execution_date": "{{ ds }}"}\'',
    )

    dbt_dimensions = BashOperator(
        task_id="dbt_dimension_models",
        bash_command='cd /opt/dbt && dbt run --models marts.dim_* --vars \'{"execution_date": "{{ ds }}"}\'',
    )

    dbt_facts = BashOperator(
        task_id="dbt_fact_models",
        bash_command='cd /opt/dbt && dbt run --models marts.fct_* --vars \'{"execution_date": "{{ ds }}"}\'',
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command='cd /opt/dbt && dbt test --vars \'{"execution_date": "{{ ds }}"}\'',
    )

    # Reconciliation layers
    reconcile_l1 = PythonOperator(
        task_id="reconcile_layer1",
        python_callable=run_layer1_reconciliation,
        op_kwargs={"reconciliation_date": "{{ ds }}"},
    )

    reconcile_l2 = PythonOperator(
        task_id="reconcile_layer2",
        python_callable=run_layer2_reconciliation,
        op_kwargs={"reconciliation_date": "{{ ds }}"},
    )

    reconcile_l3 = PythonOperator(
        task_id="reconcile_layer3",
        python_callable=run_layer3_reconciliation,
        op_kwargs={"reconciliation_date": "{{ ds }}"},
    )

    reconcile_l4 = PythonOperator(
        task_id="reconcile_layer4",
        python_callable=run_layer4_reconciliation,
        op_kwargs={"reconciliation_date": "{{ ds }}"},
    )

    # DAG dependencies
    [process_customers, process_accounts, process_transactions] >> validate_data_quality
    validate_data_quality >> load_staging >> dbt_staging
    dbt_staging >> dbt_dimensions >> dbt_facts >> dbt_test

    dbt_test >> [reconcile_l1, reconcile_l2, reconcile_l3]
    [reconcile_l1, reconcile_l2, reconcile_l3] >> reconcile_l4
```

**Monitoring Pipeline DAG:**
```python
with DAG(
    "monitoring_pipeline",
    default_args=default_args,
    description="Real-time monitoring of CDC pipeline health",
    schedule_interval="*/5 * * * *",  # Every 5 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["monitoring", "alerts"],
) as monitoring_dag:
    check_kafka_lag = PythonOperator(
        task_id="check_kafka_consumer_lag",
        python_callable=check_consumer_lag,
        op_kwargs={"threshold_messages": 10000},
    )

    check_debezium_status = PythonOperator(
        task_id="check_debezium_connector_status", python_callable=check_connector_status
    )

    check_stream_processing = PythonOperator(
        task_id="check_stream_processing_health", python_callable=check_kafka_streams_health
    )

    quick_reconciliation = PythonOperator(
        task_id="quick_reconciliation_check", python_callable=run_quick_reconciliation
    )

    [check_kafka_lag, check_debezium_status, check_stream_processing] >> quick_reconciliation
```

**Fraud Batch Analysis DAG:**
```python
with DAG(
    "fraud_batch_analysis",
    default_args=default_args,
    description="Daily batch fraud pattern analysis",
    schedule_interval="0 2 * * *",  # 2 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["fraud", "batch"],
) as fraud_dag:
    detect_circular_flows = SparkSubmitOperator(
        task_id="detect_circular_money_flows",
        application="/opt/spark/jobs/fraud_circular_flows.py",
        application_args=["--lookback-days", "30"],
    )

    detect_dormant_reactivation = SparkSubmitOperator(
        task_id="detect_dormant_account_reactivation",
        application="/opt/spark/jobs/fraud_dormant_accounts.py",
        application_args=["--dormancy-days", "90"],
    )

    analyze_account_linkages = SparkSubmitOperator(
        task_id="analyze_suspicious_account_linkages",
        application="/opt/spark/jobs/fraud_account_links.py",
    )

    behavioral_analysis = SparkSubmitOperator(
        task_id="behavioral_change_analysis",
        application="/opt/spark/jobs/fraud_behavioral.py",
        application_args=["--window-days", "30"],
    )

    generate_fraud_report = PythonOperator(
        task_id="generate_daily_fraud_report",
        python_callable=generate_fraud_risk_report,
        op_kwargs={"report_date": "{{ ds }}"},
    )

    [
        detect_circular_flows,
        detect_dormant_reactivation,
        analyze_account_linkages,
        behavioral_analysis,
    ] >> generate_fraud_report
```

### 9. Monitoring & Observability

**Prometheus Configuration:**
```yaml
# prometheus.yml
global:
  scrape_interval: 15s
  evaluation_interval: 15s
  external_labels:
    cluster: 'banking-cdc-pipeline'

scrape_configs:
  # Kafka JMX metrics
  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:9999']
    metrics_path: '/metrics'

  # Debezium Connect JMX metrics
  - job_name: 'kafka-connect'
    static_configs:
      - targets: ['kafka-connect:9999']

  # Airflow StatsD metrics
  - job_name: 'airflow'
    static_configs:
      - targets: ['airflow-statsd-exporter:9102']

  # PostgreSQL metrics
  - job_name: 'postgres'
    static_configs:
      - targets: ['postgres-exporter:9187']

  # Custom application metrics
  - job_name: 'reconciliation-engine'
    static_configs:
      - targets: ['reconciliation-service:8080']

alerting:
  alertmanagers:
    - static_configs:
        - targets: ['alertmanager:9093']
```

**Alert Rules:**
```yaml
# alert_rules.yml
groups:
  - name: cdc_pipeline_alerts
    interval: 30s
    rules:
      # Kafka lag alert
      - alert: KafkaConsumerLagHigh
        expr: kafka_consumer_lag > 10000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka consumer lag is high"
          description: "Consumer group {{ $labels.group }} has lag of {{ $value }} messages"

      # Debezium connector down
      - alert: DebeziumConnectorDown
        expr: debezium_connector_status{status!="RUNNING"} == 1
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Debezium connector is not running"
          description: "Connector {{ $labels.connector }} is in {{ $labels.status }} state"

      # End-to-end latency
      - alert: EndToEndLatencyHigh
        expr: cdc_pipeline_e2e_latency_seconds > 600
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "End-to-end latency exceeds 10 minutes"
          description: "Current latency: {{ $value }} seconds"

      # Reconciliation failure
      - alert: ReconciliationFailed
        expr: reconciliation_status{status="FAIL"} == 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Reconciliation failed for {{ $labels.layer }}"
          description: "Layer {{ $labels.layer }} reconciliation failed with {{ $value }}% discrepancy"

      # Data quality failure
      - alert: DataQualityCheckFailed
        expr: data_quality_pass_rate < 0.95
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Data quality pass rate below 95%"
          description: "Current pass rate: {{ $value }}%"
```

**Grafana Dashboard Definitions:**

1. **CDC Pipeline Overview Dashboard:**
   - End-to-end latency (gauge)
   - Message throughput by topic (time series)
   - Debezium connector status (stat panel)
   - Kafka consumer lag (time series)
   - Data quality pass rates (gauge)

2. **Reconciliation Dashboard:**
   - Layer 1-4 success rates (stat panels)
   - Discrepancy trends (time series)
   - Acceptance rate by layer (gauge)
   - Recent reconciliation failures (table)

3. **Fraud Detection Dashboard:**
   - Real-time alerts (time series)
   - Fraud by rule type (pie chart)
   - Risk score distribution (histogram)
   - Top flagged accounts (table)

4. **Data Quality Dashboard:**
   - Validation rule pass rates (bar chart)
   - Quarantine volume trends (time series)
   - Quality metrics by table (heatmap)

## Deployment Architecture

### Docker Compose Configuration

**docker-compose.yml (excerpt):**
```yaml
version: '3.8'

services:
  # Source Database
  sqlserver:
    image: mcr.microsoft.com/mssql/server:2019-latest
    environment:
      ACCEPT_EULA: Y
      SA_PASSWORD: ${SQL_PASSWORD}
      MSSQL_AGENT_ENABLED: true
      MSSQL_PID: Developer
    ports:
      - "1433:1433"
    volumes:
      - sqlserver-data:/var/opt/mssql
      - ./init-scripts:/docker-entrypoint-initdb.d

  # Kafka Infrastructure
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_COMPRESSION_TYPE: lz4
      KAFKA_JMX_PORT: 9999

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081

  # CDC
  kafka-connect:
    image: debezium/connect:2.5
    depends_on:
      - kafka
      - schema-registry
      - sqlserver
    ports:
      - "8083:8083"
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: 1
      CONFIG_STORAGE_TOPIC: connect_configs
      OFFSET_STORAGE_TOPIC: connect_offsets
      STATUS_STORAGE_TOPIC: connect_status
      KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      KEY_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      VALUE_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081

  # Processing
  spark-master:
    image: bitnami/spark:3.5
    environment:
      SPARK_MODE: master
      SPARK_MASTER_HOST: spark-master
    ports:
      - "8080:8080"
      - "7077:7077"
    volumes:
      - ./spark-jobs:/opt/spark/jobs
      - ./data:/data

  spark-worker:
    image: bitnami/spark:3.5
    depends_on:
      - spark-master
    environment:
      SPARK_MODE: worker
      SPARK_MASTER_URL: spark://spark-master:7077
      SPARK_WORKER_MEMORY: 4G
      SPARK_WORKER_CORES: 2
    volumes:
      - ./data:/data

  # Data Warehouse
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: warehouse
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: banking_dw
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ./warehouse-init:/docker-entrypoint-initdb.d

  # Orchestration
  airflow-webserver:
    image: apache/airflow:2.8.0
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__FERNET_KEY: ${AIRFLOW_FERNET_KEY}
      AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
      AIRFLOW__METRICS__STATSD_ON: 'true'
      AIRFLOW__METRICS__STATSD_HOST: statsd-exporter
      AIRFLOW__METRICS__STATSD_PORT: 9125
    ports:
      - "8081:8080"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/plugins:/opt/airflow/plugins
      - ./data:/data

  # Monitoring
  prometheus:
    image: prom/prometheus:latest
    ports:
      - "9090:9090"
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml
      - ./monitoring/alert_rules.yml:/etc/prometheus/alert_rules.yml
      - prometheus-data:/prometheus

  grafana:
    image: grafana/grafana:latest
    depends_on:
      - prometheus
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_PASSWORD}
    volumes:
      - ./monitoring/grafana/dashboards:/etc/grafana/provisioning/dashboards
      - ./monitoring/grafana/datasources:/etc/grafana/provisioning/datasources
      - grafana-data:/var/lib/grafana

volumes:
  sqlserver-data:
  postgres-data:
  prometheus-data:
  grafana-data:
```

### Cloud Deployment Architecture (AWS)

**Terraform Infrastructure (Conceptual):**
```
AWS Services Mapping:
- SQL Server → RDS SQL Server
- Kafka → Amazon MSK
- Schema Registry → AWS Glue Schema Registry
- Spark → Amazon EMR
- PostgreSQL → Amazon RDS PostgreSQL or Redshift
- Airflow → Amazon MWAA
- S3 → Bronze/Silver layer storage
- CloudWatch → Monitoring and logging
- SNS → Alerting
```

## Security & Compliance Design

### PII Masking Implementation

**Static Masking (Bronze Layer):**
```python
import hashlib
import os


class PiiMasker:
    def __init__(self, salt: str = None):
        self.salt = salt or os.environ.get("PII_MASK_SALT", "default-salt-change-me")

    def hash_sha256(self, value: str) -> str:
        """Irreversible hash for sensitive fields like national_id."""
        if not value:
            return None
        salted = f"{value}{self.salt}"
        return hashlib.sha256(salted.encode()).hexdigest()

    def mask_email(self, email: str) -> str:
        """Format-preserving email masking."""
        if not email or "@" not in email:
            return email
        local, domain = email.split("@", 1)
        masked_local = local[0] + "***" if len(local) > 0 else "***"
        domain_parts = domain.split(".")
        masked_domain = domain_parts[0][0] + "*****" + "." + ".".join(domain_parts[1:])
        return f"{masked_local}@{masked_domain}"

    def mask_phone(self, phone: str) -> str:
        """Format-preserving phone masking (show last 4 digits)."""
        if not phone:
            return None
        return "*" * (len(phone) - 4) + phone[-4:] if len(phone) > 4 else "****"

    def mask_account_number(self, account_number: str) -> str:
        """Show last 4 digits of account number."""
        if not account_number:
            return None
        return "****" + account_number[-4:] if len(account_number) > 4 else "****"
```

**Dynamic Masking (PostgreSQL Views):**
```sql
-- Create roles
CREATE ROLE analyst_role;
CREATE ROLE admin_role;

-- Base table (unmasked)
-- dim_customer table as defined earlier

-- Masked view for analysts
CREATE OR REPLACE VIEW dim_customer_masked AS
SELECT
    customer_key,
    customer_id,
    customer_number,
    '***MASKED***' AS full_name,
    email_masked,
    phone_masked,
    national_id_hash,
    NULL AS date_of_birth,
    '***MASKED***' AS address,
    effective_start_date,
    effective_end_date,
    is_current,
    dw_insert_ts,
    dw_update_ts
FROM dim_customer;

-- Grant permissions
GRANT SELECT ON dim_customer_masked TO analyst_role;
GRANT SELECT ON dim_customer TO admin_role;

-- Row-level security for audit logging
CREATE TABLE pii_access_log (
    log_id BIGSERIAL PRIMARY KEY,
    user_name TEXT,
    table_name TEXT,
    customer_id BIGINT,
    accessed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Audit trigger for unmasked access
CREATE OR REPLACE FUNCTION log_pii_access()
RETURNS TRIGGER AS $$
BEGIN
    IF pg_has_role(current_user, 'admin_role', 'member') THEN
        INSERT INTO pii_access_log (user_name, table_name, customer_id)
        VALUES (current_user, TG_TABLE_NAME, NEW.customer_id);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER audit_pii_access
AFTER SELECT ON dim_customer
FOR EACH ROW
EXECUTE FUNCTION log_pii_access();
```

### Data Retention & Compliance

**Retention Policies:**
- **Kafka Topics**: 7 days (configurable to 30 days for compliance)
- **Bronze Layer**: 90 days (raw CDC events)
- **Silver Layer**: 2 years (cleansed data)
- **Gold Layer**: 7 years (regulatory requirement for financial data)
- **Balance Snapshots**: 7 years
- **Reconciliation Audit**: 7 years

## Error Handling

### Idempotency Strategies

**MERGE-based Upserts (PostgreSQL):**
```sql
-- Silver to Staging upsert
INSERT INTO staging.customers (
    customer_id, customer_number, full_name, email, updated_at
)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (customer_id)
DO UPDATE SET
    customer_number = EXCLUDED.customer_number,
    full_name = EXCLUDED.full_name,
    email = EXCLUDED.email,
    updated_at = EXCLUDED.updated_at
WHERE staging.customers.updated_at < EXCLUDED.updated_at;  -- Only update if newer
```

**Checkpoint-based Processing (Spark):**
```python
# Spark Structured Streaming with checkpoints ensures exactly-once processing
query = (
    df.writeStream.foreachBatch(process_batch)
    .outputMode("append")
    .option("checkpointLocation", "/checkpoints/bronze-layer")
    .trigger(processingTime="1 minute")
    .start()
)

# Kafka offsets are managed in checkpoint, enabling replay from failure point
```

### Schema Evolution Strategy

**Avro Schema Evolution (Forward Compatibility):**
```json
{
  "type": "record",
  "name": "Customer",
  "namespace": "com.banking.cdc",
  "fields": [
    {"name": "customer_id", "type": "long"},
    {"name": "customer_number", "type": "string"},
    {"name": "full_name", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "phone_number", "type": ["null", "string"], "default": null},
    {"name": "created_at", "type": "long"},
    {"name": "loyalty_tier", "type": ["null", "string"], "default": null}
  ]
}
```

**Handling Schema Changes:**
1. **Add Column**: Avro handles with default values, Spark auto-detects new fields
2. **Modify Column Type**: Requires schema migration with backfill
3. **Drop Column**: Avro ignores, historical data preserved in Bronze layer
4. **Rename Column**: Treated as drop + add, requires manual migration

## Testing Strategy

### Unit Tests

**Transformation Logic Tests (pytest):**
```python
def test_email_masking():
    masker = PiiMasker()
    assert masker.mask_email("john.doe@example.com") == "j***@e*****.com"
    assert masker.mask_email("") is None


def test_balance_calculation():
    transactions = [
        {"amount": 100.00, "type": "CREDIT"},
        {"amount": -50.00, "type": "DEBIT"},
        {"amount": 25.00, "type": "CREDIT"},
    ]
    expected_balance = 75.00
    assert calculate_closing_balance(transactions, opening=0) == expected_balance


def test_scd_type2_versioning():
    customer_v1 = {"customer_id": 1, "email": "old@email.com", "timestamp": 100}
    customer_v2 = {"customer_id": 1, "email": "new@email.com", "timestamp": 200}

    result = apply_scd_type2([customer_v1, customer_v2])

    assert len(result) == 2
    assert result[0]["is_current"] == False
    assert result[0]["effective_end_date"] == 200
    assert result[1]["is_current"] == True
    assert result[1]["effective_start_date"] == 200
```

### Integration Tests

**End-to-End Pipeline Test:**
```python
def test_e2e_cdc_pipeline():
    # 1. Insert test data into SQL Server
    insert_test_customer(customer_id=99999, name="Test User")

    # 2. Wait for CDC event in Kafka
    event = wait_for_kafka_message(topic="banking.dbo.CUSTOMERS", timeout=30)
    assert event["payload"]["after"]["customer_id"] == 99999

    # 3. Verify Bronze layer write
    bronze_df = spark.read.parquet("/data/bronze/table_name=CUSTOMERS")
    assert bronze_df.filter(col("customer_id") == 99999).count() == 1

    # 4. Run Silver processing
    process_silver_layer("CUSTOMERS", date.today())

    # 5. Verify warehouse load
    warehouse_result = execute_query(
        "SELECT * FROM dim_customer WHERE customer_id = 99999 AND is_current = TRUE"
    )
    assert warehouse_result[0]["full_name"] == "Test User"

    # 6. Run reconciliation
    rec_result = reconcile_layer3("CUSTOMERS", date.today())
    assert rec_result.status == "PASS"
```

### Property-Based Tests

Property-based tests will be defined based on the correctness properties section below.

## Performance Optimization

### Indexing Strategy

**Warehouse Indexes:**
```sql
-- Dimension indexes
CREATE INDEX idx_dim_customer_natural_key ON dim_customer(customer_id);
CREATE INDEX idx_dim_customer_current ON dim_customer(customer_id, is_current) WHERE is_current = TRUE;
CREATE INDEX idx_dim_account_customer ON dim_account(customer_key);

-- Fact indexes
CREATE INDEX idx_fct_transactions_account_date ON fct_transactions(account_key, date_key);
CREATE INDEX idx_fct_transactions_customer_date ON fct_transactions(customer_key, date_key);
CREATE INDEX idx_fct_daily_balances_account_date ON fct_daily_balances(account_key, date_key);

-- Partitioning for large facts
CREATE TABLE fct_transactions_partitioned (LIKE fct_transactions INCLUDING ALL)
PARTITION BY RANGE (date_key);

CREATE TABLE fct_transactions_2024_q1 PARTITION OF fct_transactions_partitioned
    FOR VALUES FROM (20240101) TO (20240401);
```

### Spark Optimization

**Configuration:**
```python
spark_config = {
    "spark.sql.shuffle.partitions": "6",  # Match Kafka partitions
    "spark.executor.memory": "4g",
    "spark.executor.cores": "2",
    "spark.default.parallelism": "12",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.files.maxPartitionBytes": "134217728",  # 128MB
}
```

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system—essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Currency Support Universality

For any valid ISO 4217 currency code, the Banking System SHALL successfully store and retrieve amounts in that currency without data loss or corruption.

**Validates: Requirements 1.4**

### Property 2: Transfer Creates Balanced Transactions

For any transfer operation between two accounts, the system SHALL create exactly two transaction records (one debit, one credit) where the absolute values of the amounts are equal and the sum of signed amounts equals zero.

**Validates: Requirements 1.6**

### Property 3: Reversal Linkage Integrity

For any transaction that is reversed, the system SHALL create a reversal record that correctly references the original transaction ID, and the reversal amount SHALL equal the original transaction amount.

**Validates: Requirements 1.7**

### Property 4: CDC Capture Completeness

For any database operation (INSERT, UPDATE, DELETE) on any Banking System table, the CDC Engine SHALL capture and publish a corresponding CDC event to Kafka with the correct operation type and complete payload within the specified latency window.

**Validates: Requirements 2.1, 2.2, 2.3, 2.5, 2.6, 2.7**

### Property 5: Bronze Layer Preservation

For any CDC event written to the Bronze Layer in Parquet format, reading the event back SHALL produce a payload that is structurally equivalent to the original CDC event, preserving all metadata and nested fields.

**Validates: Requirements 4.1, 4.3**

### Property 6: Bronze Layer Partitioning Correctness

For any CDC event with table name T and event date D, the event SHALL be written to exactly the partition path `/data/bronze/table_name=T/event_date=D/` and SHALL be retrievable by filtering on those partition columns.

**Validates: Requirements 4.2**

### Property 7: Bronze Layer Idempotency

For any CDC event processed by the Bronze Layer, processing the same event multiple times SHALL result in exactly one record in the Bronze Layer storage, and the content of that record SHALL be identical regardless of how many times the event was processed.

**Validates: Requirements 4.4**

### Property 8: Silver Layer Type Standardization

For any record processed from Bronze to Silver layer, all date/timestamp fields SHALL be converted to ISO 8601 format, all currency codes SHALL be normalized to uppercase ISO 4217 format, and all data types SHALL conform to the target schema.

**Validates: Requirements 5.1, 5.4, 5.5**

### Property 9: Silver Layer Validation Quarantine

For any record that fails a data quality validation rule (null required field, out-of-range value, invalid format), the Silver Layer SHALL quarantine the record to a separate quarantine storage, and that record SHALL NOT appear in the Silver Layer output.

**Validates: Requirements 5.2, 5.3, 5.6**

### Property 10: Silver Layer Deduplication

For any set of CDC events with the same natural key (e.g., same transaction_id), the Silver Layer SHALL produce exactly one record in the output, selecting the record with the latest kafka_timestamp.

**Validates: Requirements 5.8**

### Property 11: SCD Type 2 Version Management

For any customer attribute change in the source system, the Customer Dimension SHALL create a new record version with the updated values, close the previous version by setting its effective_end_date and is_current=false, and ensure exactly one version has is_current=true for each customer_id at any point in time.

**Validates: Requirements 6.2, 7.1, 7.2, 7.3, 7.4, 7.5, 7.7**

### Property 12: SCD Type 2 Natural Key Preservation

For any customer and all versions of that customer's dimension record, the customer_id (natural key) SHALL be identical across all versions, enabling historical tracking of changes to the same logical customer.

**Validates: Requirements 7.6**

### Property 13: Surrogate Key Uniqueness

For any dimension table (customers, accounts, dates), every record SHALL have a unique surrogate key (customer_key, account_key, date_key), and no two records SHALL share the same surrogate key value.

**Validates: Requirements 6.6**

### Property 14: Referential Integrity Enforcement

For any transaction fact record, the account_key, customer_key, and date_key foreign key values SHALL reference existing records in their respective dimension tables (dim_account, dim_customer, dim_date), and attempts to insert facts with non-existent foreign keys SHALL be rejected.

**Validates: Requirements 6.7**

### Property 15: Balance Snapshot Calculation Correctness

For any account and any date, the closing_balance in fct_daily_balances SHALL equal the opening_balance plus total_credits minus total_debits, where these values are calculated from the transaction history up to that date.

**Validates: Requirements 8.4**

### Property 16: Balance Snapshot Completeness

For any date D where balance snapshots are generated, every account that has status='ACTIVE' on date D SHALL have exactly one corresponding record in fct_daily_balances with date_key matching D.

**Validates: Requirements 8.6**

### Property 17: Reconciliation Count Accuracy

For any table T and date D, when Layer 1 reconciliation counts records in the source Banking System and CDC events in Kafka, the difference between these counts SHALL be accurately reported, and if the discrepancy percentage exceeds the threshold (0.1%), an alert SHALL be triggered.

**Validates: Requirements 9.1, 9.2, 9.3, 9.5**

### Property 18: Reconciliation Audit Trail

For any reconciliation run (Layer 1, 2, 3, or 4), the Reconciliation Engine SHALL create a record in the rec_results audit table with accurate source_count, target_count, discrepancy, and status values, and this record SHALL be persisted for historical analysis.

**Validates: Requirements 9.6**

### Property 19: Layer 2 Gap Detection

For any discrepancy detected during Layer 2 reconciliation (Kafka to Bronze), the Reconciliation Engine SHALL identify and report the specific Kafka offset ranges that are missing from the Bronze Layer, enabling targeted reprocessing.

**Validates: Requirements 10.6**

### Property 20: Layer 3 Metric Consistency

For any financial metric (e.g., sum of transaction amounts) calculated from both Bronze Layer and Data Warehouse for the same date, the percentage difference SHALL be less than 0.01%, or the reconciliation SHALL report a failure.

**Validates: Requirements 11.3, 11.4**

### Property 21: Transfer Balance Validation

For any transfer transaction in fct_transactions, when grouped by transfer_reference, the sum of all transaction amounts (debit + credit) SHALL equal zero, confirming double-entry bookkeeping integrity.

**Validates: Requirements 11.6**

### Property 22: Balance Proof Accuracy

For any account and date, when the Reconciliation Engine calculates expected balance from transaction history and compares it to the stored Balance Snapshot, the absolute difference SHALL be less than 0.01 in the account's currency, or a balance proof failure SHALL be reported.

**Validates: Requirements 12.1, 12.2, 12.3**

### Property 23: Daily Accounting Equation

For any date D and currency C, the sum of all debit amounts in fct_transactions SHALL equal the sum of all credit amounts within a tolerance of 0.01, confirming the fundamental accounting equation (Debits = Credits).

**Validates: Requirements 12.4**

### Property 24: Fraud Velocity Detection

For any account that has more than 5 transactions within a 1-hour window, the Fraud Detection System SHALL publish a fraud alert with rule_type='VELOCITY' and a calculated risk score within 5 seconds of the threshold being exceeded.

**Validates: Requirements 13.2, 13.5**

### Property 25: Fraud Anomaly Detection

For any transaction where the amount exceeds 3 standard deviations from the account's historical transaction mean, the Fraud Detection System SHALL publish a fraud alert with rule_type='ANOMALY' and include the z-score in the alert details.

**Validates: Requirements 13.3**

### Property 26: Fraud Risk Scoring

For any fraud alert generated by the Fraud Detection System, the alert SHALL include a valid risk_score field with a numeric value between 0 and 100, calculated based on the specific fraud pattern detected.

**Validates: Requirements 13.6**

### Property 27: Fraud Windowed Aggregations

For any fraud detection rule that uses time-based windowing (1 hour, 24 hour, 7 day), the aggregated statistics SHALL correctly include only transactions within the specified time window, using event_time for window assignment.

**Validates: Requirements 13.7**

### Property 28: Static PII Masking Consistency

For any PII field (name, email, phone, national_id), applying the static masking function multiple times to the same input value SHALL produce the same masked output value, ensuring deterministic masking for consistent joins and lookups.

**Validates: Requirements 15.6**

### Property 29: Static PII Format Preservation

For any email or phone number subjected to static masking, the masked output SHALL preserve the original format structure (email: contains @, phone: maintains length pattern), enabling format-aware processing downstream.

**Validates: Requirements 15.2, 15.3, 15.5**

### Property 30: Dynamic PII Role-Based Masking

For any query executed by a user with role='analyst_role', all PII fields (full_name, address, date_of_birth) SHALL be masked or redacted in the query results, while the same query executed by a user with role='admin_role' SHALL return unmasked values.

**Validates: Requirements 16.1, 16.2, 16.3**

### Property 31: Dynamic PII Non-Destructive Masking

For any PII masking applied through database views or policies, the underlying base table data SHALL remain unmodified, and querying the base table directly (with appropriate permissions) SHALL return unmasked original values.

**Validates: Requirements 16.5**

### Property 32: PII Access Audit Logging

For any query that accesses unmasked PII data (executed by admin_role users), an entry SHALL be created in the pii_access_log audit table with user_name, table_name, customer_id, and timestamp, ensuring a complete audit trail.

**Validates: Requirements 16.6**

### Property 33: Data Quality Validation Completeness

For any record processed through the Silver Layer, all configured Great Expectations validation rules SHALL be evaluated, and the validation result (pass/fail) SHALL be recorded in the validation metadata, with failed records quarantined.

**Validates: Requirements 17.1, 17.2, 17.3, 17.4, 17.5**

### Property 34: Idempotent Warehouse Updates

For any CDC event with event_id E and timestamp T processed multiple times, the Data Warehouse SHALL contain exactly one record corresponding to that event, and reprocessing SHALL update (not duplicate) the record only if the new timestamp is later than the existing record's timestamp.

**Validates: Requirements 18.1, 18.2, 18.3, 18.4, 18.5**

### Property 35: Balance Snapshot Idempotency

For any account and date D, regenerating the balance snapshot SHALL replace the existing snapshot record for that date (if any) rather than creating a duplicate, ensuring exactly one snapshot per account per date.

**Validates: Requirements 18.6**

## Design Traceoffs & Decisions

**Medallion vs Single-Layer:**
- **Decision**: Three-layer medallion architecture
- **Rationale**: Separates concerns (audit, quality, analytics), enables data quality gates, supports replay
- **Tradeoff**: Increased storage cost and processing latency vs data quality and flexibility

**Lambda vs Kappa Architecture:**
- **Decision**: Lambda (stream + batch)
- **Rationale**: Real-time fraud detection requires stream processing, complex analytics benefit from batch
- **Tradeoff**: Operational complexity of two processing paths vs meeting both latency requirements

**PostgreSQL vs Snowflake:**
- **Decision**: PostgreSQL for local, Snowflake patterns for cloud
- **Rationale**: Local development friendliness, cost effectiveness, cloud portability
- **Tradeoff**: Missing Snowflake-specific features (time travel, zero-copy cloning) in local env

**dbt vs Spark for Gold Layer:**
- **Decision**: dbt for dimensional modeling
- **Rationale**: SQL-based (analyst-friendly), version controlled, testable, strong SCD support
- **Tradeoff**: Less flexible than Spark for complex transformations

**Avro vs JSON:**
- **Decision**: Avro for Kafka serialization
- **Rationale**: Schema evolution, type safety, compact binary format, Schema Registry integration
- **Tradeoff**: Requires Schema Registry infrastructure, less human-readable

## Conclusion

This design specification provides a comprehensive blueprint for implementing the Banking CDC and Reconciliation Pipeline. The architecture balances real-time processing requirements with batch analytics needs through a lambda architecture pattern, while the medallion approach ensures data quality at each processing stage.

Key design principles—simplicity, idempotency, testability, and observability—guide all implementation decisions. The correctness properties defined above serve as the foundation for property-based testing, ensuring the system behaves correctly across all valid inputs and scenarios.

The modular component design enables independent development, testing, and scaling of each subsystem while maintaining end-to-end integrity through comprehensive reconciliation and monitoring capabilities.
