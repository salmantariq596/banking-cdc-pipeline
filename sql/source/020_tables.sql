/*
  020_tables.sql: core banking tables, constraints and indexes.
  Idempotent: each object is created only if missing.

  Conventions (AGENTS.md section 4, ADR-0002, ADR-0003):
    - Money is DECIMAL(19,4). TRANSACTIONS.amount is signed: credit > 0, debit < 0.
    - Timestamps are UTC (SYSUTCDATETIME). posting_date is the business date.
    - Constraints are the last line of defence; procedures enforce the same rules first.
  Requirements: R-1.1 .. R-1.7
*/
SET NOCOUNT ON;
USE BankingDB;
GO

IF OBJECT_ID(N'dbo.CUSTOMERS', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.CUSTOMERS (
        customer_id      BIGINT IDENTITY(1,1) NOT NULL,
        customer_number  VARCHAR(20)    NOT NULL,
        full_name        NVARCHAR(200)  NOT NULL,
        email            VARCHAR(254)   NOT NULL,
        phone_number     VARCHAR(20)    NULL,
        national_id      VARCHAR(50)    NULL,
        date_of_birth    DATE           NULL,
        address          NVARCHAR(500)  NULL,
        created_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_CUSTOMERS_created_at DEFAULT SYSUTCDATETIME(),
        updated_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_CUSTOMERS_updated_at DEFAULT SYSUTCDATETIME(),
        risk_rating      VARCHAR(10)    NULL,
        CONSTRAINT PK_CUSTOMERS PRIMARY KEY CLUSTERED (customer_id),
        CONSTRAINT UQ_CUSTOMERS_customer_number UNIQUE (customer_number),
        CONSTRAINT CK_CUSTOMERS_email CHECK (email LIKE '%_@_%._%'),
        CONSTRAINT CK_CUSTOMERS_full_name CHECK (LEN(full_name) > 0),
        CONSTRAINT CK_CUSTOMERS_date_of_birth CHECK (date_of_birth IS NULL OR date_of_birth >= '1900-01-01'),
        CONSTRAINT CK_CUSTOMERS_risk_rating CHECK (risk_rating IN ('LOW', 'MEDIUM', 'HIGH'))
    );
    -- National IDs are unique when present.
    CREATE UNIQUE INDEX UX_CUSTOMERS_national_id ON dbo.CUSTOMERS (national_id) WHERE national_id IS NOT NULL;
END
GO

-- Migration 2026-12-15 (ADR-0021): risk_rating on a database created before it. Same definition
-- as above. 040_cdc.sql then adds a capture instance that includes it.
IF COL_LENGTH(N'dbo.CUSTOMERS', N'risk_rating') IS NULL
    ALTER TABLE dbo.CUSTOMERS ADD risk_rating VARCHAR(10) NULL
        CONSTRAINT CK_CUSTOMERS_risk_rating CHECK (risk_rating IN ('LOW', 'MEDIUM', 'HIGH'));
GO

IF OBJECT_ID(N'dbo.ACCOUNTS', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.ACCOUNTS (
        account_id       BIGINT IDENTITY(1,1) NOT NULL,
        account_number   VARCHAR(34)    NOT NULL,  -- IBAN max length
        customer_id      BIGINT         NOT NULL,
        account_type     VARCHAR(10)    NOT NULL,
        currency         CHAR(3)        NOT NULL,
        current_balance  DECIMAL(19,4)  NOT NULL CONSTRAINT DF_ACCOUNTS_current_balance DEFAULT (0),
        credit_limit     DECIMAL(19,4)  NOT NULL CONSTRAINT DF_ACCOUNTS_credit_limit DEFAULT (0),
        status           VARCHAR(10)    NOT NULL CONSTRAINT DF_ACCOUNTS_status DEFAULT ('ACTIVE'),
        opened_at        DATETIME2(3)   NOT NULL CONSTRAINT DF_ACCOUNTS_opened_at DEFAULT SYSUTCDATETIME(),
        updated_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_ACCOUNTS_updated_at DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_ACCOUNTS PRIMARY KEY CLUSTERED (account_id),
        CONSTRAINT UQ_ACCOUNTS_account_number UNIQUE (account_number),
        CONSTRAINT FK_ACCOUNTS_CUSTOMERS FOREIGN KEY (customer_id) REFERENCES dbo.CUSTOMERS (customer_id),
        CONSTRAINT CK_ACCOUNTS_account_type CHECK (account_type IN ('SAVINGS', 'CURRENT', 'CREDIT')),
        CONSTRAINT CK_ACCOUNTS_currency CHECK (currency LIKE '[A-Z][A-Z][A-Z]'),
        CONSTRAINT CK_ACCOUNTS_status CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
        CONSTRAINT CK_ACCOUNTS_credit_limit CHECK (credit_limit >= 0 AND (account_type = 'CREDIT' OR credit_limit = 0)),
        -- Savings/current never go negative; credit accounts stop at -credit_limit.
        CONSTRAINT CK_ACCOUNTS_balance_floor CHECK (current_balance >= -credit_limit)
    );
    CREATE INDEX IX_ACCOUNTS_customer_id ON dbo.ACCOUNTS (customer_id);
END
GO

IF OBJECT_ID(N'dbo.TRANSFERS', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.TRANSFERS (
        transfer_id         BIGINT IDENTITY(1,1) NOT NULL,
        transfer_reference  VARCHAR(64)    NOT NULL,
        source_account_id   BIGINT         NOT NULL,
        target_account_id   BIGINT         NOT NULL,
        amount              DECIMAL(19,4)  NOT NULL,  -- positive magnitude
        currency            CHAR(3)        NOT NULL,
        initiated_at        DATETIME2(3)   NOT NULL,
        completed_at        DATETIME2(3)   NULL,
        status              VARCHAR(10)    NOT NULL,
        description         NVARCHAR(500)  NULL,
        CONSTRAINT PK_TRANSFERS PRIMARY KEY CLUSTERED (transfer_id),
        CONSTRAINT UQ_TRANSFERS_transfer_reference UNIQUE (transfer_reference),
        CONSTRAINT FK_TRANSFERS_source FOREIGN KEY (source_account_id) REFERENCES dbo.ACCOUNTS (account_id),
        CONSTRAINT FK_TRANSFERS_target FOREIGN KEY (target_account_id) REFERENCES dbo.ACCOUNTS (account_id),
        CONSTRAINT CK_TRANSFERS_distinct_accounts CHECK (source_account_id <> target_account_id),
        CONSTRAINT CK_TRANSFERS_amount CHECK (amount > 0),
        CONSTRAINT CK_TRANSFERS_currency CHECK (currency LIKE '[A-Z][A-Z][A-Z]'),
        CONSTRAINT CK_TRANSFERS_status CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED', 'REVERSED')),
        CONSTRAINT CK_TRANSFERS_completed CHECK (completed_at IS NULL OR completed_at >= initiated_at)
    );
    CREATE INDEX IX_TRANSFERS_source_account_id ON dbo.TRANSFERS (source_account_id);
    CREATE INDEX IX_TRANSFERS_target_account_id ON dbo.TRANSFERS (target_account_id);
END
GO

IF OBJECT_ID(N'dbo.TRANSACTIONS', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.TRANSACTIONS (
        transaction_id              BIGINT IDENTITY(1,1) NOT NULL,
        transaction_reference       VARCHAR(100)   NOT NULL,
        account_id                  BIGINT         NOT NULL,
        transaction_type            VARCHAR(12)    NOT NULL,
        amount                      DECIMAL(19,4)  NOT NULL,  -- signed: credit > 0, debit < 0
        currency                    CHAR(3)        NOT NULL,
        balance_after               DECIMAL(19,4)  NOT NULL,
        transaction_date            DATETIME2(3)   NOT NULL,  -- UTC event time
        posting_date                DATE           NOT NULL,  -- business date (ADR-0003)
        description                 NVARCHAR(500)  NULL,
        channel                     VARCHAR(10)    NOT NULL,
        transfer_id                 BIGINT         NULL,
        reversal_of_transaction_id  BIGINT         NULL,
        CONSTRAINT PK_TRANSACTIONS PRIMARY KEY CLUSTERED (transaction_id),
        CONSTRAINT UQ_TRANSACTIONS_transaction_reference UNIQUE (transaction_reference),
        CONSTRAINT FK_TRANSACTIONS_ACCOUNTS FOREIGN KEY (account_id) REFERENCES dbo.ACCOUNTS (account_id),
        CONSTRAINT FK_TRANSACTIONS_TRANSFERS FOREIGN KEY (transfer_id) REFERENCES dbo.TRANSFERS (transfer_id),
        CONSTRAINT FK_TRANSACTIONS_reversal_of FOREIGN KEY (reversal_of_transaction_id) REFERENCES dbo.TRANSACTIONS (transaction_id),
        CONSTRAINT CK_TRANSACTIONS_type CHECK (transaction_type IN ('DEPOSIT', 'WITHDRAWAL', 'TRANSFER_DR', 'TRANSFER_CR', 'REVERSAL')),
        CONSTRAINT CK_TRANSACTIONS_channel CHECK (channel IN ('ATM', 'ONLINE', 'BRANCH', 'MOBILE', 'POS', 'SYSTEM')),
        CONSTRAINT CK_TRANSACTIONS_currency CHECK (currency LIKE '[A-Z][A-Z][A-Z]'),
        CONSTRAINT CK_TRANSACTIONS_amount_nonzero CHECK (amount <> 0),
        -- Sign follows the type; reversals carry the opposite sign of their original.
        CONSTRAINT CK_TRANSACTIONS_amount_sign CHECK (
               (transaction_type IN ('DEPOSIT', 'TRANSFER_CR') AND amount > 0)
            OR (transaction_type IN ('WITHDRAWAL', 'TRANSFER_DR') AND amount < 0)
            OR  transaction_type = 'REVERSAL'
        ),
        -- Transfer legs always point at their transfer.
        CONSTRAINT CK_TRANSACTIONS_transfer_link CHECK (
            transaction_type NOT IN ('TRANSFER_DR', 'TRANSFER_CR') OR transfer_id IS NOT NULL
        ),
        -- Exactly the reversal rows point at an original.
        CONSTRAINT CK_TRANSACTIONS_reversal_link CHECK (
               (transaction_type = 'REVERSAL' AND reversal_of_transaction_id IS NOT NULL)
            OR (transaction_type <> 'REVERSAL' AND reversal_of_transaction_id IS NULL)
        ),
        CONSTRAINT CK_TRANSACTIONS_posting_date CHECK (posting_date = CAST(transaction_date AS DATE))
    );
    CREATE INDEX IX_TRANSACTIONS_account_date ON dbo.TRANSACTIONS (account_id, transaction_date) INCLUDE (amount, balance_after);
    CREATE INDEX IX_TRANSACTIONS_posting_date ON dbo.TRANSACTIONS (posting_date);
    CREATE INDEX IX_TRANSACTIONS_transfer_id ON dbo.TRANSACTIONS (transfer_id) WHERE transfer_id IS NOT NULL;
    -- A transaction can be reversed at most once (P36).
    CREATE UNIQUE INDEX UX_TRANSACTIONS_reversal_of ON dbo.TRANSACTIONS (reversal_of_transaction_id)
        WHERE reversal_of_transaction_id IS NOT NULL;
END
GO

IF OBJECT_ID(N'dbo.REVERSALS', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.REVERSALS (
        reversal_id               BIGINT IDENTITY(1,1) NOT NULL,
        reversal_reference        VARCHAR(64)    NOT NULL,
        original_transaction_id   BIGINT         NOT NULL,
        reversal_transaction_id   BIGINT         NOT NULL,
        amount                    DECIMAL(19,4)  NOT NULL,  -- positive magnitude of the original
        reversed_at               DATETIME2(3)   NOT NULL,
        reason                    NVARCHAR(500)  NOT NULL,
        approved_by               VARCHAR(100)   NOT NULL,
        CONSTRAINT PK_REVERSALS PRIMARY KEY CLUSTERED (reversal_id),
        -- One request may reverse both legs of a transfer, so the reference repeats per leg.
        CONSTRAINT UQ_REVERSALS_reference_original UNIQUE (reversal_reference, original_transaction_id),
        CONSTRAINT UQ_REVERSALS_original UNIQUE (original_transaction_id),
        CONSTRAINT UQ_REVERSALS_reversal_txn UNIQUE (reversal_transaction_id),
        CONSTRAINT FK_REVERSALS_original FOREIGN KEY (original_transaction_id) REFERENCES dbo.TRANSACTIONS (transaction_id),
        CONSTRAINT FK_REVERSALS_reversal_txn FOREIGN KEY (reversal_transaction_id) REFERENCES dbo.TRANSACTIONS (transaction_id),
        CONSTRAINT CK_REVERSALS_amount CHECK (amount > 0)
    );
END
GO
