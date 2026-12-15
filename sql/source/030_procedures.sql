/*
  030_procedures.sql: the only write path for money and customer data.

  Every balance change goes through dbo.usp_post_entry, called inside a transaction that already
  holds UPDLOCK on the affected account rows. Public procedures:

    sp_create_customer         idempotent on customer_number
    sp_open_account            idempotent on account_number; opening deposit is a real DEPOSIT row
    sp_process_transaction     DEPOSIT / WITHDRAWAL; idempotent on transaction_reference
    sp_process_transfer        two legs sharing transfer_id; idempotent on transfer_reference
    sp_reverse_transaction     opposite-signed row(s); a transfer reverses both legs
    sp_update_customer_contact contact changes (drives SCD2 downstream)

  Every public procedure returns exactly one result set describing the outcome, including on
  idempotent replay (is_replay = 1).

  Procedures may run inside a caller's transaction (the seed batches commits). Their own
  BEGIN/COMMIT then nests, and any error is re-thrown with no local handling: the caller's whole
  unit rolls back (SET XACT_ABORT ON), so no partial work or FAILED-transfer row is committed.

  Error numbers (THROW):
    50001 account not found              50002 account closed / frozen for debits
    50003 insufficient funds             50004 posting earlier than the account's latest transaction
    50005 cross-currency transfer        50006 cannot reverse a reversal
    50007 already reversed               50009 reference reused for a different request
    50010-50019 invalid argument         50020 transaction not found
    50030 customer not found             50090 internal misuse

  Requirements: R-1.2, R-1.5, R-1.6, R-1.7, R-18.3. ADR-0002, ADR-0003.
*/
USE BankingDB;
GO

/* ------------------------------------------------------------------------------------------
   Internal: post one signed entry to one account. Caller owns the transaction and has already
   locked the account (or relies on the UPDLOCK below for single-account postings).
   Not granted to application logins; reachable only through the public procedures.
------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.usp_post_entry
    @account_id                  BIGINT,
    @transaction_type            VARCHAR(12),
    @signed_amount               DECIMAL(19,4),
    @transaction_reference       VARCHAR(100),
    @channel                     VARCHAR(10),
    @description                 NVARCHAR(500),
    @transaction_ts              DATETIME2(3) = NULL,  -- NULL = now, taken after the lock is held
    @transfer_id                 BIGINT = NULL,
    @reversal_of_transaction_id  BIGINT = NULL,
    @transaction_id              BIGINT OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @@TRANCOUNT = 0
        THROW 50090, 'usp_post_entry must run inside the caller''s transaction.', 1;

    DECLARE @balance DECIMAL(19,4), @credit_limit DECIMAL(19,4), @currency CHAR(3),
            @status VARCHAR(10), @new_balance DECIMAL(19,4), @last_ts DATETIME2(3);

    SELECT @balance = current_balance, @credit_limit = credit_limit,
           @currency = currency, @status = status
    FROM dbo.ACCOUNTS WITH (UPDLOCK, ROWLOCK)
    WHERE account_id = @account_id;

    IF @currency IS NULL
        THROW 50001, 'Account not found.', 1;
    IF @status = 'CLOSED'
        THROW 50002, 'Account is closed.', 1;
    IF @status = 'FROZEN' AND @signed_amount < 0
        THROW 50002, 'Account is frozen; debits are not allowed.', 1;

    -- Read the clock only after the row lock is held: concurrent postings to one account then get
    -- timestamps in commit order, so the out-of-order guard below never rejects a live posting.
    IF @transaction_ts IS NULL
        SET @transaction_ts = SYSUTCDATETIME();

    -- balance_after must follow event-time order, so postings cannot go back in time.
    SELECT @last_ts = MAX(transaction_date)
    FROM dbo.TRANSACTIONS
    WHERE account_id = @account_id;

    IF @last_ts IS NOT NULL AND @transaction_ts < @last_ts
        THROW 50004, 'Posting is earlier than the account''s latest transaction.', 1;

    SET @new_balance = @balance + @signed_amount;
    IF @new_balance < -@credit_limit
        THROW 50003, 'Insufficient funds.', 1;

    UPDATE dbo.ACCOUNTS
    SET current_balance = @new_balance,
        updated_at = SYSUTCDATETIME()
    WHERE account_id = @account_id;

    INSERT INTO dbo.TRANSACTIONS (
        transaction_reference, account_id, transaction_type, amount, currency, balance_after,
        transaction_date, posting_date, description, channel, transfer_id, reversal_of_transaction_id
    )
    VALUES (
        @transaction_reference, @account_id, @transaction_type, @signed_amount, @currency, @new_balance,
        @transaction_ts, CAST(@transaction_ts AS DATE), @description, @channel, @transfer_id,
        @reversal_of_transaction_id
    );

    SET @transaction_id = CAST(SCOPE_IDENTITY() AS BIGINT);
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_create_customer
    @customer_number  VARCHAR(20),
    @full_name        NVARCHAR(200),
    @email            VARCHAR(254),
    @phone_number     VARCHAR(20)   = NULL,
    @national_id      VARCHAR(50)   = NULL,
    @date_of_birth    DATE          = NULL,
    @address          NVARCHAR(500) = NULL,
    @created_at       DATETIME2(3)  = NULL,
    @risk_rating      VARCHAR(10)   = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Inside a caller's transaction (batched load), errors are re-thrown untouched: the caller
    -- owns the rollback, and nothing (replay lookup, FAILED row) may run outside its unit.
    DECLARE @caller_owns_transaction BIT = IIF(@@TRANCOUNT > 0, 1, 0);

    IF @customer_number IS NULL OR LEN(@customer_number) = 0
        THROW 50010, 'customer_number is required.', 1;

    DECLARE @customer_id BIGINT, @is_replay BIT = 0,
            @ts DATETIME2(3) = COALESCE(@created_at, SYSUTCDATETIME());

    SELECT @customer_id = customer_id FROM dbo.CUSTOMERS WHERE customer_number = @customer_number;

    IF @customer_id IS NOT NULL
        SET @is_replay = 1;
    ELSE
    BEGIN TRY
        INSERT INTO dbo.CUSTOMERS (
            customer_number, full_name, email, phone_number, national_id, date_of_birth,
            address, created_at, updated_at, risk_rating
        )
        VALUES (
            @customer_number, @full_name, @email, @phone_number, @national_id, @date_of_birth,
            @address, @ts, @ts, @risk_rating
        );
        SET @customer_id = CAST(SCOPE_IDENTITY() AS BIGINT);
    END TRY
    BEGIN CATCH
        IF @caller_owns_transaction = 1
            THROW;
        -- A concurrent call with the same customer_number won the race: treat as a replay.
        IF ERROR_NUMBER() IN (2601, 2627)
           AND EXISTS (SELECT 1 FROM dbo.CUSTOMERS WHERE customer_number = @customer_number)
        BEGIN
            SELECT @customer_id = customer_id FROM dbo.CUSTOMERS WHERE customer_number = @customer_number;
            SET @is_replay = 1;
        END
        ELSE
            THROW;
    END CATCH;

    SELECT @customer_id AS customer_id, @is_replay AS is_replay;
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_open_account
    @account_number   VARCHAR(34),
    @customer_id      BIGINT,
    @account_type     VARCHAR(10),
    @currency         CHAR(3),
    @credit_limit     DECIMAL(19,4) = 0,
    @opening_deposit  DECIMAL(19,4) = 0,
    @opened_at        DATETIME2(3)  = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Inside a caller's transaction (batched load), errors are re-thrown untouched: the caller
    -- owns the rollback, and nothing (replay lookup, FAILED row) may run outside its unit.
    DECLARE @caller_owns_transaction BIT = IIF(@@TRANCOUNT > 0, 1, 0);

    IF @account_number IS NULL OR LEN(@account_number) = 0
        THROW 50010, 'account_number is required.', 1;
    IF @opening_deposit IS NULL OR @opening_deposit < 0
        THROW 50012, 'opening_deposit must be zero or positive.', 1;

    DECLARE @account_id BIGINT, @is_replay BIT = 0, @deposit_id BIGINT,
            @ts DATETIME2(3) = COALESCE(@opened_at, SYSUTCDATETIME());

    SELECT @account_id = account_id FROM dbo.ACCOUNTS WHERE account_number = @account_number;

    IF @account_id IS NOT NULL
        SET @is_replay = 1;
    ELSE
    BEGIN TRY
        BEGIN TRANSACTION;

        INSERT INTO dbo.ACCOUNTS (
            account_number, customer_id, account_type, currency, current_balance, credit_limit,
            status, opened_at, updated_at
        )
        VALUES (
            @account_number, @customer_id, @account_type, UPPER(@currency), 0, @credit_limit,
            'ACTIVE', @ts, @ts
        );
        SET @account_id = CAST(SCOPE_IDENTITY() AS BIGINT);

        -- The opening balance is a real transaction, so the balance always equals the sum of
        -- transactions (reconciliation Layer 4 depends on this).
        IF @opening_deposit > 0
        BEGIN
            DECLARE @opening_reference VARCHAR(100) = 'OPEN-' + @account_number;
            EXEC dbo.usp_post_entry
                @account_id = @account_id,
                @transaction_type = 'DEPOSIT',
                @signed_amount = @opening_deposit,
                @transaction_reference = @opening_reference,
                @channel = 'BRANCH',
                @description = N'Opening deposit',
                @transaction_ts = @ts,
                @transaction_id = @deposit_id OUTPUT;
        END

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @caller_owns_transaction = 1
            THROW;
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        IF ERROR_NUMBER() IN (2601, 2627)
           AND EXISTS (SELECT 1 FROM dbo.ACCOUNTS WHERE account_number = @account_number)
        BEGIN
            SELECT @account_id = account_id FROM dbo.ACCOUNTS WHERE account_number = @account_number;
            SET @is_replay = 1;
        END
        ELSE
            THROW;
    END CATCH;

    SELECT @account_id AS account_id, @is_replay AS is_replay;
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_process_transaction
    @transaction_reference  VARCHAR(100),
    @account_id             BIGINT,
    @transaction_type       VARCHAR(12),
    @amount                 DECIMAL(19,4),   -- positive magnitude; the sign follows the type
    @channel                VARCHAR(10),
    @description            NVARCHAR(500) = NULL,
    @transaction_date       DATETIME2(3)  = NULL   -- for chronological backfill; default now (UTC)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Inside a caller's transaction (batched load), errors are re-thrown untouched: the caller
    -- owns the rollback, and nothing (replay lookup, FAILED row) may run outside its unit.
    DECLARE @caller_owns_transaction BIT = IIF(@@TRANCOUNT > 0, 1, 0);

    IF @transaction_reference IS NULL OR LEN(@transaction_reference) = 0
        THROW 50010, 'transaction_reference is required.', 1;
    IF @transaction_type IS NULL OR @transaction_type NOT IN ('DEPOSIT', 'WITHDRAWAL')
        THROW 50011, 'transaction_type must be DEPOSIT or WITHDRAWAL.', 1;
    IF @amount IS NULL OR @amount <= 0
        THROW 50012, 'amount must be a positive magnitude.', 1;

    IF @transaction_date > DATEADD(SECOND, 5, SYSUTCDATETIME())
        THROW 50013, 'transaction_date cannot be in the future.', 1;

    DECLARE @signed DECIMAL(19,4) = CASE WHEN @transaction_type = 'DEPOSIT' THEN @amount ELSE -@amount END;
    DECLARE @transaction_id BIGINT, @is_replay BIT = 0,
            @existing_account BIGINT, @existing_amount DECIMAL(19,4);

    -- Idempotent replay: the same reference returns the original posting unchanged.
    SELECT @transaction_id = transaction_id, @existing_account = account_id, @existing_amount = amount
    FROM dbo.TRANSACTIONS
    WHERE transaction_reference = @transaction_reference;

    IF @transaction_id IS NOT NULL
    BEGIN
        IF @existing_account <> @account_id OR @existing_amount <> @signed
            THROW 50009, 'transaction_reference was already used for a different request.', 1;
        SET @is_replay = 1;
    END
    ELSE
    BEGIN TRY
        BEGIN TRANSACTION;
        EXEC dbo.usp_post_entry
            @account_id = @account_id,
            @transaction_type = @transaction_type,
            @signed_amount = @signed,
            @transaction_reference = @transaction_reference,
            @channel = @channel,
            @description = @description,
            @transaction_ts = @transaction_date,
            @transaction_id = @transaction_id OUTPUT;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @caller_owns_transaction = 1
            THROW;
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        IF ERROR_NUMBER() IN (2601, 2627)
           AND EXISTS (SELECT 1 FROM dbo.TRANSACTIONS WHERE transaction_reference = @transaction_reference)
        BEGIN
            SELECT @transaction_id = transaction_id FROM dbo.TRANSACTIONS
            WHERE transaction_reference = @transaction_reference;
            SET @is_replay = 1;
        END
        ELSE
            THROW;
    END CATCH;

    SELECT t.transaction_id, t.balance_after, @is_replay AS is_replay
    FROM dbo.TRANSACTIONS AS t
    WHERE t.transaction_id = @transaction_id;
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_process_transfer
    @transfer_reference  VARCHAR(64),
    @source_account_id   BIGINT,
    @target_account_id   BIGINT,
    @amount              DECIMAL(19,4),   -- positive magnitude
    @channel             VARCHAR(10),
    @description         NVARCHAR(500) = NULL,
    @transfer_date       DATETIME2(3)  = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Inside a caller's transaction (batched load), errors are re-thrown untouched: the caller
    -- owns the rollback, and nothing (replay lookup, FAILED row) may run outside its unit.
    DECLARE @caller_owns_transaction BIT = IIF(@@TRANCOUNT > 0, 1, 0);

    IF @transfer_reference IS NULL OR LEN(@transfer_reference) = 0
        THROW 50010, 'transfer_reference is required.', 1;
    IF @amount IS NULL OR @amount <= 0
        THROW 50012, 'amount must be a positive magnitude.', 1;
    IF @source_account_id IS NULL OR @target_account_id IS NULL OR @source_account_id = @target_account_id
        THROW 50014, 'source and target accounts must be different and not null.', 1;

    DECLARE @ts DATETIME2(3) = @transfer_date;  -- NULL = now, taken after both locks are held
    IF @ts > DATEADD(SECOND, 5, SYSUTCDATETIME())
        THROW 50013, 'transfer_date cannot be in the future.', 1;

    DECLARE @transfer_id BIGINT, @is_replay BIT = 0,
            @existing_source BIGINT, @existing_target BIGINT, @existing_amount DECIMAL(19,4);

    SELECT @transfer_id = transfer_id, @existing_source = source_account_id,
           @existing_target = target_account_id, @existing_amount = amount
    FROM dbo.TRANSFERS
    WHERE transfer_reference = @transfer_reference;

    IF @transfer_id IS NOT NULL
    BEGIN
        IF @existing_source <> @source_account_id OR @existing_target <> @target_account_id
           OR @existing_amount <> @amount
            THROW 50009, 'transfer_reference was already used for a different request.', 1;
        SET @is_replay = 1;
    END
    ELSE
    BEGIN TRY
        BEGIN TRANSACTION;

        DECLARE @first_id BIGINT = IIF(@source_account_id < @target_account_id, @source_account_id, @target_account_id),
                @second_id BIGINT = IIF(@source_account_id < @target_account_id, @target_account_id, @source_account_id),
                @first_currency CHAR(3), @second_currency CHAR(3),
                @debit_id BIGINT, @credit_id BIGINT,
                @debit_reference VARCHAR(100) = @transfer_reference + '-DR',
                @credit_reference VARCHAR(100) = @transfer_reference + '-CR',
                @debit_amount DECIMAL(19,4) = -@amount;

        -- Lock both accounts in ascending id order so opposite transfers (A->B, B->A) cannot deadlock.
        SELECT @first_currency = currency FROM dbo.ACCOUNTS WITH (UPDLOCK, ROWLOCK) WHERE account_id = @first_id;
        SELECT @second_currency = currency FROM dbo.ACCOUNTS WITH (UPDLOCK, ROWLOCK) WHERE account_id = @second_id;

        IF @first_currency IS NULL OR @second_currency IS NULL
            THROW 50001, 'Account not found.', 1;
        IF @first_currency <> @second_currency
            THROW 50005, 'Cross-currency transfers are not supported (ADR-0002).', 1;

        IF @ts IS NULL
            SET @ts = SYSUTCDATETIME();

        INSERT INTO dbo.TRANSFERS (
            transfer_reference, source_account_id, target_account_id, amount, currency,
            initiated_at, completed_at, status, description
        )
        VALUES (
            @transfer_reference, @source_account_id, @target_account_id, @amount, @first_currency,
            @ts, @ts, 'COMPLETED', @description
        );
        SET @transfer_id = CAST(SCOPE_IDENTITY() AS BIGINT);

        EXEC dbo.usp_post_entry
            @account_id = @source_account_id, @transaction_type = 'TRANSFER_DR',
            @signed_amount = @debit_amount, @transaction_reference = @debit_reference,
            @channel = @channel, @description = @description, @transaction_ts = @ts,
            @transfer_id = @transfer_id, @transaction_id = @debit_id OUTPUT;

        EXEC dbo.usp_post_entry
            @account_id = @target_account_id, @transaction_type = 'TRANSFER_CR',
            @signed_amount = @amount, @transaction_reference = @credit_reference,
            @channel = @channel, @description = @description, @transaction_ts = @ts,
            @transfer_id = @transfer_id, @transaction_id = @credit_id OUTPUT;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @caller_owns_transaction = 1
            THROW;
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;

        IF ERROR_NUMBER() IN (2601, 2627)
           AND EXISTS (SELECT 1 FROM dbo.TRANSFERS WHERE transfer_reference = @transfer_reference)
        BEGIN
            SELECT @transfer_id = transfer_id FROM dbo.TRANSFERS WHERE transfer_reference = @transfer_reference;
            SET @is_replay = 1;
        END
        ELSE
        BEGIN
            -- Business rejections are recorded as FAILED transfers (no legs, no balance change), so a
            -- retry with the same reference gets the same answer and the rejection is visible to CDC.
            IF ERROR_NUMBER() IN (50002, 50003, 50005)
               AND NOT EXISTS (SELECT 1 FROM dbo.TRANSFERS WHERE transfer_reference = @transfer_reference)
               AND EXISTS (SELECT 1 FROM dbo.ACCOUNTS WHERE account_id = @source_account_id)
               AND EXISTS (SELECT 1 FROM dbo.ACCOUNTS WHERE account_id = @target_account_id)
            BEGIN
                INSERT INTO dbo.TRANSFERS (
                    transfer_reference, source_account_id, target_account_id, amount, currency,
                    initiated_at, completed_at, status, description
                )
                SELECT @transfer_reference, @source_account_id, @target_account_id, @amount, a.currency,
                       COALESCE(@ts, SYSUTCDATETIME()), NULL, 'FAILED', LEFT(ERROR_MESSAGE(), 500)
                FROM dbo.ACCOUNTS AS a
                WHERE a.account_id = @source_account_id;
            END;
            THROW;
        END
    END CATCH;

    SELECT tr.transfer_id, tr.status, dr.transaction_id AS debit_transaction_id, @is_replay AS is_replay
    FROM dbo.TRANSFERS AS tr
    LEFT JOIN dbo.TRANSACTIONS AS dr
        ON dr.transfer_id = tr.transfer_id AND dr.transaction_type = 'TRANSFER_DR'
    WHERE tr.transfer_id = @transfer_id;
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_reverse_transaction
    @reversal_reference       VARCHAR(64),
    @original_transaction_id  BIGINT,
    @reason                   NVARCHAR(500),
    @approved_by              VARCHAR(100),
    @reversal_date            DATETIME2(3) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Inside a caller's transaction (batched load), errors are re-thrown untouched: the caller
    -- owns the rollback, and nothing (replay lookup, FAILED row) may run outside its unit.
    DECLARE @caller_owns_transaction BIT = IIF(@@TRANCOUNT > 0, 1, 0);

    IF @reversal_reference IS NULL OR LEN(@reversal_reference) = 0
        THROW 50010, 'reversal_reference is required.', 1;
    IF @reason IS NULL OR LEN(@reason) = 0 OR @approved_by IS NULL OR LEN(@approved_by) = 0
        THROW 50015, 'reason and approved_by are required for a reversal.', 1;

    DECLARE @ts DATETIME2(3) = @reversal_date;  -- NULL = now, taken after the account locks are held
    IF @ts > DATEADD(SECOND, 5, SYSUTCDATETIME())
        THROW 50013, 'reversal_date cannot be in the future.', 1;

    DECLARE @is_replay BIT = 0;

    IF EXISTS (SELECT 1 FROM dbo.REVERSALS WHERE reversal_reference = @reversal_reference)
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM dbo.REVERSALS AS r
            JOIN dbo.TRANSACTIONS AS t ON t.transaction_id = r.original_transaction_id
            WHERE r.reversal_reference = @reversal_reference
              AND (r.original_transaction_id = @original_transaction_id
                   OR t.transfer_id = (SELECT transfer_id FROM dbo.TRANSACTIONS
                                       WHERE transaction_id = @original_transaction_id))
        )
            THROW 50009, 'reversal_reference was already used for a different request.', 1;
        SET @is_replay = 1;
    END
    ELSE
    BEGIN TRY
        BEGIN TRANSACTION;

        DECLARE @original_type VARCHAR(12), @transfer_id BIGINT;

        -- Lock the original so concurrent reversals of the same transaction serialize here.
        SELECT @original_type = transaction_type, @transfer_id = transfer_id
        FROM dbo.TRANSACTIONS WITH (UPDLOCK, ROWLOCK)
        WHERE transaction_id = @original_transaction_id;

        IF @original_type IS NULL
            THROW 50020, 'Original transaction not found.', 1;
        IF @original_type = 'REVERSAL'
            THROW 50006, 'A reversal cannot be reversed.', 1;

        -- A transfer is reversed as a whole: both legs, so the transfer still nets to zero.
        DECLARE @legs TABLE (
            transaction_id BIGINT PRIMARY KEY,
            account_id     BIGINT NOT NULL,
            amount         DECIMAL(19,4) NOT NULL
        );

        IF @transfer_id IS NULL
            INSERT INTO @legs (transaction_id, account_id, amount)
            SELECT transaction_id, account_id, amount
            FROM dbo.TRANSACTIONS
            WHERE transaction_id = @original_transaction_id;
        ELSE
            INSERT INTO @legs (transaction_id, account_id, amount)
            SELECT transaction_id, account_id, amount
            FROM dbo.TRANSACTIONS WITH (UPDLOCK, ROWLOCK)
            WHERE transfer_id = @transfer_id
              AND transaction_type IN ('TRANSFER_DR', 'TRANSFER_CR');

        IF EXISTS (SELECT 1 FROM dbo.REVERSALS AS r JOIN @legs AS l ON l.transaction_id = r.original_transaction_id)
            THROW 50007, 'Transaction has already been reversed.', 1;

        -- Lock every affected account in ascending id order (deadlock avoidance).
        DECLARE @lock_id BIGINT = (SELECT MIN(account_id) FROM @legs), @dummy BIGINT;
        WHILE @lock_id IS NOT NULL
        BEGIN
            SELECT @dummy = account_id FROM dbo.ACCOUNTS WITH (UPDLOCK, ROWLOCK) WHERE account_id = @lock_id;
            SET @lock_id = (SELECT MIN(account_id) FROM @legs WHERE account_id > @lock_id);
        END

        IF @ts IS NULL
            SET @ts = SYSUTCDATETIME();

        DECLARE @leg_id BIGINT = (SELECT MIN(transaction_id) FROM @legs),
                @leg_account BIGINT, @leg_amount DECIMAL(19,4), @reversal_amount DECIMAL(19,4),
                @new_id BIGINT, @leg_reference VARCHAR(100), @leg_description NVARCHAR(500);

        WHILE @leg_id IS NOT NULL
        BEGIN
            SELECT @leg_account = account_id, @leg_amount = amount FROM @legs WHERE transaction_id = @leg_id;
            SET @reversal_amount = -@leg_amount;
            SET @leg_reference = @reversal_reference + '-' + CAST(@leg_id AS VARCHAR(20));
            SET @leg_description = N'Reversal of transaction ' + CAST(@leg_id AS NVARCHAR(20)) + N': ' + LEFT(@reason, 400);

            EXEC dbo.usp_post_entry
                @account_id = @leg_account, @transaction_type = 'REVERSAL',
                @signed_amount = @reversal_amount, @transaction_reference = @leg_reference,
                @channel = 'SYSTEM', @description = @leg_description, @transaction_ts = @ts,
                @transfer_id = @transfer_id, @reversal_of_transaction_id = @leg_id,
                @transaction_id = @new_id OUTPUT;

            INSERT INTO dbo.REVERSALS (
                reversal_reference, original_transaction_id, reversal_transaction_id, amount,
                reversed_at, reason, approved_by
            )
            VALUES (@reversal_reference, @leg_id, @new_id, ABS(@leg_amount), @ts, @reason, @approved_by);

            SET @leg_id = (SELECT MIN(transaction_id) FROM @legs WHERE transaction_id > @leg_id);
        END

        IF @transfer_id IS NOT NULL
            UPDATE dbo.TRANSFERS SET status = 'REVERSED' WHERE transfer_id = @transfer_id;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @caller_owns_transaction = 1
            THROW;
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        IF ERROR_NUMBER() IN (2601, 2627)
           AND EXISTS (SELECT 1 FROM dbo.REVERSALS WHERE reversal_reference = @reversal_reference)
            SET @is_replay = 1;
        ELSE
            THROW;
    END CATCH;

    SELECT r.reversal_transaction_id, r.original_transaction_id, @is_replay AS is_replay
    FROM dbo.REVERSALS AS r
    WHERE r.reversal_reference = @reversal_reference
    ORDER BY r.original_transaction_id;
END
GO

/* ------------------------------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE dbo.sp_update_customer_contact
    @customer_id   BIGINT,
    @email         VARCHAR(254)  = NULL,
    @phone_number  VARCHAR(20)   = NULL,
    @address       NVARCHAR(500) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @email IS NULL AND @phone_number IS NULL AND @address IS NULL
        THROW 50016, 'At least one contact field must be provided.', 1;

    UPDATE dbo.CUSTOMERS
    SET email        = COALESCE(@email, email),
        phone_number = COALESCE(@phone_number, phone_number),
        address      = COALESCE(@address, address),
        updated_at   = SYSUTCDATETIME()
    WHERE customer_id = @customer_id;

    IF @@ROWCOUNT = 0
        THROW 50030, 'Customer not found.', 1;

    SELECT @customer_id AS customer_id, CAST(0 AS BIT) AS is_replay;
END
GO
