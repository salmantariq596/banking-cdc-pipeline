-- Synthetic staging rows (PII columns hold hashes, shaped like the Bronze pseudonyms) for building the dbt models in a throwaway warehouse (never real data).
-- Two customers (one changes address), two accounts, a deposit, a withdrawal, a transfer and a
-- reversal. Account 1 ends at 800.00 and account 2 at 700.00.
\set ON_ERROR_STOP on

INSERT INTO staging.stg_customers
    (customer_id, customer_number, full_name, email, phone_number, national_id, address,
     created_at, updated_at, cdc_op, source_commit_lsn, source_change_lsn,
     source_event_serial_no, source_committed_at, is_deleted)
VALUES
    (1, 'C-1', 'c87373d7b31ab473c9db22b9c1907b9eadf3255dfc78535b39d25f8bd0dff9fc', '4a777af7c224d797d7eca72141b6767b6934fcba7441c2958af402ac6bff5f07', 'aba4c53b97d1fdaf1cc07d3fd6c94bd2346670e31b724be886d8c1e8109257c5', 'eb66c623572f8a2a5167ce017dee0541cc8e901b0f334beaf2665bde9a0ed711', '6564f4e58a9b0c871332858b7bda0ea9b182c67765d135379fd99f9d80b09152',
     '2026-01-01+00', '2026-01-03+00', 'u', '0002', '01', 1, '2026-01-03+00', false),
    (2, 'C-2', 'f732d8a5fe0170e8de8039331ec2f61e1c725ee579952526399de70f1344c797', '806d151eac7badf2172cab3371a01df397afe2b2f8f76433bf994eb318d075a4', '9d2eacb09eb17cd9f318d1987bf55b2468d56e00a871b647686cd9f11dd16545', 'd5d5b1c80e944e2340db7bc056e06497fd24e794820fd33cc5328234c8038899', 'bac3b5d46e2e978c8e6f3a3d809daa7008e8931f9c2b083827378993a3fab7ed',
     '2026-01-01+00', '2026-01-01+00', 'c', '0001', '02', 1, '2026-01-01+00', false);

INSERT INTO staging.stg_customer_history
    (customer_id, customer_number, full_name, email, phone_number, national_id, address,
     created_at, updated_at, cdc_op, source_commit_lsn, source_change_lsn,
     source_event_serial_no, source_committed_at, is_deleted)
VALUES
    (1, 'C-1', 'c87373d7b31ab473c9db22b9c1907b9eadf3255dfc78535b39d25f8bd0dff9fc', '4a777af7c224d797d7eca72141b6767b6934fcba7441c2958af402ac6bff5f07', 'aba4c53b97d1fdaf1cc07d3fd6c94bd2346670e31b724be886d8c1e8109257c5', 'eb66c623572f8a2a5167ce017dee0541cc8e901b0f334beaf2665bde9a0ed711', 'c3cebce4b56ea64dbd2911106a43c55ebe3d89370f1a4cffd84a643aa85277d9',
     '2026-01-01+00', '2026-01-01+00', 'c', '0001', '01', 1, '2026-01-01+00', false),
    (1, 'C-1', 'c87373d7b31ab473c9db22b9c1907b9eadf3255dfc78535b39d25f8bd0dff9fc', '4a777af7c224d797d7eca72141b6767b6934fcba7441c2958af402ac6bff5f07', 'aba4c53b97d1fdaf1cc07d3fd6c94bd2346670e31b724be886d8c1e8109257c5', 'eb66c623572f8a2a5167ce017dee0541cc8e901b0f334beaf2665bde9a0ed711', '6564f4e58a9b0c871332858b7bda0ea9b182c67765d135379fd99f9d80b09152',
     '2026-01-01+00', '2026-01-03+00', 'u', '0002', '01', 1, '2026-01-03+00', false),
    (2, 'C-2', 'f732d8a5fe0170e8de8039331ec2f61e1c725ee579952526399de70f1344c797', '806d151eac7badf2172cab3371a01df397afe2b2f8f76433bf994eb318d075a4', '9d2eacb09eb17cd9f318d1987bf55b2468d56e00a871b647686cd9f11dd16545', 'd5d5b1c80e944e2340db7bc056e06497fd24e794820fd33cc5328234c8038899', 'bac3b5d46e2e978c8e6f3a3d809daa7008e8931f9c2b083827378993a3fab7ed',
     '2026-01-01+00', '2026-01-01+00', 'c', '0001', '02', 1, '2026-01-01+00', false);

INSERT INTO staging.stg_accounts
    (account_id, account_number, customer_id, account_type, currency, current_balance,
     credit_limit, status, opened_at, updated_at, cdc_op, source_commit_lsn, source_committed_at,
     is_deleted)
VALUES
    (1, '0bce2326dd6c48c4814ce99e6d2e5383b0b7249bf8a7b0d79bc839212136a9d6', 1, 'CURRENT', 'USD', 800, 0, 'ACTIVE', '2026-01-02+00',
     '2026-01-05+00', 'u', '0009', '2026-01-05+00', false),
    (2, '5c31b83ca3b51e894996e8a44e35f09a5efd281b33a5970084aae1bd14790fa3', 2, 'SAVINGS', 'USD', 700, 0, 'ACTIVE', '2026-01-02+00',
     '2026-01-04+00', 'u', '0008', '2026-01-04+00', false);

INSERT INTO staging.stg_transfers
    (transfer_id, transfer_reference, source_account_id, target_account_id, amount, currency,
     initiated_at, completed_at, status, description, cdc_op, source_commit_lsn,
     source_committed_at, is_deleted)
VALUES
    (1, 'ref-t1', 1, 2, 200, 'USD', '2026-01-04 10:00+00', '2026-01-04 10:00+00', 'COMPLETED',
     'text', 'c', '0006', '2026-01-04 10:00+00', false);

INSERT INTO staging.stg_transactions
    (transaction_id, transaction_reference, account_id, transaction_type, amount, currency,
     balance_after, transaction_date, posting_date, description, channel, transfer_id,
     reversal_of_transaction_id, cdc_op, source_commit_lsn, source_committed_at, is_deleted)
VALUES
    (1, 'ref-1', 1, 'DEPOSIT', 1000, 'USD', 1000, '2026-01-02 09:00+00', '2026-01-02', 'text',
     'BRANCH', NULL, NULL, 'c', '0003', '2026-01-02 09:00+00', false),
    (2, 'ref-2', 2, 'DEPOSIT', 500, 'USD', 500, '2026-01-02 09:05+00', '2026-01-02', 'text',
     'BRANCH', NULL, NULL, 'c', '0004', '2026-01-02 09:05+00', false),
    (3, 'ref-3', 1, 'WITHDRAWAL', -100, 'USD', 900, '2026-01-03 09:00+00', '2026-01-03', 'text',
     'ATM', NULL, NULL, 'c', '0005', '2026-01-03 09:00+00', false),
    (4, 'ref-4', 1, 'TRANSFER_DR', -200, 'USD', 700, '2026-01-04 10:00+00', '2026-01-04', 'text',
     'ONLINE', 1, NULL, 'c', '0006', '2026-01-04 10:00+00', false),
    (5, 'ref-5', 2, 'TRANSFER_CR', 200, 'USD', 700, '2026-01-04 10:00+00', '2026-01-04', 'text',
     'ONLINE', 1, NULL, 'c', '0006', '2026-01-04 10:00+00', false),
    (6, 'ref-6', 1, 'REVERSAL', 100, 'USD', 800, '2026-01-05 11:00+00', '2026-01-05', 'text',
     'SYSTEM', NULL, 3, 'c', '0007', '2026-01-05 11:00+00', false);

INSERT INTO staging.stg_reversals
    (reversal_id, reversal_reference, original_transaction_id, reversal_transaction_id, amount,
     reversed_at, reason, approved_by, cdc_op, source_commit_lsn, source_committed_at, is_deleted)
VALUES
    (1, 'ref-r1', 3, 6, 100, '2026-01-05 11:00+00', 'text', 'approver', 'c', '0007',
     '2026-01-05 11:00+00', false);
