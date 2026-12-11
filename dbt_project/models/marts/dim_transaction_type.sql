{{ config(grants={'select': ['analyst', 'pii_reader']}) }}

-- The transaction types of the source (R-6.3). A reversal can move money either way.
select
    md5(transaction_type) as transaction_type_key,
    transaction_type,
    direction,
    is_transfer
from
    (
        values
        ('DEPOSIT', 'credit', false),
        ('WITHDRAWAL', 'debit', false),
        ('TRANSFER_CR', 'credit', true),
        ('TRANSFER_DR', 'debit', true),
        ('REVERSAL', 'either', false)
    ) as types (transaction_type, direction, is_transfer)
