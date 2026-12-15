-- One row per customer version. An event starts a version only when something shown in the
-- dimension differs from the event before it. Rebuilt from the whole history, so a day that was
-- loaded late lands in its right place. A version holds from its start up to, not including, its end.
with ordered as (
    select
        customer_id,
        customer_number,
        full_name,
        email,
        phone_number,
        national_id,
        address,
        risk_rating,
        source_commit_lsn,
        source_change_lsn,
        source_event_serial_no,
        source_committed_at,
        created_at,
        cdc_op,
        is_deleted,
        deleted_at,
        jsonb_build_array(
            full_name, email, phone_number, national_id, address, risk_rating, is_deleted
        ) as state,
        row_number() over (
            partition by customer_id
            order by source_commit_lsn, coalesce(source_change_lsn, ''), coalesce(source_event_serial_no, 0)
        ) as event_number,
        first_value(cdc_op) over (
            partition by customer_id
            order by source_commit_lsn, coalesce(source_change_lsn, ''), coalesce(source_event_serial_no, 0)
        ) as first_op
    from {{ ref('stg_customer_history') }}
),

ranked as (
    select
        customer_id,
        customer_number,
        full_name,
        email,
        phone_number,
        national_id,
        address,
        risk_rating,
        source_commit_lsn,
        source_change_lsn,
        source_event_serial_no,
        source_committed_at,
        created_at,
        is_deleted,
        deleted_at,
        state,
        event_number,
        first_op,
        row_number() over (
            partition by
                customer_id,
                source_committed_at,
                -- a history that opens with a snapshot: that is the state since creation, not a
                -- change made at this instant (a later re-snapshot is not kept apart)
                coalesce(event_number = 1 and cdc_op = 'r' and created_at < source_committed_at, false)
            order by event_number desc
        ) as rank_at_instant
    from ordered
),

compared as (
    select
        customer_id,
        customer_number,
        full_name,
        email,
        phone_number,
        national_id,
        address,
        risk_rating,
        source_commit_lsn,
        source_change_lsn,
        source_event_serial_no,
        source_committed_at,
        created_at,
        is_deleted,
        deleted_at,
        state,
        event_number,
        first_op,
        lag(state) over (partition by customer_id order by event_number) as previous_state
    from ranked
    where rank_at_instant = 1 -- of several changes at one instant, the last one counts
),

changes as (
    select
        customer_id,
        customer_number,
        full_name,
        email,
        phone_number,
        national_id,
        address,
        risk_rating,
        source_commit_lsn,
        source_change_lsn,
        source_event_serial_no,
        is_deleted,
        deleted_at,
        event_number,
        -- A history that begins with the create or snapshot event holds since the customer was
        -- created (never later than the event itself); a partial one only from its first event.
        case
            when previous_state is null and first_op in ('c', 'r')
                then least(created_at, source_committed_at)
            else source_committed_at
        end as effective_start_date
    from compared
    where state is distinct from previous_state
)

select
    customer_id,
    customer_number,
    full_name,
    email,
    phone_number,
    national_id,
    address,
    risk_rating,
    source_commit_lsn,
    source_change_lsn,
    source_event_serial_no,
    effective_start_date,
    lead(effective_start_date) over versions as effective_end_date,
    lead(effective_start_date) over versions is null as is_current,
    is_deleted,
    deleted_at
from changes
window versions as (partition by customer_id order by event_number)
