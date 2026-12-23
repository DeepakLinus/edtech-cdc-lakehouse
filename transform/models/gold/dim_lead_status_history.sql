-- SCD Type 2: one row per period a lead spent in a status, built from Bronze.
with events as (
    select
        cast(json_extract_scalar(record_key, '$.lead_id') as bigint) as lead_id,
        json_extract_scalar(payload, '$.after.status') as status,
        lsn,
        event_ts,
        -- the same event can be delivered more than once
        row_number() over (partition by record_key, lsn order by kafka_offset) as copy_number
    from {{ source('bronze', 'cdc_events') }}
    where source_table = 'leads'
),

changes as (
    select
        *,
        lag(status) over (partition by lead_id order by lsn) as previous_status
    from events
    where copy_number = 1
),

history as (
    -- a delete has a null status, so it closes the last period
    select
        lead_id,
        status,
        event_ts as valid_from,
        lead(event_ts) over (partition by lead_id order by lsn) as valid_to
    from changes
    where status is distinct from previous_status
)

select
    lead_id,
    status,
    valid_from,
    valid_to,
    valid_to is null as is_current
from history
where status is not null
