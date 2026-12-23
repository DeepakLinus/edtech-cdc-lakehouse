-- Leads entering each status per day (IST).
select
    cast(valid_from at time zone 'Asia/Kolkata' as date) as activity_date,
    count(distinct case when status = 'new' then lead_id end) as new_leads,
    count(distinct case when status = 'contacted' then lead_id end) as contacted,
    count(distinct case when status = 'demo_booked' then lead_id end) as demo_booked,
    count(distinct case when status = 'demo_done' then lead_id end) as demo_done,
    count(distinct case when status = 'enrolled' then lead_id end) as enrolled,
    count(distinct case when status = 'lost' then lead_id end) as lost
from {{ ref('dim_lead_status_history') }}
group by 1
