-- Deleted leads are counted too: dropping lost leads would inflate conversion.
select
    c.counsellor_id,
    c.name as counsellor_name,
    c.team,
    count(l.lead_id) as total_leads,
    count(case when l.status = 'enrolled' then 1 end) as enrolled,
    count(case when l.status = 'lost' then 1 end) as lost,
    round(100.0 * count(case when l.status = 'enrolled' then 1 end)
        / nullif(count(l.lead_id), 0), 2) as conversion_pct
from {{ source('silver', 'counsellors') }} c
left join {{ source('silver', 'leads') }} l on l.counsellor_id = c.counsellor_id
where not c.is_deleted
group by 1, 2, 3
