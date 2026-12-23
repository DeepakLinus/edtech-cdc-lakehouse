-- Every active lead needs exactly one current row, with the same status as Silver.
select s.lead_id
from {{ source('silver', 'leads') }} s
left join {{ ref('dim_lead_status_history') }} h
    on h.lead_id = s.lead_id and h.is_current
where not s.is_deleted
group by s.lead_id, s.status
having count(h.lead_id) <> 1 or max(h.status) <> s.status
