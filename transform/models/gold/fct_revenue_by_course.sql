select
    c.course_id,
    c.name as course_name,
    c.grade,
    count(distinct e.enrollment_id) as enrollments,
    coalesce(sum(p.amount_paise), 0) as gross_paise,
    coalesce(sum(case when p.refunded_at is not null then p.amount_paise end), 0) as refunded_paise,
    coalesce(sum(case when p.refunded_at is null then p.amount_paise end), 0) as net_paise
from {{ source('silver', 'courses') }} c
left join {{ source('silver', 'enrollments') }} e
    on e.course_id = c.course_id and not e.is_deleted
left join {{ source('silver', 'payments') }} p
    on p.enrollment_id = e.enrollment_id and not p.is_deleted
where not c.is_deleted
group by 1, 2, 3
