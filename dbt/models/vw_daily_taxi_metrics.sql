with daily as (
    select
        t.pickup_date,
        count(*) as total_trips,
        coalesce(sum(t.total_amount) filter (where p.is_valid_payment), 0) as total_revenue,
        count(*) filter (where p.is_valid_payment) as paid_trips,
        avg(t.trip_distance) as avg_distance_miles
    from {{ source('silver', 'yellow_taxi_trips') }} as t
    -- Códigos como o 0 entram na contagem e na distância, mesmo sem referência.
    left join {{ source('silver', 'ref_payment_type') }} as p using (payment_type)
    where t.is_valid_trip
    group by t.pickup_date
)
select
    pickup_date,
    total_trips,
    total_revenue,
    round(total_revenue / nullif(paid_trips, 0), 2) as avg_ticket,
    avg_distance_miles,
    paid_trips
from daily
