with valid_trips as (
    select
        pickup_date,
        trip_distance,
        -- Os códigos explícitos permitem detectar erros no cadastro de pagamentos.
        case when payment_type in (1, 2) then total_amount end as paid_amount
    from {{ source('silver', 'yellow_taxi_trips') }}
    where is_valid_trip
),
expected as (
    select
        pickup_date,
        count(*) as total_trips,
        count(paid_amount) as paid_trips,
        coalesce(sum(paid_amount), 0) as total_revenue,
        round(avg(paid_amount), 2) as avg_ticket,
        avg(trip_distance) as avg_distance_miles
    from valid_trips
    group by pickup_date
)
select
    pickup_date,
    e.total_trips as expected_trips,
    g.total_trips as actual_trips,
    e.paid_trips as expected_paid_trips,
    g.paid_trips as actual_paid_trips,
    e.total_revenue as expected_revenue,
    g.total_revenue as actual_revenue,
    e.avg_ticket as expected_ticket,
    g.avg_ticket as actual_ticket,
    e.avg_distance_miles as expected_distance_miles,
    g.avg_distance_miles as actual_distance_miles
from expected as e
-- A comparação precisa encontrar datas ausentes ou extras na view.
full join {{ ref('vw_daily_taxi_metrics') }} as g using (pickup_date)
where e.total_trips is distinct from g.total_trips
   or e.paid_trips is distinct from g.paid_trips
   or e.total_revenue is distinct from g.total_revenue
   or e.avg_ticket is distinct from g.avg_ticket
   or (e.avg_distance_miles is null) <> (g.avg_distance_miles is null)
   -- A ordem da soma em ponto flutuante pode alterar os últimos dígitos da média.
   or abs(e.avg_distance_miles - g.avg_distance_miles) > 1e-6
