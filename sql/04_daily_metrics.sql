SELECT
    pickup_date,
    total_trips,
    total_revenue,
    avg_ticket,
    avg_distance_miles,
    paid_trips
FROM gold.vw_daily_taxi_metrics
ORDER BY pickup_date;
