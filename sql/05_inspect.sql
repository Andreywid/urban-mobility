-- Resumo por arquivo. A coluna fora_mes conta embarques em outro mês.
SELECT
    source_month,
    COUNT(*) AS silver,
    COUNT(*) FILTER (WHERE is_valid_trip) AS validas,
    COUNT(*) FILTER (WHERE NOT is_valid_trip) AS invalidas,
    COUNT(*) FILTER (WHERE is_duration_anomaly) AS acima_6h,
    COUNT(*) FILTER (WHERE DATE_TRUNC('month', pickup_date)::date <> source_month) AS fora_mes,
    COUNT(*) FILTER (WHERE t.is_valid_trip AND p.is_valid_payment) AS elegiveis,
    COALESCE(
        SUM(t.total_amount) FILTER (WHERE t.is_valid_trip AND p.is_valid_payment), 0
    ) AS receita_usd
FROM silver.yellow_taxi_trips AS t
LEFT JOIN silver.ref_payment_type AS p USING (payment_type)
GROUP BY source_month
ORDER BY source_month;

-- Uma corrida com mais de um problema aparece em uma única combinação.
SELECT
    source_month,
    CONCAT_WS(' + ',
        CASE WHEN tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL
                  OR trip_distance IS NULL OR total_amount IS NULL THEN 'campo ausente' END,
        CASE WHEN tpep_dropoff_datetime <= tpep_pickup_datetime THEN 'duração não positiva' END,
        CASE WHEN trip_distance <= 0 THEN 'distância não positiva' END,
        CASE WHEN total_amount < 0 THEN 'valor negativo' END
    ) AS motivos,
    COUNT(*) AS invalidas
FROM silver.yellow_taxi_trips
WHERE NOT is_valid_trip
GROUP BY source_month, motivos
ORDER BY source_month, invalidas DESC, motivos;

-- Mostra tanto os códigos sem referência quanto os tipos sem corridas.
WITH trips_by_payment AS (
    SELECT
        payment_type,
        COUNT(*) AS trips,
        COUNT(*) FILTER (WHERE is_valid_trip) AS valid_trips,
        SUM(total_amount) FILTER (WHERE is_valid_trip) AS valid_trip_amount
    FROM silver.yellow_taxi_trips
    GROUP BY payment_type
)
SELECT
    payment_type,
    COALESCE(payment_description, 'Sem referência') AS descricao,
    is_valid_payment,
    COALESCE(trips, 0) AS silver,
    COALESCE(valid_trips, 0) AS validas,
    CASE WHEN is_valid_payment THEN COALESCE(valid_trip_amount, 0) ELSE 0 END AS receita_usd
FROM trips_by_payment
FULL JOIN silver.ref_payment_type USING (payment_type)
ORDER BY payment_type;

SELECT
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    trip_distance,
    total_amount,
    payment_type,
    ROUND(trip_duration_minutes::numeric, 2) AS minutos,
    is_valid_trip,
    is_duration_anomaly
FROM silver.yellow_taxi_trips
ORDER BY tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, total_amount, payment_type
LIMIT 10;

-- Compara a média geral com a média das corridas de até 1.000 milhas.
SELECT
    COUNT(*) FILTER (WHERE trip_distance > 1000) AS acima_1000_mi,
    MAX(trip_distance) AS max_mi,
    AVG(trip_distance) AS media_mi,
    AVG(trip_distance) FILTER (WHERE trip_distance <= 1000) AS media_ate_1000_mi
FROM silver.yellow_taxi_trips
WHERE is_valid_trip;

SELECT
    COUNT(*) AS dias,
    MIN(pickup_date) AS inicio,
    MAX(pickup_date) AS fim,
    COALESCE(SUM(total_trips), 0) AS validas,
    COALESCE(SUM(paid_trips), 0) AS elegiveis,
    COALESCE(SUM(total_revenue), 0) AS receita_usd,
    ROUND(SUM(total_revenue) / NULLIF(SUM(paid_trips), 0), 2) AS ticket_medio_usd
FROM gold.vw_daily_taxi_metrics;
