-- Conta todas as linhas da Silver, inclusive corridas inválidas.
WITH trips_by_payment AS (
    SELECT payment_type, COUNT(*) AS total_trips
    FROM silver.yellow_taxi_trips
    GROUP BY payment_type
)
SELECT
    t.payment_type,
    COALESCE(p.payment_description, 'Sem referência') AS payment_description,
    t.total_trips
FROM trips_by_payment AS t
LEFT JOIN silver.ref_payment_type AS p USING (payment_type)
ORDER BY t.payment_type;
