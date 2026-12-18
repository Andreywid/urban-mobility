select source_month, tpep_pickup_datetime, tpep_dropoff_datetime
from {{ source('silver', 'yellow_taxi_trips') }}
where pickup_date is distinct from tpep_pickup_datetime::date
   or is_valid_trip is distinct from coalesce(
       tpep_dropoff_datetime > tpep_pickup_datetime
       and trip_distance > 0
       and total_amount >= 0,
       false
   )
   or is_duration_anomaly is distinct from coalesce(
       tpep_dropoff_datetime - tpep_pickup_datetime > interval '6 hours',
       false
   )
   or (trip_duration_minutes is null) <>
      (tpep_pickup_datetime is null or tpep_dropoff_datetime is null)
   -- A tolerância cobre diferenças de arredondamento em ponto flutuante.
   or abs(
       trip_duration_minutes
       - date_part('epoch', tpep_dropoff_datetime - tpep_pickup_datetime) / 60
   ) > 1e-8
