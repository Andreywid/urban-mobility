CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS silver.ref_payment_type (
    payment_type integer PRIMARY KEY,
    payment_description text NOT NULL,
    is_valid_payment boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.yellow_taxi_trips (
    -- Identifica o lote para recarga. O dia de embarque fica em pickup_date.
    source_month date NOT NULL CHECK (EXTRACT(DAY FROM source_month) = 1),
    vendorid integer,
    tpep_pickup_datetime timestamp,
    tpep_dropoff_datetime timestamp,
    passenger_count integer,
    trip_distance double precision,
    ratecodeid integer,
    store_and_fwd_flag text,
    pulocationid integer,
    dolocationid integer,
    -- A referência do desafio começa no código 1. A TLC também registra o código 0.
    payment_type integer,
    fare_amount numeric(16,2),
    extra numeric(16,2),
    mta_tax numeric(16,2),
    tip_amount numeric(16,2),
    tolls_amount numeric(16,2),
    improvement_surcharge numeric(16,2),
    total_amount numeric(16,2),
    congestion_surcharge numeric(16,2),
    airport_fee numeric(16,2),
    cbd_congestion_fee numeric(16,2),
    pickup_date date,
    trip_duration_minutes double precision,
    is_valid_trip boolean NOT NULL,
    is_duration_anomaly boolean NOT NULL
);

CREATE INDEX IF NOT EXISTS trips_batch_idx ON silver.yellow_taxi_trips (source_month);
