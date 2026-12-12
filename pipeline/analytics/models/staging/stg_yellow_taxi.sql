{{ config(materialized='view') }}

WITH raw_trips AS (
    SELECT * FROM {{ source('public', 'yellow_taxi_trips') }}
)

SELECT
    -- Identifiers
    CAST("VendorID" AS INTEGER) AS vendor_id,
    CAST("PULocationID" AS INTEGER) AS pickup_location_id,
    CAST("DOLocationID" AS INTEGER) AS dropoff_location_id,
    CAST(payment_type AS INTEGER) AS payment_type_id,

    -- Timestamps
    CAST(tpep_pickup_datetime AS TIMESTAMP) AS pickup_datetime,
    CAST(tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_datetime,

    -- Trip metrics
    CAST(passenger_count AS INTEGER) AS passenger_count,
    CAST(trip_distance AS NUMERIC(10,2)) AS trip_distance,
    CAST(fare_amount AS NUMERIC(10,2)) AS fare_amount,
    CAST(extra AS NUMERIC(10,2)) AS extra_amount,
    CAST(mta_tax AS NUMERIC(10,2)) AS mta_tax,
    CAST(tip_amount AS NUMERIC(10,2)) AS tip_amount,
    CAST(tolls_amount AS NUMERIC(10,2)) AS tolls_amount,
    CAST(improvement_surcharge AS NUMERIC(10,2)) AS improvement_surcharge,
    CAST(total_amount AS NUMERIC(10,2)) AS total_amount,
    CAST(congestion_surcharge AS NUMERIC(10,2)) AS congestion_surcharge,

    -- Partitions
    CAST(source_year AS INTEGER) AS source_year,
    CAST(source_month AS INTEGER) AS source_month

FROM raw_trips
WHERE total_amount > 0 AND trip_distance >= 0