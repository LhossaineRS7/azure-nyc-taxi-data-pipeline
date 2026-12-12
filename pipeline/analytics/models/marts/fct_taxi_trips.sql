{{ config(
    materialized='table',
    indexes=[
      {'columns': ['pickup_location_id']},
      {'columns': ['pickup_datetime']}
    ]
) }}

WITH stg_trips AS (
    SELECT * FROM {{ ref('stg_yellow_taxi') }}
)

SELECT
    -- Surrogate Key generated via hash
    MD5(CONCAT(
        COALESCE(CAST(vendor_id AS TEXT), ''),
        COALESCE(CAST(pickup_datetime AS TEXT), ''),
        COALESCE(CAST(pickup_location_id AS TEXT), ''),
        COALESCE(CAST(dropoff_location_id AS TEXT), ''),
        COALESCE(CAST(total_amount AS TEXT), '')
    )) AS trip_id,

    vendor_id,
    pickup_location_id,
    dropoff_location_id,
    payment_type_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    fare_amount,
    extra_amount,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    source_year,
    source_month

FROM stg_trips