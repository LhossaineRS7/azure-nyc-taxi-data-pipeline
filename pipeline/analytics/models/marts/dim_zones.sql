{{ config(
    materialized='table',
    indexes=[
      {'columns': ['zone_id'], 'unique': True}
    ]
) }}

WITH source_zones AS (
    SELECT * FROM {{ ref('taxi_zone_lookup') }}
)

SELECT
    CAST("LocationID" AS INTEGER) AS zone_id,
    COALESCE("Borough", 'Unknown') AS borough,
    COALESCE("Zone", 'Unknown') AS zone_name,
    COALESCE(service_zone, 'Unknown') AS service_zone
FROM source_zones