-- Gold Layer: Monthly Revenue & Trip KPIs per Pickup Zone
DROP TABLE IF EXISTS gold_monthly_zone_kpis;

CREATE TABLE gold_monthly_zone_kpis AS
SELECT
    source_year,
    source_month,
    "PULocationID",
    COUNT(*) AS total_trips,
    ROUND(AVG(trip_distance)::numeric, 2) AS avg_distance_miles,
    ROUND(AVG(total_amount)::numeric, 2) AS avg_total_fare,
    ROUND(SUM(total_amount)::numeric, 2) AS total_revenue
FROM yellow_taxi_partitioned
GROUP BY source_year, source_month, "PULocationID"
ORDER BY source_year, source_month, total_revenue DESC;