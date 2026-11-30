--  Declarative Range Partitioning & B-Tree Indexing
DROP TABLE IF EXISTS yellow_taxi_partitioned CASCADE;

-- 1. Create Partitioned Table by pickup datetime
CREATE TABLE yellow_taxi_partitioned (
    LIKE yellow_taxi_trips INCLUDING DEFAULTS
) PARTITION BY RANGE (tpep_pickup_datetime);

-- 2. Create Monthly Partitions (Q1 2021 + Default partition)
CREATE TABLE yellow_taxi_2021_01 PARTITION OF yellow_taxi_partitioned
    FOR VALUES FROM ('2021-01-01') TO ('2021-02-01');

CREATE TABLE yellow_taxi_2021_02 PARTITION OF yellow_taxi_partitioned
    FOR VALUES FROM ('2021-02-01') TO ('2021-03-01');

CREATE TABLE yellow_taxi_2021_03 PARTITION OF yellow_taxi_partitioned
    FOR VALUES FROM ('2021-03-01') TO ('2021-04-01');

CREATE TABLE yellow_taxi_default PARTITION OF yellow_taxi_partitioned DEFAULT;

-- 3. Create Index on PULocationID (Clustering equivalent in PostgreSQL)
CREATE INDEX idx_part_pulocation ON yellow_taxi_partitioned ("PULocationID");

-- 4. Load data from staging table and update statistics
INSERT INTO yellow_taxi_partitioned SELECT * FROM yellow_taxi_trips;
ANALYZE yellow_taxi_trips;
ANALYZE yellow_taxi_partitioned;