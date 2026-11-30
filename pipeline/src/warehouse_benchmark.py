#!/usr/bin/env python
# coding: utf-8
"""
Builds the partitioned PostgreSQL warehouse table and runs EXPLAIN ANALYZE benchmarks.
"""
import logging
from pathlib import Path
import click
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
PARTITION_SQL_PATH = BASE_DIR / "sql" / "01_partition_warehouse.sql"

BENCHMARK_QUERY = """
EXPLAIN ANALYZE
SELECT "PULocationID", COUNT(*) AS total_trips, ROUND(AVG(total_amount)::numeric, 2) AS avg_fare
FROM {table}
WHERE tpep_pickup_datetime >= '2021-02-01' AND tpep_pickup_datetime < '2021-03-01'
  AND "PULocationID" = 132
GROUP BY "PULocationID";
"""


@click.command()
@click.option("--pg-user", default="root", type=str)
@click.option("--pg-pass", default="root", type=str)
@click.option("--pg-host", default="localhost", type=str)
@click.option("--pg-port", default=5432, type=int)
@click.option("--pg-db", default="ny_taxi", type=str)
def main(pg_user: str, pg_pass: str, pg_host: str, pg_port: int, pg_db: str) -> None:
    engine = create_engine(f"postgresql+psycopg://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}")

    logger.info("Executing DDL from %s ...", PARTITION_SQL_PATH.name)
    ddl_sql = PARTITION_SQL_PATH.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(ddl_sql))
    logger.info("Partitioned table 'yellow_taxi_partitioned' built successfully.")

    with engine.connect() as conn:
        logger.info("--- BEFORE: Unpartitioned Table (yellow_taxi_trips) ---")
        res_before = conn.execute(text(BENCHMARK_QUERY.format(table="yellow_taxi_trips"))).fetchall()
        for row in res_before[-2:]:
            logger.info(row[0])

        logger.info("--- AFTER: Partitioned + Indexed Table (yellow_taxi_partitioned) ---")
        res_after = conn.execute(text(BENCHMARK_QUERY.format(table="yellow_taxi_partitioned"))).fetchall()
        for row in res_after[-2:]:
            logger.info(row[0])


if __name__ == "__main__":
    main()