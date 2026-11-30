#!/usr/bin/env python
# coding: utf-8
"""
Airflow DAG: End-to-End NYC Taxi Medallion Pipeline on Azure & PostgreSQL
1. Bronze & Silver Ingestion (GitHub -> Azure [raw] -> Azure [silver] -> PostgreSQL staging)
2. Warehouse Optimization (Declarative Range Partitioning + B-Tree Indexing + Benchmark)
3. Gold Layer Export (Monthly Zone KPIs -> PostgreSQL + Azure [gold] Parquet)
"""
from datetime import datetime, timedelta
from airflow import DAG

try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator

PIPELINE_DIR = "/opt/airflow/pipeline"
PG_HOST = "host.docker.internal"

default_args = {
    "owner": "lhossaine",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nyc_taxi_azure_medallion_pipeline",
    description="End-to-End Medallion Pipeline: GitHub -> Azure ADLS Gen2 (raw/silver/gold) & Partitioned PostgreSQL",
    default_args=default_args,
    start_date=datetime(2021, 1, 1),
    schedule=None,  # Trigger manually from UI or set to "@monthly"
    catchup=False,
    tags=["azure", "medallion", "postgres", "nyc-taxi"],
) as dag:

    ingest_2021_01 = BashOperator(
        task_id="ingest_bronze_silver_2021_01",
        bash_command=f"cd {PIPELINE_DIR} && python pipeline.py --year 2021 --month 1 --pg-host {PG_HOST}",
    )

    ingest_2021_02 = BashOperator(
        task_id="ingest_bronze_silver_2021_02",
        bash_command=f"cd {PIPELINE_DIR} && python pipeline.py --year 2021 --month 2 --pg-host {PG_HOST}",
    )

    ingest_2021_03 = BashOperator(
        task_id="ingest_bronze_silver_2021_03",
        bash_command=f"cd {PIPELINE_DIR} && python pipeline.py --year 2021 --month 3 --pg-host {PG_HOST}",
    )

    build_partitioned_warehouse = BashOperator(
        task_id="build_partitioned_warehouse_and_benchmark",
        bash_command=f"cd {PIPELINE_DIR} && python src/warehouse_benchmark.py --pg-host {PG_HOST}",
    )

    build_and_upload_gold = BashOperator(
        task_id="build_and_upload_gold_kpis",
        bash_command=f"cd {PIPELINE_DIR} && python src/build_gold.py --pg-host {PG_HOST}",
    )

    # Pipeline execution graph
    ingest_2021_01 >> ingest_2021_02 >> ingest_2021_03 >> build_partitioned_warehouse >> build_and_upload_gold