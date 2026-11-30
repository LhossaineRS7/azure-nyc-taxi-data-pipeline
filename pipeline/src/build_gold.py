#!/usr/bin/env python
# coding: utf-8
"""
Builds the Gold KPI table in PostgreSQL and exports it as Parquet to Azure Data Lake [gold].
"""
import io
import os
import logging
from pathlib import Path
import click
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from azure.storage.blob import BlobServiceClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
GOLD_SQL_PATH = BASE_DIR / "sql" / "02_gold_zone_kpis.sql"

load_dotenv(BASE_DIR / ".env")


@click.command()
@click.option("--pg-user", default="root", type=str)
@click.option("--pg-pass", default="root", type=str)
@click.option("--pg-host", default="localhost", type=str)
@click.option("--pg-port", default=5432, type=int)
@click.option("--pg-db", default="ny_taxi", type=str)
def main(pg_user: str, pg_pass: str, pg_host: str, pg_port: int, pg_db: str) -> None:
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        raise ValueError("Missing AZURE_STORAGE_CONNECTION_STRING in .env file!")

    engine = create_engine(f"postgresql+psycopg://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}")
    blob_service = BlobServiceClient.from_connection_string(conn_str)

    logger.info("Executing Gold transformation SQL from %s ...", GOLD_SQL_PATH.name)
    gold_sql = GOLD_SQL_PATH.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(gold_sql))

    df_gold = pd.read_sql("SELECT * FROM gold_monthly_zone_kpis", engine)
    logger.info("Gold KPI rows generated: %s", f"{len(df_gold):,}")

    parquet_buffer = io.BytesIO()
    df_gold.to_parquet(parquet_buffer, engine="pyarrow", index=False)

    gold_blob_path = "yellow/2021_q1_monthly_zone_kpis.parquet"
    blob_client = blob_service.get_blob_client(container="gold", blob=gold_blob_path)
    blob_client.upload_blob(parquet_buffer.getvalue(), overwrite=True)
    logger.info("Uploaded Gold KPIs to Azure [gold]: %s", gold_blob_path)


if __name__ == "__main__":
    main()