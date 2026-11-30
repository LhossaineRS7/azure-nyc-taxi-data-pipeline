#!/usr/bin/env python
# coding: utf-8
import io
import os
import click
import requests
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text,inspect
from azure.storage.blob import BlobServiceClient

load_dotenv()

PREFIX = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/"

DTYPE = {
    "VendorID": "Int64",
    "passenger_count": "Int64",
    "trip_distance": "float64",
    "RatecodeID": "Int64",
    "store_and_fwd_flag": "string",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64",
}

PARSE_DATES = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]


def upload_bytes_to_azure(blob_service: BlobServiceClient, container: str, blob_path: str, data: bytes):
    """Uploads bytes to an Azure Data Lake container (overwrites if rerun)."""
    blob_client = blob_service.get_blob_client(container=container, blob=blob_path)
    blob_client.upload_blob(data, overwrite=True)
    print(f"✅ Uploaded to Azure [{container}]: {blob_path}")


@click.command()
@click.option("--year", default=2021, type=int, help="Year of the data")
@click.option("--month", default=1, type=int, help="Month of the data (1-12)")
@click.option("--pg-user", default="root", type=str, help="PostgreSQL user")
@click.option("--pg-pass", default="root", type=str, help="PostgreSQL password")
@click.option("--pg-host", default="localhost", type=str, help="PostgreSQL host")
@click.option("--pg-port", default=5432, type=int, help="PostgreSQL port")
@click.option("--pg-db", default="ny_taxi", type=str, help="PostgreSQL database")
@click.option("--target-table", default="yellow_taxi_trips", type=str, help="Target table name")
@click.option("--skip-pg", is_flag=True, help="Upload to Azure only (skip PostgreSQL)")
def run(year, month, pg_user, pg_pass, pg_host, pg_port, pg_db, target_table, skip_pg):
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        raise ValueError("Missing AZURE_STORAGE_CONNECTION_STRING in .env file!")

    blob_service = BlobServiceClient.from_connection_string(conn_str)
    file_name = f"yellow_tripdata_{year:04d}-{month:02d}.csv.gz"
    url = PREFIX + file_name

    # 1. EXTRACT & LAND IN AZURE 'raw' CONTAINER (Bronze)
    print(f"⬇️ Downloading {url} ...")
    response = requests.get(url, timeout=120)
    response.raise_for_status()
    raw_bytes = response.content

    raw_blob_path = f"yellow/{year:04d}/{month:02d}/{file_name}"
    upload_bytes_to_azure(blob_service, "raw", raw_blob_path, raw_bytes)

    # 2. TRANSFORM & SAVE PARQUET TO AZURE 'silver' CONTAINER (Silver)
    print("🧹 Cleaning data and converting to Parquet...")
    df = pd.read_csv(
        io.BytesIO(raw_bytes),
        compression="gzip",
        dtype=DTYPE,
        parse_dates=PARSE_DATES,
    )

    # Basic data quality filters (great talking point for PFE!)
    initial_rows = len(df)
    df = df[(df["trip_distance"] >= 0) & (df["fare_amount"] >= 0)].copy()
    df["source_year"] = year
    df["source_month"] = month
    print(f"📊 Rows before cleaning: {initial_rows:,} | After cleaning: {len(df):,}")

    parquet_buffer = io.BytesIO()
    df.to_parquet(parquet_buffer, engine="pyarrow", index=False)

    silver_blob_path = f"yellow/{year:04d}/{month:02d}/yellow_tripdata_{year:04d}-{month:02d}.parquet"
    upload_bytes_to_azure(blob_service, "silver", silver_blob_path, parquet_buffer.getvalue())

    # 3. LOAD INTO POSTGRESQL WAREHOUSE (Idempotent per year/month)
    if not skip_pg:
        print(f"🗄️ Loading into PostgreSQL table '{target_table}'...")
        engine = create_engine(f"postgresql+psycopg://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}")

        if inspect(engine).has_table(target_table):
            with engine.begin() as conn:
                conn.execute(
                    text(f"DELETE FROM {target_table} WHERE source_year = :y AND source_month = :m"),
                    {"y": year, "m": month},
                )

        df.to_sql(name=target_table, con=engine, if_exists="append", index=False, chunksize=50000)
        print(f"🎉 Successfully loaded {len(df):,} rows into PostgreSQL ({target_table})!")

if __name__ == "__main__":
    run()