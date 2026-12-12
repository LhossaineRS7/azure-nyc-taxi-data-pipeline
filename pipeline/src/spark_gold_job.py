"""
spark_gold_job.py
-----------------
Enterprise PySpark Batch Job for the Medallion Lakehouse Gold Layer.

Reads Silver Parquet data from Azure ADLS Gen2, computes distributed
business KPIs using the PySpark DataFrame API and Spark SQL Window functions,
and publishes results to Azure ADLS Gen2 Gold and PostgreSQL.
"""
import os
import sys

# Ensure PySpark uses Java 17
if os.path.exists("/usr/lib/jvm/java-17-openjdk-amd64"):
    os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
import os
import sys
import logging
from pathlib import Path
from dotenv import load_dotenv
import pandas as pd
from sqlalchemy import create_engine
from azure.storage.blob import BlobServiceClient

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("PySparkGoldJob")

# Load environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
CONTAINER_SILVER = os.getenv("AZURE_SILVER_CONTAINER", "silver")
CONTAINER_GOLD = os.getenv("AZURE_GOLD_CONTAINER", "gold")

POSTGRES_USER = os.getenv("PG_USER", "root")
POSTGRES_PASSWORD = os.getenv("PG_PASS", "root")
POSTGRES_HOST = os.getenv("PG_HOST", "localhost")
POSTGRES_PORT = os.getenv("PG_PORT", "5432")
POSTGRES_DB = os.getenv("PG_DB", "ny_taxi")

def get_spark_session() -> SparkSession:
    """Initialize a production-configured local SparkSession."""
    logger.info("Initializing SparkSession...")
    return (
        SparkSession.builder
        .appName("NYC_Taxi_Medallion_Gold_Processing")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def download_silver_parquets_from_adls(local_dir: Path) -> list[Path]:
    """Download clean Silver Parquets from Azure ADLS Gen2 for Spark processing."""
    local_dir.mkdir(parents=True, exist_ok=True)

    if not AZURE_STORAGE_CONNECTION_STRING:
        logger.warning("No Azure Connection String found. Checking for existing local parquets...")
        files = list(local_dir.glob("*.parquet"))
        if files:
            return files
        raise ValueError("Missing AZURE_STORAGE_CONNECTION_STRING and no local silver files exist.")

    blob_service = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
    container_client = blob_service.get_container_client(CONTAINER_SILVER)

    logger.info("Discovering Silver Parquet partitions in ADLS Gen2 container '%s'...", CONTAINER_SILVER)
    downloaded_files = []

    for blob in container_client.list_blobs():
        if blob.name.endswith(".parquet"):
            dest_file = local_dir / Path(blob.name).name
            if not dest_file.exists():
                logger.info("Downloading %s -> %s", blob.name, dest_file)
                blob_client = container_client.get_blob_client(blob.name)
                with open(dest_file, "wb") as f:
                    f.write(blob_client.download_blob().readall())
            else:
                logger.info("Found cached silver partition: %s", dest_file.name)
            downloaded_files.append(dest_file)

    if not downloaded_files:
        raise FileNotFoundError(f"No parquet files found in ADLS container '{CONTAINER_SILVER}'.")

    return downloaded_files


def run_spark_transformations(spark: SparkSession, silver_files: list[Path]) -> pd.DataFrame:
    """
    Execute distributed PySpark aggregations and window ranking on Silver data.
    """
    logger.info("Loading %d Silver Parquet partitions into Spark DataFrame...", len(silver_files))
    file_paths = [str(f.resolve()) for f in silver_files]
    df = spark.read.parquet(*file_paths)

    total_records = df.count()
    logger.info("Successfully loaded %s records into PySpark DataFrame.", f"{total_records:,}")

    logger.info("Computing distributed zone and monthly aggregations with PySpark...")
    gold_spark_df = (
        df.groupBy("source_year", "source_month", "PULocationID")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.sum("tip_amount"), 2).alias("total_tip"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        )
        .withColumnRenamed("PULocationID", "pickup_location_id")
    )

    # Window Function: Rank zones by revenue within each month
    logger.info("Applying PySpark Window function (dense_rank by total_revenue per month)...")
    window_spec = Window.partitionBy("source_year", "source_month").orderBy(F.col("total_revenue").desc())
    gold_spark_df = gold_spark_df.withColumn("revenue_rank", F.dense_rank().over(window_spec))

    # Order results
    gold_spark_df = gold_spark_df.orderBy("source_year", "source_month", "revenue_rank")

    logger.info("PySpark transformation complete. Collecting aggregated Gold dataset...")
    pdf = gold_spark_df.toPandas()
    logger.info("Aggregated dataset contains %d Gold rows.", len(pdf))
    return pdf


def upload_gold_to_adls(local_parquet: Path):
    """Upload Gold Parquet artifact to Azure ADLS Gen2 gold container."""
    if not AZURE_STORAGE_CONNECTION_STRING:
        logger.warning("No Azure Connection String. Skipping upload to ADLS.")
        return

    blob_name = f"yellow/2021_q1_monthly_zone_kpis.parquet"
    logger.info("Uploading Gold dataset to ADLS Gen2 container '%s' at '%s'...", CONTAINER_GOLD, blob_name)
    blob_service = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
    container_client = blob_service.get_container_client(CONTAINER_GOLD)

    with open(local_parquet, "rb") as f:
        container_client.upload_blob(name=blob_name, data=f, overwrite=True)
    logger.info("Gold Parquet uploaded successfully to Azure ADLS Gen2.")


def sync_to_postgres(df: pd.DataFrame):
    """Save the PySpark Gold output to PostgreSQL for the Streamlit dashboard."""
    db_url = f"postgresql+psycopg://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    engine = create_engine(db_url)

    logger.info("Updating PostgreSQL table 'gold_monthly_zone_kpis'...")
    # Standardize column naming so it matches dashboard.py expectations
    df_to_save = df.rename(columns={"pickup_location_id": "PULocationID"})
    df_to_save.to_sql("gold_monthly_zone_kpis", engine, if_exists="replace", index=False)
    logger.info("PostgreSQL 'gold_monthly_zone_kpis' updated with %d rows.", len(df_to_save))

def main():
    spark = get_spark_session()
    try:
        silver_dir = BASE_DIR / "data" / "silver"
        gold_dir = BASE_DIR / "data" / "gold"
        gold_dir.mkdir(parents=True, exist_ok=True)

        # 1. Download Silver Parquets from Azure ADLS Gen2
        silver_files = download_silver_parquets_from_adls(silver_dir)

        # 2. Run PySpark Batch Job
        gold_pdf = run_spark_transformations(spark, silver_files)

        # 3. Export Gold Parquet locally
        gold_local_file = gold_dir / "2021_q1_monthly_zone_kpis.parquet"
        gold_pdf.to_parquet(gold_local_file, index=False)
        logger.info("Saved local Gold Parquet to: %s", gold_local_file)

        # 4. Upload to Azure Data Lake
        upload_gold_to_adls(gold_local_file)

        # 5. Sync to PostgreSQL Data Warehouse
        sync_to_postgres(gold_pdf)

        logger.info("=== PySpark Gold Batch Job finished successfully! ===")

    finally:
        spark.stop()
        logger.info("SparkSession stopped.")


if __name__ == "__main__":
    main()