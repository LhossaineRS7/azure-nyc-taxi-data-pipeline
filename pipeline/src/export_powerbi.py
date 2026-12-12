import logging
import os
from io import BytesIO
from pathlib import Path

import pandas as pd
from azure.storage.blob import BlobClient
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
GOLD_BLOB = "yellow/2021_q1_monthly_zone_kpis.parquet"


def export_report() -> None:
    load_dotenv(ROOT / ".env")

    with BlobClient.from_connection_string(
        os.environ["AZURE_STORAGE_CONNECTION_STRING"],
        container_name=os.getenv("AZURE_GOLD_CONTAINER", "gold"),
        blob_name=GOLD_BLOB,
    ) as blob:
        gold = pd.read_parquet(BytesIO(blob.download_blob().readall()))

    zones = pd.read_csv(
        ROOT / "analytics/seeds/taxi_zone_lookup.csv",
        usecols=["LocationID", "Zone", "Borough"],
        keep_default_na=False,
    ).rename(columns={
        "LocationID": "pickup_location_id", "Zone": "zone_name", "Borough": "borough"
    })

    report = gold.merge(zones, on="pickup_location_id", how="left", validate="many_to_one")
    report["month_start"] = pd.to_datetime({
        "year": report["source_year"], "month": report["source_month"], "day": 1
    })

    output = ROOT / "data/exports/nyc_taxi_q1_2021.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    report.to_csv(output, index=False, date_format="%Y-%m-%d")
    logging.info("Exported %d rows to %s", len(report), output)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("azure").setLevel(logging.WARNING)
    export_report()