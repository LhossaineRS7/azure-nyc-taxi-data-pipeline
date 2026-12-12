# NYC Taxi — Azure Medallion Lakehouse & Analytics Platform

[![Azure](https://img.shields.io/badge/Azure-ADLS_Gen2-0089D6?logo=microsoft-azure&logoColor=white)](https://azure.microsoft.com/)
[![Terraform](https://img.shields.io/badge/IaC-Terraform-844FBA?logo=terraform&logoColor=white)](https://www.terraform.io/)
[![Airflow](https://img.shields.io/badge/Orchestration-Apache_Airflow-017CEE?logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![PySpark](https://img.shields.io/badge/Processing-PySpark-E25A1C?logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![dbt](https://img.shields.io/badge/Modeling-dbt--postgres-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![PostgreSQL](https://img.shields.io/badge/Warehouse-PostgreSQL-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Streamlit](https://img.shields.io/badge/Dashboard-Streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Power BI](https://img.shields.io/badge/Analytics-Power_BI_%2B_Deneb-F2C811?logo=power-bi&logoColor=black)](https://powerbi.microsoft.com/)

## Project Overview

This project implements an end-to-end **Medallion Lakehouse** for NYC Yellow Taxi data using **Microsoft Azure ADLS Gen2**, **PostgreSQL**, **Python**, **PySpark**, and **dbt**.

For Q1 2021, the pipeline:

- Ingests **4,666,625 raw trips** from compressed CSV files.
- Removes **22,717 invalid records (0.49%)**, producing **4,643,908 clean trips**.
- Stores Bronze, Silver, and Gold datasets in **Azure Data Lake Storage Gen2**.
- Uses **PySpark** to calculate monthly pickup-zone KPIs and revenue rankings.
- Uses **dbt** to build staging and dimensional models in PostgreSQL.
- Demonstrates a measured **3.49× PostgreSQL query speedup** using monthly range partitioning and a B-Tree index.
- Publishes analytics through **Streamlit** and **Power BI**, including a version-controlled **Deneb/Vega-Lite** report specification.
- Provisions Azure infrastructure with **Terraform** and includes an **Apache Airflow LocalExecutor** environment.

The implemented Gold KPIs represent approximately **4.64 million trips** and **$82.89 million** in total recorded trip charges for Q1 2021.

---

## Architecture

```text
                               Terraform
                                   │
                                   ▼
                    Azure Resource Group + ADLS Gen2
                                   │
NYC Taxi CSV.gz                    │
      │                            ▼
      ▼                    ┌──────────────────┐
 pipeline.py               │  BRONZE: raw/    │
      │                    │  Raw CSV.gz      │
      ├───────────────────▶└──────────────────┘
      │
      │  Schema enforcement and data-quality filtering
      ▼
┌───────────────────────────┐       ┌──────────────────────────────┐
│ SILVER: silver/ in Azure  │       │ PostgreSQL                   │
│ Clean Parquet partitions  │       │ yellow_taxi_trips            │
│ 4,643,908 clean trips     │       │ 4,643,908 clean trips        │
└─────────────┬─────────────┘       └───────────────┬──────────────┘
              │                                     │
              ▼                                     ▼
┌───────────────────────────┐       ┌──────────────────────────────┐
│ PySpark Gold batch job    │       │ dbt                          │
│                           │       │                              │
│ • Monthly/zone KPIs       │       │ • stg_yellow_taxi view       │
│ • Revenue window ranking  │       │ • fct_taxi_trips table       │
│ • 776 output rows         │       │ • dim_zones table            │
└─────────────┬─────────────┘       │ • Automated data tests       │
              │                     └──────────────────────────────┘
              ├──────────────────────────────┐
              ▼                              ▼
┌───────────────────────────┐       ┌──────────────────────────────┐
│ GOLD: gold/ in Azure      │       │ PostgreSQL serving mart      │
│ Aggregated Parquet        │       │ gold_monthly_zone_kpis       │
└─────────────┬─────────────┘       └───────────────┬──────────────┘
              │                                     │
              ▼                                     ▼
┌───────────────────────────┐       ┌──────────────────────────────┐
│ Power BI CSV snapshot     │       │ Streamlit dashboard          │
│ Azure Gold → Power BI     │       │ PostgreSQL Gold → Plotly     │
│ Deneb/Vega-Lite report    │       │ Interactive KPI dashboard    │
└───────────────────────────┘       └──────────────────────────────┘
```

**Storage responsibilities:**

- **Azure ADLS Gen2** contains the complete Bronze → Silver → Gold Medallion architecture.
- **PostgreSQL** contains clean Silver trips, dbt models, the partitioned benchmark tables, and the Gold serving mart. Raw Bronze files are not loaded into PostgreSQL.
- The Streamlit dashboard reads PostgreSQL for low-latency queries, while the Power BI snapshot is exported directly from the **Azure Gold Parquet file**.

---

## Technology Responsibilities

| Technology | Responsibility |
|---|---|
| **Terraform** | Provisions the Azure resource group, ADLS Gen2 storage account, and `raw`, `silver`, and `gold` containers |
| **Python / PyArrow** | Downloads source files, validates and cleans records, writes Parquet, and loads PostgreSQL |
| **Azure ADLS Gen2** | Stores the Bronze, Silver, and Gold datasets |
| **PySpark** | Aggregates Silver data and calculates monthly zone KPIs and revenue rankings |
| **dbt** | Builds PostgreSQL staging and dimensional models with dependencies and automated tests |
| **PostgreSQL** | Serves analytical queries and demonstrates partitioning and indexing optimizations |
| **Streamlit / Plotly** | Provides an interactive Python analytics dashboard |
| **Power BI / Deneb** | Provides a browser-built BI report controlled by a versioned Vega-Lite JSON specification |
| **Apache Airflow** | Provides the workflow orchestration environment using a lightweight LocalExecutor deployment |

---

## Repository Structure

```text
NYC_TAXI_DE/
├── airflow_ingest/
│   ├── dags/
│   │   └── nyc_taxi_medallion_dag.py
│   ├── Dockerfile
│   └── docker-compose.yaml
│
├── bi/
│   └── powerbi_report_spec.json       # Deneb/Vega-Lite Power BI report
│
├── pipeline/
│   ├── analytics/                     # dbt project
│   │   ├── dbt_project.yml
│   │   ├── profiles.yml
│   │   ├── models/
│   │   │   ├── staging/
│   │   │   │   ├── stg_yellow_taxi.sql
│   │   │   │   └── schema.yml
│   │   │   └── marts/
│   │   │       ├── fct_taxi_trips.sql
│   │   │       ├── dim_zones.sql
│   │   │       └── schema.yml
│   │   └── seeds/
│   │       └── taxi_zone_lookup.csv
│   │
│   ├── infra/
│   │   └── main.tf                    # Azure infrastructure
│   │
│   ├── sql/
│   │   ├── 01_partition_warehouse.sql
│   │   └── 02_gold_zone_kpis.sql      # SQL aggregation reference
│   │
│   ├── src/
│   │   ├── spark_gold_job.py          # Silver → Gold PySpark job
│   │   ├── warehouse_benchmark.py     # EXPLAIN ANALYZE benchmark
│   │   ├── dashboard.py               # Streamlit application
│   │   └── export_powerbi.py          # Azure Gold → Power BI CSV
│   │
│   ├── pipeline.py                    # Bronze/Silver ingestion CLI
│   ├── docker-compose.yaml            # PostgreSQL warehouse
│   ├── pyproject.toml
│   └── uv.lock
│
├── .gitignore
└── README.md
```

---

## Verified Data-Quality Results

| Month | Raw rows | Clean Silver rows | Invalid rows removed | Gold zone-month rows |
|---|---:|---:|---:|---:|
| January 2021 | 1,369,765 | 1,362,996 | 6,769 | 257 |
| February 2021 | 1,371,708 | 1,364,917 | 6,791 | 257 |
| March 2021 | 1,925,152 | 1,915,995 | 9,157 | 262 |
| **Q1 total** | **4,666,625** | **4,643,908** | **22,717** | **776** |

The ingestion process applies schema enforcement and filters invalid fare and distance values before writing the Silver Parquet partitions.

---

## PySpark Gold Layer

`pipeline/src/spark_gold_job.py` reads the three Silver Parquet partitions and processes **4,643,908 records** using the Spark DataFrame API.

It calculates the following KPIs by year, month, and pickup zone:

- `total_trips`
- `total_revenue`
- `avg_fare`
- `avg_distance`
- `total_tip`
- `avg_tip`
- `revenue_rank`

The revenue ranking uses a Spark window function:

```python
window_spec = (
    Window.partitionBy("source_year", "source_month")
    .orderBy(F.col("total_revenue").desc())
)

gold_df = gold_df.withColumn(
    "revenue_rank",
    F.dense_rank().over(window_spec)
)
```

The job produces **776 zone-month rows** and writes them to:

1. Azure ADLS Gen2: `gold/yellow/2021_q1_monthly_zone_kpis.parquet`
2. PostgreSQL: `gold_monthly_zone_kpis`

The development job uses `local[*]`; it is a real PySpark batch implementation, not a claim of execution on a cloud Spark cluster.

---

## dbt Modeling and Testing

The dbt project transforms the clean PostgreSQL table independently of the PySpark Gold aggregation:

```text
public.yellow_taxi_trips
            │
            ▼
public_staging.stg_yellow_taxi
            │
            ▼
public_marts.fct_taxi_trips

taxi_zone_lookup.csv
            │
            ▼
public.taxi_zone_lookup
            │
            ▼
public_marts.dim_zones
```

Verified dbt execution:

- **1 seed:** 265 TLC taxi-zone records.
- **1 staging view:** `stg_yellow_taxi`.
- **2 mart tables:** `fct_taxi_trips` and `dim_zones`.
- **6/6 automated `not_null` tests passed.**

The dbt staging model applies an additional filter:

```sql
WHERE total_amount > 0
  AND trip_distance >= 0
```

Consequently, its fact table contains **4,642,457 rows**, which is **1,451 rows fewer** than the PySpark input. These are two separate transformation paths: the dbt fact table does not feed the current Streamlit Gold KPI mart.

The current dbt implementation is a dimensional-modeling foundation with one fact table and a zone dimension; it is not presented as a completed multi-dimension enterprise star schema.

---

## PostgreSQL Partitioning and Indexing Benchmark

### Why partitioning?

A date-filtered query against a flat table can force PostgreSQL to inspect rows from every month, even when only February is required. This creates a full sequential scan and unnecessary disk I/O.

The benchmark table is therefore partitioned by monthly ranges on `tpep_pickup_datetime`:

```text
yellow_taxi_partitioned
├── yellow_taxi_2021_01
├── yellow_taxi_2021_02
└── yellow_taxi_2021_03
```

A B-Tree index is also created on `PULocationID`.

### Partition pruning and indexing

For a query requesting February 2021 and pickup zone `132`:

1. **Partition pruning** excludes the January and March child tables.
2. PostgreSQL reads only the February partition.
3. The B-Tree index locates the requested pickup-zone records inside that partition.

Partitioning performs coarse date elimination; indexing performs fine-grained zone lookup.

### Measured result

The benchmark filters February 2021 trips for JFK Airport (`PULocationID = 132`) and uses `EXPLAIN ANALYZE`:

| Warehouse design | Execution strategy | Measured execution time |
|---|---|---:|
| Flat `yellow_taxi_trips` | Sequential scan across the dataset | **2,206.72 ms** |
| Monthly partitions + zone B-Tree index | Partition pruning and indexed access | **632.66 ms** |

**Observed improvement: 3.49× faster, or 71.3% lower execution time for this benchmark query.**

This is a measured result for one query and environment, not a guarantee that every query will improve by the same amount.

Partitioning also simplifies retention: dropping an old monthly partition is generally much cheaper than issuing a large `DELETE` against a flat table.

The same partitioning principle appears in the Data Lake through paths such as:

```text
silver/yellow/2021/01/yellow_tripdata_2021-01.parquet
silver/yellow/2021/02/yellow_tripdata_2021-02.parquet
silver/yellow/2021/03/yellow_tripdata_2021-03.parquet
```

---

## Analytics and Visualization

### Streamlit

`pipeline/src/dashboard.py` reads `gold_monthly_zone_kpis` from PostgreSQL and provides interactive KPI cards, monthly trends, and pickup-zone analysis using Plotly.

### Power BI

`pipeline/src/export_powerbi.py`:

1. Reads the aggregated Parquet file directly from the Azure `gold` container.
2. Joins pickup-zone IDs to the TLC zone lookup.
3. Adds a `month_start` date.
4. Exports `data/exports/nyc_taxi_q1_2021.csv`.

`bi/powerbi_report_spec.json` defines a Power BI **Deneb/Vega-Lite** visual containing:

- Total trips.
- Total recorded charges.
- Recorded charges per trip, calculated as total revenue divided by total trips.
- Monthly trip trend.
- Top ten pickup zones by recorded charges.
- Month and borough selectors.

The Power BI dataset is a **Q1 2021 snapshot**. It does not automatically refresh from Azure, and no Azure storage key is embedded in the report specification.
![Bidashboard](bi/BIdash.png)
---

## Reproduction

### Prerequisites

- Python 3.11+
- [`uv`](https://github.com/astral-sh/uv)
- Docker and Docker Compose
- Java 17 for PySpark
- Terraform
- Azure CLI and an Azure subscription

### 1. Provision Azure infrastructure

```bash
az login --use-device-code
export ARM_SUBSCRIPTION_ID="$(az account show --query id -o tsv)"

cd pipeline/infra
terraform init
terraform plan
terraform apply
```

### 2. Configure local services and dependencies

From the repository root:

```bash
cd pipeline
uv sync
docker compose up -d
```

Create `pipeline/.env` locally with the values required by the ingestion and processing scripts:

```dotenv
AZURE_STORAGE_CONNECTION_STRING=<your-connection-string>
AZURE_RAW_CONTAINER=raw
AZURE_SILVER_CONTAINER=silver
AZURE_GOLD_CONTAINER=gold

PG_HOST=localhost
PG_PORT=5432
PG_USER=<your-local-user>
PG_PASS=<your-local-password>
PG_DB=ny_taxi
```

Never commit the real `.env` file or cloud credentials.

### 3. Ingest Q1 2021

```bash
uv run python pipeline.py --year 2021 --month 1
uv run python pipeline.py --year 2021 --month 2
uv run python pipeline.py --year 2021 --month 3
```

The ingestion is designed to replace the target year/month partition transactionally before reloading it, preventing duplicate rows during reruns.

### 4. Build Gold KPIs with PySpark

```bash
uv run python src/spark_gold_job.py
```

If Java is not detected, configure Java 17 before running the job:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

### 5. Build and test the dbt models

```bash
cd analytics

uv run dbt debug --profiles-dir .
uv run dbt seed --profiles-dir .
uv run dbt run --profiles-dir .
uv run dbt test --profiles-dir .
```

For a single seed/model/test workflow:

```bash
uv run dbt build --profiles-dir .
```

### 6. Run the PostgreSQL benchmark

From `pipeline/`:

```bash
uv run python src/warehouse_benchmark.py
```

### 7. Launch Streamlit

```bash
uv run streamlit run src/dashboard.py
```

Open `http://localhost:8501`.

### 8. Export and build the Power BI snapshot

```bash
uv run python src/export_powerbi.py
```

In Power BI Service:

1. Open **My workspace → New report → CSV**.
2. Upload `data/exports/nyc_taxi_q1_2021.csv`.
3. Ensure monetary columns use a numeric type with US decimal-point locale.
4. Add the certified **Deneb** visual.
5. Bind `source_month`, `pickup_location_id`, `zone_name`, `borough`, `total_trips`, and `total_revenue`.
6. Set numeric fields to **Don't summarize** for the Deneb dataset.
7. Open the Deneb editor, select **Vega-Lite**, and paste `bi/powerbi_report_spec.json`.

### 9. Airflow environment

The Airflow environment is available under `airflow_ingest/`:

```bash
cd airflow_ingest
docker compose up -d --build
```

The web interface is normally available at `http://localhost:8080`.

The original DAG predates the PySpark/dbt rewrite. Before using it for the current complete workflow, update its task commands to call `src/spark_gold_job.py` and `dbt build`, and remove any reference to the deleted `src/build_gold.py`.

---

## Engineering Decisions and Current Scope

- **Storage and serving are decoupled:** Azure retains the Medallion datasets; PostgreSQL serves fast dashboard queries.
- **PySpark and dbt have distinct roles:** PySpark builds the Gold KPI mart; dbt builds and tests separate PostgreSQL dimensional models.
- **Local development is resource-conscious:** Spark runs locally, and Airflow uses LocalExecutor rather than a Celery/Redis worker stack.
- **Cost control:** PostgreSQL was used for warehouse benchmarking instead of an always-on Synapse dedicated SQL pool.
- **Data is not committed to Git:** local Parquet files, CSV exports, dbt `target/`, logs, virtual environments, Terraform state, and credentials are excluded.
- **Verified individually:** ingestion, the PySpark Gold job, dbt execution/tests, the partitioning benchmark, Streamlit, and the Power BI Deneb report.
- **Remaining integration work:** one successful Airflow run covering the new ingestion → PySpark → dbt sequence should be completed before describing the entire revised workflow as Airflow-orchestrated end to end.

---

## Data Sources

- [DataTalksClub NYC TLC data releases](https://github.com/DataTalksClub/nyc-tlc-data/releases)
- [NYC TLC Taxi Zone Lookup](https://github.com/DataTalksClub/nyc-tlc-data/releases/download/misc/taxi_zone_lookup.csv)

The taxi-zone lookup is included as a small dbt seed. Large trip datasets remain in Azure and are not stored in Git.

---

## Author

**Lhossaine Soussani**  
Master 2 Big Data & Artificial Intelligence — Université Ibn Tofail, Morocco

- GitHub: [@LhossaineRS7](https://github.com/LhossaineRS7)
- LinkedIn: [Lhossaine Soussani](https://linkedin.com/in/lhossaine-soussani)
- Email: [lhossaine.soussani@uit.ac.ma](mailto:lhossaine.soussani@uit.ac.ma)