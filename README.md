# End-to-End Cloud Data Engineering Pipeline on Microsoft Azure (NYC Taxi Analytics)

![Microsoft Azure](https://img.shields.io/badge/Microsoft_Azure-0089D6?style=for-the-badge&logo=microsoft-azure&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-7B42BC?style=for-the-badge&logo=terraform&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2CA5E0?style=for-the-badge&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

## Project Overview
An end-to-end **Medallion Architecture (`Bronze` → `Silver` → `Gold`)** data engineering pipeline built on **Microsoft Azure** and **PostgreSQL**, provisioned with **Terraform (IaC)** and orchestrated with **Apache Airflow**.

This pipeline ingests **4.66+ million** NYC Yellow Taxi trip records (Q1 2021), enforces automated data quality checks, converts raw compressed CSV files into columnar **Parquet** on **Azure Data Lake Storage Gen2 (ADLS Gen2)**, and optimizes analytical queries in PostgreSQL using **declarative range partitioning** and **B-Tree indexing** (**3.49x query speedup**).

---

## System Architecture

```mermaid
flowchart LR
    subgraph Source["Data Source"]
        GH[("NYC TLC Data\n(.csv.gz)")]
    end

    subgraph IaC["Terraform (IaC)"]
        TF["Terraform\ninfra/main.tf"]
    end

    subgraph Azure["Microsoft Azure (ADLS Gen2)"]
        RAW[("Bronze Container\n[raw] (.csv.gz)")]
        SILVER[("Silver Container\n[silver] (.parquet)")]
        GOLD[("Gold Container\n[gold] (KPI .parquet)")]
    end

    subgraph Warehouse["PostgreSQL Data Warehouse"]
        STG[("Staging Table\nyellow_taxi_trips")]
        PART[("Partitioned + Indexed\nyellow_taxi_partitioned")]
        KPI[("Analytics Mart\ngold_monthly_zone_kpis")]
    end

    subgraph Orchestration["Apache Airflow (Docker)"]
        DAG["Airflow DAG\nnyc_taxi_azure_medallion_pipeline"]
    end

    TF -.->|Provisions| Azure
    GH -->|1. Extract| RAW
    RAW -->|2. Clean & Convert to Parquet| SILVER
    SILVER -->|3. Idempotent Load| STG
    STG -->|4. Range Partition & Index| PART
    PART -->|5. Aggregate KPIs| KPI
    KPI -->|6. Export Mart| GOLD
    DAG -.->|Orchestrates| GH
```

---

## Repository Structure

```text
NYC_TAXI_DE/
├── airflow_ingest/
│   ├── dags/
│   │   └── nyc_taxi_medallion_dag.py     # End-to-end Airflow DAG (Bronze -> Silver -> Warehouse -> Gold)
│   ├── Dockerfile                        # Custom Airflow image with Azure & PostgreSQL drivers
│   └── docker-compose.yaml               # Lightweight LocalExecutor Airflow cluster
├── pipeline/
│   ├── infra/
│   │   └── main.tf                       # Terraform IaC: Azure Resource Group + ADLS Gen2 (raw/silver/gold)
│   ├── sql/
│   │   ├── 01_partition_warehouse.sql    # Declarative range partitioning & B-Tree indexing DDL
│   │   └── 02_gold_zone_kpis.sql         # Monthly pickup-zone revenue & trip KPI aggregations
│   ├── src/
│   │   ├── warehouse_benchmark.py        # Builds partitioned warehouse & runs EXPLAIN ANALYZE benchmarks
│   │   └── build_gold.py                 # Builds Gold table & exports Parquet to Azure [gold]
│   ├── pipeline.py                       # Idempotent CLI ingestion script (GitHub -> Azure -> PostgreSQL)
│   ├── docker-compose.yaml               # Local PostgreSQL warehouse container
│   └── pyproject.toml                    # Python dependencies (uv)
└── README.md
```

---

## Engineering Results & Benchmarks (Q1 2021)

### 1. Medallion Pipeline Volume & Data Quality Filtering
During the **Bronze (`raw`) → Silver (`silver`)** transition, `pipeline.py` enforces schema types, filters out corrupted records (`trip_distance < 0` or `fare_amount < 0`), and converts the dataset to **Apache Parquet**:

| Month | Raw Rows (`raw` CSV.gz) | Clean Rows (`silver` Parquet) | Corrupted Rows Removed | Gold Zone KPIs (`gold`) |
| :--- | :---: | :---: | :---: | :---: |
| **2021-01** | 1,369,765 | 1,362,996 | 6,769 | 257 zones |
| **2021-02** | 1,371,708 | 1,364,917 | 6,791 | 257 zones |
| **2021-03** | 1,925,152 | 1,915,995 | 9,157 | 262 zones |
| **Total (Q1 2021)** | **4,666,625** | **4,643,908** | **22,717 (0.49%)** | **776 KPI rows** |

### 2. Data Warehouse Optimization (Partitioning & Indexing)
To optimize analytical queries over **4.64M+ rows**, `sql/01_partition_warehouse.sql` implements:
- **Declarative Range Partitioning** on `tpep_pickup_datetime` (monthly partitions `2021_01`, `2021_02`, `2021_03` for automatic partition pruning).
- **B-Tree Indexing** on `"PULocationID"` (clustering equivalent for zone-level filtering).

Benchmark query filtering February 2021 trips for JFK Airport (`PULocationID = 132`) measured via PostgreSQL `EXPLAIN ANALYZE`:

| Warehouse Table | Query Execution Strategy | Execution Time (`EXPLAIN ANALYZE`) | Performance Gain |
| :--- | :--- | :---: | :---: |
| `yellow_taxi_trips` (Unpartitioned) | Full sequential scan across all 4.64M rows | `2,206.72 ms` | Baseline (`1.0x`) |
| `yellow_taxi_partitioned` (Partitioned + Indexed) | Partition pruning (`yellow_taxi_2021_02` only) + Index Scan | **`632.66 ms`** | **3.49x Faster (-71.3%)** |

---

## Key Engineering Decisions
1. **Idempotent Incremental Loading:** `pipeline.py` deletes existing records for the target `(source_year, source_month)` inside a transaction before appending, guaranteeing zero duplicate rows on pipeline reruns or backfills.
2. **Infrastructure as Code (Terraform):** Azure Storage Account (`Hierarchical Namespace / ADLS Gen2`) and Medallion containers (`raw`, `silver`, `gold`) are fully reproducible via `pipeline/infra/main.tf`.
3. **Separated SQL & Python Layers:** Warehouse DDL and Gold transformations are maintained in modular `.sql` scripts (`pipeline/sql/`) and executed via CLI-driven Python runners (`pipeline/src/`).

---

## How to Reproduce

### 1. Provision Azure Infrastructure (Terraform)
```bash
az login --use-device-code
export ARM_SUBSCRIPTION_ID=$(az account show --query id -o tsv)

cd pipeline/infra
terraform init
terraform plan
terraform apply
```

### 2. Run the Medallion Pipeline (CLI)
```bash
cd pipeline
docker compose up -d

# Ingest Q1 2021 (Bronze -> Silver -> PostgreSQL Staging)
python pipeline.py --year 2021 --month 1
python pipeline.py --year 2021 --month 2
python pipeline.py --year 2021 --month 3

# Build Partitioned Warehouse & Run EXPLAIN ANALYZE Benchmark
python src/warehouse_benchmark.py

# Build Gold KPIs & Upload Parquet to Azure [gold]
python src/build_gold.py
```

### 3. Run via Apache Airflow
```bash
cd airflow_ingest
docker compose up -d --no-deps postgres airflow-apiserver airflow-scheduler airflow-dag-processor
# Open http://localhost:8080 and trigger 'nyc_taxi_azure_medallion_pipeline'
```