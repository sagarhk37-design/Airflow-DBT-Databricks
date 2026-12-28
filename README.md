# Walmart End-to-End Data Engineering Pipeline (Airflow + dbt + Databricks)

An end-to-end, production-grade **Medallion Architecture** data pipeline that ingests retail transactional data from **PostgreSQL ( )** into **Databricks**, transforms it into an analytics-ready **Star Schema** using **dbt**, and orchestrates the entire workflow with **Apache Airflow** running in **Docker**.

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source System (PostgreSQL)"]
        PG[("  PostgreSQL<br/>customers · orders · order_item<br/>employees · products · store")]
    end

    subgraph AF["Orchestrated by Apache Airflow (Docker · TaskFlow API)"]
        subgraph BRZ["Databricks Lakehouse"]
            B[("Bronze Layer<br/>Raw CDC Tables")]
        end

        subgraph DBT["dbt Transformation & Data Quality"]
            S["dbt Source<br/>Freshness Checks"]
            ST["Silver Technical (silver_t)<br/>Cleaning & Standardization"]
            STT{{"dbt test<br/>Unique & Not Null"}}
            SB["Silver Business (silver_b)<br/>One Big Table (OBT)"]
            SBT{{"dbt test<br/>Business Rules"}}

            subgraph GLD["Gold Layer (Star Schema)"]
                GE["Ephemeral Models<br/>(CTE / View Logic)"]
                GD[("Dimensions<br/>dbt Snapshots · SCD Type 2")]
                GF[("Fact Table<br/>fact_orders")]
                GT{{"dbt test<br/>Gold Validation"}}
            end
        end
    end

    PG -->|CDC Ingestion| B
    B --> S
    S --> ST
    ST --> STT
    STT --> SB
    SB --> SBT
    SBT --> GE
    GE --> GD
    GD --> GF
    GF --> GT
```

---

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Source Database** | PostgreSQL  | Transactional retail source tables |
| **Lakehouse / Compute** | Databricks (Delta Lake) | Scalable storage and SQL/Spark compute for Bronze, Silver, and Gold layers |
| **Transformation** | dbt Core (`dbt-databricks`) | Modular SQL modeling, Jinja macros, SCD Type 2 snapshots, and automated testing |
| **Orchestration** | Apache Airflow 3 (TaskFlow API) | Daily scheduling, task dependencies, retries, and end-to-end execution |
| **Containerization** | Docker & Docker Compose | Reproducible local Airflow environment with mounted dbt project |

---

## Data Pipeline & Medallion Layers

### 1. Source & Bronze Layer
* **Source:** Six core retail entities hosted in PostgreSQL (`customers`, `orders`, `order_item`, `employees`, `products`, `store`).
* **Bronze:** Raw data landed in Databricks with minimal transformation, preserving source fidelity for replayability.
* **Freshness Gate:** `dbt source freshness` validates that upstream Bronze tables are updated within SLA before downstream transformations execute.

### 2. Silver Technical (`silver_t`)
* Cleans, casts data types, standardizes naming conventions, and deduplicates raw Bronze tables (`customers.sql`, `employees.sql`, `order_item.sql`, `order_t.sql`, `products.sql`, `store.sql`).
* **Quality Gate:** Automated schema tests (`unique`, `not_null`) validate primary keys before promoting data.

### 3. Silver Business (`silver_b`)
* Consolidates cleaned technical tables into a unified **One Big Table (`obt_b.sql`)**, joining orders, line items, customers, products, employees, and stores with business-level calculations.
* **Quality Gate:** Custom singular data tests (`test_obt.sql`) verify business logic integrity.

### 4. Gold Layer (Star Schema)
* **Ephemeral Models (`gold/ephemeral`):** Lightweight CTE-based models (`e_customers`, `e_employees`, `e_orders`, `e_products`, `e_stores`) prepare dimension attributes without cluttering the warehouse with intermediate tables.
* **Dimensions (`snapshots/`):** Implemented via **dbt Snapshots (SCD Type 2)** (`dim_customers`, `dim_employees`, `dim_orders`, `dim_products`, `dim_stores`) to track historical attribute changes over time.
* **Fact Table (`gold/fact/fact_orders.sql`):** Analytics-ready transactional fact table linked to the Gold dimensions.
* **Quality Gate:** Final `dbt test --select gold` validates the Star Schema prior to BI consumption.

---

## Airflow Orchestration

The pipeline is orchestrated by `walmart_medallion_pipeline` (`airflow/dags/orchestrate.py`) using Airflow's TaskFlow API (`@dag`, `@task`, `@task.bash`) with automated retries (`retries=2`, 2-minute delay) and `catchup=False`.

**Execution Flow (9 Tasks):**
```text
ingest_cdc >> source_fresh >> silver_technical >> silver_technical_test >> silver_business >> silver_business_test >> gold_dimensions >> gold_facts >> gold_test
```

---

## Repository Structure

```text
Airflow-DBT-Databricks/
├── airflow/
│   ├── config/                 # Airflow configuration
│   ├── dags/
│   │   └── orchestrate.py      # Main TaskFlow DAG (9-task medallion pipeline)
│   ├── walmart_dbt/            # dbt project
│   │   ├── macros/             # Custom schema routing macro
│   │   ├── models/
│   │   │   ├── source/         # Source definitions & freshness configs
│   │   │   ├── silver_t/       # Technical silver models & schema tests
│   │   │   ├── silver_b/       # Business OBT model
│   │   │   └── gold/           # Ephemeral models & fact_orders
│   │   ├── snapshots/          # SCD Type 2 dimension snapshots
│   │   ├── tests/              # Custom singular tests (test_obt.sql)
│   │   └── dbt_project.yml
│   ├── Dockerfile              # Custom Airflow image with dbt-databricks
│   ├── docker-compose.yaml     # Multi-container Airflow stack
│   └── requirements.txt
├── .gitignore
└── README.md
```

---

## Local Setup & Execution

### Prerequisites
* Docker Desktop
* Databricks Workspace & SQL Warehouse (HTTP Path + Personal Access Token)
*   PostgreSQL source database

### 1. Clone the Repository
```bash
git clone [https://github.com/sagarhk37-design/Airflow-DBT-Databricks.git](https://github.com/sagarhk37-design/Airflow-DBT-Databricks.git)
cd Airflow-DBT-Databricks/airflow
```

### 2. Configure Environment & dbt Profile
* Create a local `.env` file inside `airflow/` (ignored by Git):
  ```env
  AIRFLOW_UID=50000
  ```
* Configure your local `~/.dbt/profiles.yml` with your Databricks host, HTTP path, and token (mounted into the container at `/home/airflow/.dbt`).

### 3. Start Airflow
```bash
docker compose up -d
```
