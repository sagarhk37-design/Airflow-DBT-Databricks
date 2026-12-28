# Walmart End-to-End Data Engineering Pipeline (Airflow + dbt + Databricks)

An end-to-end, production-grade **Medallion Architecture** data pipeline that ingests retail transactional data from **PostgreSQL (Neon)** into **Databricks**, transforms it into an analytics-ready **Star Schema** using **dbt**, and orchestrates the entire workflow with **Apache Airflow** running in **Docker**.

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source System (PostgreSQL)"]
        PG[("Neon PostgreSQL<br/>customers · orders · order_item<br/>employees · products · store")]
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