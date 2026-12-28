from datetime import datetime, timedelta
from airflow.sdk import dag, task

DBT_PROJECT_DIR = "/opt/airflow/walmart_dbt"
DBT_PROFILES_DIR = "/home/airflow/.dbt"
DBT_CMD = f"cd {DBT_PROJECT_DIR} && dbt"
DBT_FLAGS = f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}"

default_args = {
    "owner": "sagar",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="walmart_medallion_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["walmart", "dbt", "databricks"],
)
def orchestrate():

    @task
    def ingest_cdc():
        """Placeholder for upstream Postgres -> Databricks Bronze CDC ingestion."""
        return "CDC data ingested successfully."

    @task.bash
    def source_fresh():
        return f"{DBT_CMD} source freshness {DBT_FLAGS}"

    @task.bash
    def silver_technical():
        return f"{DBT_CMD} run --select silver_t {DBT_FLAGS}"

    @task.bash
    def silver_technical_test():
        return f"{DBT_CMD} test --select silver_t {DBT_FLAGS}"

    @task.bash
    def silver_business():
        return f"{DBT_CMD} run --select silver_b {DBT_FLAGS}"

    @task.bash
    def silver_business_test():
        return f"{DBT_CMD} test --select silver_b {DBT_FLAGS}"

    @task.bash
    def gold_dimensions():
        return f"{DBT_CMD} snapshot {DBT_FLAGS}"

    @task.bash
    def gold_facts():
        return f"{DBT_CMD} run --select gold/fact {DBT_FLAGS}"

    @task.bash
    def gold_test():
        return f"{DBT_CMD} test --select gold {DBT_FLAGS}"

    (
        ingest_cdc()
        >> source_fresh()
        >> silver_technical()
        >> silver_technical_test()
        >> silver_business()
        >> silver_business_test()
        >> gold_dimensions()
        >> gold_facts()
        >> gold_test()
    )


orchestrate_dag = orchestrate()