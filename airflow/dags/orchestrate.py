from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag
def orchestrate():
    @task
    def ingest_cdc():
        return "CDC data ingested successfully."
    @task.bash
    def source_fresh():
        return (
        "cd /opt/airflow/walmart_dbt && "
        "rm -rf target && "
        "dbt source freshness --project-dir /opt/airflow/walmart_dbt --profiles-dir /home/airflow/.dbt"
    )
        
    silver_technical = BashOperator(
        task_id="silver_technical",
        bash_command=(
            "cd /opt/airflow/walmart_dbt && "
            "dbt run --select silver_t"
        ))
    silver_technical_test = BashOperator(
            task_id="silver_technical_test",
            bash_command=(
                "cd /opt/airflow/walmart_dbt && "
                "dbt test --select silver_t"
            ))
    silver_business = BashOperator(
            task_id="silver_business",
            bash_command=(
                "cd /opt/airflow/walmart_dbt && "
                "dbt run --select silver_b"
            ))
    silver_business_test = BashOperator(
            task_id="silver_business_test",
            bash_command=(
                "cd /opt/airflow/walmart_dbt && "
                "dbt test --select silver_b"
            ))
        
    gold_ephemeral = BashOperator(
        task_id="gold_ephemeral",
        bash_command=(
            "cd /opt/airflow/walmart_dbt && "
            "dbt run --select gold/ephemeral"
        ))
    gold_dimensions = BashOperator(
        task_id="gold_dimensions",
        bash_command=(
            "cd /opt/airflow/walmart_dbt && "
            "dbt snapshot"
        ))
    gold_facts = BashOperator(
        task_id="gold_facts",
        bash_command=(
            "cd /opt/airflow/walmart_dbt && "
            "dbt run --select gold/facts"
        ))

    ingest_cdc() >> source_fresh() >> silver_technical>> silver_technical_test >> silver_business >> silver_business_test >> gold_ephemeral >> gold_dimensions >> gold_facts

orchestrate_dag = orchestrate()