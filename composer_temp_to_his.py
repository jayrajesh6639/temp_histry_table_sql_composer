from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime,timedelta

default_args={
   'owner':'temp_transfrmed',
   'depend_on_past':False,
   'retries':1,
   'retry_delay':timedelta(minutes=5),

}

SQL_PATH = "/home/airflow/gcs/data/temp_histry_table.sql"

# Try reading the SQL file
try:
    with open(SQL_PATH, "r") as file:
        sql_query = file.read()
except FileNotFoundError:
    raise FileNotFoundError(f"SQL file not found at path: {SQL_PATH}")

# Define the DAG
with DAG(
    dag_id="load_temp_to_history_07_59",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2025, 8, 3),
    catchup=False,
    tags=["sales_temp_tb", "sales_hstry_tblnw"],
) as dag:

    load_sales_data = BigQueryInsertJobOperator(
        task_id="run_sales_temp_tb",
        configuration={
            "query": {
                "query": sql_query,
                "useLegacySql": False,
            }
        },
        location="US",
    )