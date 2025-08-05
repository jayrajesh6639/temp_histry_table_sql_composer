
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime, timedelta
import logging


SQL_PATH = "/home/airflow/gcs/data/temp_histry_table.sql"

default_args={
   'owner':'temp_transfrmed',
   'depend_on_past':False,
   'retries':1,
   'retry_delay':timedelta(minutes=5),

}




# Try reading the SQL file
def log_sql_file():
        logging.info(f"using SQL file at {SQL_PATH}")
        try:
            with open(SQL_PATH, "r") as file:
               content=file.read()
               logging.info("SQL content successfully read...")
               return content
        except Exception as e:
            logging.error(f"Failed to read SQL:{e}")
            raise
            
sql_query=log_sql_file()
 
# Define the DAG
with DAG(
    dag_id="load_temp_to_history_8_16",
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
