from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
# The only necessary import for database interaction
from airflow.providers.postgres.operators.postgres import PostgresOperator 

# Define the connection ID for your database.
POSTGRES_CONN_ID = "postgres_default"
TABLE_FULL_NAME = "public.log_data" 
# NOTE: To use gen_random_uuid(), the pgcrypto extension may need to be enabled
# in your PostgreSQL database (CREATE EXTENSION IF NOT EXISTS pgcrypto;).

with DAG(
    dag_id="db_simple_logger",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    #Sets the schedule to run every minute using a Cron expression
    schedule="* * * * *", 
    catchup=False,
    tags=["database", "simple"],
    doc_md="""
### Simplified Database Logger DAG (Minutely Schedule)

This DAG uses only declarative SQL and PostgreSQL's built-in functions 
to insert data. It is now configured to run **every minute**.

**Cron Expression Breakdown:**
The schedule `* * * * *` means:
1.  **Minute:** `*` (Every minute)
2.  **Hour:** `*` (Every hour)
3.  **Day of Month:** `*` (Every day of the month)
4.  **Month:** `*` (Every month)
5.  **Day of Week:** `*` (Every day of the week)

**Prerequisites:**
You must configure a Postgres connection named `postgres_default` 
in the Airflow UI (Admin -> Connections).
""",
) as dag:
    
    # Task 1: Ensure the table exists.
    create_table = PostgresOperator(
        task_id="create_log_data_table",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TABLE_FULL_NAME} (
                id UUID PRIMARY KEY,
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL
            );
        """,
    )

    # Task 2: Insert data using pure SQL functions.
    insert_data = PostgresOperator(
        task_id="insert_uuid_and_timestamp",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=f"""
            INSERT INTO {TABLE_FULL_NAME} (id, timestamp)
            VALUES (gen_random_uuid(), NOW());
        """,
    )

    # Define the workflow: Task 1 must complete before Task 2 starts
    create_table >> insert_data