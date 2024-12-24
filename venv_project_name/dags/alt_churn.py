# dags/alt_churn.py
from airflow import DAG
from airflow.operators.python import PythonOperator
import pendulum
from steps.churn import create_table, extract, transform, load
from steps.messages import send_telegram_success_message, send_telegram_failure_message

# Определяем DAG
with DAG(
    dag_id='alt_churn',
    schedule_interval='@once',
    on_success_callback=send_telegram_success_message,
    on_failure_callback=send_telegram_failure_message,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ETL"]
) as dag:

    create_table_step = PythonOperator(
        task_id='create_table',
        python_callable=create_table
    )

    extract_step = PythonOperator(
        task_id='extract',
        python_callable=extract
    )

    transform_step = PythonOperator(
        task_id='transform',
        python_callable=transform,
        provide_context=True
    )

    load_step = PythonOperator(
        task_id='load',
        python_callable=load,
        provide_context=True
    )

    # Определяем порядок выполнения задач
    create_table_step >> extract_step >> transform_step >> load_step
