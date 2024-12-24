import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import MetaData, Table, Column, String, Integer, Float, DateTime, UniqueConstraint, inspect

def create_table():
    """Создает таблицу `alt_users_churn` в базе данных, если она не существует."""
    hook = PostgresHook('destination_db')
    db_conn = hook.get_sqlalchemy_engine()
    metadata = MetaData()
    users_table = Table(
        'alt_users_churn',
        metadata,
        Column('id', Integer, primary_key=True, autoincrement=True),
        Column('customer_id', String),
        Column('begin_date', DateTime),
        Column('end_date', DateTime),
        Column('type', String),
        Column('paperless_billing', String),
        Column('payment_method', String),
        Column('monthly_charges', Float),
        Column('total_charges', Float),
        Column('internet_service', String),
        Column('online_security', String),
        Column('online_backup', String),
        Column('device_protection', String),
        Column('tech_support', String),
        Column('streaming_tv', String),
        Column('streaming_movies', String),
        Column('gender', String),
        Column('senior_citizen', Integer),
        Column('partner', String),
        Column('dependents', String),
        Column('multiple_lines', String),
        Column('target', Integer),
        UniqueConstraint('customer_id', name='unique_customer_constraint')
    )
    if not inspect(db_conn).has_table(users_table.name):
        metadata.create_all(db_conn)

def extract(**kwargs):
    """Извлекает данные из источника и передает их в XCom."""
    ti = kwargs['ti']
    hook = PostgresHook('source_db')
    conn = hook.get_conn()
    sql = """
        SELECT
            c.customer_id, c.begin_date, c.end_date, c.type, c.paperless_billing, c.payment_method, c.monthly_charges, c.total_charges,
            i.internet_service, i.online_security, i.online_backup, i.device_protection, i.tech_support, i.streaming_tv, i.streaming_movies,
            p.gender, p.senior_citizen, p.partner, p.dependents,
            ph.multiple_lines
        FROM contracts AS c
        LEFT JOIN internet AS i ON i.customer_id = c.customer_id
        LEFT JOIN personal AS p ON p.customer_id = c.customer_id
        LEFT JOIN phone AS ph ON ph.customer_id = c.customer_id
    """
    data = pd.read_sql(sql, conn)
    conn.close()
    ti.xcom_push(key='extracted_data', value=data.to_dict())

def transform(**kwargs):
    """Трансформирует данные и передает их в XCom."""
    ti = kwargs['ti']
    data = pd.DataFrame(ti.xcom_pull(task_ids='extract', key='extracted_data'))
    data['target'] = (data['end_date'] != 'No').astype(int)
    data['end_date'].replace({'No': None}, inplace=True)
    ti.xcom_push(key='transformed_data', value=data.to_dict())

def load(**kwargs):
    """Загружает данные в таблицу `alt_users_churn`."""
    ti = kwargs['ti']
    data = pd.DataFrame(ti.xcom_pull(task_ids='transform', key='transformed_data'))
    hook = PostgresHook('destination_db')
    hook.insert_rows(
        table="alt_users_churn",
        replace=True,
        target_fields=data.columns.tolist(),
        replace_index=['customer_id'],
        rows=data.values.tolist()
    )