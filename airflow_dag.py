# airflow_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pathlib import Path

BASE_PATH = Path(__file__).parent
SOURCE_FILE = BASE_PATH / "large_data.csv"
STAGING = BASE_PATH / "staging.csv"
CLEANED = BASE_PATH / "cleaned.csv"

def extract():
    first = True
    for chunk in pd.read_csv(SOURCE_FILE, chunksize=50_000):
        chunk.to_csv(STAGING, mode='w' if first else 'a', header=first, index=False)
        first = False

def transform():
    first = True
    for chunk in pd.read_csv(STAGING, chunksize=50_000):
        chunk['amount'] = chunk['amount'].fillna(0)
        chunk['signup_date'] = pd.to_datetime(chunk['signup_date'])
        chunk.to_csv(CLEANED, mode='w' if first else 'a', header=first, index=False)
        first = False

def load():
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        dbname="performance_tuning",
        user="postgres",
        password="root"
    )
    try:
        for chunk in pd.read_csv(CLEANED, chunksize=50_000):
            cols = chunk.columns.tolist()
            rows = [tuple(row) for row in chunk.itertuples(index=False, name=None)]
            update_clause = ', '.join(
                f"{col} = EXCLUDED.{col}" for col in cols if col != 'user_id'
            )
            sql = f"""
                INSERT INTO users ({', '.join(cols)}) VALUES %s
                ON CONFLICT (user_id)
                DO UPDATE SET {update_clause}
            """
            with conn.cursor() as cur:
                execute_values(cur, sql, rows)
            conn.commit()
    finally:
        conn.close()

with DAG(
    dag_id="practice_etl_hardware_friendly",
    start_date=datetime(2026, 2, 24),
    schedule="@daily",
    catchup=False
) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)
    t1 >> t2 >> t3