from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import psycopg2
import os
import pandas as pd


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'users_etl_pipeline',
    default_args=default_args,
    description='A simple ETL pipeline for users data',
    schedule=timedelta(days=1),
    start_date=datetime(2026, 7, 8),
    catchup=False,
)

def get_db_connection():
    return psycopg2.connect(
        host='etl-postgres',
        port=5432,
        database='etl_data',
        user='etl_user',
        password='etl_password',
    )

def setup_database():
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            email TEXT,
            gender TEXT,
            ip_address TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    conn.commit()
    conn.close()

def extract_data():
    print("Extracting data from users.csv...")
    csv_path = os.path.join(os.path.dirname(__file__), 'users.csv')
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"{csv_path} does not exist.")
    df = pd.read_csv(csv_path)
    return df.to_dict('records')

def transform_data(**context):
    print("Transforming data...")

    data = context['task_instance'].xcom_pull(task_ids='extract')

    return data

def load_data(**context):
    print("Loading data into PostgreSQL database...")
    data = context['task_instance'].xcom_pull(task_ids='transform')
    conn = get_db_connection()
    cursor = conn.cursor()
    for record in data:
        cursor.execute('''
            INSERT INTO users (id, first_name, last_name, email, gender, ip_address)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                email = EXCLUDED.email,
                gender = EXCLUDED.gender,
                ip_address = EXCLUDED.ip_address
        ''', (record['id'], record['first_name'], record['last_name'], record['email'], record['gender'], record['ip_address']))
    conn.commit()
    conn.close()
    print("Data loaded successfully.")

start_task = EmptyOperator(task_id='start', dag=dag)

setup_task = PythonOperator(
    task_id='setup_database',
    python_callable=setup_database,
    dag=dag
)

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
    dag=dag
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load_data,
    dag=dag
)

end_task = EmptyOperator(task_id='end', dag=dag)

start_task >> setup_task >> extract_task >> transform_task >> load_task >> end_task
