from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

def drop_and_create_actual():
    hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = hook.get_conn()
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS weather_data_actual")
    cur.execute("""
        CREATE TABLE weather_data_actual (
            id TEXT,
            room_id_id TEXT,
            noted_date DATE,
            temp INTEGER,
            out_in TEXT
        )
    """)
    conn.commit()
    cur.close()
    conn.close()

def load_last_3_days():
    df = pd.read_csv("/opt/airflow/data/weather_data.csv")
    df.columns = ['id', 'room_id_id', 'noted_date', 'temp', 'out_in']
    df['noted_date'] = pd.to_datetime(df['noted_date']).dt.date

    max_date = df['noted_date'].max()
    three_days_ago = max_date - timedelta(days=3)
    recent_df = df[df['noted_date'] > three_days_ago]

    hook = PostgresHook(postgres_conn_id="postgres_default")
    hook.insert_rows(
        table='weather_data_actual',
        rows=recent_df.values.tolist(),
        target_fields=['id', 'room_id_id', 'noted_date', 'temp', 'out_in']
    )

with DAG(
    dag_id="load_weather_actual",
    start_date=datetime(2026, 2, 9),
    schedule_interval="@once",
    catchup=False
) as dag:

    create_table = PythonOperator(
        task_id="create_actual_table",
        python_callable=drop_and_create_actual
    )

    load_data = PythonOperator(
        task_id="load_last_3_days_to_actual",
        python_callable=load_last_3_days
    )

    create_table >> load_data