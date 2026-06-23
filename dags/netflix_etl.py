from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os

INPUT_FILE = "/usr/local/airflow/include/netflix_titles.csv"
OUTPUT_FILE = "/tmp/netflix_cleaned.csv"

def extract_data():
    df = pd.read_csv(INPUT_FILE)
    print(f"Dataset loaded successfully")
    print(f"Total rows: {len(df)}")
    print(f"Total columns: {len(df.columns)}")


def transform_data():
    df = pd.read_csv(INPUT_FILE)

    df = df.dropna(subset=["country"])

    df["date_added"] = pd.to_datetime(
        df["date_added"],
        errors="coerce"
    )

    df.to_csv(OUTPUT_FILE, index=False)

    print("Data cleaning completed")
    print(f"Cleaned rows: {len(df)}")


def generate_report():
    df = pd.read_csv(OUTPUT_FILE)

    print("\n===== NETFLIX REPORT =====")

    print(f"Total Titles: {len(df)}")

    print("\nContent Types:")
    print(df["type"].value_counts())

    print("\nTop 10 Countries:")
    print(df["country"].value_counts().head(10))


with DAG(
    dag_id="netflix_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["portfolio", "etl"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    report_task = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    extract_task >> transform_task >> report_task