from datetime import datetime, timezone

from airflow.sdk import DAG, task


with DAG(
    dag_id="hello_demo",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
) as dag:

    @task(retries=0)
    def hello():
        print("O Airflow executou a primeira DAG do laboratório.")

    hello()
