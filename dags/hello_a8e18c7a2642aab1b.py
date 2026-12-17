from datetime import timedelta
from airflow.sdk import dag, task

DAG_ID = 'hello_a8e18c7a2642aab1b'
REVISION = 'c7cef989107d5591861e6dfb2b0f980b'

@dag(dag_id=DAG_ID, schedule=None, catchup=False, is_paused_upon_creation=False,
     max_active_runs=1, dagrun_timeout=timedelta(minutes=1),
     tags=["aula07", "rev:" + REVISION])
def minha_primeira_dag():
    @task(retries=0, execution_timeout=timedelta(seconds=60))
    def apresentar(nome):
        print(f"Olá! Meu nome é {nome}.")

    apresentar("{{ dag_run.conf['nome'] }}")


minha_primeira_dag()
