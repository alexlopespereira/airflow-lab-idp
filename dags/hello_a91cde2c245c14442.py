from datetime import timedelta
from airflow.sdk import dag, task

DAG_ID = 'hello_a91cde2c245c14442'
REVISION = '619a19b5c915050ea39fcdc6ba0f8f42'

@dag(dag_id=DAG_ID, schedule=None, catchup=False, is_paused_upon_creation=False,
     max_active_runs=1, dagrun_timeout=timedelta(minutes=1),
     tags=["aula07", "rev:" + REVISION])
def minha_primeira_dag():
    @task(retries=0, execution_timeout=timedelta(seconds=60))
    def apresentar(nome):
        print(f"Olá! Meu nome é {nome}.")

    apresentar("{{ dag_run.conf['nome'] }}")


minha_primeira_dag()
