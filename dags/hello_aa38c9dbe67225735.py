from datetime import timedelta
from pathlib import Path
from airflow.sdk import dag, task

DAG_ID = 'hello_aa38c9dbe67225735'
REVISION = '1e16154df44115de63d4d6305f87f75a'
# The display name lives only in the private Composer bucket.
_name_file = Path(__file__).with_suffix(".txt")
DISPLAY_NAME = _name_file.read_text(encoding="utf-8").strip() if _name_file.is_file() else DAG_ID

@dag(dag_id=DAG_ID, dag_display_name=DISPLAY_NAME,
     schedule=None, catchup=False, is_paused_upon_creation=False,
     max_active_runs=1, dagrun_timeout=timedelta(minutes=1),
     tags=["aula07", "rev:" + REVISION])
def minha_primeira_dag():
    @task(retries=0, execution_timeout=timedelta(seconds=60))
    def apresentar(nome):
        print(f"Olá! Meu nome é {nome}.")

    apresentar("{{ dag_run.conf['nome'] }}")


minha_primeira_dag()
