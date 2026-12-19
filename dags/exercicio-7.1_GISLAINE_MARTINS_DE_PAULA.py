from datetime import timedelta
from pathlib import Path
from airflow.sdk import dag, task

DAG_ID = 'hello_abaa6ba83198f6507'
REVISION = 'b9ec13023520c76b20e1a12eb335420f'
# The display name lives only in the private Composer bucket.
_name_file = Path(__file__).with_suffix(".txt")
DISPLAY_NAME = _name_file.read_text(encoding="utf-8").strip() if _name_file.is_file() else DAG_ID

@dag(dag_id=DAG_ID, dag_display_name=DISPLAY_NAME,
     schedule=None, catchup=False, is_paused_upon_creation=False,
     max_active_runs=1, dagrun_timeout=timedelta(minutes=5),
     tags=["aula07", "rev:" + REVISION])
def minha_primeira_dag():
    @task(retries=0, execution_timeout=timedelta(seconds=60))
    def apresentar():
        print("Olá! Meu nome é Aluno.")

    apresentar()


minha_primeira_dag()
