from airflow.sdk import dag, task


@dag(dag_id="exercicio-7.1-MEU-NOME", schedule=None, catchup=False)
def minha_primeira_dag():
    @task
    def apresentar(nome):
        pass  # Substitua por print com a mensagem do enunciado.

    apresentar("{{ dag_run.conf['nome'] }}")


minha_primeira_dag()
