from datetime import datetime

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery


TABELA_DESTINO = "exercicio-7.3-MEU-NOME"


@dag(dag_id="exercicio-7.3-MEU-NOME", schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        pass  # TODO Faça a requisição GET e devolva o JSON.

    @task
    def transformar(dados):
        pass  # TODO Produza sete linhas com dia e quantidade.

    @task
    def publicar(linhas):
        pass  # TODO Carregue as linhas em TABELA_DESTINO e aguarde o resultado.

    # TODO Encadeie as três tarefas.


pipeline()
