from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery

from aula07 import fim_utc

TABELA_DESTINO = "exercicio-7.2-MEU-NOME"


@dag(dag_id="exercicio-7.2-MEU-NOME", schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        pass  # TODO Faça a requisição GET e devolva o JSON.

    @task
    def transformar(dados):
        pass  # TODO Produza sete linhas com dia e preco_usd.

    @task
    def publicar(linhas):
        pass  # TODO Carregue as linhas em TABELA_DESTINO e aguarde o resultado.

    # TODO Encadeie as três tarefas.


pipeline()
