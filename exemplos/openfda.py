from datetime import datetime

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery


TABELA_DESTINO = "exercicio-7.3-MEU-NOME"


@dag(dag_id=TABELA_DESTINO, schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        url = "https://api.fda.gov/drug/event.json?search=receivedate:%5B20250106+TO+20250112%5D&count=receivedate"
        # TODO Faça o GET com essa URL e retorne o JSON. A URL já inclui os parâmetros.

    @task
    def transformar(dados):
        pass  

    @task
    def publicar(linhas):
        pass  

    # TODO Encadeie as três tarefas.


pipeline()
