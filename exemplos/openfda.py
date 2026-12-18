from datetime import datetime

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery


TABELA_DESTINO = "exercicio-7.3-MEU-NOME"


@dag(dag_id="exercicio-7.3-MEU-NOME", schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        pass  

    @task
    def transformar(dados):
        pass  

    @task
    def publicar(linhas):
        pass  

    # TODO Encadeie as três tarefas.


pipeline()
