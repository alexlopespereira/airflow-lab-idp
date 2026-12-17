from airflow.sdk import dag
from aula07 import extrair, validar, publicar


@dag(schedule=None, catchup=False)
def pipeline():
    dados = extrair("coingecko", dias=0)
    linhas = validar(dados)
    pass  # Corrija o período e publique as linhas.


pipeline()
