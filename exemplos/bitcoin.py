from airflow.sdk import dag
from aula07 import extrair, ultimo_preco_diario, validar, publicar


@dag(schedule=None, catchup=False)
def pipeline():
    dados = extrair("coingecko", dias=0)
    # Complete a agregação diária com ultimo_preco_diario e corrija o período.
    serie = dados
    linhas = validar(serie)
    pass  # Publique as linhas.


pipeline()
