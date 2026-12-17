from airflow.sdk import dag
from aula07 import extrair, contar_por_dia, validar, publicar


@dag(schedule=None, catchup=False)
def pipeline():
    dados = extrair("openfda", dias=0)
    # Complete a agregação diária com contar_por_dia e corrija o período.
    serie = dados
    linhas = validar(serie)
    pass  # Publique as linhas.


pipeline()
