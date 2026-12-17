"""Offline TaskFlow preview. The classroom service supplies the live operators."""

from airflow.sdk import task


@task
def extrair(fonte, dias):
    if fonte not in {"coingecko", "openfda"} or dias != 7:
        raise ValueError("Escolha a fonte da atividade e sete dias.")
    return {"fonte": fonte, "dias": dias}


@task
def ultimo_preco_diario(dados):
    if dados["fonte"] != "coingecko":
        raise ValueError("Use a série BTC/USD.")
    return {**dados, "metrica": "preco_usd"}


@task
def contar_por_dia(dados):
    if dados["fonte"] != "openfda":
        raise ValueError("Use as notificações da openFDA.")
    return {**dados, "metrica": "quantidade"}


@task
def validar(serie):
    if "metrica" not in serie or serie["dias"] != 7:
        raise ValueError("Confira a agregação diária.")
    return serie


@task
def publicar(linhas):
    print(f"Simulação local de {linhas['dias']} dias de {linhas['metrica']}. Nenhuma tabela alterada.")
