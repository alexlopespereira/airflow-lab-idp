from datetime import timedelta
from pathlib import Path
from airflow.sdk import dag, task

DAG_ID = 'btc_a7950838976cee195'
REVISION = 'a7b93239f2fe28f134ee7974867b3f6f'
# The display name lives only in the private Composer bucket.
_name_file = Path(__file__).with_suffix(".txt")
DISPLAY_NAME = _name_file.read_text(encoding="utf-8").strip() if _name_file.is_file() else DAG_ID
SOURCE = 'coingecko'
REQUEST = ('https://api.coingecko.com/api/v3/coins/bitcoin/market_chart?vs_currency=usd&days=8&precision=6', 5)
TRANSFORM = ([('set', 1, ('end',)), ('set', 2, ('week', ('var', 1))), ('set', 3, ('map',)), ('for', [4, 5], ('sorted', ('read', ('var', 0), ('field', 'prices'))), [('set', 6, ('date', ('stamp', ('var', 4)))), ('if', ('and', [('compare', ['ge'], [('var', 6), ('var', 2)]), ('compare', ['lt'], [('var', 6), ('var', 1)])]), [('put', ('var', 3), ('var', 6), ('var', 5))])]), ('set', 7, ('list',)), ('for', [6], ('sorted', ('var', 3)), [('append', ('var', 7), ('row', ('isoformat', ('var', 6)), ('read', ('var', 3), ('var', 6))))])], ('var', 7))
"""Bounded interpreter for classroom data operations. No Python callbacks."""

import operator
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal


def apply_plan(plan, source, payload, end, expected):
    """Run the student's data operations and check every result before any write."""
    btc = source == "coingecko"
    key = "prices" if btc else "results"
    values = payload[key]
    if not 7 <= len(values) <= 500:
        raise ValueError("Volume de dados inesperado.")
    # Give the interpreter only scalar API fields. It has no access to clients or credentials.
    items = (
        [(stamp, price) for stamp, price in values]
        if btc
        else [{"time": x["time"], "count": x["count"]} for x in values]
    )
    state = {0: {key: items}}
    comparisons = {
        "lt": operator.lt,
        "le": operator.le,
        "gt": operator.gt,
        "ge": operator.ge,
    }
    budget = 60000
    maps = []
    outputs = []

    def expr(operation):
        nonlocal budget
        budget -= 1
        if budget < 0:
            raise ValueError("Transformação muito grande.")
        op, *args = operation
        if op == "var":
            return state[args[0]]
        if op == "field":
            return args[0]
        if op == "map":
            maps.append({})
            return maps[-1]
        if op == "list":
            outputs.append([])
            return outputs[-1]
        if op == "read":
            obj = expr(args[0])
            if isinstance(obj, dict):
                return obj[expr(args[1])]
        if op == "row":
            day, value = map(expr, args)
            if type(day) is str and type(value) in (int, float, str):
                return day, value
        if op == "end":
            return end
        if op == "compare":
            vals = [expr(v) for v in args[1]]
            return all(
                comparisons[k](vals[i], vals[i + 1]) for i, k in enumerate(args[0])
            )
        if op == "and":
            return all(expr(v) is True for v in args[0])
        if op in {
            "items",
            "sorted",
            "week",
            "date",
            "isoformat",
            "str",
            "parse",
            "stamp",
        }:
            value = expr(args[0])
            if (
                op == "items"
                and isinstance(value, dict)
                and any(value is m for m in maps)
            ):
                return list(value.items())
            if op == "sorted" and isinstance(value, (list, dict)):
                return sorted(value)
            if op == "week" and type(value) is date:
                return value - timedelta(days=7)
            if op == "date" and isinstance(value, datetime):
                return value.date()
            if op == "isoformat" and type(value) is date:
                return value.isoformat()
            if op == "str" and type(value) in (int, float, date):
                return str(value)
            if op == "parse" and isinstance(value, str):
                return datetime.strptime(value, "%Y%m%d")
            if op == "stamp" and type(value) in (int, float):
                return datetime.fromtimestamp(value / 1000, timezone.utc)
        raise ValueError("Expressão de transformação inválida.")

    def run(block):
        for op, *args in block:
            if op == "set":
                state[args[0]] = expr(args[1])
            elif op == "put":
                obj, day, value = map(expr, args)
                if (
                    not any(obj is m for m in maps)
                    or type(day) not in (date, str)
                    or type(value) not in (int, float, str)
                ):
                    raise ValueError("Esperado um valor por dia.")
                obj[day] = value
            elif op == "append":
                rows, row = map(expr, args)
                if (
                    not any(rows is out for out in outputs)
                    or len(rows) >= 7
                    or type(row) is not tuple
                    or len(row) != 2
                ):
                    raise ValueError("Use no máximo sete linhas.")
                rows.append(row)
            elif op == "if":
                if expr(args[0]) is True:
                    run(args[1])
            elif op == "for":
                keys, seq, body = args
                data = expr(seq)
                if not isinstance(data, (list, dict)) or len(data) > 500:
                    raise ValueError("Iteração inválida.")
                for item in list(data):
                    if len(keys) == 1:
                        state[keys[0]] = item
                    else:
                        state[keys[0]], state[keys[1]] = item
                    run(body)
            else:
                raise ValueError("Operação inválida.")

    run(plan[0])
    result = expr(plan[1])
    if not any(result is out for out in outputs) or len(result) != 7:
        raise ValueError("Devolva uma lista com sete linhas.")
    rows = []
    for day, value in result:
        if type(day) is not str:
            raise ValueError("Use datas ISO.")
        if btc and type(value) in (int, float, str):
            amount = Decimal(str(value)).quantize(
                Decimal("0.000001"), rounding=ROUND_HALF_UP
            )
            rows.append({"dia": day, "preco_usd": str(amount)})
        elif not btc and type(value) is int:
            rows.append({"dia": day, "quantidade": value})
        else:
            raise ValueError("Tipo da métrica inválido.")
    rows.sort(key=lambda r: r["dia"])
    if rows != expected:
        raise ValueError("Confira a transformação dos sete dias.")
    return rows

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.sdk import task

    from .transform import apply_plan

    REQUEST = ("", 5)
    TRANSFORM = ()
    SOURCE = str()
    DAG_ID = str()

# Only the publisher fills in the DAG header. No student expressions run here.
import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from urllib.parse import urlencode

ENDPOINTS = {
    "coingecko": (
        "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart",
        {"vs_currency": "usd", "days": "8", "precision": "6"},
    ),
    "openfda": (
        "https://api.fda.gov/drug/event.json",
        {"search": "receivedate:[20250106 TO 20250112]", "count": "receivedate"},
    ),
}


def api_url(source):
    if source not in ENDPOINTS:
        raise ValueError("Fonte desconhecida")
    endpoint, params = ENDPOINTS[source]
    return endpoint + "?" + urlencode(params, safe=":")


def collect(source, get, request_url=None):
    url = api_url(source)
    if request_url is not None and request_url != url:
        raise ValueError("Requisição fora do contrato da atividade.")
    import time

    attempts = 3 if source == "coingecko" else 7
    for attempt in range(attempts):
        try:
            response = get(request_url or url)
            if response.status_code == 200:
                return response.json()
            if response.status_code not in {408, 429, 500, 502, 503, 504}:
                raise ValueError(f"HTTP {response.status_code}")
        except (OSError, TimeoutError):
            pass
        if attempt + 1 < attempts:
            time.sleep(12 if source == "coingecko" else 2)
    raise RuntimeError("Limite de tentativas atingido")


def normalize(source, payload, end):
    rows = {}
    if source == "coingecko":
        for stamp, price in payload["prices"]:
            day = datetime.fromtimestamp(stamp / 1000, timezone.utc).date()
            if not end - timedelta(days=7) <= day < end:
                continue
            amount = Decimal(str(price))
            if not amount.is_finite() or amount <= 0:
                raise ValueError("Preço inválido")
            if day not in rows or rows[day][0] < stamp:
                rows[day] = (
                    stamp,
                    str(amount.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
                )
        field = "preco_usd"
    else:
        end = date(2025, 1, 13)
        for item in payload["results"]:
            day = datetime.strptime(item["time"], "%Y%m%d").date()
            if day in rows or type(item["count"]) is not int or item["count"] < 0:
                raise ValueError("Contagem inválida")
            rows[day] = 0, item["count"]
        field = "quantidade"
    if set(rows) != {end - timedelta(days=i) for i in range(1, 8)}:
        raise ValueError("Série incompleta")
    return [{"dia": day.isoformat(), field: rows[day][1]} for day in sorted(rows)]


def destination(client, dag_id, source):
    """Resolve a private preprovisioned table by its opaque DAG label."""
    import re

    prefixes = {"coingecko": "exercicio-7_2_", "openfda": "exercicio-7_3_"}
    dataset = "idp-airflow-lab-2026.aula07"
    matches = [
        item.table_id
        for item in client.list_tables(dataset, timeout=12)
        if (item.labels or {}).get("aula07_dag") == dag_id
    ]
    if len(matches) != 1 or not re.fullmatch(
        prefixes[source] + r"[A-Z0-9_]+", matches[0]
    ):
        raise ValueError("Tabela da atividade ausente ou ambígua. Avise o professor.")
    return dataset + "." + matches[0]


def load_rows(client, rows, dag_id, source, job_id, config):
    """Keep errors containing private table names out of shared task logs."""
    table = destination(client, dag_id, source)
    try:
        job = client.load_table_from_json(rows, table, job_id=job_id, job_config=config)
        job.result(timeout=45)
        count = job.output_rows
    except Exception:  # noqa: BLE001 - redact all BigQuery error messages
        # The teacher can inspect the original error privately using this opaque job ID.
        raise RuntimeError(
            f"Falha no BigQuery. Informe o job {job_id} ao professor."
        ) from None
    if count != 7:
        raise ValueError("Carga incompleta")



@dag(dag_id=DAG_ID, dag_display_name=DISPLAY_NAME,
     schedule=None, catchup=False, is_paused_upon_creation=False,
     max_active_runs=1, dagrun_timeout=timedelta(minutes=5),
     tags=["aula07", "rev:" + REVISION])

def pipeline():
    from airflow.sdk import get_current_context

    options = dict(retries=0, execution_timeout=timedelta(seconds=60), pool="turma")

    @task(**{**options, "pool": "cotacoes" if SOURCE == "coingecko" else "turma"})
    def extrair():
        import requests
        from requests.adapters import HTTPAdapter

        with requests.Session() as session:
            session.trust_env = False
            session.mount("https://", HTTPAdapter(max_retries=0))

            def get(url):
                return session.get(url, allow_redirects=False, timeout=REQUEST[1])

            if SOURCE != "coingecko":
                return collect(SOURCE, get, REQUEST[0])
            from google.api_core.exceptions import NotFound, PreconditionFailed
            from google.cloud import storage

            day = (
                get_current_context()["dag_run"]
                .start_date.astimezone(timezone.utc)
                .date()
            )
            # This pool has a single slot. Reuse the validated UTC window across students.
            import os

            bucket = storage.Client(project="idp-airflow-lab-2026").bucket(
                os.environ["LAB_BUCKET"]
            )
            blob = bucket.blob(f"data/aula07/btc-{day}.json")
            try:
                return json.loads(blob.download_as_bytes(timeout=8))
            except NotFound:
                payload = collect(SOURCE, get, REQUEST[0])
                normalize(SOURCE, payload, day)
                try:
                    blob.upload_from_string(
                        json.dumps(payload), if_generation_match=0, timeout=8
                    )
                except PreconditionFailed:
                    return json.loads(blob.download_as_bytes(timeout=8))
                return payload

    @task(**options)
    def transformar(payload):
        end = (
            get_current_context()["dag_run"].start_date.astimezone(timezone.utc).date()
        )
        expected = normalize(SOURCE, payload, end)
        return apply_plan(TRANSFORM, SOURCE, payload, end, expected)

    @task(**options)
    def publicar(rows):
        from google.cloud import bigquery

        client = bigquery.Client(project="idp-airflow-lab-2026", location="us-central1")
        name, kind = (
            ("preco_usd", "NUMERIC")
            if SOURCE == "coingecko"
            else ("quantidade", "INTEGER")
        )
        config = bigquery.LoadJobConfig(
            schema=[
                bigquery.SchemaField("dia", "DATE", mode="REQUIRED"),
                bigquery.SchemaField(name, kind, mode="REQUIRED"),
            ],
            create_disposition="CREATE_NEVER",
            write_disposition="WRITE_TRUNCATE",
        )
        run_id = get_current_context()["dag_run"].run_id
        job_id = "aula07_" + hashlib.sha256((DAG_ID + run_id).encode()).hexdigest()
        load_rows(client, rows, DAG_ID, SOURCE, job_id, config)
        print("Carga concluída com sete dias")

    publicar(transformar(extrair()))


if "DAG_ID" in globals():
    pipeline()
