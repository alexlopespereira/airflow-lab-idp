# Apache Airflow · Transformação Digital

Consulte [as DAGs publicadas](dags/) e os [modelos de entrega](exemplos/). Os arquivos desta aula são públicos. A publicação é feita pelo autograder depois da validação. O identificador da DAG aparece no recibo da submissão.

| Atividade e prompt para IA | Arquivo para editar | Como conferir |
|---|---|---|
| [7.1 · Minha primeira DAG](https://github.com/alexlopespereira/idp_governodigital/blob/dc3e0cc68a28c7e4c56cfa7ee4034390d6568ef8/exercicios/tutorial_7.1.md) | [minha_primeira_dag.py](exemplos/minha_primeira_dag.py) | Em **apresentar → Logs**, encontre a mensagem com seu apelido. |
| [7.2 · Bitcoin](https://github.com/alexlopespereira/idp_governodigital/blob/dc3e0cc68a28c7e4c56cfa7ee4034390d6568ef8/exercicios/tutorial_7.2.md) | [bitcoin.py](exemplos/bitcoin.py) | Sete dias completos de preços BTC/USD no BigQuery. |
| [7.3 · openFDA](https://github.com/alexlopespereira/idp_governodigital/blob/dc3e0cc68a28c7e4c56cfa7ee4034390d6568ef8/exercicios/tutorial_7.3.md) | [openfda.py](exemplos/openfda.py) | Sete contagens diárias de notificações no BigQuery. |

## Como encontrar sua entrega

As versões dos tutoriais acima ainda mencionam o identificador técnico no nome do arquivo. Para localizar sua entrega no GitHub, use o padrão desta tabela.

Procure seu nome em maiúsculas, sem acentos e com `_` entre as palavras na [pasta de DAGs](dags/). O comprovante aponta para a versão exata da entrega. Os reenvios atualizam o mesmo arquivo. Comprovantes anteriores à mudança ainda apontam para os nomes técnicos da época.

| Exercício | Arquivo local | Exemplo no GitHub |
|---|---|---|
| 7.1 | `minha_primeira_dag.py` | `exercicio-7.1_ANA_SA.py` |
| 7.2 | `bitcoin.py` | `exercicio-7.2_ANA_SA.py` |
| 7.3 | `openfda.py` | `exercicio-7.3_ANA_SA.py` |

## Durante a prática

1. Baixe o modelo. Na versão final, substitua `MEU-NOME` em `dag_id` pelo nome completo da matrícula em maiúsculas, sem acentos e separado por hifens. Em 7.2 e 7.3, preencha também `TABELA_DESTINO` com o mesmo nome da DAG. Para Ana Sá em 7.2, ambos ficam `exercicio-7.2-ANA-SA`. Se usar IA, faça essa troca localmente no final.
2. Preserve os imports e os parâmetros de execução. O autograder remove todos os imports da entrega e reconstrói o arquivo com operações permitidas. Seu nome completo de matrícula ficará público no nome do arquivo no GitHub. O autograder renomeia o arquivo automaticamente. Para Ana Sá, `bitcoin.py` vira `dags/exercicio-7.2_ANA_SA.py`. O identificador técnico continua nos links de execução do Airflow. Nunca publique sua versão preenchida diretamente.
3. Rode `autograde login` e, na pasta do arquivo, `autograde validar 7.1`. Troque o número para cada atividade. Confira a prévia e confirme o envio. Em 7.1, escolha no terminal o apelido que aparecerá no log da turma.
4. Consulte `autograde status 7.1` ou o número da sua atividade. Em 7.2 e 7.3, após o sucesso, abra os links **BigQuery** e **Data Studio** do comprovante com o Gmail cadastrado. Mantenha o relatório e os links privados.

## Tarefas de dados

Implemente `extrair()`, `transformar(dados)` e `publicar(linhas)`. Escreva o GET com `requests`, transforme o JSON em sete linhas e faça a carga com `google.cloud.bigquery` usando o cliente especificado no tutorial. O Composer fornece a identidade da conta de serviço. Mantenha chaves, tokens e credenciais fora do arquivo.

- Em **7.2**, use a CoinGecko para obter o último preço BTC/USD de cada um dos sete dias completos anteriores ao início da execução em UTC. O módulo [aula07.py](exemplos/aula07.py) fornece `fim_utc()` para a janela. Envie somente `bitcoin.py`.
- Em **7.3**, conte as notificações da openFDA por data de recebimento de 6 a 12 de janeiro de 2025. Envie somente `openfda.py`.

Use `schedule=None` e `catchup=False`. O serviço publica e dispara a DAG. Cada aluno dispõe de 20 execuções por atividade. Cada execução de dados admite até sete chamadas à API, incluindo tentativas controladas pelo laboratório.
