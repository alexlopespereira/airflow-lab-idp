# Apache Airflow · Transformação Digital

Consulte [as DAGs publicadas](dags/) e os [modelos de entrega](exemplos/). Os arquivos desta aula são públicos. A publicação é feita pelo autograder depois da validação. O identificador da DAG aparece no recibo da submissão.

| Atividade | Arquivo para editar | Como conferir |
|---|---|---|
| 7.1 · Minha primeira DAG | [minha_primeira_dag.py](exemplos/minha_primeira_dag.py) | Em **apresentar → Logs**, encontre a mensagem com seu apelido. |
| 7.2 · Bitcoin | [bitcoin.py](exemplos/bitcoin.py) | Sete dias completos de preços BTC/USD no BigQuery. |
| 7.3 · openFDA | [openfda.py](exemplos/openfda.py) | Sete contagens diárias de notificações no BigQuery. |

## Durante a prática

1. Salve o modelo da atividade no computador. Leia o enunciado da turma e complete o arquivo. Você pode usar IA. Mantenha as funções e a estrutura do modelo. Os operadores de dados são fornecidos pelo laboratório.
2. Execute `autograde login` e, na pasta do arquivo, `autograde validar 7.1`. Troque o número nas atividades seguintes. Aguarde a liberação do ambiente pelo professor.
3. Confira a prévia e confirme o envio. Na primeira atividade, escolha um primeiro nome ou apelido de até 30 letras. A turma verá a mensagem no log. Não escreva o nome no arquivo.
4. Consulte `autograde status 7.1`. Siga o link do commit e o da execução. Entre no Airflow com a conta Google da turma. O disparo é automático.
5. Se a tarefa falhar, leia o log, corrija o arquivo e faça nova entrega. Uma execução pode levar alguns minutos para aparecer.

Há 20 execuções por pessoa em cada exercício. Nas atividades 7.2 e 7.3, cada execução admite até sete chamadas à fonte de dados. Só envie o código da atividade. Mantenha senhas, chaves, dados pessoais e credenciais fora dos arquivos.

## Tarefas de dados

Em 7.2 e 7.3, use uma coleta, a agregação diária da fonte, a validação e uma publicação. Pode usar variáveis ou combinar chamadas. O autograder reconstrói a DAG com operadores controlados e fornece um SHA-256 para conferir o arquivo publicado. O disparo e a cota ficam no serviço. Mantenha `schedule=None` e `catchup=False`.

- **7.2** usa `ultimo_preco_diario` para escolher o último preço BTC/USD de cada dia completo em UTC. A [referência de coleta em lote](https://github.com/alexlopespereira/astro-dags-template/blob/main/dags/bitcoin_etl_coingecko.py) mostra o cálculo. A aula usa BigQuery e dispensa chave do CoinGecko.
- **7.3** usa `contar_por_dia` para agrupar notificações por data de recebimento de 06 a 12/01/2025.

Para enviar, basta o arquivo do exercício. Com Airflow 3 local, deixe [aula07.py](exemplos/aula07.py) ao lado do arquivo para simular a sequência de tarefas sem gravar no BigQuery. Não inclua o módulo na entrega.

O exemplo [hello_demo.py](dags/hello_demo.py) mostra o que chega ao Airflow. A pasta de exemplos contém modelos para preencher, sem dados da turma.
