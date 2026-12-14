# Bootstrap do Airflow local

O serviço `airflow-init` do [compose](../../docker-compose.yml) roda a cada
`make up` e termina antes de o `airflow` subir. Ele migra o banco de metadados e
importa o que está nesta pasta:

| Arquivo | Versionado | Conteúdo |
| --- | --- | --- |
| `pools.json` | sim | pools que as DAGs exigem (`lake_conversao`, `pg_duckdb`) |
| `variables.json` | **não** | Variables com os valores reais |
| `connections.json` | **não** | Connections com as credenciais reais |
| `variables.example.json` | sim | modelo do `variables.json`: tudo o que o código lê |
| `connections.example.json` | sim | modelo do `connections.json` |

Os arquivos reais têm credenciais e estão no `.gitignore`. Para criar os seus,
copie o modelo e preencha:

```bash
cp infra/airflow/bootstrap/variables.example.json infra/airflow/bootstrap/variables.json
cp infra/airflow/bootstrap/connections.example.json infra/airflow/bootstrap/connections.json
```

Sem um deles, o `airflow-init` avisa e segue: o Airflow sobe, só sem aqueles itens.

## Como a importação funciona

- Os arquivos usam o formato de import do próprio Airflow (`airflow variables
  import`, `airflow connections import`, `airflow pools import`).
- O arquivo é a fonte da verdade: o valor dele **sobrescreve** o que foi editado
  na UI, a cada `make up`. Para mudar um valor de vez, mude no arquivo.
- Tirar um item do arquivo não o apaga do Airflow. Para apagar, use a UI ou
  `airflow variables delete <chave>`.
- `make airflow-bootstrap` reaplica tudo sem reiniciar o Airflow.
- Os imports de Variables e Connections saem com código 0 mesmo quando um item
  falha. O `airflow-init` procura a mensagem de falha na saída e para, para o
  Airflow não subir faltando item sem ninguém perceber.

## Por que o example precisa estar completo

As DAGs leem `BACEN_SERIES`, `IBGE_CONFIGURACOES` e `lake_bucket` dentro das
tasks, e falham quando a Variable falta ou vem vazia. Por isso o
`variables.example.json` lista tudo o que o código lê, e o
`tests/test_airflow_bootstrap.py` falha quando uma DAG passa a ler uma Variable,
Connection ou pool que não está declarado aqui.

## Problemas comuns

- **"o uid N não consegue ler"**: o container roda com `AIRFLOW_UID` do `.env`.
  Ele precisa ser o seu uid do host (`id -u`) para ler um arquivo com permissão
  `600`. Confira também se `AIRFLOW_UID` não está exportado no shell, que tem
  prioridade sobre o `.env`.
- **A senha tem `"` ou `\`**: escape no JSON (`\"`, `\\`).

## Produção

Vale só para o compose local. Nas VMs e no Kubernetes, `postgres_default` vem da
variável de ambiente `AIRFLOW_CONN_POSTGRES_DEFAULT`, e Variables e pools são
importados à mão (ver `infra/playbooks/airflow/README.md` e `infra/k8s/README.md`).

### `airflow_metadata_db` (opcional)

Só a recipe `airflow_metadata` da `openmetadata_ingestion_dag` a lê, e só com
`OM_INGEST_AIRFLOW=true`. É o banco de metadados do próprio Airflow, que o conector
do OpenMetadata lê para catalogar as DAGs. Crie com um usuário **só de leitura**
(o banco vai no campo `schema`), nunca com o usuário do Airflow: no Airflow 3 a task
não alcança mais o `sql_alchemy_conn`, e a recipe falhava tentando lê-lo.

Libere **só as tabelas que o conector lê**, nunca `ON ALL TABLES`: o Airflow é
compartilhado, e o banco dele guarda `connection` (senhas de todos os projetos),
`variable` e `xcom`. O conector do `openmetadata-ingestion` 2.0.7 consulta estas
cinco (`metadata/ingestion/source/pipeline/airflow/metadata.py` e `connection.py`):

```sql
CREATE ROLE om_leitura LOGIN PASSWORD '<senha>';
GRANT CONNECT ON DATABASE airflow TO om_leitura;
GRANT USAGE ON SCHEMA public TO om_leitura;
GRANT SELECT ON
    public.serialized_dag,  -- estrutura das DAGs e das tasks
    public.dag,             -- pausada ou não, arquivo de origem
    public.dag_tag,         -- tags
    public.dag_run,         -- status das últimas execuções
    public.task_instance    -- status de cada task nessas execuções
TO om_leitura;
```

Ao subir o `openmetadata-ingestion`, confira se o conector passou a ler outra tabela:
faltando permissão, a recipe falha com `permission denied for table <nome>`, e basta
acrescentá-la aqui.
