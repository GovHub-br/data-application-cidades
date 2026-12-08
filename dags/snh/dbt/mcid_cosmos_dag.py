"""DAG do dbt do MCid.

Um task group só, no target `prod` (dbt-postgres). O SQL de DuckDB do projeto (dados
históricos, Reforma Casa Brasil) roda no pg_duckdb, dentro do envelope `duckdb_query()`; o
resto é SQL de Postgres, que usa as UDFs `normalize_apf` / `parse_date_br` /
`corrigir_mojibake` criadas pelo `create_udfs()` no on-run-start. Quem lê o lake é o DuckDB
do banco, com o secret do lake configurado no servidor.

Até 11/2026 eram dois grupos: Reforma Casa Brasil e Linha Financiada rodavam num target
próprio (`prod_duckdb`, DuckDB no processo do dbt) e o grupo inteiro esperava o do Postgres.
Qualquer falha da conjuntura deixava os dois domínios e a linhagem do OpenMetadata em
upstream_failed, e os testes que ligavam um seed a um model do outro grupo rodavam antes de a
tabela existir. Num grupo só, o Cosmos liga as tasks pelo grafo do dbt: uma falha para só o
que depende dela.

Os models da Reforma Casa Brasil rodam um por vez, no pool `pg_duckdb`, que o
`dbt_project.yml` passa às tasks pelo `meta.cosmos.operator_kwargs`. O resto segue em
paralelo.

Model cuja fonte não está no lake (ou no banco, nas tabelas manuais) fica `skipped`, e o que
depende dele também (dbt/mcid/macros/fonte_ausente.sql). Para ver o que falta:
`select * from lake._dbt_log where mensagem like '%FONTE AUSENTE%' order by executado_em desc`.
"""

import os
from datetime import datetime

from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import DBT_LOG_PATH_ENVVAR
from cosmos.profiles import PostgresUserPasswordProfileMapping

from helpers.dbt_fonte_ausente import pular_fonte_ausente

dbt_log_path = "/tmp/dbt_logs"  # NOSONAR
os.makedirs(dbt_log_path, exist_ok=True)
os.environ[DBT_LOG_PATH_ENVVAR] = dbt_log_path

REPO_BASE = os.environ["AIRFLOW_REPO_BASE"]
PROJECT_DIR = f"{REPO_BASE}/dbt/mcid"

# Seletor do próprio dbt (dbt/mcid/selectors.yml): o projeto inteiro, com as fontes. O `dbt
# docs generate` da ingestão do OpenMetadata usa o mesmo.
SELETOR = "dominios_postgres"

# partial_parse LIGADO (padrão): desligado, cada `dbt ls` da renderização ficava lento o
# bastante para estourar o dagbag_import_timeout.
project_config = ProjectConfig(PROJECT_DIR)

execution_config = ExecutionConfig(
    dbt_executable_path=f"{REPO_BASE}/.local/bin/dbt",
)

# Credenciais do DW pela connection postgres_default, não pelas DB_DW_* do ambiente.
# target `prod`: o get_custom_schema só aplica os `+schema` nesse nome de target.
profile_config = ProfileConfig(
    profile_name="mcid",
    target_name="prod",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_default",
        profile_args={"schema": "dbt_default"},  # fallback, deve ficar vazio
    ),
)

with DAG(
    dag_id="mcid_cosmos_dag",
    schedule="0 1 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    # cron e lake_transform_dag disparam esta DAG: duas execuções do dbt ao mesmo tempo
    # disputam as mesmas tabelas
    max_active_runs=1,
    default_args={"retries": 2},
    doc_md=__doc__,
) as my_cosmos_dag:
    dominios_postgres = DbtTaskGroup(
        group_id="dominios_postgres",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        operator_args={"callback": pular_fonte_ausente},
        render_config=RenderConfig(
            selector=SELETOR,
            # Profile real também no parse: o dbt descarta o partial parse quando host,
            # usuário ou banco mudam entre a renderização e a task.
            enable_mock_profile=False,
            # Teste com mais de um pai vira task própria, depois de todos eles. Sem isso o
            # Cosmos roda `dbt test --select <model>` e a seleção indireta (eager) puxa o
            # teste para a task de CADA pai: ele roda uma vez por pai, e a primeira pode vir
            # antes de o outro pai ser reconstruído (ou antes de a tabela existir).
            should_detach_multiple_parents_tests=True,
        ),
    )

    # Teardown: roda quando o dbt termina, com ou sem falha, e não conta para o estado da
    # execução. Roda sempre porque a ingestão do OpenMetadata gera os próprios artefatos do
    # dbt (docs generate numa cópia do projeto) e lê o catálogo do banco, então não depende
    # de o dbt ter passado inteiro; antes, uma falha qualquer deixava descrições e linhagem
    # do catálogo paradas. Não conta porque, com all_done, ela era a única folha da DAG e
    # toda execução saía verde: em 12/2026 um teste da Reforma e um model da ABECIP
    # falhavam havia uma semana sem ninguém ver. Sem setup, a regra do teardown
    # (all_done_setup_success) equivale a all_done. NÃO passar on_failure_fail_dagrun=True:
    # ele volta a fazer desta task a única folha.
    publicar_linhagem_openmetadata = TriggerDagRunOperator(
        task_id="publicar_linhagem_openmetadata",
        trigger_dag_id="openmetadata_ingestion_dag",
        wait_for_completion=False,
        reset_dag_run=False,
    ).as_teardown()

    dominios_postgres >> publicar_linhagem_openmetadata
