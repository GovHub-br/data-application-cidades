"""Catálogo de recipes do OpenMetadata, caminhos e liga/desliga.

Base: a implementação que já existia em `origin/refactor/openmetadata`
(2026-08-18), escrita para o Airflow 2. Refino: a forma
do `data-application-minc`, que portou esta mesma integração daqui e a evoluiu
— flags de liga/desliga por recipe e resolução de segredo no runtime da task,
em vez de Jinja no replacement.
"""

import os
from dataclasses import dataclass, field
from typing import Mapping

AIRFLOW_REPO_BASE = os.environ.get("AIRFLOW_REPO_BASE", "/opt/airflow")

OPENMETADATA_DIR = f"{AIRFLOW_REPO_BASE}/helpers/openmetadata"
OPENMETADATA_RECIPES_DIR = f"{OPENMETADATA_DIR}/recipes"
OPENMETADATA_GLOSSARY_PATH = f"{OPENMETADATA_DIR}/glossaries/mcid.yaml"
OPENMETADATA_SEMANTIC_RELATIONSHIPS_PATH = f"{OPENMETADATA_DIR}/semantic_relationships/mcid.yaml"
#: O projeto dbt do MCID. A recipe de dbt consome os artefatos que saem dele.
DBT_MCID_DIR = f"{AIRFLOW_REPO_BASE}/dbt/mcid"

#: O `openmetadata-ingestion` está na IMAGEM do Airflow, pelo lock
#: (`infra/docker/airflow/compile-lock.sh`), e não num virtualenv. O venv
#: existia porque instalar o pacote solto por cima da base rebaixava pacotes
#: dela; o lock resolve tudo de uma vez, como no `data-application-minc`. No
#: venv, com o Airflow 3.2.2 que o extra `airflow` instalava, a recipe
#: `airflow_metadata` falhava no homolog ao inicializar o ORM; na imagem, o
#: conector roda no mesmo Airflow da task. Ver o README desta pasta.
#: A versão do pacote acompanha a LINHA do servidor (ver o grupo runtime do `pyproject.toml`).


@dataclass(frozen=True)
class RecipeDefinition:
    task_id: str
    recipe_path: str
    command: str
    replacements: Mapping[str, str]
    #: marcador na recipe -> nome do segredo, resolvido no runtime da task
    segredos: Mapping[str, str] = field(default_factory=dict)
    dbt_project_dir: str = ""
    enabled: bool = True
    #: grupos de credencial que a task exporta antes de rodar (ver CREDENCIAIS_*); só
    #: os que a recipe usa, para que uma Connection de outra recipe não a derrube
    credenciais: tuple[str, ...] = ()


def _flag(nome: str, *, default: bool) -> bool:
    """Liga ou desliga uma recipe por variável de AMBIENTE.

    Não é Variable do Airflow porque a decisão acontece no parse da DAG:
    buscar Variable a cada parse bate no banco de metadados a cada poucos
    segundos. O custo é recriar o container para mudar a flag, aceitável para
    algo que muda quando a infraestrutura muda.
    """
    bruto = os.environ.get(nome)
    if bruto is None:
        return default
    return bruto.strip().lower() in {"1", "true", "yes", "on", "sim"}


#: A ingestão base das tabelas do serviço `Cidades` é do Metadata Agent do próprio
#: OpenMetadata (domingo 00:00). A recipe `postgres_metadata` fica como rede de
#: segurança, DESLIGADA por padrão: só para instalação em que os agentes não rodam
#: (`PIPELINE_SERVICE_CLIENT_ENABLED=false` no playbook, ou
#: `pipelineServiceClientConfig.enabled: false` no k8s). Sem ela, nada criaria as
#: tabelas ali. Nunca ligue junto com o agente: no mesmo serviço e com outro filtro,
#: um marca como apagado o que o outro ingeriu.
INGERIR_POSTGRES = _flag("OM_INGEST_POSTGRES", default=False)
#: O dbt é o núcleo do que esta DAG faz e vem ligado.
INGERIR_DBT = _flag("OM_INGEST_DBT", default=True)
#: O conector do Airflow lê o banco de metadados do Airflow. No Airflow 3 a task não
#: tem mais acesso a ele pela configuração (`sql_alchemy_conn` vem mascarada), então
#: a credencial sai da Connection `airflow_metadata_db`, só de leitura, que precisa ser
#: criada antes de ligar. Desligado por padrão. O Airflow é serviço compartilhado do
#: laboratório: a ingestão traz as DAGs de todos os projetos, não só as nossas.
INGERIR_AIRFLOW = _flag("OM_INGEST_AIRFLOW", default=False)
#: Superset exige credencial própria; desligado até ela existir.
INGERIR_SUPERSET = _flag("OM_INGEST_SUPERSET", default=False)
#: Profiler e classifier leem LINHAS do banco. Ficam desligados por padrão:
#: ligar é decisão de governança, não de configuração — ver a nota sobre
#: `storeSampleData` no README desta pasta.
INGERIR_PROFILER = _flag("OM_INGEST_PROFILER", default=False)
INGERIR_CLASSIFIER = _flag("OM_INGEST_CLASSIFIER", default=False)

#: As relações semânticas vêm ligadas desde que o catálogo
#: `semantic_relationships/mcid.yaml` foi regenerado sobre o medalhão
#: (2026-11-02): as 201 tabelas de prata e ouro com modelo no repo, medidas por
#: contagem exata no PostgreSQL. Ficaram desligadas enquanto o arquivo era o
#: snapshot de 2026-07-23, que nem passava no `load_semantic_catalog`.
#:
#: O catálogo é foto do dado do dia da medição. Tabela nova ou renomeada fica
#: sem relação até a próxima rodada. Tabela do catálogo que ainda não está no
#: OpenMetadata (o agente só a ingere no domingo) é pulada com aviso; coluna do
#: catálogo que sumiu de uma tabela existente derruba a task, e aí basta
#: desligar com `OM_SYNC_RELACOES_SEMANTICAS=false` até regenerar — a
#: reaplicação de governança roda mesmo assim (`all_done`).
SINCRONIZAR_RELACOES_SEMANTICAS = _flag("OM_SYNC_RELACOES_SEMANTICAS", default=True)


#: Grupos de credencial que a task exporta no processo dela. Cada um sai de uma
#: Connection (a DAG faz o mapeamento) e vira as variáveis que as recipes, o
#: `dbt docs generate` e os scripts de `scripts/governance/` herdam. Nada é lido no
#: parse da DAG, e nada vem do `.env`.
CREDENCIAIS_OPENMETADATA = "openmetadata"  # openmetadata_default
CREDENCIAIS_DW = "dw"  # postgres_default
CREDENCIAIS_SUPERSET = "superset"  # superset
CREDENCIAIS_BANCO_AIRFLOW = "banco_airflow"  # airflow_metadata_db

#: Marcador da recipe -> variável de ambiente que o preenche. Separado por origem:
#: cada recipe pede só o que usa, e a task falha se algum deles vier vazio.
REPLACEMENTS_DW = {
    "DB_DW_HOST": "DB_DW_HOST_MCID",
    "DB_DW_PORT": "DB_DW_PORT_MCID",
    "DB_DW_USER": "DB_DW_USER_MCID",
    "DB_DW_PASSWORD": "DB_DW_PASSWORD_MCID",
    "DB_DW_DBNAME": "DB_DW_DBNAME_MCID",
}
REPLACEMENTS_BANCO_AIRFLOW = {
    "AIRFLOW_HOST_PORT": "AIRFLOW_HOST_PORT",
    "AIRFLOW_DB_HOST_PORT": "AIRFLOW_DB_HOST_PORT",
    "AIRFLOW_DB_USERNAME": "AIRFLOW_DB_USERNAME",
    "AIRFLOW_DB_PASSWORD": "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_DB_DATABASE": "AIRFLOW_DB_DATABASE",
}

#: Os segredos seguem a mesma regra: marcador -> variável exportada pela task.
SEGREDOS_BASE = {"OM_HOST": "OPENMETADATA_URL"}
SEGREDOS_INGESTAO = {**SEGREDOS_BASE, "INGESTION_TOKEN": "OPENMETADATA_JWT_TOKEN"}
SEGREDOS_PROFILER = {**SEGREDOS_BASE, "PROFILER_TOKEN": "OPENMETADATA_JWT_TOKEN"}
SEGREDOS_CLASSIFIER = {**SEGREDOS_BASE, "CLASSIFICATION_TOKEN": "OPENMETADATA_JWT_TOKEN"}
SEGREDOS_SUPERSET = {
    **SEGREDOS_INGESTAO,
    "SUPERSET_HOST_PORT": "SUPERSET_HOST_PORT",
    "SUPERSET_USERNAME": "SUPERSET_USERNAME",
    "SUPERSET_PASSWORD": "SUPERSET_PASSWORD",
}


AIRFLOW_METADATA_RECIPE = RecipeDefinition(
    task_id="airflow_metadata",
    enabled=INGERIR_AIRFLOW,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/airflow_metadata.yaml",
    command="ingest",
    replacements=REPLACEMENTS_BANCO_AIRFLOW,
    segredos=SEGREDOS_INGESTAO,
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_BANCO_AIRFLOW),
)

POSTGRES_METADATA_RECIPE = RecipeDefinition(
    task_id="postgres_metadata",
    enabled=INGERIR_POSTGRES,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/postgres_metadata.yaml",
    command="ingest",
    replacements=REPLACEMENTS_DW,
    segredos=SEGREDOS_INGESTAO,
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_DW),
)

DBT_METADATA_RECIPE = RecipeDefinition(
    task_id="dbt_metadata",
    enabled=INGERIR_DBT,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/dbt_metadata.yaml",
    command="ingest",
    replacements={},
    segredos=SEGREDOS_INGESTAO,
    dbt_project_dir=DBT_MCID_DIR,
    # o `dbt docs generate` que gera os artefatos lê o DW pelas DB_DW_*_MCID
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_DW),
)

POSTGRES_PROFILER_RECIPE = RecipeDefinition(
    task_id="postgres_profiler",
    enabled=INGERIR_PROFILER,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/postgres_profiler.yaml",
    command="profile",
    replacements=REPLACEMENTS_DW,
    segredos=SEGREDOS_PROFILER,
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_DW),
)

POSTGRES_CLASSIFIER_RECIPE = RecipeDefinition(
    task_id="postgres_classifier",
    enabled=INGERIR_CLASSIFIER,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/postgres_classifier.yaml",
    command="classify",
    replacements=REPLACEMENTS_DW,
    segredos=SEGREDOS_CLASSIFIER,
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_DW),
)

SUPERSET_METADATA_RECIPE = RecipeDefinition(
    task_id="superset_metadata",
    enabled=INGERIR_SUPERSET,
    recipe_path=f"{OPENMETADATA_RECIPES_DIR}/superset_metadata.yaml",
    command="ingest",
    replacements={},
    segredos=SEGREDOS_SUPERSET,
    credenciais=(CREDENCIAIS_OPENMETADATA, CREDENCIAIS_SUPERSET),
)

_RECIPES_DEFINIDAS = (
    AIRFLOW_METADATA_RECIPE,
    POSTGRES_METADATA_RECIPE,
    DBT_METADATA_RECIPE,
    POSTGRES_PROFILER_RECIPE,
    POSTGRES_CLASSIFIER_RECIPE,
    SUPERSET_METADATA_RECIPE,
)

ALL_RECIPES = tuple(recipe for recipe in _RECIPES_DEFINIDAS if recipe.enabled)

#: A ORDEM É OBRIGATÓRIA. As tabelas são criadas no catálogo pelo Metadata Agent do
#: OpenMetadata ou, onde não há agente, por `postgres_metadata`, que por isso vem
#: primeiro; `dbt_metadata` só ANEXA descrição, tier, domínio e linhagem a tabela
#: que já existe — ele não cria nada. Tabela que ainda não foi ingerida fica sem o
#: dbt até a próxima execução, sem erro. Profiler e classifier só têm o que medir
#: depois do dbt.
#:
#: `airflow_metadata` vai por ÚLTIMO porque nenhuma outra depende dele, e a
#: corrente é sequencial: na frente, uma falha dele marcava `dbt_metadata` como
#: `upstream_failed`, e o catálogo parava de atualizar por causa de um conector
#: secundário.
RECIPE_PIPELINE = (
    "postgres_metadata",
    "dbt_metadata",
    "postgres_profiler",
    "postgres_classifier",
    "superset_metadata",
    "airflow_metadata",
)
