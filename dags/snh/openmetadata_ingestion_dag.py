"""Ingestão de metadados do MCID no OpenMetadata: dbt, glossário, relações e governança.

A ingestão BASE do Postgres (criar e atualizar as tabelas do serviço `Cidades`) é
do Metadata Agent do próprio OpenMetadata, configurado no serviço (domingo 00:00),
junto com os agentes de Usage e Lineage. A recipe `postgres_metadata` só entra onde
não há agente (`OM_INGEST_POSTGRES`, desligada por padrão). Esta DAG roda o que os
agentes não cobrem, nesta ordem:

1. sincroniza o glossário do MCID (os FQNs que os `schema.yml` do dbt referenciam);
2. roda a recipe do dbt, que anexa descrição, tier, domínio e linhagem às tabelas
   que o agente já ingeriu (e, se ligadas, as de Airflow, Superset, profiler e
   classifier);
3. sincroniza as relações semânticas do MCID;
4. reaplica a governança de `scripts/governance/`: produto de dados, permissão de
   uso, certificação, o lake e a linhagem de coluna. Por último, porque o conector
   dbt apaga a certificação.

O código de apoio vive em `helpers/openmetadata/`.
"""

from datetime import datetime, timedelta
from typing import Any

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from openmetadata.config import (
    ALL_RECIPES,
    CREDENCIAIS_BANCO_AIRFLOW,
    CREDENCIAIS_DW,
    CREDENCIAIS_OPENMETADATA,
    CREDENCIAIS_SUPERSET,
    OPENMETADATA_GLOSSARY_PATH,
    OPENMETADATA_SEMANTIC_RELATIONSHIPS_PATH,
    RECIPE_PIPELINE,
    SINCRONIZAR_RELACOES_SEMANTICAS,
)

# Cada função lê UMA Connection, dentro da task (nunca no parse), e devolve as variáveis
# que exporta. Tudo sai de Connection, nada do `.env` nem da configuração do Airflow: no
# Airflow 3 a task não alcança o banco de metadados, e `database.sql_alchemy_conn` lida
# dentro dela não é a URL real — era o que derrubava a DAG inteira.


def _credenciais_openmetadata() -> dict[str, str | None]:
    """`openmetadata_default` (tipo `openmetadata`, pelo OpenMetadataHook do provider que
    vem no openmetadata-ingestion): host, porta, esquema e o token JWT no password; o
    serviço e o banco do catálogo no extra (`database_service`, `database_name`).
    """
    from airflow_provider_openmetadata.hooks.openmetadata import OpenMetadataHook

    from openmetadata.rendering import url_da_connection

    hook = OpenMetadataHook(openmetadata_conn_id="openmetadata_default")
    om = hook.get_connection(hook.openmetadata_conn_id)
    return {
        # Montada dos campos da Connection, não do `hostPort` do hook, que sempre põe
        # porta (:443, ou :8585 se vazia) e quebrava em HMG (ver url_da_connection).
        # Sem o /api: as recipes e os scripts acrescentam (ver openmetadata/rendering.py).
        "OPENMETADATA_URL": url_da_connection(om.schema, om.host, om.port),
        "OPENMETADATA_JWT_TOKEN": om.password,
        "OPENMETADATA_DATABASE_SERVICE": om.extra_dejson.get("database_service"),
        "OPENMETADATA_DATABASE_NAME": om.extra_dejson.get("database_name"),
    }


def _credenciais_dw() -> dict[str, str | None]:
    """`postgres_default`: o DW que o `dbt docs generate`, o profiler e o classifier leem."""
    from airflow.sdk import BaseHook

    dw = BaseHook.get_connection(conn_id="postgres_default")
    return {
        "DB_DW_HOST_MCID": dw.host,
        "DB_DW_PORT_MCID": str(dw.port or 5432),
        "DB_DW_USER_MCID": dw.login,
        "DB_DW_PASSWORD_MCID": dw.password,
        "DB_DW_DBNAME_MCID": dw.schema,
    }


def _credenciais_superset() -> dict[str, str | None]:
    """`superset`: só a recipe `superset_metadata` (OM_INGEST_SUPERSET=true) pede."""
    from airflow.sdk import BaseHook

    superset = BaseHook.get_connection(conn_id="superset")
    return {
        "SUPERSET_HOST_PORT": superset.host + (f":{superset.port}" if superset.port else ""),
        "SUPERSET_USERNAME": superset.login,
        "SUPERSET_PASSWORD": superset.password,
    }


def _credenciais_banco_airflow() -> dict[str, str | None]:
    """`airflow_metadata_db`: o banco de metadados do Airflow, que o conector do Airflow
    lê para catalogar as DAGs. Só a recipe `airflow_metadata` (OM_INGEST_AIRFLOW=true)
    pede. Usuário só de leitura; host, porta, login, senha e o banco no `schema`.
    """
    import os

    from airflow.sdk import BaseHook

    banco = BaseHook.get_connection(conn_id="airflow_metadata_db")
    return {
        # endereço de rede, não segredo: o playbook da VM define (localhost:<porta>)
        "AIRFLOW_HOST_PORT": os.environ.get("AIRFLOW_HOST_PORT", "http://airflow:8080"),
        "AIRFLOW_DB_HOST_PORT": f"{banco.host}:{banco.port or 5432}" if banco.host else None,
        "AIRFLOW_DB_USERNAME": banco.login,
        "AIRFLOW_DB_PASSWORD": banco.password,
        "AIRFLOW_DB_DATABASE": banco.schema,
    }


#: grupo (ver `credenciais` em RecipeDefinition) -> (Connection, função que a lê)
_CREDENCIAIS = {
    CREDENCIAIS_OPENMETADATA: ("openmetadata_default", _credenciais_openmetadata),
    CREDENCIAIS_DW: ("postgres_default", _credenciais_dw),
    CREDENCIAIS_SUPERSET: ("superset", _credenciais_superset),
    CREDENCIAIS_BANCO_AIRFLOW: ("airflow_metadata_db", _credenciais_banco_airflow),
}


def _exportar_credenciais(*grupos: str) -> None:
    """Exporta no processo da task só as variáveis dos grupos pedidos.

    Recipes, `dbt docs generate` e os scripts de governança herdam o ambiente da task.
    Cada task pede só o que usa: assim uma Connection que só uma recipe opcional lê não
    derruba o glossário nem a governança.
    """
    import os

    from airflow.sdk.exceptions import AirflowNotFoundException

    valores: dict[str, str | None] = {}
    for grupo in grupos:
        conn_id, ler = _CREDENCIAIS[grupo]
        try:
            valores |= ler()
        except AirflowNotFoundException as erro:
            # Sem isto, a task parava em "The conn_id ... isn't defined", sem dizer de
            # onde vem a exigência nem como resolver. Caso típico: `.env` antigo com
            # OM_INGEST_AIRFLOW=true e a Connection `airflow_metadata_db` nunca criada.
            raise AirflowFailException(
                f"A Connection '{conn_id}' não existe. Crie-a (modelo em"
                " infra/airflow/bootstrap/connections.example.json) ou desligue no `.env`"
                " a flag OM_INGEST_* da recipe que a pede."
                + (
                    " A airflow_metadata_db é um usuário só de leitura no banco de"
                    " metadados do Airflow: ver infra/airflow/bootstrap/README.md."
                    if grupo == CREDENCIAIS_BANCO_AIRFLOW
                    else ""
                )
            ) from erro
    os.environ.update({chave: str(valor) for chave, valor in valores.items() if valor})


def _connections(grupos: list[str]) -> str:
    """Nomes das Connections dos grupos, para a mensagem de erro."""
    return ", ".join(_CREDENCIAIS[grupo][0] for grupo in grupos)


def _encadear(glossario: Any, tarefas: dict, relacoes: Any | None, governanca: Any) -> None:
    """Liga as tasks na ordem em que uma depende da outra.

    Glossário antes das recipes, porque os FQNs que os `schema.yml` do dbt
    referenciam precisam existir para a ingestão resolvê-los. As relações
    semânticas logo depois do dbt, antes das recipes opcionais, para que uma
    falha delas (Airflow, Superset) não as deixe em `upstream_failed`. E a governança
    SEMPRE por último: o conector dbt apaga a certificação das tabelas, e esta
    é a task que a devolve.

    `relacoes` vem `None` quando `OM_SYNC_RELACOES_SEMANTICAS` está desligada,
    e aí a corrente segue direto para a governança. A task de relações fica no
    meio do caminho, então mantê-la ligada com o catálogo defasado significava
    perder a reaplicação de governança junto — ver a nota da flag no
    `config.py`.
    """
    anterior = glossario
    for task_id in RECIPE_PIPELINE:
        # RECIPE_PIPELINE é a ordem completa; ALL_RECIPES já veio filtrado
        # pelas flags, então o que estiver desligado simplesmente não entra.
        if task_id not in tarefas:
            continue
        anterior >> tarefas[task_id]
        anterior = tarefas[task_id]
        if task_id == "dbt_metadata" and relacoes is not None:
            anterior >> relacoes
            anterior = relacoes
    anterior >> governanca


# Às 03:00, e não à meia-noite: domingo 00:00 é quando o Metadata Agent do OpenMetadata
# reingere as tabelas do serviço, e o dbt só anexa a tabela que já está no catálogo.
# Continua diária porque o dbt muda todo dia; a `mcid_cosmos_dag` (01:00) também a
# dispara ao terminar, e esta agenda é a rede de segurança para o dia em que não dispara.
@dag(
    schedule="0 3 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=8),
    default_args={
        "owner": "mcid-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
    },
    tags=["openmetadata", "dbt", "metadata", "mcid"],
)
def openmetadata_ingestion_dag() -> None:
    """Executa as recipes do OpenMetadata para o escopo do MCID."""

    # O openmetadata-ingestion está na imagem (requirements.lock.txt), não num
    # virtualenv: o conector do Airflow lê o banco de metadados pelo ORM do
    # próprio Airflow, e aqui ele usa o da task, o mesmo que escreveu o banco.
    # No venv, com o 3.2.2 do extra `airflow`, ele falhava no homolog.
    @task(task_id="run_openmetadata_recipe_base")
    def run_openmetadata_recipe(
        recipe_path: str,
        command: str,
        replacements: dict,
        segredos: dict,
        credenciais: list[str],
        dbt_project_dir: str = "",
    ) -> None:
        import os

        from openmetadata.runner import (
            run_openmetadata_recipe as executar_recipe,
        )

        _exportar_credenciais(*credenciais)
        resolvidos = {}
        for marcador, variavel in {**replacements, **segredos}.items():
            if not os.environ.get(variavel):
                raise AirflowFailException(
                    f"'{variavel}' ficou vazio: confira as Connections {_connections(credenciais)}"
                    " (modelo em infra/airflow/bootstrap/connections.example.json)."
                    + (
                        " A airflow_metadata_db (usuário só de leitura no banco de metadados"
                        " do Airflow) precisa ser criada antes de ligar OM_INGEST_AIRFLOW."
                        if CREDENCIAIS_BANCO_AIRFLOW in credenciais
                        else ""
                    )
                )
            resolvidos[marcador] = os.environ[variavel]

        executar_recipe(
            recipe_path=recipe_path,
            command=command,
            replacements=resolvidos,
            dbt_project_dir=dbt_project_dir,
        )

    @task(task_id="sync_mcid_glossary")
    def sync_mcid_glossary(glossary_definition_path: str) -> None:
        import logging
        import os

        from openmetadata.glossary import sync_glossary

        _exportar_credenciais(CREDENCIAIS_OPENMETADATA)
        resumo = sync_glossary(
            glossary_definition_path=glossary_definition_path,
            host_port=os.environ["OPENMETADATA_URL"],
            jwt_token=os.environ["OPENMETADATA_JWT_TOKEN"],
        )
        logging.info("Glossário MCID sincronizado: %s", resumo)

    @task(task_id="sync_mcid_semantic_relationships")
    def sync_mcid_semantic_relationships(catalog_path: str) -> None:
        import logging
        import os

        from openmetadata.semantic_relationships import sync_semantic_relationships

        _exportar_credenciais(CREDENCIAIS_OPENMETADATA)
        resumo = sync_semantic_relationships(
            catalog_path=catalog_path,
            host_port=os.environ["OPENMETADATA_URL"],
            jwt_token=os.environ["OPENMETADATA_JWT_TOKEN"],
            # o banco da instância decide o schema físico (`snh_*` no `mcid`)
            service=os.environ.get("OPENMETADATA_DATABASE_SERVICE"),
            database=os.environ.get("OPENMETADATA_DATABASE_NAME"),
        )
        logging.info("Relações semânticas do MCID sincronizadas: %s", resumo)

    # `all_done`: esta task roda mesmo que algo antes dela falhe, e isso é
    # deliberado. Ela é a única que devolve a certificação que o conector dbt
    # apaga, então deixá-la presa a `all_success` faz uma falha em qualquer
    # task anterior — inclusive uma sem relação com o catálogo — terminar a
    # execução com as tabelas sem certificação e ninguém para devolvê-la. O
    # script é idempotente e só aplica o que está declarado no repo, então
    # rodá-lo a mais não custa nada; não rodá-lo custa o catálogo.
    @task(task_id="reaplicar_governanca", trigger_rule="all_done")
    def reaplicar_governanca() -> None:
        """Reaplica a governança DEPOIS do conector. É obrigatório.

        O conector dbt escreve a entidade da tabela sem o campo
        `certification`, e o `createOrUpdate` do OpenMetadata substitui o que
        estava lá por nulo: uma execução apagou a certificação das 140 tabelas
        de uma vez, em silêncio. Domínio, produto e etiqueta sobreviveram;
        certificação não.

        O script usa só `requests` e `yaml`, e precisa do `scripts/` montado
        no container.
        """
        import logging
        import os
        import subprocess

        # os scripts herdam as variáveis do processo da task, e só leem as
        # OPENMETADATA_* (scripts/governance/governanca_comum.py: ambiente())
        _exportar_credenciais(CREDENCIAIS_OPENMETADATA)
        caminho = f"{os.environ['AIRFLOW_REPO_BASE']}/scripts/governance"
        for script, descricao in (
            ("sincronizar_governanca.py", "governança das tabelas"),
            ("sincronizar_lake.py", "lake e linhagem staging → Bronze"),
        ):
            resultado = subprocess.run(
                ["python", f"{caminho}/{script}", "--confirmar"],
                capture_output=True,
                text=True,
                check=False,
                cwd=caminho,
            )
            logging.info("%s:\n%s", descricao, resultado.stdout[-4000:])
            if resultado.returncode != 0:
                # O script relata as falhas no fim do STDOUT; o stderr só tem
                # algo quando ele quebra. Sem o stdout, a exceção não dizia o
                # que falhou.
                raise RuntimeError(
                    f"Falha ao sincronizar {descricao}:\n"
                    f"{resultado.stdout[-1500:]}\n{resultado.stderr[-2000:]}"
                )

    # Vigia: depende de todas as tasks e só roda se alguma falhou (`one_failed`), para falhar
    # de propósito; sem falha, é pulada. Sem ela, a única folha seria a reaplicar_governanca,
    # que usa `all_done` e sai verde mesmo depois de uma falha. Essa task não pode ser
    # teardown porque a falha dela também tem de deixar a execução vermelha.
    @task(task_id="vigia", trigger_rule="one_failed", retries=0)
    def vigia() -> None:
        raise AirflowFailException(
            "Alguma task desta execução falhou: veja na grade quais ficaram em vermelho."
        )

    # O glossário vem ANTES das recipes: os FQNs que os `schema.yml` do dbt
    # referenciam em `meta.openmetadata.glossary` precisam existir para que a
    # ingestão dbt consiga resolvê-los.
    glossario = sync_mcid_glossary(glossary_definition_path=OPENMETADATA_GLOSSARY_PATH)
    # A task só é INSTANCIADA quando a flag está ligada: instanciá-la e não
    # encadeá-la deixaria uma task órfã na DAG, que o Airflow executa sem
    # dependência nenhuma — o oposto de desligar.
    relacoes = (
        sync_mcid_semantic_relationships(catalog_path=OPENMETADATA_SEMANTIC_RELATIONSHIPS_PATH)
        if SINCRONIZAR_RELACOES_SEMANTICAS
        else None
    )

    tarefas = {
        recipe.task_id: run_openmetadata_recipe.override(task_id=recipe.task_id)(
            recipe_path=recipe.recipe_path,
            command=recipe.command,
            replacements=dict(recipe.replacements),
            segredos=dict(recipe.segredos),
            credenciais=list(recipe.credenciais),
            dbt_project_dir=recipe.dbt_project_dir,
        )
        for recipe in ALL_RECIPES
    }

    governanca = reaplicar_governanca()
    _encadear(glossario, tarefas, relacoes, governanca)
    # Toda task da DAG entra aqui: uma que ficasse de fora poderia falhar sem a vigia ver.
    opcionais = [relacoes] if relacoes is not None else []
    [glossario, *tarefas.values(), *opcionais, governanca] >> vigia()


openmetadata_ingestion_dag()
