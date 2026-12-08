"""Ingestão de metadados do MCID no OpenMetadata, pelos conectores nativos.

Roda as recipes do OpenMetadata na ordem em que uma depende da outra e
sincroniza o glossário e as relações semânticas do MCID. O código de apoio vive
em `helpers/openmetadata/`.

Esta DAG é o que mantém o catálogo em dia. Sem ela, a ingestão do serviço
`Cidades` parou em 21-23/07 e o catálogo passou a descrever um recorte antigo
do banco — foi assim que descrição de tabela, test case e chart do Superset
ficaram para trás sem ninguém perceber.

Complementa `scripts/governance/`, que aplica o que o conector não conhece:
produto de dados, permissão de uso, certificação, o lake e a linhagem de
coluna.
"""

from datetime import datetime, timedelta
from typing import Any

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from openmetadata.config import (
    ALL_RECIPES,
    INGERIR_SUPERSET,
    OPENMETADATA_GLOSSARY_PATH,
    OPENMETADATA_SEMANTIC_RELATIONSHIPS_PATH,
    RECIPE_PIPELINE,
    SINCRONIZAR_RELACOES_SEMANTICAS,
)


def _exportar_credenciais() -> None:
    """Exporta no processo da task as variáveis que recipes, dbt e governança leem.

    Tudo sai de Connections do Airflow e da configuração dele, nunca do `.env`:
    - `openmetadata_default` (tipo `openmetadata`, pelo OpenMetadataHook do provider que
      vem no openmetadata-ingestion): host, porta, esquema e o token JWT no password; o
      serviço e o banco do catálogo no extra (`database_service`, `database_name`);
    - `postgres_default`: o DW que as recipes de Postgres e o `dbt docs` leem;
    - o banco de metadados e a URL do próprio Airflow, da configuração dele;
    - `superset`, só quando a recipe do Superset está ligada.
    """
    import os

    from airflow.configuration import conf
    from airflow.sdk import BaseHook
    from airflow_provider_openmetadata.hooks.openmetadata import OpenMetadataHook
    from sqlalchemy.engine import make_url

    om_hook = OpenMetadataHook(openmetadata_conn_id="openmetadata_default")
    om = om_hook.get_connection(om_hook.openmetadata_conn_id)
    dw = BaseHook.get_connection(conn_id="postgres_default")
    meta = make_url(conf.get("database", "sql_alchemy_conn"))
    valores = {
        # sem o /api: as recipes e os scripts acrescentam (ver openmetadata/rendering.py)
        "OPENMETADATA_URL": om_hook.get_conn().hostPort.removesuffix("/api"),
        "OPENMETADATA_JWT_TOKEN": om.password,
        "OPENMETADATA_DATABASE_SERVICE": om.extra_dejson.get("database_service"),
        "OPENMETADATA_DATABASE_NAME": om.extra_dejson.get("database_name"),
        "DB_DW_HOST_MCID": dw.host,
        "DB_DW_PORT_MCID": str(dw.port or 5432),
        "DB_DW_USER_MCID": dw.login,
        "DB_DW_PASSWORD_MCID": dw.password,
        "DB_DW_DBNAME_MCID": dw.schema,
        # endereço de rede, não segredo: o playbook da VM define (localhost:<porta>)
        "AIRFLOW_HOST_PORT": os.environ.get("AIRFLOW_HOST_PORT", "http://airflow:8080"),
        "AIRFLOW_DB_HOST_PORT": f"{meta.host}:{meta.port or 5432}",
        "AIRFLOW_DB_USERNAME": meta.username,
        "AIRFLOW_DB_PASSWORD": meta.password,
        "AIRFLOW_DB_DATABASE": meta.database,
    }
    if INGERIR_SUPERSET:
        superset = BaseHook.get_connection(conn_id="superset")
        valores |= {
            "SUPERSET_HOST_PORT": superset.host + (f":{superset.port}" if superset.port else ""),
            "SUPERSET_USERNAME": superset.login,
            "SUPERSET_PASSWORD": superset.password,
        }
    os.environ.update({chave: str(valor) for chave, valor in valores.items() if valor})


def _encadear(glossario: Any, tarefas: dict, relacoes: Any | None, governanca: Any) -> None:
    """Liga as tasks na ordem em que uma depende da outra.

    Glossário antes das recipes, porque os FQNs que os `schema.yml` do dbt
    referenciam precisam existir para a ingestão resolvê-los. E a governança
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


@dag(
    schedule="@daily",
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
    tags=["openmetadata", "dbt", "postgres", "metadata", "mcid"],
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
        dbt_project_dir: str = "",
    ) -> None:
        import os

        from openmetadata.runner import (
            run_openmetadata_recipe as executar_recipe,
        )

        _exportar_credenciais()
        resolvidos = {}
        for marcador, variavel in {**replacements, **segredos}.items():
            if not os.environ.get(variavel):
                raise AirflowFailException(
                    f"'{variavel}' ficou vazio: confira as Connections openmetadata_default,"
                    " postgres_default e superset (infra/airflow/bootstrap/)."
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

        _exportar_credenciais()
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

        _exportar_credenciais()
        resumo = sync_semantic_relationships(
            catalog_path=catalog_path,
            host_port=os.environ["OPENMETADATA_URL"],
            jwt_token=os.environ["OPENMETADATA_JWT_TOKEN"],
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

        _exportar_credenciais()  # os scripts herdam as variáveis do processo da task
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

    # Vigia do estado da execução. Com `all_done`, a reaplicar_governanca roda depois de
    # uma falha e, como era a única folha, decidia sozinha o estado: de 18 a 24/11/2026 a
    # DAG saiu verde todo dia com a postgres_metadata falhando e a dbt_metadata e as
    # seguintes em upstream_failed, e o catálogo ficou uma semana parado. Ela não pode virar
    # teardown, que tira a task do veredito, porque a falha dela também tem de aparecer.
    # A vigia depende de todas as tasks e roda só se alguma falhou (`one_failed`), para
    # falhar de propósito; sem falha, é pulada e a execução fica verde.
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
