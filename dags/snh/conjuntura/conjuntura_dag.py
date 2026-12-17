import os
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)
from cosmos.constants import DBT_LOG_PATH_ENVVAR
from cosmos.profiles import PostgresUserPasswordProfileMapping

from helpers.dbt_fonte_ausente import pular_fonte_ausente

dbt_log_path = "/tmp/dbt_logs"  # NOSONAR
os.makedirs(dbt_log_path, exist_ok=True)
os.environ[DBT_LOG_PATH_ENVVAR] = dbt_log_path

# Mesmo profile da mcid_cosmos_dag: DW pela connection postgres_default, target `prod`.
profile_config = ProfileConfig(
    profile_name="mcid",
    target_name="prod",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_default",
        profile_args={"schema": "dbt_default"},
    ),
)

# Ingestões que alimentam o conjuntura: gravam raw e staging no lake, e a bronze lê a
# staging pelo pg_duckdb. Toda DAG que escreve uma staging lida pelo conjuntura_dbt
# precisa estar aqui.
INGEST_DAG_IDS = [
    "abecip_financiamentos_ingest_dag",  # financiamentos SBPE por modalidade (pág. 2)
    "abecip_instituicoes_ingest_dag",  # abertura por instituição (pág. 3)
    "ibge_ingest_dag",  # PIB, SINAPI, PIM-PF, PMC
    "novo_caged_pdet_ingest_dag",  # empregos: microdados do Novo CAGED (pág. 3)
    # MRV lançamentos/vendas: fora da lista — as construtoras entram via
    # o dado manual `empresas` (balanços), que já engloba a MRV.
    "bacen_sgs_ingest_dag",
    "bacen_credito_pib_ingest_dag",  # Crédito Imobiliário / PIB (pág. 4)
    "abecip_poupanca_trimestral_ingest_dag",
    "incc_m_ingest_dag",
    "dotacao_execucao_outras_fontes_mcid_ingest_dag",  # OGU
    "infomoney_imob",
    "fipezap_trimestral_ingest_dag",
    "icst_ingest_dag",
]


@dag(
    dag_id="conjuntura_dag",
    schedule="0 8 * * 1",
    max_active_runs=1,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={
        "owner": "Lucas Bottino",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["conjuntura", "dbt", "orquestracao"],
    description=(
        "Orquestra o boletim de conjuntura (semanal): dispara as "
        "ingestões automatizadas (que geram os parquets de staging) e roda o dbt "
        "conjuntura_dbt (silver via pg_duckdb read_parquet + gold). "
        "DAGs de ingestão: " + ", ".join(INGEST_DAG_IDS)
    ),
)
def conjuntura_dag() -> None:
    """DAG guarda-chuva do boletim de conjuntura.

    Fluxo:
      1. Dispara as DAGs de ingestão em paralelo e espera todas, sem prender slot de
         worker: a espera é adiada para o triggerer (deferrable).
      2. Roda o dbt `conjuntura_dbt` (silver + gold do exercício atual).

    Os dados manuais (balanços das empresas, CBIC e afins) são dado estático no lake: a edição
    nova sobe no raw e a dados_estaticos_dag a converte para a staging. Não há passo aqui.

    O dbt roda mesmo que alguma fonte falhe (trigger_rule=all_done): uma fonte
    instável não deve travar o boletim — os modelos daquela fonte ficam com o
    último parquet que deu certo. A task `vigia` deixa a execução vermelha nesse caso,
    para o dado defasado não passar sem aviso.
    """
    fontes_prontas = EmptyOperator(task_id="fontes_prontas", trigger_rule="all_done")

    # Vigia: depende das trigger_* e só roda se alguma falhou (`one_failed`), para falhar de
    # propósito; sem falha, é pulada. Sem ela, quem decide o estado são só as tasks do dbt,
    # e a execução sai verde com uma ingestão falhando. O dbt não entra aqui porque as falhas
    # dele já contam: as tasks dele são folhas da DAG.
    @task(task_id="vigia", trigger_rule="one_failed", retries=0)
    def vigia() -> None:
        raise AirflowFailException(
            "Alguma ingestão falhou e o boletim pode ter saído com dado defasado: veja na "
            "grade qual trigger_* ficou em vermelho."
        )

    vigia_ingestoes = vigia()

    for ingest_dag_id in INGEST_DAG_IDS:
        trigger = TriggerDagRunOperator(
            task_id=f"trigger_{ingest_dag_id}",
            trigger_dag_id=ingest_dag_id,
            wait_for_completion=True,
            poke_interval=60,
            deferrable=True,  # não segura um slot de worker por DAG enquanto espera
        )
        trigger >> [fontes_prontas, vigia_ingestoes]

    dbt_conjuntura = DbtTaskGroup(
        group_id="dbt_conjuntura",
        project_config=ProjectConfig(f"{os.environ['AIRFLOW_REPO_BASE']}/dbt/mcid"),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path=f"{os.environ['AIRFLOW_REPO_BASE']}/.local/bin/dbt",
        ),
        # model sem fonte no lake fica skipped (ver mcid_cosmos_dag)
        operator_args={"callback": pular_fonte_ausente},
        render_config=RenderConfig(
            select=["conjuntura_dbt"],
            enable_mock_profile=False,  # mantém o partial parse (ver mcid_cosmos_dag)
            # Teste com mais de um pai vira task própria, depois de todos eles, e a falha dele
            # não bloqueia model. Sem isso ele roda na task de teste de cada pai e trava os
            # filhos: o conjuntura_contrato_do_staging, com 28 bronzes, derrubaria o boletim.
            should_detach_multiple_parents_tests=True,
        ),
    )

    fontes_prontas >> dbt_conjuntura


dag_instance = conjuntura_dag()
