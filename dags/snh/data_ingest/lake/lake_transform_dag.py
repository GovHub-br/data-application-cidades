import logging
from datetime import datetime, timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, get_current_context, task


@dag(
    schedule="@daily",
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "Gustavo",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    params={
        "dry_run": False,
        "limit": 0,
        "pattern": "",
        "only_ext": "",
        "max_size_mb": 0,
    },
    tags=["mcid", "cidades", "data-lake", "transform"],
)
def lake_transform_dag() -> None:
    """Pipeline de transformação do data lake: snh/raw/ -> mascaramento PII -> snh/staging/.

    Roda só sobre snh/raw/sftp/ e snh/raw/sharepoint/ (`LEGACY_PREFIXES`, em plugins/datalake/keys.py), os
    canais sem conversão própria. As DAGs de API gravam a própria staging, e varrer snh/raw/
    inteira regravava por cima dela (B1, #248). Desacoplada da ingestão: schedule próprio,
    sem referência às DAGs de fonte.

    Duas etapas encadeadas, cada uma incremental, então execuções agendadas só leem o que é
    novo:

    - o mascaramento pula pelas tags do objeto: `masked=true`, ou `triagem=skipped_no_pii`
      com a mesma versão das regras de máscara (`regras=`). Regra nova reavalia tudo uma vez;
    - a staging pula pelo ETag da listagem, guardado em `lake._staging_log.source_etag`. ETag
      novo baixa e compara o md5, e só converte conteúdo novo.

    `max_active_runs=1` porque o mascaramento sobrescreve snh/raw/ in-place — duas execuções
    concorrentes seriam corrida destrutiva. O I/O usa os clientes de plugins/.

    A carga para o warehouse NÃO faz parte desta DAG: só um subconjunto do lake vira
    tabela no Postgres, e essa seleção é feita pelos modelos dbt, não por varredura da
    staging inteira.

    Params (para disparo manual; o schedule usa os defaults e processa tudo):

    - `dry_run`  marque para NÃO sobrescrever nada: a prévia do mascaramento vai para
                 `snh/masked_dryrun/` e a dos parquets para `snh/staging_dryrun/`, e as tabelas de
                 controle não registram conversão. É o modo de conferir o pipeline.
    - `limit`    processa no máximo N objetos por task (0 = sem limite).
    - `pattern`  só objetos cuja key contenha esta substring.
    - `only_ext` só estas extensões, separadas por vírgula (ex.: "csv,txt").
    - `max_size_mb` pula objetos maiores que N MB (0 = sem limite). Serve para adiar os
                 poucos arquivos gigantes do lake (os dois do CadÚnico somam 54 GB) e
                 carregar primeiro a cauda leve; como as duas etapas são incrementais, a
                 execução seguinte sem o limite só processa o que ficou de fora.

    O default é execução real porque é o que o schedule precisa. Vale lembrar que o
    mascaramento sobrescreve o objeto no lugar e é irreversível na prática: depois da tag
    `masked=true`, o valor original só existe na origem.
    """

    @task
    def mascarar_pii() -> None:
        """Mascara PII (CPF/NIS/nome/endereço) nos objetos novos de snh/raw/, in-place.

        Roda o script em processo próprio: o modo paralelo cria os filhos com spawn, que
        reexecutam o __main__ do pai. Dentro da task, o __main__ é o binário do Airflow,
        que quebra sem acesso ao banco. Objeto com erro fica sem tag e a staging o pula.
        """
        import os
        import subprocess
        import sys

        p = get_current_context()["params"]
        comando = [
            sys.executable,
            f"{os.environ['AIRFLOW_REPO_BASE']}/scripts/mascarar_minio.py",
            "--limit", str(int(p.get("limit") or 0)),
            "--pattern", str(p.get("pattern") or ""),
            "--only-ext", str(p.get("only_ext") or ""),
            "--max-size-mb", str(int(p.get("max_size_mb") or 0)),
        ]  # fmt: skip
        if not p.get("dry_run", False):
            comando.append("--apply")
        subprocess.run(comando, check=True)

    @task
    def raw_para_staging() -> None:
        """Converte os objetos de snh/raw/ para Parquet full-text em snh/staging/.

        Pula snh/raw/dados_historicos/ inteira (ver PASTAS_IGNORADAS em conversao/config.py):
        já tem tratamento próprio de um membro da equipe para ciência de dados, e gerar
        parquet full-text por cima seria trabalho duplicado. Continua sendo mascarada
        normalmente pela task anterior.
        """
        from raw_para_staging import run as run_staging

        p = get_current_context()["params"]
        contagem = run_staging(
            apply=not bool(p.get("dry_run", False)),
            limit=int(p.get("limit") or 0),
            pattern=str(p.get("pattern") or ""),
            only_ext=str(p.get("only_ext") or ""),
            max_size_mb=int(p.get("max_size_mb") or 0),
        )
        logging.info("[lake_transform_dag] raw->staging concluído: %s", contagem)

    # A ordem é obrigatória, não uma preferência: a staging lê snh/raw/ como está, então
    # converter antes de mascarar publicaria PII em parquet.
    mascaramento = mascarar_pii()
    staging = raw_para_staging()
    executar_dbt = TriggerDagRunOperator(
        task_id="executar_dbt_apos_staging",
        trigger_dag_id="mcid_cosmos_dag",
        wait_for_completion=False,
        reset_dag_run=False,
    )

    mascaramento >> staging >> executar_dbt


dag_instance = lake_transform_dag()
