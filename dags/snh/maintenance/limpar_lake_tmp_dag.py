import logging
import os
import shutil
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException


@dag(
    dag_id="limpar_lake_tmp_pvc",
    schedule=None,  # só gatilho manual
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Lucas Bottino", "retries": 0},
    tags=["manutencao", "infra"],
)
def limpar_lake_tmp_pvc() -> None:
    """Esvazia o LAKE_TMPDIR inteiro, para destravar o volume cheio (Errno 28). Só manual.

    Antes de disparar, confira que nenhuma DAG está usando o volume: os arquivos das execuções
    em andamento também são apagados, e o `staging_pendente/` (parquet à espera de reenvio)
    terá de ser reconvertido.
    """

    @task
    def limpar_tudo() -> None:
        base_dir = Path(os.environ.get("LAKE_TMPDIR") or "/opt/airflow/lake_tmp")
        logging.info("%s antes: %s", base_dir, shutil.disk_usage(base_dir))
        falhas = []
        for item in base_dir.iterdir():
            if item.name == "lost+found":  # do sistema de arquivos (ext4), só o root apaga
                continue
            try:
                if item.is_dir() and not item.is_symlink():
                    shutil.rmtree(item)
                else:
                    item.unlink(missing_ok=True)
                logging.info("Removido: %s", item)
            except OSError as e:  # segue para os outros: o que der para liberar, libera
                # o rmtree para no primeiro erro; esta passada apaga o resto da pasta
                shutil.rmtree(item, ignore_errors=True)
                if os.path.lexists(item):
                    logging.error("Falha ao remover %s: %s", item, e)
                    falhas.append(item.name)
        logging.info("%s depois: %s", base_dir, shutil.disk_usage(base_dir))
        if falhas:
            raise AirflowFailException(f"não foi possível remover tudo: {falhas}")

    limpar_tudo()


dag_instance = limpar_lake_tmp_pvc()
