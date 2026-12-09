"""Exemplo didático: ler um arquivo de um servidor SFTP e guardar no RustFS.

Fonte: um CSV num servidor SFTP (o modelo está em `exemplos/sftp/empreendimentos_exemplo.csv`).
Destino: o bucket do lake no RustFS, na camada raw, com o arquivo do jeito que veio.

O fluxo tem uma task só, porque o trabalho é copiar um arquivo de um lugar para outro:

    SFTP  --baixa-->  pasta temporária  --envia-->  RustFS

Connections usadas (cadastradas no Airflow em Admin -> Connections):
- `sftp_exemplo`: host, usuário e senha (ou chave) do servidor SFTP;
- `aws_default`: endereço e chaves do RustFS, que fala o protocolo do S3.

Este arquivo é só de exemplo: está fora da pasta `dags/` e o Airflow não o carrega.
"""

import tempfile
from datetime import datetime
from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import Variable, dag, task

ARQUIVO_NO_SFTP = "/exemplo/empreendimentos_exemplo.csv"


@dag(
    schedule=None,  # só roda quando alguém clica em "Trigger"
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["exemplo", "sftp"],
)
def exemplo_sftp_dag() -> None:
    @task
    def copiar_para_o_lake() -> str:
        """Baixa o CSV do SFTP e envia para o RustFS. Devolve o caminho gravado."""
        data = datetime.now().strftime("%Y-%m-%d")
        chave = f"exemplo/raw/sftp/empreendimentos/data={data}/empreendimentos.csv"

        # A pasta temporária some sozinha no fim do `with`: nada fica no disco do Airflow.
        with tempfile.TemporaryDirectory() as pasta:
            local = Path(pasta) / "empreendimentos.csv"

            SFTPHook(ssh_conn_id="sftp_exemplo").retrieve_file(ARQUIVO_NO_SFTP, str(local))
            print(f"Baixado do SFTP: {local.stat().st_size} bytes")

            S3Hook(aws_conn_id="aws_default").load_file(
                filename=str(local),
                key=chave,
                bucket_name=Variable.get("lake_bucket"),
                replace=True,
            )

        print(f"Gravado no RustFS em {chave}")
        return chave

    copiar_para_o_lake()


exemplo_sftp_dag()
