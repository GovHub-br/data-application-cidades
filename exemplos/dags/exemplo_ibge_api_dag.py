"""Exemplo didático: puxar dados de uma API pública e guardar no RustFS.

Fonte: API de localidades do IBGE, com a lista de municípios da Região Sul (PR, SC e RS).
Destino: o bucket do lake no RustFS, na camada raw, do jeito que a API entregou.

O fluxo tem duas tasks:

    extrair_e_gravar  ->  conferir

1. `extrair_e_gravar` chama a API e grava o JSON no RustFS, sem mexer em nada.
   A regra da camada raw é guardar o dado como veio, para poder refazer tudo depois.
2. `conferir` lê o arquivo de volta do RustFS e conta quantos municípios chegaram.

Por que o RustFS é tratado como S3: o RustFS fala o mesmo protocolo do Amazon S3. Por isso
usamos o `S3Hook` do Airflow, apontado para a Connection `aws_default`, que tem o endereço
e as chaves do RustFS.

Este arquivo é só de exemplo: está fora da pasta `dags/` e o Airflow não o carrega.
"""

import json
from datetime import datetime

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, task

URL = "https://servicodados.ibge.gov.br/api/v1/localidades/regioes/4/municipios"


def _chave(data: str) -> str:
    """Caminho do arquivo no bucket: uma pasta por dia de carga."""
    return f"exemplo/raw/ibge/municipios_sul/data={data}/municipios.json"


@dag(
    schedule=None,  # só roda quando alguém clica em "Trigger"
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["exemplo", "ibge", "api"],
)
def exemplo_ibge_api_dag() -> None:
    @task
    def extrair_e_gravar() -> str:
        """Chama a API do IBGE e grava a resposta no RustFS. Devolve o caminho gravado."""
        resposta = requests.get(URL, timeout=60)
        resposta.raise_for_status()  # erro HTTP (404, 500...) derruba a task

        chave = _chave(datetime.now().strftime("%Y-%m-%d"))
        S3Hook(aws_conn_id="aws_default").load_string(
            string_data=resposta.text,
            key=chave,
            bucket_name=Variable.get("lake_bucket"),
            replace=True,  # rodar duas vezes no mesmo dia sobrescreve, não duplica
        )
        return chave  # vai para a próxima task pelo XCom

    @task
    def conferir(chave: str) -> None:
        """Lê o arquivo de volta e confere se veio algo."""
        texto = S3Hook(aws_conn_id="aws_default").read_key(
            key=chave, bucket_name=Variable.get("lake_bucket")
        )
        municipios = json.loads(texto)
        if not municipios:
            raise ValueError("A API devolveu uma lista vazia")
        print(f"{len(municipios)} municípios gravados em {chave}")  # esperado: 1191

    conferir(extrair_e_gravar())


exemplo_ibge_api_dag()
