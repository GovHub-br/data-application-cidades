"""O endereço do OpenMetadata que chega às recipes de conector.

`OPENMETADATA_URL` é configurada sem o `/api` (os scripts de governança
acrescentam `/api/v1`), mas o SDK das recipes exige o `/api`. Sem a
normalização, toda task de conector da openmetadata_ingestion_dag falha ao
iniciar o cliente com "'Response' object is not subscriptable".
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from openmetadata import runner
from openmetadata.rendering import sdk_host_port, sem_porta_padrao, url_da_connection

RAIZ = Path(__file__).resolve().parents[1]

RECIPE_PROFILER = RAIZ / "helpers/openmetadata/recipes/postgres_profiler.yaml"


@pytest.mark.parametrize(
    ("configurada", "esperada"),
    [
        ("http://om:8585", "http://om:8585/api"),
        ("http://om:8585/", "http://om:8585/api"),
        ("http://om:8585/api", "http://om:8585/api"),
        ("http://om:8585/api/", "http://om:8585/api"),
        ("http://om:8585/api/v1", "http://om:8585/api"),
        (
            "https://openmetadata.exemplo.gov.br",
            "https://openmetadata.exemplo.gov.br/api",
        ),
    ],
)
def test_sdk_host_port_sempre_termina_em_api(configurada: str, esperada: str) -> None:
    assert sdk_host_port(configurada) == esperada


def test_sdk_host_port_recusa_vazio() -> None:
    with pytest.raises(ValueError):
        sdk_host_port("  ")


def test_recipe_renderizada_leva_o_api_mesmo_com_url_sem_api(monkeypatch) -> None:
    """A URL do .env (sem /api) chega à recipe com o /api que o SDK precisa."""
    capturado: dict = {}

    def execute_metadata(metadata_command: str, rendered_recipe_path: Path) -> None:
        capturado["recipe"] = yaml.safe_load(Path(rendered_recipe_path).read_text(encoding="utf-8"))

    monkeypatch.setattr(runner, "execute_metadata", execute_metadata)

    runner.run_openmetadata_recipe(
        recipe_path=str(RECIPE_PROFILER),
        command="profile",
        replacements={
            "OM_HOST": "http://openmetadata:8585",
            "PROFILER_TOKEN": "token",
            "DB_DW_HOST": "postgres",
            "DB_DW_PORT": "5432",
            "DB_DW_USER": "cidades",
            "DB_DW_PASSWORD": "senha",
            "DB_DW_DBNAME": "cidades",
        },
    )

    servidor = capturado["recipe"]["workflowConfig"]["openMetadataServerConfig"]
    assert servidor["hostPort"] == "http://openmetadata:8585/api"


@pytest.mark.parametrize(
    ("da_connection", "esperada"),
    [
        # o que o OpenMetadataHook monta com `port: 443` na openmetadata_default
        ("https://openmetadata.exemplo.gov.br:443", "https://openmetadata.exemplo.gov.br"),
        ("https://om.exemplo.gov.br:443/api", "https://om.exemplo.gov.br/api"),
        ("http://om:80", "http://om"),
        # porta que não é a padrão do esquema fica
        ("http://openmetadata:8585", "http://openmetadata:8585"),
        ("https://om.exemplo.gov.br:8443", "https://om.exemplo.gov.br:8443"),
        ("https://om.exemplo.gov.br", "https://om.exemplo.gov.br"),
    ],
)
def test_url_do_openmetadata_sai_sem_a_porta_padrao(da_connection: str, esperada: str) -> None:
    """Com `:443`, o `urllib` manda `Host: host:443`, e o roteador de HMG trata como outro
    site: o PUT do glossário recebia `415 Invalid content type` de fora do OpenMetadata."""
    assert sem_porta_padrao(da_connection) == esperada


@pytest.mark.parametrize(
    ("schema", "host", "port", "esperada"),
    [
        # HMG: com a porta 443 ou com ela apagada, o mesmo endereço, sem porta
        (
            "https",
            "openmetadata.exemplo.gov.br",
            443,
            "https://openmetadata.exemplo.gov.br",
        ),
        (
            "https",
            "openmetadata.exemplo.gov.br",
            None,
            "https://openmetadata.exemplo.gov.br",
        ),
        # compose local: porta que não é a padrão fica
        ("http", "openmetadata", 8585, "http://openmetadata:8585"),
        # sem esquema, http, como o OpenMetadataHook
        (None, "openmetadata", 8585, "http://openmetadata:8585"),
        # host já com esquema
        ("", "https://om.exemplo.gov.br/", None, "https://om.exemplo.gov.br"),
    ],
)
def test_url_da_connection_nunca_inventa_porta(
    schema: str | None, host: str, port: int | None, esperada: str
) -> None:
    """O hostPort do OpenMetadataHook põe :8585 quando a porta está vazia: em HMG,
    apagar a porta da Connection levou o glossário a `Connection refused`."""
    assert url_da_connection(schema, host, port) == esperada


def test_url_da_connection_recusa_host_vazio() -> None:
    with pytest.raises(ValueError):
        url_da_connection("https", "", 443)
