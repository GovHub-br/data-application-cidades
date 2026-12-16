"""Tabela do catálogo semântico ainda ausente no OpenMetadata é aviso, não erro.

A ingestão base é do Metadata Agent, que roda uma vez por semana: uma tabela nova entra
no catálogo semântico antes de entrar no OpenMetadata, e falhar deixava a DAG vermelha
até o agente rodar.
"""

import json
import logging
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from openmetadata.semantic_relationships import (
    _iter_relationships,
    _related_table_keys,
    _scope_table_keys,
    _split_column_reference,
    _table_fqn,
    load_semantic_catalog,
    physical_schema,
    sync_semantic_relationships,
)

CATALOGO = (
    Path(__file__).resolve().parents[1] / "helpers/openmetadata/semantic_relationships/mcid.yaml"
)


class _Qualquer:
    """Aceita qualquer argumento: as classes do SDK que o teste não inspeciona."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args, self.kwargs = args, kwargs


def _sdk_falso(monkeypatch: pytest.MonkeyPatch, tabelas: dict[str, Any], patches: list) -> None:
    class Cliente:
        def patch(self, path: str, data: str) -> dict:
            patches.append((path, json.loads(data)))
            return {"ok": True}

    class OpenMetadata:
        def __init__(self, *_: Any) -> None:
            self.client = Cliente()

        def create_or_update_custom_property(self, *_: Any) -> None: ...

        def get_property_type_ref(self, *_: Any) -> None: ...

        def get_suffix(self, *_: Any) -> str:
            return "/tables"

        def get_by_name(self, entity: Any, fqn: str, **_: Any) -> Any:
            return tabelas.get(fqn)

    class Tipos:
        MARKDOWN = "markdown"
        ENTITY_REFERENCE_LIST = "entityReferenceList"

    modulos = {
        "metadata.generated.schema.api.data.createCustomProperty": {
            "CreateCustomPropertyRequest": _Qualquer
        },
        "metadata.generated.schema.entity.data.table": {"Table": _Qualquer},
        "metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection": {
            "OpenMetadataConnection": _Qualquer
        },
        "metadata.generated.schema.security.client.openMetadataJWTClientConfig": {
            "OpenMetadataJWTClientConfig": _Qualquer
        },
        "metadata.generated.schema.type.customProperty": {
            "CustomPropertyConfig": _Qualquer,
            "EntityTypes": _Qualquer,
        },
        "metadata.ingestion.models.custom_properties": {
            "CustomPropertyDataTypes": Tipos,
            "OMetaCustomProperties": _Qualquer,
        },
        "metadata.ingestion.ometa.ometa_api": {"OpenMetadata": OpenMetadata},
    }
    for nome, atributos in modulos.items():
        monkeypatch.setitem(sys.modules, nome, types.SimpleNamespace(**atributos))


def _tabela(fqn: str, colunas: set[str]) -> Any:
    return types.SimpleNamespace(
        id=f"id-{fqn}",
        name=fqn.rsplit(".", 1)[-1],
        fullyQualifiedName=fqn,
        columns=[types.SimpleNamespace(name=c) for c in sorted(colunas)],
        extension=None,
    )


def test_tabela_ausente_e_pulada_com_aviso(monkeypatch, caplog) -> None:
    catalogo = load_semantic_catalog(str(CATALOGO))
    colunas: dict[str, set[str]] = {chave: set() for chave in _scope_table_keys(catalogo)}
    for _, _, relacao in _iter_relationships(catalogo):
        for ponta in ("source", "target"):
            schema, tabela, coluna = _split_column_reference(relacao[ponta])
            colunas[f"{schema}.{tabela}"].add(coluna)

    # a ausente é uma tabela com vizinhas, para conferir que elas não apontam para ela
    ausente = next(chave for chave in colunas if _related_table_keys(catalogo, chave))
    fqn_ausente = _table_fqn(catalogo, ausente)
    tabelas = {
        _table_fqn(catalogo, chave): _tabela(_table_fqn(catalogo, chave), cols)
        for chave, cols in colunas.items()
        if chave != ausente
    }
    patches: list = []
    _sdk_falso(monkeypatch, tabelas, patches)

    with caplog.at_level(logging.WARNING):
        resumo = sync_semantic_relationships(str(CATALOGO), "http://om:8585", "token")

    assert resumo["missing"] == 1
    assert fqn_ausente in caplog.text
    assert resumo["patched"] == len(colunas) - 1
    # o id só aparece no próprio PATCH e nas referências das vizinhas: nenhum dos dois
    assert f"id-{fqn_ausente}" not in json.dumps(patches, ensure_ascii=False)


def test_coluna_ausente_continua_falhando(monkeypatch) -> None:
    """Coluna sumida de uma tabela que existe é divergência de schema, não atraso do agente."""
    catalogo = load_semantic_catalog(str(CATALOGO))
    tabelas = {
        _table_fqn(catalogo, chave): _tabela(_table_fqn(catalogo, chave), set())
        for chave in _scope_table_keys(catalogo)
    }
    _sdk_falso(monkeypatch, tabelas, [])

    with pytest.raises(RuntimeError, match="Coluna do catálogo ausente"):
        sync_semantic_relationships(str(CATALOGO), "http://om:8585", "token")


def test_fqn_usa_o_banco_da_instancia_e_o_schema_com_prefixo() -> None:
    """No banco do ministério a camada é `snh_<camada>`; no lab, o `scope` do catálogo."""
    catalogo = load_semantic_catalog(str(CATALOGO))
    chave = next(c for c in _scope_table_keys(catalogo) if c.startswith("prata."))
    tabela = chave.split(".")[1]
    assert _table_fqn(catalogo, chave) == f"Cidades.cidades.prata.{tabela}"
    assert _table_fqn(catalogo, chave, "Cidades", "mcid") == f"Cidades.mcid.snh_prata.{tabela}"


def test_regra_do_prefixo_e_a_mesma_da_governanca() -> None:
    """O helper não importa `scripts/governance`; o teste impede que as regras divirjam."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "governance"))
    import governanca_comum as comum

    for banco in ("mcid", "cidades"):
        for schema in ("bronze", "prata", "ouro", "metadata", "seeds"):
            assert physical_schema(schema, banco) == comum.schema_fisico(schema, banco)
