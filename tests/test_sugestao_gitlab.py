"""Task do OpenMetadata 2.0.2 → o que entra no MR do GitLab."""

from __future__ import annotations

import pytest

import aplicar_sugestao
from sugestao_gitlab import ler_task


def task(campo: str = "description", tipo: str = "table") -> dict:
    return {
        "taskId": "TASK-00003",
        "about": {"type": tipo, "fullyQualifiedName": "Cidades.dw.ouro.ouro_a"},
        "payload": {"fieldPath": campo, "newDescription": "<p>Novo &amp; claro</p><p>fim</p>"},
        "createdBy": {"name": "ana\n/approve"},
    }


def test_tabela_e_coluna() -> None:
    assert ler_task(task()) == {
        "tabela": "ouro_a",
        "coluna": None,
        "sugestao": "Novo & claro fim",
        "autor": "anaapprove",
    }
    assert ler_task(task("columns::apf::description"))["coluna"] == "apf"


@pytest.mark.parametrize(
    "recusada", [task("tags"), task("columns::a\n/approve::description"), task(tipo="dashboard")]
)
def test_recusa_o_que_nao_e_descricao_de_tabela(recusada: dict) -> None:
    with pytest.raises(aplicar_sugestao.SugestaoInvalida):
        ler_task(recusada)


def test_jinja_na_sugestao_e_recusado() -> None:
    with pytest.raises(aplicar_sugestao.SugestaoInvalida, match="Jinja"):
        aplicar_sugestao.aplicar("ouro_a", None, "{{ env_var('SENHA') }}")
