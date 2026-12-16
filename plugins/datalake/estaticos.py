"""Dados estáticos: arquivos que chegam ao raw por upload e que a `dados_estaticos_dag` converte.

Dado estático não tem DAG de fonte (a planilha do boletim, os anexos de portarias): quem
entrega sobe o arquivo em `snh/raw/<grupo>/<tabela>/load_id=<UTC>/`, uma pasta por entrega,
e nada mais o levaria à staging. A DAG lista o raw dos grupos, pula o que já terminou e chama
o mesmo `transform` das outras DAGs, com o contrato.

O grupo é a primeira pasta do dado no raw, e os grupos são os dos contratos cujo `dag` é esta
DAG: um grupo novo nasce de um contrato novo, sem mexer aqui. Dentro do grupo, a DAG só pega o
arquivo cujo contrato é dela: a pasta `ibge/` é também da `ibge_ingest_dag`, e o arquivo sem
contrato (uma cópia guardada, por exemplo) fica no raw.
"""

from __future__ import annotations

from typing import Iterable

from plugins.datalake import contract
from plugins.datalake.keys import RAW_PREFIX, load_id_of

DAG_ID = "dados_estaticos_dag"

# Uma carga nestes estados não volta a ser convertida sozinha: a convertida já está na
# staging (a que diverge do contrato também, marcada `divergent`), e só muda com outro
# arquivo (outra pasta load_id=) ou à força, pelo parâmetro `chaves`. `quarantined` vem dos
# registros de antes da staging com `divergent`. `error` volta: o erro pode ter passado.
FINAIS = ("converted", "quarantined")


def grupos(datasets: Iterable) -> list[str]:
    """Os grupos da DAG: a primeira pasta, no raw, dos dados cujo contrato aponta para ela."""
    return sorted({ds.folder.split("/")[0] for ds in datasets if ds.dag == DAG_ID})


def escolher(pedidos: Iterable[str], datasets: Iterable) -> list[str]:
    """Os grupos pedidos no parâmetro `grupos`; vazio quer dizer todos."""
    disponiveis = grupos(datasets)
    pedidos = {g.strip().strip("/") for g in pedidos or () if g and g.strip()}
    desconhecidos = sorted(pedidos - set(disponiveis))
    if desconhecidos:
        raise ValueError(
            f"grupo sem contrato desta DAG: {', '.join(desconhecidos)}; "
            f"os grupos são: {', '.join(disponiveis)}"
        )
    return sorted(pedidos) or disponiveis


def finalizadas(controle: Iterable[dict]) -> set[str]:
    """Chaves do raw cuja última conversão terminou (convertida ou em quarentena)."""
    ultimo: dict[str, str] = {}
    for rec in sorted(controle, key=lambda r: r["created_at"]):
        ultimo[rec["raw_key"]] = rec["status"]
    return {chave for chave, status in ultimo.items() if status in FINAIS}


def pendentes(
    chaves: Iterable[str],
    escolhidos: list[str],
    feitas: set[str],
    datasets: list,
    forcadas: Iterable[str] = (),
) -> tuple[list[str], list[str], int]:
    """(chaves a converter, erros, quantas ficaram de fora por não serem desta DAG).

    Só as cargas em pasta `load_id=` dos grupos escolhidos cujo contrato é desta DAG.
    `forcadas` troca a varredura por essas chaves, mesmo as que já terminaram.
    """
    prefixos = tuple(f"{RAW_PREFIX}{g}/" for g in escolhidos)

    def no_grupo(chave: str) -> bool:
        return chave.startswith(prefixos) and load_id_of(chave) is not None

    def da_dag(chave: str) -> bool:
        dataset = contract.match(chave, datasets)
        return no_grupo(chave) and dataset is not None and dataset.dag == DAG_ID

    forcadas = sorted(set(forcadas or ()))
    if forcadas:
        erros = [
            f"{c}: fora dos grupos escolhidos, sem pasta load_id= ou sem contrato desta DAG"
            for c in forcadas
            if not da_dag(c)
        ]
        return [c for c in forcadas if da_dag(c)], erros, 0
    candidatas = {c for c in chaves if no_grupo(c)}
    minhas = {c for c in candidatas if da_dag(c)}
    return sorted(minhas - feitas), [], len(candidatas - minhas)
