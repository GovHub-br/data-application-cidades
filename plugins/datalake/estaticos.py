"""Dados estáticos: arquivos que chegam ao raw por upload e que a `dados_estaticos_dag` converte.

Dado estático não tem DAG de fonte (a planilha do boletim, os anexos de portarias): quem
entrega sobe o arquivo em `snh/raw/<grupo>/<tabela>/load_id=<UTC>/`, uma pasta por entrega,
e nada mais o levaria à staging. A DAG lista o raw dos grupos, pula o que já terminou e chama
o mesmo `transform` das outras DAGs, com o contrato. O `scripts/estaticos_para_staging.py`
faz o mesmo fora do Airflow, com estas funções e o mesmo controle.

O grupo é a primeira pasta do dado no raw, e os grupos são os dos contratos cujo `dag` é esta
DAG: um grupo novo nasce de um contrato novo, sem mexer aqui. Dentro do grupo, a DAG só pega o
arquivo cujo contrato é dela: a pasta `ibge/` é também da `ibge_ingest_dag`, e o arquivo sem
contrato (uma cópia guardada, por exemplo) fica no raw.
"""

from __future__ import annotations

import logging
from typing import Iterable, Optional

from plugins.datalake import contract
from plugins.datalake.keys import RAW_PREFIX, load_id_of
from plugins.datalake.tasks import (
    CONTROL_PREFIX,
    previous_rows,
    read_rows,
    record,
    summary,
    transform,
)

log = logging.getLogger(__name__)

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


def listar(
    hook, bucket: str, pedidos: Iterable[str], forcadas: Iterable[str], datasets
) -> tuple[dict, list[dict]]:
    """(listagem, itens): a listagem, {"keys": [...], "errors": [...]}, vai para o `relatorio`, e
    cada item, {"key", "previous_rows"}, para o `converter`.

    `pedidos` e `forcadas` são os parâmetros `grupos` e `chaves`; grupo sem contrato desta
    DAG levanta ValueError. O controle é o mesmo das outras DAGs, lido sempre do lake de
    verdade: o ensaio não grava nele, então não marca nada como feito. É lido uma vez só, aqui,
    como no `legacy.plan`: dele saem também as linhas da carga anterior de cada dado (a regra
    `max_row_variation`). Relido em cada `transform`, eram 34 leituras do controle inteiro por
    execução (~20 mil GETs em dev), e o gateway do lake do mcid responde 429 a essas rajadas.
    """
    escolhidos = escolher(pedidos, datasets)
    chaves = [c for g in escolhidos for c in hook.list_keys(bucket, f"{RAW_PREFIX}{g}/") or []]
    controle = read_rows(hook, bucket, CONTROL_PREFIX)
    keys, errors, de_fora = pendentes(chaves, escolhidos, finalizadas(controle), datasets, forcadas)
    anterior = previous_rows(None, "", controle)
    itens = [
        {"key": k, "previous_rows": anterior(contract.match(k, datasets), datasets)} for k in keys
    ]
    log.info(
        "grupos %s: %d chave(s) no raw, %d sem contrato desta DAG, %d a converter",
        escolhidos,
        len(chaves),
        de_fora,
        len(keys),
    )
    return {"keys": keys, "errors": errors}, itens


def converter(
    lake, hook, bucket: str, item: dict, execution_id: str, aplicar: bool, datasets: list
) -> list[dict]:
    """Um item do `listar` na staging; com `aplicar`, o resultado vai para o controle.

    `lake` é o que a conversão lê e grava (o `Lake` da DAG, o ClienteS3 do script), `hook` o
    do controle. Sem `aplicar`, a staging vai para snh/staging_dryrun/. Devolve de cada
    parquet só o que o `relatorio` usa.
    """
    recs = transform(
        lake, item["key"], execution_id, aplicar, datasets, lambda *_: item["previous_rows"]
    )
    if aplicar:
        record(hook, bucket, recs)
    return [
        {k: r.get(k) for k in ("raw_key", "status", "structural", "error_message")} for r in recs
    ]


def relatorio(listed: dict, convertidas: list) -> Optional[tuple[str, bool, bool]]:
    """(texto, se falhou, se merece um olhar) do resumo; None quando não havia nada novo.

    `convertidas` tem uma lista por carga convertida: a carga que falhou sem resultado conta
    como perdida e falha o resumo.
    """
    convertidas = list(convertidas or [])
    records = [rec for recs in convertidas for rec in recs]
    if not records and not any(listed.values()):
        return None
    body, failed, notable = summary(listed, records, len(listed["keys"]) - len(convertidas))
    # o `summary` fala de arquivos pousados (as outras DAGs baixam e pousam); aqui o arquivo já
    # estava no raw, e o número é o de cargas que a DAG pegou para converter
    body = body.replace("Arquivos pousados em raw", "Cargas do raw a converter", 1)
    return body, failed, notable
