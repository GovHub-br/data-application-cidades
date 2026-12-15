import csv
import io
import logging
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from botocore.config import Config
from botocore.exceptions import ClientError

from plugins.datalake import contract, legacy
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.keys import LAKE_ROOT, RAW_PREFIX, load_id_of
from plugins.datalake.sftp import (
    INGEST_PREFIX,
    MASKING_PREFIX,
    SUPPORTED,
    landed_id,
    mirror,
    walk,
)
from plugins.datalake.tasks import CONTROL_PREFIX, read_rows

# Os mesmos logins, pastas e retry da sftp_ingest_dag (tests/test_sftp_conferencia.py confere).
# Copiados: importar o arquivo de outra DAG registraria aquela DAG aqui também.
LOGINS = {
    "fabrica": ("sftp_mcid", ("/home/fabrica/Analise_SNH", "/home/fabrica/GEFUS"), ""),
    "geavo": ("sftp_geavo", ("/home/caixa.geavo/GEAVO",), "/home/caixa.geavo"),
}
LAKE_CONN = "aws_default"
LAKE_CLIENT = Config(retries={"mode": "legacy", "max_attempts": 10})
SAIDA_PREFIX = f"{LAKE_ROOT}_controle/conferencia/"

NA_STAGING = "ok: na staging"
DUPLICADO = "ok: duplicado de outro já ingerido"
ZIP_VAZIO = "ok: zip sem arquivo aproveitável"
NUNCA_BAIXADO = "nunca baixado"
CANAL_MANUAL = "só pelo canal manual (raw sem load_id)"
VERSAO_NOVA = "versão nova ainda não baixada"
ERRO_BAIXAR = "erro ao baixar"
RECUSADO = "recusado: pedir reenvio à CAIXA"
SEM_SUPORTE = "formato sem suporte"
QUARENTENA = "quarentena: diverge do contrato"
SEM_CONTRATO = "só na raw: sem contrato"
JA_INGERIDO = "ok: já ingerido em outra pasta (movido no SFTP)"
DUPLICATA_REMOVIDA = "ok: duplicata removida da raw (o conteúdo está em outra chave)"
SUPERADO = "ok: superado por um arquivo mais recente (sem conversão)"
FALTA_CONVERTER = "na raw, com contrato, sem conversão"
ERRO_CONVERTER = "erro na conversão"
FORA_DA_RAW = "ingerido, mas fora da raw"
CONTROLE_ANTIGO = "ingerido pelo controle antigo, fora da raw nesta chave"
# Só o que precisa baixar de novo vai para o `files` da sftp_ingest_dag. "Na raw, com contrato,
# sem conversão" e "erro na conversão" a sftp_ingest_dag converte sozinha na execução seguinte.
REPROCESSAR = (FORA_DA_RAW,)
SEM_LISTA = (
    NA_STAGING,
    DUPLICADO,
    ZIP_VAZIO,
    SEM_CONTRATO,
    SUPERADO,
    DUPLICATA_REMOVIDA,
    JA_INGERIDO,
)  # no log, só os totais por série


def _entrega(chave: str) -> str:
    """A chave até o arquivo entregue: os membros de um zip têm a mesma entrega."""
    achado = re.match(r"(.*/load_id=[^/]+/[^/]+)", chave)
    return achado.group(1) if achado else chave


def _conversao(chaves, registros, datasets) -> tuple[str, str]:
    """(situação, detalhe) de uma entrega que está na raw."""
    for status, nome in (("error", ERRO_CONVERTER), ("quarantined", QUARENTENA)):
        erros = [r for r in registros if r["status"] == status]
        if erros:
            return nome, erros[0]["error_message"] or ""
    # com contrato e sem linha final, a sftp_ingest_dag ainda vai converter; sem contrato o
    # arquivo fica só na raw (o contrato pode ter entrado depois dele)
    feitas = {r["raw_key"] for r in registros if r["status"] != "uncataloged"}
    if any(contract.match(k, datasets) for k in chaves if k not in feitas):
        return FALTA_CONVERTER, ""
    if any(r["status"] in ("converted", "skipped_already") for r in registros):
        return NA_STAGING, ""
    if any(r["status"] == "skipped_superseded" for r in registros):
        return SUPERADO, ""
    if feitas:
        return f"não convertido ({', '.join(sorted({r['status'] for r in registros}))})", ""
    return SEM_CONTRATO, ""


def _situacao(
    caminho, mtime, ingestoes, raw, conversoes, datasets, removidas=()
) -> tuple[str, str]:
    """(situação, detalhe) de um arquivo do SFTP, pelo controle e pela listagem da raw."""
    if Path(caminho).suffix.lower() not in SUPPORTED:
        return SEM_SUPORTE, ""
    linhas = [r for r in ingestoes.get(caminho, []) if r["file_mtime"] is not None]
    atuais = [r for r in linhas if int(r["file_mtime"].timestamp()) == mtime]
    if not atuais:
        if linhas:
            return VERSAO_NOVA, ""
        manual = f"{RAW_PREFIX}{mirror(caminho)}/{Path(caminho).name}"
        return (CANAL_MANUAL if manual in raw else NUNCA_BAIXADO), ""
    ultima = max(atuais, key=lambda r: r["finished_at"])
    pousos = [r for r in atuais if r["status"] == "success"]
    if not pousos and ultima["status"] == "moved":  # vale o que foi feito do arquivo de origem
        origem = (ultima["error_message"] or "").removeprefix("mesmo arquivo de ")
        situacao, detalhe = _situacao(
            origem, mtime, ingestoes, raw, conversoes, datasets, removidas
        )
        return (FORA_DA_RAW, detalhe) if situacao == FORA_DA_RAW else (JA_INGERIDO, origem)
    if not pousos:
        nomes = {
            "error": ERRO_BAIXAR,
            "rejected": RECUSADO,
            "duplicate": DUPLICADO,
            "moved": JA_INGERIDO,
        }
        return nomes.get(ultima["status"], ultima["status"]), ultima["error_message"] or ""
    chave = max(pousos, key=lambda r: r["finished_at"])["minio_key"]
    if not chave:
        return ZIP_VAZIO, ""
    entrega = _entrega(chave)
    if entrega not in raw:
        if entrega in removidas:  # a cópia foi apagada na limpeza: o conteúdo segue na raw
            return DUPLICATA_REMOVIDA, entrega
        # sem load_id, a linha veio do controle antigo: o arquivo pode estar em outra chave
        return (FORA_DA_RAW if load_id_of(chave) else CONTROLE_ANTIGO), entrega
    return _conversao(raw[entrega], conversoes.get(entrega, []), datasets)


def conferir(arquivos, ingestao, conversao, chaves_raw, datasets, masking=()) -> list[dict]:
    """Uma linha por arquivo do SFTP: situacao, arquivo, data (no SFTP) e detalhe."""
    ingestoes, raw = defaultdict(list), defaultdict(list)
    for r in ingestao:
        # o controle antigo gravava o membro de zip como `<zip>@<membro>`
        ingestoes[r["sftp_path"].split("@")[0]].append(r)
    for chave in chaves_raw:
        raw[_entrega(chave)].append(chave)
    # só a última tentativa de cada chave da raw: as saídas dela têm o mesmo created_at, e a
    # chave da staging não serve para comparar, porque o registro de erro não tem
    ultima: dict = {}
    for r in conversao:
        ultima[r["raw_key"]] = max(ultima.get(r["raw_key"], r["created_at"]), r["created_at"])
    conversoes = defaultdict(list)
    for r in conversao:
        if r["created_at"] == ultima[r["raw_key"]]:
            conversoes[_entrega(r["raw_key"])].append(r)
    em_raw = set(chaves_raw)
    na_raw = {
        landed_id(r["minio_key"], r["masked_hash"]) for r in masking if r["minio_key"] in em_raw
    }
    pousados = defaultdict(set)  # entrega -> (conteúdo, nome) que pousaram nela
    for r in masking:
        pousados[_entrega(r["minio_key"])].add(landed_id(r["minio_key"], r["masked_hash"]))
    removidas = {e for e, hs in pousados.items() if e not in raw and hs <= na_raw}
    linhas = []
    for caminho, _, mtime in sorted(arquivos):
        situacao, detalhe = _situacao(
            caminho, mtime, ingestoes, raw, conversoes, datasets, removidas
        )
        data = datetime.fromtimestamp(mtime, timezone.utc).date().isoformat()
        linhas.append({"situacao": situacao, "arquivo": caminho, "data": data, "detalhe": detalhe})
    return linhas


def _ordem_dbt(chave: str) -> tuple:
    return legacy._name(chave), load_id_of(chave)


def _a_apagar(chave, tamanho, saidas, tamanho_staging) -> list[tuple]:
    """A chave da raw e os Parquets da staging que ela gerou e ainda existem."""
    existentes = [(s, tamanho_staging(s)) for s in sorted(saidas.get(chave, ()))]
    return [("raw", chave, tamanho), *(("staging", s, b) for s, b in existentes if b is not None)]


def duplicatas(masking, chaves_raw: dict, conversao, tamanho_staging) -> dict:
    """O que apagar da raw e da staging: o mesmo conteúdo pousado em mais de uma chave.

    Agrupa pelo nome do arquivo e pelo hash do arquivo POUSADO (`masked_hash` do masking_log), que
    pega o mesmo membro em zips diferentes e o mesmo conteúdo em formatos diferentes, mas nunca
    uma remessa de outro nome. Só chaves `load_id=` que ainda estão na raw (`chaves_raw`: chave
    -> bytes). Mantém a que vence na ordem do dbt (maior nome, depois a carga mais nova: é a que
    tem staging); as outras vão para
    APAGAR, cada uma com o Parquet da staging que a linha `converted` aponta
    (`tamanho_staging(chave)` -> bytes, ou None se o objeto não existe). Um grupo que tem uma
    chave antiga (sem `load_id=`) não indica nada para apagar: só conta em `antigas`.
    Devolve {"grupos": [{"hash", "manter": (chave, bytes), "apagar": [(camada, chave, bytes)]}],
    "antigas": N}. Só metadado; a DAG não apaga nada.
    """
    grupos = defaultdict(set)
    for r in masking:
        if r["masked_hash"] and r["minio_key"] in chaves_raw:
            grupos[landed_id(r["minio_key"], r["masked_hash"])].add(r["minio_key"])
    saidas = defaultdict(set)
    for r in conversao:
        if r["status"] == "converted" and r["staging_key"]:
            saidas[r["raw_key"]].add(r["staging_key"])
    resultado, antigas = [], 0
    for h, chaves in sorted(grupos.items()):
        if len(chaves) < 2:
            continue
        # a que vence na ordem do dbt (nome, depois a carga) é a que tem staging: fica
        novas = sorted((c for c in chaves if load_id_of(c)), key=_ordem_dbt, reverse=True)
        if len(novas) < len(chaves):  # há uma chave antiga: a limpeza dela é outra
            antigas += len(novas)
            continue
        apagar = [
            x for c in novas[1:] for x in _a_apagar(c, chaves_raw[c], saidas, tamanho_staging)
        ]
        resultado.append(
            {"hash": h.split(":")[0], "manter": (novas[0], chaves_raw[novas[0]]), "apagar": apagar}
        )
    return {"grupos": resultado, "antigas": antigas}


def csv_duplicatas(info: dict) -> str:
    """O CSV da limpeza: hash, acao (manter|apagar), camada (raw|staging), chave, bytes."""
    saida = io.StringIO()
    escritor = csv.writer(saida, lineterminator="\n")
    escritor.writerow(["hash", "acao", "camada", "chave", "bytes"])
    for g in info["grupos"]:
        escritor.writerow([g["hash"], "manter", "raw", *g["manter"]])
        escritor.writerows([g["hash"], "apagar", *x] for x in g["apagar"])
    return saida.getvalue()


def relatorio(linhas: list[dict], falhas: list[str], repetidos: dict | None = None) -> str:
    """O texto do log: totais, séries, arquivos que pedem atenção e o `files` para reprocessar."""
    texto = [f"Arquivos no SFTP: {len(linhas)}"]
    texto += [f"NÃO LISTADO (a conferência está incompleta): {f}" for f in falhas]
    texto += [f"{n:6}  {s}" for s, n in Counter(x["situacao"] for x in linhas).most_common()]

    series = defaultdict(list)
    for x in (x for x in linhas if x["situacao"] != JA_INGERIDO):  # movidos: já contam na origem
        nome = re.sub(r"\d{4,}(_\d\d_\d\d)?", "#", Path(x["arquivo"]).name)
        series[(str(Path(x["arquivo"]).parent), nome)].append(x)
    texto += ["", "POR SÉRIE (pasta/série | na staging/no SFTP | mais novo na staging/no SFTP)"]
    for (pasta, nome), itens in sorted(series.items()):
        datas = [x["data"] for x in itens if x["situacao"] == NA_STAGING]
        texto.append(
            f"{pasta}/{nome} | {len(datas)}/{len(itens)} | "
            f"{max(datas, default='nenhum')}/{max(x['data'] for x in itens)}"
        )

    for situacao in sorted({x["situacao"] for x in linhas} - set(SEM_LISTA)):
        itens = [x for x in linhas if x["situacao"] == situacao]
        texto += ["", f"{situacao.upper()}: {len(itens)}"]
        texto += [f"  {x['data']} {x['arquivo']} {x['detalhe']}".rstrip() for x in itens]

    repetidos = repetidos or {"grupos": [], "antigas": 0}
    texto += ["", f"Duplicatas na raw: {len(repetidos['grupos'])} conteúdo(s) em mais de uma chave"]
    total = 0
    for g in repetidos["grupos"]:
        soma = sum(x[2] for x in g["apagar"])
        total += soma
        texto.append(f"  md5 {g['hash']}: MANTER {g['manter'][0]} ({g['manter'][1]} bytes)")
        texto += [f"    APAGAR {c} {k} ({b} bytes)" for c, k, b in g["apagar"]]
        texto.append(f"    a apagar neste grupo: {soma} bytes")
    if repetidos["grupos"]:
        texto.append(
            f"  total a apagar: {total} bytes (lista em {SAIDA_PREFIX}<run>/duplicatas.csv)"
        )
    if repetidos["antigas"]:
        texto.append(
            f"  {repetidos['antigas']} chaves novas com o mesmo conteúdo de uma chave antiga "
            "(sem load_id); não indicadas para apagar"
        )

    refazer = [x["arquivo"] for x in linhas if x["situacao"] in REPROCESSAR]
    if refazer:
        texto += ["", "PARA REPROCESSAR: dispare a sftp_ingest_dag com estes caminhos no `files`,"]
        texto += ["um por linha", *refazer]
    if any(x["situacao"] in (FALTA_CONVERTER, ERRO_CONVERTER) for x in linhas):
        texto += [
            "",
            "A sftp_ingest_dag converte a raw pendente na próxima execução (ou dispare-a).",
        ]
    return "\n".join(texto)


@dag(
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Lucas Bottino", "retries": 0},
    tags=["sftp", "mcid", "cidades", "data-lake", "conferencia"],
)
def sftp_conferencia_dag() -> None:
    """O que está no SFTP e não chegou à staging. Disparo manual, só leitura.

    Lista as pastas da `sftp_ingest_dag` sem baixar nada, lê o controle da ingestão e da
    conversão (snh/_controle/) e a listagem da raw, e só grava o CSV de duplicatas em snh/_controle/conferencia/. O resultado
    sai no log da task `conferir_sftp`: os totais por situação, cada série com o mais novo do SFTP
    e da staging, os arquivos que pedem atenção, o que apagar da raw e da staging (o mesmo conteúdo pousado em mais de uma chave, também gravado
    em `snh/_controle/conferencia/<run>/duplicatas.csv`; a DAG não apaga nada) e a lista pronta (um caminho por linha) para o param `files` da
    `sftp_ingest_dag`. Só nomes, datas e status, nunca dado.

    A task falha, depois de escrever o relatório, se alguma pasta não pôde ser listada.
    """

    @task(execution_timeout=timedelta(hours=1))
    @fail_fast_on_missing_config
    def conferir_sftp() -> None:
        base = S3Hook(aws_conn_id=LAKE_CONN).conn_config.botocore_config
        # a Config dada ao hook substitui a do Extra da Connection: mescla, para manter o resto
        lake = S3Hook(
            aws_conn_id=LAKE_CONN, config=base.merge(LAKE_CLIENT) if base else LAKE_CLIENT
        )
        bucket = Variable.get("lake_bucket")
        arquivos, falhas = [], []
        for conn_id, pastas, root in LOGINS.values():
            for pasta in pastas:
                try:  # uma pasta sem acesso não esconde as outras
                    sftp = SFTPHook(ssh_conn_id=conn_id)
                    with sftp.get_managed_conn():
                        achados = list(walk(sftp, pasta.removeprefix(root) or "/"))
                    arquivos += [(root + p, tamanho, mtime) for p, tamanho, mtime in achados]
                except Exception as erro:  # noqa: BLE001 — vai para o relatório e falha no fim
                    falhas.append(f"{conn_id} {pasta}: {type(erro).__name__}: {erro}"[:500])
        ingestao = read_rows(lake, bucket, INGEST_PREFIX)
        client = lake.get_conn()
        chaves = {  # chave -> bytes, da própria listagem
            o["Key"]: o["Size"]
            for page in client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=f"{RAW_PREFIX}sftp/"
            )
            for o in page.get("Contents", [])
        }
        conversao, masking = (
            read_rows(lake, bucket, CONTROL_PREFIX),
            read_rows(lake, bucket, MASKING_PREFIX),
        )

        def tamanho_staging(chave):
            try:
                return client.head_object(Bucket=bucket, Key=chave)["ContentLength"]
            except ClientError as erro:
                if erro.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return None  # não existe: fica fora da lista
                raise

        linhas = conferir(arquivos, ingestao, conversao, chaves, contract.load(), masking)
        info = duplicatas(masking, chaves, conversao, tamanho_staging)
        logging.info("[sftp_conferencia_dag] relatório\n%s", relatorio(linhas, falhas, info))
        lake.load_string(
            csv_duplicatas(info),
            f"{SAIDA_PREFIX}{get_current_context()['run_id']}/duplicatas.csv",
            bucket,
            replace=True,
        )
        if falhas:
            raise AirflowFailException(
                "conferência incompleta: pasta do SFTP sem listagem; veja o relatório no log"
            )

    conferir_sftp()


dag_instance = sftp_conferencia_dag()
