"""Coloca no raw do lake, no caminho padrão, os dados estáticos que estavam fora dele.

A lista do que vai e para onde é o migrar_estaticos_para_raw.yaml, ao lado: o registro de
como cada dado chegou ao lake. As origens são três: tabela que só existia no Postgres de dev,
arquivo solto no lake de dev e seed do dbt numa versão do git. Todas caem em
snh/raw/<destino>/load_id=<id>/<arquivo> (ADR-0005).

Roda em dois passos, para o mesmo arquivo ir ao lake de dev e ao do mcid:

- preparar: lê as origens (banco e lake de dev, git) e grava cada arquivo em --pasta,
  com o mesmo caminho do lake. Confere tudo: md5 do que veio do lake e do git; linhas,
  cabeçalho e ausência de coluna com dado pessoal no que veio do banco.
- enviar: sobe a pasta para o lake do ambiente. Sem --apply, só mostra o que faria. Antes
  de subir, confere de novo cada arquivo da pasta (md5 da lista, ou as linhas do banco).
  Nunca sobrescreve: arquivo que já está lá com o mesmo md5 é pulado, e com outro md5 é
  conflito. Um item com erro não para os outros; rodar de novo sobe só o que faltou.

As credenciais vêm do ambiente (DB_DW_*_MCID e DL_*), de um arquivo passado ao uv. O lake
de cada passo é o desse arquivo: o preparar usa o de dev, o enviar o do ambiente de destino.

    uv run --env-file .env python scripts/migrar_estaticos_para_raw.py preparar --pasta P
    uv run --env-file .env python scripts/migrar_estaticos_para_raw.py enviar --pasta P
    uv run --env-file .env python scripts/migrar_estaticos_para_raw.py enviar --pasta P --apply
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional, Protocol

import yaml

RAIZ = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(RAIZ), str(RAIZ / "scripts")]
from plugins.datalake.keys import LEGACY_PREFIXES, raw_key  # noqa: E402

LISTA = Path(__file__).with_suffix(".yaml")
ORIGENS = ("banco", "lake", "repositorio")
_LOAD_ID = re.compile(r"\d{8}T\d{6}Z")


@dataclass(frozen=True)
class Item:
    origem: str  # banco | lake | repositorio
    fonte: str  # schema.tabela, chave antiga no lake ou caminho no repositório
    chave: str  # onde fica no raw
    md5: Optional[str] = None  # lake e repositorio: o conteúdo esperado
    linhas: Optional[int] = None  # banco: a contagem do dia da exportação
    commit: Optional[str] = None  # repositorio
    liberadas: tuple[str, ...] = ()  # banco: falso positivo da regra de dado pessoal


def _chave(destino: str, arquivo: str, load: str) -> str:
    if not _LOAD_ID.fullmatch(load):
        raise ValueError(f"{destino}: load_id {load!r} fora do formato 20261211T000000Z")
    if destino.startswith("snh/") or "load_id=" in destino:
        raise ValueError(f"{destino}: o destino é só a pasta da fonte, sem snh/raw/ e load_id")
    return raw_key(destino, arquivo, load)


def plano(lista: dict) -> list[Item]:
    """Os itens da lista, com a chave do raw de cada um; recusa lista com chave repetida."""
    banco = lista.get("banco") or {}
    itens = [
        Item(
            "banco",
            t["tabela"],
            _chave(
                t["destino"],
                t.get("arquivo") or f"{t['destino'].rsplit('/', 1)[-1]}.csv",
                t.get("load_id") or banco["load_id"],
            ),
            linhas=t["linhas"],
            liberadas=tuple(t.get("colunas_sem_dado_pessoal") or ()),
        )
        for t in banco.get("tabelas") or []
    ]
    itens += [
        Item(
            "lake",
            a["origem"],
            _chave(a["destino"], a["origem"].rsplit("/", 1)[-1], a["load_id"]),
            md5=a["md5"],
        )
        for a in lista.get("lake") or []
    ]
    itens += [
        Item(
            "repositorio",
            s["caminho"],
            _chave(s["destino"], s["caminho"].rsplit("/", 1)[-1], s["load_id"]),
            md5=s["md5"],
            commit=s["commit"],
        )
        for s in lista.get("repositorio") or []
    ]
    vistas: set[str] = set()
    for item in itens:
        if item.chave in vistas:
            raise ValueError(f"chave repetida na lista: {item.chave}")
        if item.chave.startswith(LEGACY_PREFIXES):
            # a lake_transform_dag varre esses prefixos e converteria sem contrato
            raise ValueError(f"{item.chave}: destino dentro de um canal legado")
        vistas.add(item.chave)
    return itens


def md5(dados: bytes) -> str:
    return hashlib.md5(dados).hexdigest()


def _ler_csv(dados: bytes) -> tuple[list[str], int]:
    """(cabeçalho, linhas de dado); um campo com quebra de linha conta como uma linha só."""
    leitor = csv.reader(io.StringIO(dados.decode("utf-8"), newline=""))
    cabecalho = next(leitor, [])
    return cabecalho, sum(1 for _ in leitor)


def conferir_csv(
    dados: bytes,
    colunas: list[str],
    linhas: Optional[int],
    total: int,
    liberadas: tuple[str, ...] = (),
) -> None:
    """A exportação do banco: cabeçalho, linhas e nenhuma coluna que o mascaramento pegaria."""
    cabecalho, n = _ler_csv(dados)
    if cabecalho != colunas:
        raise ValueError(f"cabeçalho {cabecalho} diferente das colunas {colunas}")
    if n != total:
        raise ValueError(f"{n} linhas no CSV, {total} na tabela")
    if linhas is not None and n != linhas:
        raise ValueError(f"{n} linhas, a lista diz {linhas}: a tabela mudou desde a lista")
    # o mcid não mascara esses dados, e o dev mascara com outra chave: dado pessoal não vai.
    # Import aqui: o config do mascaramento carrega o .env da raiz, e no enviar ele
    # completaria o arquivo de ambiente do mcid com as variáveis do dev.
    from mascaramento.regras import classificar

    alvos = [a for a in classificar(colunas, None)[0] if a["column"] not in liberadas]
    if alvos:
        nomes = ", ".join(a["column"] for a in alvos)
        raise ValueError(f"coluna com dado pessoal ({nomes}): passa pelo mascaramento")


def exportar_tabela(conn, tabela: str) -> tuple[bytes, list[str], int]:
    """SELECT * em CSV UTF-8 com cabeçalho, numa ordem fixa para o md5 repetir."""
    from psycopg2 import sql

    nome = sql.Identifier(*tabela.split("."))
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(nome))
        colunas = [d.name for d in cur.description]
        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(nome))
        total = cur.fetchone()[0]
        copia = sql.SQL(
            "COPY (SELECT * FROM {} t ORDER BY t::text) TO STDOUT "
            "WITH (FORMAT csv, HEADER, ENCODING 'UTF8')"
        ).format(nome)
        saida = io.BytesIO()
        cur.copy_expert(copia.as_string(conn), saida)
    return saida.getvalue(), colunas, total


class Lake(Protocol):
    def existe(self, chave: str) -> bool: ...
    def ler(self, chave: str) -> bytes: ...
    def gravar(self, chave: str, dados: bytes) -> None: ...


class LakeS3:
    """O lake do ambiente, pelo ClienteS3 (DL_ENDPOINT, DL_ACCESS_KEY, DL_SECRET_KEY, DL_BUCKET)."""

    def __init__(self):
        from plugins.cliente_s3 import ClienteS3

        self.cliente = ClienteS3()
        self.bucket = self.cliente.bucket
        self.onde = f"{self.bucket} em {self.cliente.s3.meta.endpoint_url}"

    def existe(self, chave: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.cliente.s3.head_object(Bucket=self.bucket, Key=chave)
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def ler(self, chave: str) -> bytes:
        return self.cliente.s3.get_object(Bucket=self.bucket, Key=chave)["Body"].read()

    def gravar(self, chave: str, dados: bytes) -> None:
        self.cliente.put_object(chave, dados)


def preparar(itens: list[Item], pasta: Path, ler: dict[str, Callable[[Item], bytes]]) -> int:
    """Grava cada item em pasta/<chave>, conferido; devolve quantos falharam."""
    erros = 0
    for item in itens:
        destino = pasta / item.chave
        try:
            dados = ler[item.origem](item)
            if item.md5 and md5(dados) != item.md5:
                raise ValueError(f"md5 {md5(dados)}, a lista diz {item.md5}")
        except Exception as exc:  # noqa: BLE001 - um item ruim não para os outros
            erros += 1
            # o arquivo de uma rodada anterior não fica para o enviar subir sem conferência
            destino.unlink(missing_ok=True)
            print(f"  ERRO  {item.fonte}: {exc}")
            continue
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(dados)
        print(f"  ok    {item.fonte} -> {item.chave}")
    return erros


def conferir_local(item: Item, dados: bytes) -> None:
    """O arquivo da pasta antes de subir: o md5 da lista, ou as linhas da exportação do banco.

    Não repete a regra de dado pessoal: o config do mascaramento leria o .env da raiz, que é
    o de dev, e o enviar roda também com o arquivo de ambiente do mcid.
    """
    if item.md5 and md5(dados) != item.md5:
        raise ValueError(f"md5 {md5(dados)} na pasta, a lista diz {item.md5}")
    if item.linhas is not None:
        n = _ler_csv(dados)[1]
        if n != item.linhas:
            raise ValueError(f"{n} linhas na pasta, a lista diz {item.linhas}")


def _enviar_item(item: Item, pasta: Path, lake: Lake, aplicar: bool) -> tuple[str, str]:
    """(situação, mensagem) de um item; o que der errado sobe como exceção."""
    local = pasta / item.chave
    if not local.exists():
        return "erro", f"não está em {pasta} (rode o preparar)"
    dados = local.read_bytes()
    conferir_local(item, dados)
    if lake.existe(item.chave):
        if md5(lake.ler(item.chave)) == md5(dados):
            return "ja_esta", ""
        return "conflito", "já existe com outro conteúdo, não sobrescrevo"
    if not aplicar:
        return "enviaria", ""
    lake.gravar(item.chave, dados)
    if md5(lake.ler(item.chave)) != md5(dados):
        return "erro", "o lake devolveu outro conteúdo"
    return "enviado", ""


def enviar(itens: list[Item], pasta: Path, lake: Lake, aplicar: bool) -> dict[str, int]:
    """Sobe o que falta e confere relendo; nunca sobrescreve. Devolve a contagem por situação.

    Um item com erro (arquivo fora da lista, rede, permissão) não para os outros: rodar de
    novo sobe só o que faltou, e o que já subiu aparece como "já está".
    """
    rotulos = {"enviado": "enviado", "enviaria": "enviaria", "ja_esta": "já está"}
    rotulos |= {"conflito": "CONFLITO", "erro": "ERRO"}
    contagem = dict.fromkeys(rotulos, 0)
    for item in itens:
        try:
            situacao, mensagem = _enviar_item(item, pasta, lake, aplicar)
        except Exception as exc:  # noqa: BLE001 - um item ruim não para os outros
            situacao, mensagem = "erro", str(exc)
        contagem[situacao] += 1
        print(f"  {rotulos[situacao]:<9} {item.chave}" + (f": {mensagem}" if mensagem else ""))
    return contagem


def _conectar_banco():
    import psycopg2

    conn = psycopg2.connect(
        host=os.environ["DB_DW_HOST_MCID"],
        port=int(os.environ.get("DB_DW_PORT_MCID", 5432)),
        user=os.environ["DB_DW_USER_MCID"],
        password=os.environ["DB_DW_PASSWORD_MCID"],
        dbname=os.environ["DB_DW_DBNAME_MCID"],
    )
    conn.set_session(readonly=True)
    return conn


def _ler_git(item: Item) -> bytes:
    return subprocess.run(
        ["git", "show", f"{item.commit}:{item.fonte}"], cwd=RAIZ, capture_output=True, check=True
    ).stdout


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("passo", choices=("preparar", "enviar"))
    parser.add_argument("--pasta", type=Path, required=True, help="onde ficam os arquivos")
    parser.add_argument("--apply", action="store_true", help="enviar: grava no lake")
    args = parser.parse_args()

    itens = plano(yaml.safe_load(LISTA.read_text(encoding="utf-8")))
    print(
        f"{len(itens)} arquivos na lista: "
        + ", ".join(f"{sum(i.origem == o for i in itens)} de {o}" for o in ORIGENS)
    )
    lake = LakeS3()

    if args.passo == "preparar":
        print(f"origens: banco {os.environ['DB_DW_HOST_MCID']}, lake {lake.onde}")
        conn = _conectar_banco()

        def _ler_banco(item: Item) -> bytes:
            dados, colunas, total = exportar_tabela(conn, item.fonte)
            conferir_csv(dados, colunas, item.linhas, total, item.liberadas)
            return dados

        try:
            erros = preparar(
                itens,
                args.pasta,
                {"banco": _ler_banco, "lake": lambda i: lake.ler(i.fonte), "repositorio": _ler_git},
            )
        finally:
            conn.close()
        print(f"{len(itens) - erros} prontos em {args.pasta}, {erros} com erro")
        sys.exit(1 if erros else 0)

    print(f"destino: {lake.onde}" + ("" if args.apply else " (simulação: use --apply)"))
    contagem = enviar(itens, args.pasta, lake, args.apply)
    print(", ".join(f"{k}: {v}" for k, v in contagem.items()))
    sys.exit(1 if contagem["conflito"] or contagem["erro"] else 0)


if __name__ == "__main__":
    main()
