#!/usr/bin/env python3
"""Sugestões de descrição do OpenMetadata 2.x viram MR no GitLab do ministério.

Roda no agendamento do `.gitlab-ci.yml`. Para cada Task de descrição aberta no serviço:

    já entrou na hmg        encerra a Task (o sync publica a descrição)
    tem branch om-sugestao  espera a revisão do MR
    nova                    edita o YAML do dbt e abre o MR
    não dá para aplicar     encerra a Task com o motivo

O GitLab consulta o catálogo, e não o contrário: num alerta do OpenMetadata, o token
do gatilho do GitLab ficaria visível para qualquer usuário do catálogo. A Task é
encerrada, e não aprovada: aprovar gravaria o texto direto no OpenMetadata.

O texto sugerido vem de um usuário do catálogo: só entra no YAML, nunca em comando
nem na descrição do MR (o GitLab executaria linhas como `/approve`).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from html.parser import HTMLParser
from typing import Any

from aplicar_sugestao import RAIZ, SugestaoInvalida, aplicar, nome_da_tabela

BASE = "hmg"
BLOCOS = {"p", "br", "li", "div", "pre", "blockquote", "h1", "h2", "h3"}


class _Texto(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.partes: list[str] = []

    def handle_starttag(self, tag: str, attrs: Any) -> None:
        if tag in BLOCOS:
            self.partes.append(" ")

    def handle_data(self, data: str) -> None:
        self.partes.append(data)


def texto_puro(valor: str) -> str:
    """O editor da 2.x envia HTML (`<p>texto</p>`); a descrição no dbt é texto."""
    if not valor.lstrip().startswith("<"):
        return " ".join(valor.split())
    leitor = _Texto()
    leitor.feed(valor)
    leitor.close()
    return " ".join("".join(leitor.partes).split())


def ler_task(task: dict[str, Any]) -> dict[str, Any]:
    """O que a Task pede para mudar; SugestaoInvalida se não for descrição de tabela."""
    carga, ativo = task.get("payload") or {}, task.get("about") or {}
    campo = re.fullmatch(r"(?:columns::(\w+)::)?description", carga.get("fieldPath") or "")
    if ativo.get("type") != "table" or not campo:
        raise SugestaoInvalida("só descrição de tabela ou de coluna é aceita")
    return {
        "tabela": nome_da_tabela(ativo["fullyQualifiedName"]),
        "coluna": campo[1],
        "sugestao": texto_puro(carga.get("newDescription") or ""),
        "autor": re.sub(r"[^\w.-]", "", (task.get("createdBy") or {}).get("name") or ""),
    }


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=RAIZ, check=True, stdout=subprocess.PIPE, text=True
    ).stdout


def chamar_om(metodo: str, rota: str, **parametros: Any) -> dict[str, Any]:
    pedido = urllib.request.Request(
        f"{os.environ['OM_HOST'].rstrip('/')}/api/v1/{rota}?{urllib.parse.urlencode(parametros)}",
        method=metodo,
        headers={"Authorization": f"Bearer {os.environ['OM_TOKEN']}"},
    )
    with urllib.request.urlopen(pedido, timeout=30) as resposta:
        return json.load(resposta)


def encerrar(task: dict[str, Any], motivo: str) -> None:
    chamar_om("POST", f"tasks/{task['id']}/close", comment=motivo)
    print(f"{task['taskId']} encerrada: {motivo}")


def abrir_mr(task: dict[str, Any], branch: str) -> None:
    pedido = ler_task(task)
    arquivo = aplicar(pedido["tabela"], pedido["coluna"], pedido["sugestao"])
    if not git("status", "--porcelain", "--", str(arquivo)):
        raise SugestaoInvalida("o texto é igual ao que já está no git")
    alvo = ".".join(filter(None, (pedido["tabela"], pedido["coluna"])))
    git("add", "--", str(arquivo))
    git(
        *("-c", "user.name=om-sugestoes", "-c", "user.email=om-sugestoes@noreply"),
        *("commit", "-q", "-m", f"docs(dbt): descrição de {alvo} ({task['taskId']})"),
        *("-m", f"Sugestão feita no OpenMetadata por {pedido['autor']} em `{alvo}`."),
    )
    git(
        *("push", "-o", "merge_request.create", "-o", "merge_request.target=hmg"),
        *("-o", "merge_request.remove_source_branch", "origin", f"HEAD:refs/heads/{branch}"),
    )
    print(f"{task['taskId']}: MR aberto")


def main() -> int:
    remoto = "{CI_SERVER_PROTOCOL}://oauth2:{MIRROR_TOKEN}@{CI_SERVER_FQDN}/{CI_PROJECT_PATH}.git"
    git("remote", "set-url", "origin", remoto.format(**os.environ))
    base = git("rev-parse", "HEAD").strip()
    titulos = git("log", "--format=%s")
    branches = git("ls-remote", "--heads", "origin", "om-sugestao/*")
    # shortcut: até 100 Tasks abertas por execução; as demais entram nas seguintes
    abertas = chamar_om(
        *("GET", "tasks"),
        status="Open",
        type="DescriptionUpdate",
        aboutService=os.environ.get("OM_SERVICO", "Cidades"),
        fields="about,payload,createdBy",
        limit=100,
    )["data"]
    print(f"{len(abertas)} sugestão(ões) aberta(s)")
    falhas = 0
    for task in abertas:
        branch = f"om-sugestao/{task['taskId']}"
        try:
            if f"({task['taskId']})" in titulos:
                encerrar(task, "Aprovada no GitLab; chega ao catálogo na próxima sincronização.")
            elif f"refs/heads/{branch}\n" in branches:
                print(f"{task['taskId']}: MR em revisão")
            else:
                try:
                    abrir_mr(task, branch)
                except SugestaoInvalida as erro:
                    encerrar(task, f"Sugestão não aplicada: {erro}.")
        except urllib.error.HTTPError as erro:
            print(f"{task['taskId']}: o OpenMetadata respondeu {erro.code} ao encerrar")
            falhas += 1
        git("checkout", "-q", "-f", "--detach", base)
        git("clean", "-fdq", "--", "dbt")
    return min(falhas, 1)


if __name__ == "__main__":
    raise SystemExit(main())
