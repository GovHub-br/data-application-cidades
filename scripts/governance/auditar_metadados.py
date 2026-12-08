#!/usr/bin/env python3
"""Audita cobertura e segurança de descrições YAML do dbt.

O auditor examina apenas metadados versionados; nunca abre tabelas, parquets
ou resultados de execução. Por padrão ele é informativo. Com ``--strict``,
falha se houver descrição ausente ou padrão impróprio para publicação.

Com ``--ouro`` audita só a camada de consumo, e com o contrato inteiro: além
da descrição do model e de cada coluna declarada, o `meta.documentacao`
(grão, chave, fonte, periodicidade e consumo — ver ``documentacao_dbt.py``).
"""

from __future__ import annotations

import argparse
import collections
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

import documentacao_dbt

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MODELS = ROOT / "dbt" / "mcid" / "models"
#: snapshots e seeds ficam FORA de `models/`. Varrer só models/ fazia o
#: auditor não enxergar o YAML deles e reportá-los como sem documentação.
DEFAULT_EXTRAS = (
    ROOT / "dbt" / "mcid" / "snapshots",
    ROOT / "dbt" / "mcid" / "seeds",
)
DEFAULT_MANIFEST = ROOT / "dbt" / "mcid" / "target" / "manifest.json"

RULES = {
    "exemplo": re.compile(r"\b(?:ex\.?|exemplo|por exemplo)\b", re.IGNORECASE),
    "mapeamento_literal": re.compile(r"\b\d+\s*=\s*[^\s]"),
    "caminho_tecnico": re.compile(
        r"(?:s3://|\braw/|\bstaging/|manual_conjuntura\.)", re.IGNORECASE
    ),
    # O catálogo descreve o DADO, não como ele foi produzido. Se algo é manual
    # ou automatizado, de que model veio ou por qual DAG passou, isso é assunto
    # do time de desenvolvimento e não é metadado de consumo.
    "linguagem_de_processo": re.compile(
        r"(?:\[MANUAL\]|\[AUTOMATIZADO\]|automatizad|\bmanual\b|\bdbt\b|pipeline"
        r"|ingest[ãa]o|\bDAG\b|\bscript\b|planilha|\.xlsx|parquet|MinIO"
        r"|\b(?:bronze|silver|gold)_\w+|\bref\(|bate exato|validad[oa] (?:vs|contra))",
        re.IGNORECASE,
    ),
}

#: Frases produzidas por `semantic_descriptions.py`, que preenche o vazio por
#: casamento de prefixo enquanto a descrição curada não existe. Elas não
#: descrevem o dado — "Atributo do indicador no contexto descrito pela tabela"
#: vale para qualquer coluna de qualquer tabela. Contá-las como documentação
#: fazia a cobertura de coluna aparecer como 92% quando a real era 32%.
TEXTO_GERADO = re.compile(
    r"^(?:Atributo do indicador no contexto descrito pela tabela"
    r"|Varia[çc][ãa]o do indicador conforme o recorte definido pela tabela"
    r"|Quantidade do fen[ôo]meno medido no per[íi]odo de refer[êe]ncia"
    r"|Valor monet[áa]rio do indicador no per[íi]odo de refer[êe]ncia"
    r"|Participa[çc][ãa]o ou varia[çc][ãa]o percentual no recorte definido pela tabela"
    r"|Total agregado do indicador no per[íi]odo de refer[êe]ncia"
    r"|Saldo do indicador no per[íi]odo de refer[êe]ncia"
    r"|Taxa associada ao indicador no per[íi]odo de refer[êe]ncia"
    r"|Medida de pre[çc]o ou custo no per[íi]odo de refer[êe]ncia"
    r"|R[óo]tulo do per[íi]odo de refer[êe]ncia da observa[çc][ãa]o"
    r"|Data que identifica o per[íi]odo de refer[êe]ncia da observa[çc][ãa]o"
    r"|Momento de ingest[ãa]o do registro no pipeline"
    r"|Schema \w+: camada)\.?$",
    re.IGNORECASE,
)


def efetiva(texto: str) -> bool:
    """Descrição que de fato documenta — nem vazia, nem texto de preenchimento."""
    return bool(texto) and not TEXTO_GERADO.match(texto)


@dataclass(frozen=True)
class Finding:
    path: Path
    resource: str
    field: str
    rule: str


def nos_do_manifesto(manifest: Path) -> dict[str, str]:
    """Inventário de models/seeds/snapshots, do manifesto do dbt.

    O auditor sozinho só enxerga o que está DECLARADO em YAML, e por isso
    reportava 100% de cobertura ignorando os models sem nenhuma entrada. O
    manifesto dá o denominador verdadeiro. Ele lista nomes e caminhos — é
    metadado de projeto, não conteúdo de tabela.
    """
    import json

    if not manifest.exists():
        return {}
    dados = json.loads(manifest.read_text(encoding="utf-8"))
    return {
        no["name"]: no.get("path", "")
        for no in dados.get("nodes", {}).values()
        if no.get("resource_type") in ("model", "seed", "snapshot")
    }


def load_yaml(path: Path) -> dict:
    content = yaml.safe_load(path.read_text(encoding="utf-8"))
    return content if isinstance(content, dict) else {}


def description(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def audit(root: Path) -> tuple[list[Finding], int, int]:
    findings: list[Finding] = []
    documented_resources = 0
    documented_columns = 0
    total_resources = 0
    total_columns = 0

    for path in sorted(root.rglob("*.yml")):
        document = load_yaml(path)
        for kind in ("models", "sources", "seeds", "snapshots"):
            for resource in document.get(kind, []) or []:
                name = str(resource.get("name", "<sem_nome>"))
                resource_id = f"{kind}.{name}"
                total_resources += 1
                text = description(resource.get("description"))
                if efetiva(text):
                    documented_resources += 1
                elif text:
                    findings.append(Finding(path, resource_id, "", "texto_de_preenchimento"))
                else:
                    findings.append(Finding(path, resource_id, "", "descricao_ausente"))
                findings.extend(check_text(path, resource_id, "", text))

                for column in resource.get("columns", []) or []:
                    column_name = str(column.get("name", "<sem_nome>"))
                    total_columns += 1
                    column_text = description(column.get("description"))
                    if efetiva(column_text):
                        documented_columns += 1
                    elif column_text:
                        findings.append(
                            Finding(path, resource_id, column_name, "texto_de_preenchimento")
                        )
                    else:
                        findings.append(
                            Finding(path, resource_id, column_name, "descricao_ausente")
                        )
                    findings.extend(check_text(path, resource_id, column_name, column_text))

    return (
        findings,
        (documented_resources, total_resources),
        (documented_columns, total_columns),
    )


def auditar_ouro(root: Path) -> dict[str, list[str]]:  # noqa: C901 - uma passada pelos YAML e SQL
    """Problemas de cada model da ouro; model sem problema fica de fora.

    A ouro é o que o painel e o catálogo mostram a quem não conhece o dado, e
    por isso é a única camada em que o contrato é exigido por inteiro.
    """
    achados: dict[str, list[str]] = {}
    declarados: set[str] = set()
    for path in sorted(root.rglob("*.yml")):
        if "ouro" not in path.relative_to(root).parts:
            continue
        for model in load_yaml(path).get("models", []) or []:
            nome = str(model.get("name", "<sem_nome>"))
            problemas: list[str] = []
            texto = description(model.get("description"))
            if not efetiva(texto):
                problemas.append("descricao_ausente")
            problemas += [f.rule for f in check_text(path, nome, "", texto)]

            colunas = model.get("columns", []) or []
            for coluna in colunas:
                nome_coluna = str(coluna.get("name", "<sem_nome>"))
                texto_coluna = description(coluna.get("description"))
                if not efetiva(texto_coluna):
                    problemas.append(f"coluna_{nome_coluna}_sem_descricao")
                problemas += [
                    f"coluna_{nome_coluna}_{f.rule}"
                    for f in check_text(path, nome, nome_coluna, texto_coluna)
                ]

            documentacao = documentacao_dbt.da_configuracao(model)
            problemas += documentacao_dbt.problemas(
                documentacao, {str(c.get("name")) for c in colunas}
            )
            for valor in documentacao_dbt.textos(documentacao or {}):
                problemas += [f"documentacao_{f.rule}" for f in check_text(path, nome, "", valor)]
            if problemas:
                achados[nome] = problemas
            declarados.add(nome)

    # Model da ouro sem nenhuma entrada em YAML não aparece no laço acima e
    # passaria pela catraca sem documentação alguma.
    for sql in sorted(root.rglob("*.sql")):
        if "ouro" in sql.relative_to(root).parts and sql.stem not in declarados:
            achados[sql.stem] = ["sem_entrada_yaml"]
    return achados


def relatar_ouro(root: Path, strict: bool) -> int:
    achados = auditar_ouro(root)
    for nome, problemas in sorted(achados.items()):
        print(f"{nome}: {', '.join(problemas)}")
    print(f"Models da ouro com pendência: {len(achados)}")
    return 1 if strict and achados else 0


def check_text(path: Path, resource: str, field: str, text: str) -> list[Finding]:
    return [
        Finding(path, resource, field, rule)
        for rule, pattern in RULES.items()
        if text and pattern.search(text)
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--models-root", type=Path, default=DEFAULT_MODELS)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--resumo", action="store_true", help="só os totais")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--ouro", action="store_true", help="só a ouro, com o contrato completo")
    args = parser.parse_args()

    if args.ouro:
        return relatar_ouro(args.models_root, args.strict)

    raizes = [args.models_root, *(extra for extra in DEFAULT_EXTRAS if extra.exists())]
    findings, recursos, colunas = _auditar_raizes(raizes)
    findings += _sem_entrada_yaml(raizes, args.manifest)
    _imprimir_totais(findings, recursos, colunas)
    if not args.resumo:
        _imprimir_achados(findings)
    return 1 if args.strict and findings else 0


def _auditar_raizes(raizes: list[Path]) -> tuple[list[Finding], tuple[int, int], tuple[int, int]]:
    """audit() de cada raiz, com os achados e as contagens somados."""
    findings: list[Finding] = []
    res_ok = res_tot = col_ok = col_tot = 0
    for raiz in raizes:
        f, (r, rt), (c, ct) = audit(raiz)
        findings += f
        res_ok, res_tot, col_ok, col_tot = res_ok + r, res_tot + rt, col_ok + c, col_tot + ct
    return findings, (res_ok, res_tot), (col_ok, col_tot)


def _sem_entrada_yaml(raizes: list[Path], manifest: Path) -> list[Finding]:
    """Nós que existem no projeto mas não têm sequer entrada em YAML."""
    declarados = set()
    caminhos = [caminho for raiz in raizes for caminho in raiz.rglob("*.yml")]
    for caminho in sorted(caminhos):
        doc = load_yaml(caminho)
        for tipo in ("models", "sources", "seeds", "snapshots"):
            for recurso in doc.get(tipo, []) or []:
                declarados.add(str(recurso.get("name", "")))
    inventario = nos_do_manifesto(manifest)
    sem_yaml = sorted(n for n in inventario if n not in declarados)
    if inventario:
        cobertos = len(inventario) - len(sem_yaml)
        print(
            f"Nós do projeto com entrada em YAML: {cobertos}/{len(inventario)} "
            f"({cobertos * 100 // len(inventario)}%)"
        )
    return [Finding(Path(inventario[n]), f"model.{n}", "", "sem_entrada_yaml") for n in sem_yaml]


def _pct(a: int, b: int) -> str:
    return f"{a * 100 // b}%" if b else "—"


def _imprimir_totais(
    findings: list[Finding], recursos: tuple[int, int], colunas: tuple[int, int]
) -> None:
    por_regra = collections.Counter(f.rule for f in findings)
    print(
        f"Recursos com descrição efetiva: {recursos[0]}/{recursos[1]} ({_pct(*recursos)})  ·  "
        f"Colunas: {colunas[0]}/{colunas[1]} ({_pct(*colunas)})"
    )
    print(
        "Achados por regra: "
        + (", ".join(f"{k}={v}" for k, v in por_regra.most_common()) or "nenhum")
    )


def _imprimir_achados(findings: list[Finding]) -> None:
    for finding in findings:
        location = finding.resource
        if finding.field:
            location += f".{finding.field}"
        # o caminho do manifesto já vem relativo ao projeto; só o dos YAMLs
        # é absoluto. Chamar relative_to nos dois quebrava a listagem inteira.
        try:
            caminho = finding.path.relative_to(ROOT)
        except ValueError:
            caminho = finding.path
        print(f"{caminho}: {location} — {finding.rule}")


if __name__ == "__main__":
    raise SystemExit(main())
