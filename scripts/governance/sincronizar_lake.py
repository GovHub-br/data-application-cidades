#!/usr/bin/env python3
r"""Publica fontes declaradas do data lake no OpenMetadata e liga-as à Bronze.

Sem isto o grafo de linhagem começa na Bronze e o parquet aparece do nada: o
consumidor vê o número, mas não vê de onde ele veio. O caminho já está
declarado no repo há tempo — `meta.caminho` em `sources.yml`, resolvido pela
macro `fonte_lake` —, só nunca tinha sido publicado.

O que é publicado: existência e topologia — bucket, camada, prefixo, padrão de
arquivo parquet e a aresta padrão -> tabela Bronze. Os curingas de `sources.yml`
são publicados como fontes lógicas; não há expansão nem leitura de objetos.
Nunca conteúdo, contagem de linhas ou amostra. O serviço é registrado SEM
credencial: o lake entra para catálogo e linhagem, não para ingestão nativa.

De onde sai cada coisa:

    governance/servicos.yml   semântica do serviço, do bucket e dos prefixos
    models/*/sources.yml      bucket, caminho e descrição de cada arquivo
    models/*/bronze/*.sql     qual Bronze lê qual arquivo, pela chamada a
                              `fonte_lake('<fonte>')` ou
                              `caminho_fonte_lake('<fonte>')` — é declaração, não SQL
                              compilado, e por isso pode ser lida aqui

Uso:
    .venv-om\Scripts\python.exe scripts\governance\sincronizar_lake.py
    .venv-om\Scripts\python.exe scripts\governance\sincronizar_lake.py --confirmar
    .venv-om\Scripts\python.exe scripts\governance\sincronizar_lake.py --fontes trabalho_social_lake --confirmar
"""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass, field

import yaml

from governanca_comum import (
    RAIZ,
    ClienteOM,
    Proprietarios,
    ambiente,
    carregar,
    etiqueta,
    operacoes_de_diferenca,
    referencia,
    schema_fisico,
    texto,
)

MODELOS = RAIZ / "dbt" / "mcid" / "models"
CATALOGO = RAIZ / "dbt" / "mcid" / "governance" / "openmetadata_semantic_catalog.json"
#: A macro registra a dependência do model bronze na fonte do lake. Ler a
#: chamada é ler a declaração — não há SQL compilado nem caminho de dado aqui.
#: As bronzes do histórico chamam `bronze_dhist('<família>')`, que envolve o
#: `fonte_lake` da mesma família. `caminho_fonte_lake(` também casa, pelo sufixo.
CHAMADA_FONTE = re.compile(r"(?:fonte_lake|bronze_dhist)\(\s*['\"]([^'\"]+)['\"]")
#: Toda pasta `bronze/` do `dbt_project.yml` declara `+schema: bronze`. É onde
#: procurar o model que o catálogo semântico ainda não lista: produto novo entra
#: no dbt antes de entrar no catálogo, e sem isto a linhagem dele falhava. Nome
#: lógico: no banco do ministério vira `snh_bronze` (ver `schema_fisico`).
SCHEMA_BRONZE = "bronze"
#: `alias` muda o nome da tabela no banco, não o do model. Só vale dentro do
#: `config()` — "alias" em comentário de SQL não é apelido.
CONFIG = re.compile(r"config\((.*?)\)\s*}}", re.S)
APELIDO = re.compile(r"\balias\s*=\s*['\"]([^'\"]+)['\"]")


@dataclass
class Arquivo:
    """Uma fonte/padrão declarado no lake e as tabelas Bronze que o leem."""

    fonte: str
    caminho: str
    bucket: str
    descricao: str
    dag: str | None = None
    bronze: list[str] = field(default_factory=list)

    @property
    def partes(self) -> list[str]:
        return self.caminho.split("/")


def _registrar_tabelas(fonte: dict, bucket: str, arquivos: dict[str, Arquivo]) -> None:
    """Acrescenta a `arquivos` as tabelas da fonte que declaram `meta.caminho`."""
    for tabela in fonte.get("tables") or []:
        caminho = (tabela.get("meta") or {}).get("caminho")
        if not caminho:
            continue
        arquivos[tabela["name"]] = Arquivo(
            fonte=tabela["name"],
            caminho=caminho,
            bucket=bucket,
            descricao=texto(tabela.get("description")),
            dag=(tabela.get("meta") or {}).get("dag"),
        )


def carregar_arquivos(fontes: set[str] | None = None) -> list[Arquivo]:
    """Lê as fontes declaradas nos `sources.yml`, opcionalmente por nome."""
    arquivos: dict[str, Arquivo] = {}
    encontradas: set[str] = set()
    for caminho_yml in sorted(MODELOS.rglob("sources.yml")):
        documento = yaml.safe_load(caminho_yml.read_text(encoding="utf-8")) or {}
        for fonte in documento.get("sources") or []:
            nome_fonte = fonte.get("name")
            if fontes and nome_fonte not in fontes:
                continue
            if nome_fonte:
                encontradas.add(nome_fonte)
            bucket = (fonte.get("meta") or {}).get("bucket")
            if not bucket:
                continue
            _registrar_tabelas(fonte, bucket, arquivos)
    ausentes = (fontes or set()) - encontradas
    if ausentes:
        raise SystemExit(f"Fontes não encontradas nos sources.yml: {sorted(ausentes)}")
    for sql in sorted(MODELOS.rglob("bronze/*.sql")):
        for nome in CHAMADA_FONTE.findall(sql.read_text(encoding="utf-8")):
            if nome in arquivos:
                arquivos[nome].bronze.append(sql.stem)
    return list(arquivos.values())


def nomes_no_banco() -> dict[str, str]:
    """Nome da tabela no banco de cada model Bronze que declara `alias`."""
    nomes: dict[str, str] = {}
    for sql in sorted(MODELOS.rglob("bronze/*.sql")):
        config = CONFIG.search(sql.read_text(encoding="utf-8"))
        apelido = APELIDO.search(config.group(1)) if config else None
        if apelido:
            nomes[sql.stem] = apelido.group(1)
    return nomes


def arvore(arquivos: list[Arquivo], declarado: dict) -> list[dict]:
    """Monta os containers do raiz para a folha.

    A ordem importa: o OpenMetadata exige que o pai exista antes do filho.
    """
    prefixos = declarado.get("prefixos") or {}
    camadas = declarado.get("camadas") or {}
    buckets = declarado.get("buckets") or {}
    nos: dict[tuple[str, ...], dict] = {}

    for arquivo in arquivos:
        trilha: tuple[str, ...] = (arquivo.bucket,)
        nos.setdefault(
            trilha,
            {
                "chave": trilha,
                "name": arquivo.bucket,
                "description": texto((buckets.get(arquivo.bucket) or {}).get("description")),
                "folha": False,
            },
        )
        for indice, parte in enumerate(arquivo.partes):
            trilha = trilha + (parte,)
            folha = indice == len(arquivo.partes) - 1
            if folha:
                descricao = arquivo.descricao
            elif indice == 0:
                descricao = texto((camadas.get(parte) or {}).get("description"))
            else:
                descricao = texto(prefixos.get(parte, ""))
            nos.setdefault(
                trilha,
                {
                    "chave": trilha,
                    "name": parte,
                    "description": descricao,
                    "folha": folha,
                    "prefix": "/" + "/".join(trilha[1:]),
                    "arquivo": arquivo if folha else None,
                },
            )
    # do mais raso ao mais profundo
    return [nos[chave] for chave in sorted(nos, key=lambda c: (len(c), c))]


def fqn_do_container(servico: str, chave: tuple[str, ...]) -> str:
    """Monta o FQN citando o segmento que contém ponto.

    O OpenMetadata usa ponto como separador de FQN e cita o segmento que tenha
    um: `...staging.infomoney."acoes_imob.parquet"`. Montando sem as aspas, a
    busca por FQN nunca encontra as 33 folhas e o sync as recria a cada
    execução — sem duplicar, porque o PUT é upsert, mas sem nunca convergir.
    """
    return ".".join([_segmento(parte) for parte in (servico, *chave)])


def _segmento(nome: str) -> str:
    return f'"{nome}"' if "." in nome else nome


def schema_por_modelo() -> dict[str, str]:
    """Em que schema cada model foi materializado, lido do catálogo seguro."""
    if not CATALOGO.exists():
        return {}
    catalogo = json.loads(CATALOGO.read_text(encoding="utf-8"))
    return {m["name"]: m["schema"] for m in catalogo.get("models", [])}


def sincronizar_servico(om: ClienteOM, donos: Proprietarios, declarado: dict) -> None:
    """Registra o serviço de armazenamento, sem credencial."""
    print("Serviço de armazenamento")
    nome = declarado["name"]
    atual = om.existe("services/storageServices", nome, campos="owners,domains,tags")
    desejado: dict = {"description": texto(declarado.get("description"))}
    dono = donos.resolver(declarado.get("owner_key"))
    if dono:
        desejado["owners"] = dono
    if declarado.get("domain"):
        dominio = om.existe("domains", declarado["domain"])
        if dominio:
            desejado["domains"] = [referencia(dominio, "domain")]
    if declarado.get("tags"):
        desejado["tags"] = [etiqueta(t) for t in declarado["tags"]]
    if not atual:
        # Criação MÍNIMA. Esta instância recusa `owners`, `domains` e `tags` no
        # payload de criação — devolve 400 "Invalid request format", sem dizer
        # qual campo. O `MEMORY.md` já registrava o mesmo para tabelas. A
        # governança entra logo abaixo, por patch.
        #
        # E sem `connection` de propósito: o lake entra para catálogo e
        # linhagem, não para ingestão nativa. Credencial de MinIO não entra em
        # instância compartilhada.
        criado = om.criar(
            "services/storageServices",
            {
                "name": nome,
                "serviceType": declarado.get("service_type", "S3"),
                "description": desejado["description"],
            },
            nome,
        )
        if not criado:
            return
        atual = criado
    om.patch(
        "services/storageServices",
        atual["id"],
        operacoes_de_diferenca(atual, desejado),
        nome,
    )


#: Identificador usado no lugar do id real quando nada é escrito. Existe para
#: que a simulação percorra a árvore inteira: sem ele, o pai "não criado" faz
#: todos os 40 filhos virarem falha e o plano fica ilegível.
ID_SIMULADO = "(simulado)"


def sincronizar_containers(
    om: ClienteOM, declarado: dict, arquivos: list[Arquivo]
) -> dict[tuple[str, ...], str]:
    """Cria bucket, camada, prefixo e padrões de arquivo, do raiz para a folha."""
    nome_servico = declarado["name"]
    print(f"Containers ({len(arquivos)} arquivos declarados)")
    identificadores: dict[tuple[str, ...], str] = {}
    for no in arvore(arquivos, declarado):
        fqn = fqn_do_container(nome_servico, no["chave"])
        atual = om.existe("containers", fqn)
        corpo: dict = {
            "name": no["name"],
            "service": nome_servico,
            "description": no["description"],
        }
        if len(no["chave"]) > 1:
            pai = identificadores.get(no["chave"][:-1])
            if not pai:
                om.falhas.append(f"container pai ausente para {fqn}")
                continue
            if pai != ID_SIMULADO:
                corpo["parent"] = {"id": pai, "type": "container"}
        if no.get("prefix"):
            corpo["prefix"] = no["prefix"]
        if no["folha"]:
            corpo["fileFormats"] = ["parquet"]
        if atual:
            identificadores[no["chave"]] = atual["id"]
            om.patch(
                "containers",
                atual["id"],
                operacoes_de_diferenca(atual, {"description": no["description"]}),
                fqn,
            )
            continue
        criado = om.criar("containers", corpo, fqn)
        identificadores[no["chave"]] = criado["id"] if criado else ID_SIMULADO
    return identificadores


def _dags_diretas(arquivos: list[Arquivo]) -> dict[str, set[str]]:
    """Models Bronze que leem um arquivo do lake com DAG declarada."""
    direto: dict[str, set[str]] = {}
    for arquivo in arquivos:
        if not arquivo.dag:
            continue
        for modelo in arquivo.bronze:
            direto.setdefault(modelo, set()).add(arquivo.dag)
    return direto


def dags_por_modelo(arquivos: list[Arquivo]) -> dict[str, set[str]]:
    """DAG de origem de CADA model, propagada pela linhagem.

    A DAG é declarada uma vez, na fonte do lake (`meta.dag` no `sources.yml`).
    Só a Bronze a lê diretamente — mas a pergunta "quem trouxe esse dado" vale
    para a Gold que o boletim publica, não só para a Bronze que ninguém abre.
    Então ela sobe pelo grafo: um model herda as DAGs de todos os seus
    ancestrais.

    Um model pode ter mais de uma: `ouro_conjuntura_boletim_p3_empregos_construcao_caged`
    junta três recortes do CAGED, cada um com a sua ingestão.
    """
    if not CATALOGO.exists():
        return {}
    catalogo = json.loads(CATALOGO.read_text(encoding="utf-8"))
    por_id = {m["id"]: m for m in catalogo.get("models", [])}
    por_nome = {m["name"]: m for m in catalogo.get("models", [])}

    direto = _dags_diretas(arquivos)
    resolvido: dict[str, set[str]] = {}

    def subir(nome: str, visitando: set[str]) -> set[str]:
        if nome in resolvido:
            return resolvido[nome]
        if nome in visitando:  # ciclo não deveria existir, mas não trava
            return set()
        visitando.add(nome)
        modelo = por_nome.get(nome)
        saida = set(direto.get(nome, ()))
        for pai in (modelo or {}).get("depends_on") or []:
            ancestral = por_id.get(pai)
            if ancestral:
                saida |= subir(ancestral["name"], visitando)
        visitando.discard(nome)
        resolvido[nome] = saida
        return saida

    for nome in por_nome:
        subir(nome, set())
    return {nome: dags for nome, dags in resolvido.items() if dags}


def anotar_dags_de_origem(om: ClienteOM, arquivos: list[Arquivo], servico: str, banco: str) -> None:
    """Grava em cada tabela a DAG que originou o dado dela.

    A linhagem já responde isso, mas exige percorrer o grafo inteiro até o
    parquet. Como propriedade, a resposta aparece na própria página da tabela.
    Só grava o que está declarado; model sem ancestral no lake fica sem a
    propriedade, e não com um valor inventado.
    """
    print("DAG de origem")
    mapa = dags_por_modelo(arquivos)
    if not mapa:
        return
    schemas = schema_por_modelo()
    escritas = 0
    for modelo, dags in sorted(mapa.items()):
        schema = schemas.get(modelo)
        if not schema:
            continue
        fqn = f"{servico}.{banco}.{schema_fisico(schema, banco)}.{modelo}"
        if not om.confirmar:
            om.atualizados += 1
            continue
        tabela = om.existe("tables", fqn, campos="extension")
        if not tabela:
            continue
        valor = ", ".join(sorted(dags))
        if (tabela.get("extension") or {}).get("mcidDagDeOrigem") == valor:
            om.conformes += 1
            continue
        om.patch(
            "tables",
            tabela["id"],
            [
                {
                    "op": "add",
                    "path": "/extension",
                    "value": {
                        **(tabela.get("extension") or {}),
                        "mcidDagDeOrigem": valor,
                    },
                }
            ],
            f"DAG de origem de {modelo}",
        )
        escritas += 1
    print(f"  {len(mapa)} models com DAG de origem ({escritas} atualizados)")


def sincronizar_linhagem(
    om: ClienteOM,
    arquivos: list[Arquivo],
    identificadores: dict[tuple[str, ...], str],
    servico_banco: str,
    banco: str,
) -> None:
    """Liga cada padrão declarado de arquivo à tabela Bronze que o lê."""
    print("Linhagem padrão de fonte -> Bronze")
    schemas = schema_por_modelo()
    nomes = nomes_no_banco()
    ligadas = 0
    for arquivo in arquivos:
        origem = identificadores.get((arquivo.bucket, *arquivo.partes))
        for modelo in arquivo.bronze:
            if not om.confirmar:
                print(f"  [{om.modo}] ligaria {arquivo.caminho} -> {modelo}")
                om.atualizados += 1
                continue
            schema = schema_fisico(schemas.get(modelo, SCHEMA_BRONZE), banco)
            endereco = f"{schema}.{nomes.get(modelo, modelo)}"
            tabela = om.existe("tables", f"{servico_banco}.{banco}.{endereco}", campos="extension")
            if not origem:
                om.falhas.append(
                    f"não consegui ligar {arquivo.caminho} a {modelo}: container não encontrado"
                )
                continue
            if not tabela:
                # O arquivo chegou ao lake, mas o dbt ainda não criou a Bronze
                # que o lê (o CadÚnico do Reforma é o caso). Não há para onde
                # apontar a seta, e isso não é defeito do catálogo: avisa e
                # liga na primeira execução depois que a tabela existir.
                om.avisos.append(
                    f"{arquivo.caminho} não foi ligado a {modelo}: a tabela "
                    f"{endereco} não está no OpenMetadata (ainda não criada?)"
                )
                continue
            if origem in om.montante("table", tabela["id"]):
                om.conformes += 1
                continue
            om.ligar(origem, "container", tabela["id"], "table", "Ingestão declarada no dbt.")
            ligadas += 1
    if ligadas:
        print(f"  {ligadas} arestas do lake para a Bronze")


def _governanca_declarada(om: ClienteOM, donos: Proprietarios, declarado: dict) -> dict:
    """Dono, domínio e etiquetas prontos para o patch, a partir do YAML."""
    desejado: dict = {}
    dono = donos.resolver(declarado.get("owner_key"))
    if dono:
        desejado["owners"] = dono
    if declarado.get("domain"):
        dominio = om.existe("domains", declarado["domain"])
        if dominio:
            desejado["domains"] = [referencia(dominio, "domain")]
    if declarado.get("tags"):
        desejado["tags"] = [etiqueta(t) for t in declarado["tags"]]
    return desejado


def _limpar_marcacao_do_mcid(om: ClienteOM, donos: Proprietarios, atual: dict) -> dict:
    """Tira a titularidade do MCid de um serviço que não é nosso.

    Remove só o que é NOSSO — o time, o domínio `MCid` e as etiquetas
    `dbtTags`. Marcação de outro órgão, se houver, fica: numa instância
    compartilhada não se apaga o que não se declarou.
    """
    resultado: dict = {}
    nosso_time = {r["id"] for r in (donos.resolver("mcid_data_engineering") or [])}
    atuais_donos = atual.get("owners") or []
    restantes = [o for o in atuais_donos if o.get("id") not in nosso_time]
    if len(restantes) != len(atuais_donos):
        resultado["owners"] = restantes
    atuais_dominios = atual.get("domains") or []
    dominios = [
        d for d in atuais_dominios if not str(d.get("fullyQualifiedName", "")).startswith("MCid")
    ]
    if len(dominios) != len(atuais_dominios):
        resultado["domains"] = dominios
    atuais_tags = atual.get("tags") or []
    etiquetas = [t for t in atuais_tags if not str(t.get("tagFQN", "")).startswith("dbtTags.")]
    if len(etiquetas) != len(atuais_tags):
        resultado["tags"] = etiquetas
    return resultado


def _documentar_dag(
    om: ClienteOM, servico: str, arquivo: Arquivo, governanca: dict, destino: str | None
) -> None:
    """Documenta uma DAG de ingestão e a liga ao arquivo que ela produz."""
    fqn = f"{servico}.{arquivo.dag}"
    pipeline = om.existe("pipelines", fqn, campos="owners,domains,tags")
    if not pipeline:
        # A DAG existe no Airflow mas pode não ter sido ingerida no catálogo:
        # 55 das nossas 69 estavam nesse caso. Sem criá-la, o grafo fica sem
        # justamente a ponta que responde "quem trouxe esse dado".
        pipeline = om.criar("pipelines", {"name": arquivo.dag, "service": servico}, fqn)
        if not pipeline:
            return
    om.patch("pipelines", pipeline["id"], operacoes_de_diferenca(pipeline, governanca), fqn)
    if not destino:
        return
    if om.confirmar and pipeline["id"] in om.montante("container", destino):
        om.conformes += 1
        return
    om.ligar(pipeline["id"], "pipeline", destino, "container", "Ingestão declarada no dbt.")


def sincronizar_orquestracao(
    om: ClienteOM,
    donos: Proprietarios,
    arquivos: list[Arquivo],
    identificadores: dict[tuple[str, ...], str],
) -> None:
    """Documenta o serviço de orquestração e as DAGs que alimentam o lake.

    O serviço já existe e é nosso — o `airflow` traz as DAGs deste repo, e o
    MinC tem o dele em separado. O que se preenche aqui é o que estava vazio.
    """
    declarado = carregar("servicos.yml").get("orquestracao") or {}
    if not declarado:
        return
    servico = declarado["name"]
    print("Orquestração")
    atual = om.existe("services/pipelineServices", servico, campos="owners,domains,tags")
    if not atual:
        # Aviso, não falha: quem cria o serviço é a ingestão do Airflow (recipe
        # `airflow_metadata`, desligada por padrão, ou um agente do OpenMetadata). Numa
        # instância sem ele, falhar aqui deixava a `reaplicar_governanca` vermelha
        # sempre, por algo que este script não cria. Lake e linhagem já foram feitos.
        if not om.offline:
            om.avisos.append(
                f"serviço de pipeline '{servico}' não existe na instância; "
                "orquestração e DAGs ficam sem documentação até a ingestão do Airflow criá-lo"
            )
        return
    if declarado.get("compartilhado"):
        # Serviço que não é nosso: só a descrição é, e a marcação do MCid é
        # RETIRADA se estiver lá. Aqui estava — foi aplicada por engano numa
        # infraestrutura que hospeda 86 DAGs, das quais 22 são deste repositório.
        governanca = _limpar_marcacao_do_mcid(om, donos, atual)
    else:
        governanca = _governanca_declarada(om, donos, declarado)
    om.patch(
        "services/pipelineServices",
        atual["id"],
        operacoes_de_diferenca(
            atual, {"description": texto(declarado.get("description")), **governanca}
        ),
        servico,
    )

    com_dag = [a for a in arquivos if a.dag]
    print(f"  {len(com_dag)} arquivos com DAG declarada, {len(arquivos) - len(com_dag)} sem")
    # A governança das DAGs é OUTRA que a do serviço: o serviço é compartilhado,
    # as DAGs deste repositório são nossas. Reaproveitar a do serviço aqui
    # apagaria a marcação das nossas junto com a dele.
    governanca_das_dags = _governanca_declarada(om, donos, declarado.get("dags") or {})
    for arquivo in com_dag:
        _documentar_dag(
            om,
            servico,
            arquivo,
            governanca_das_dags,
            identificadores.get((arquivo.bucket, *arquivo.partes)),
        )


def sincronizar(
    om: ClienteOM,
    donos: Proprietarios,
    servico_banco: str,
    banco: str,
    fontes: set[str] | None = None,
    pular_orquestracao: bool = False,
) -> None:
    declarado = carregar("servicos.yml").get("lake") or {}
    if not declarado:
        raise SystemExit("Seção `lake` ausente em governance/servicos.yml")
    sincronizar_servico(om, donos, declarado)
    arquivos = carregar_arquivos(fontes)
    if not arquivos:
        raise SystemExit("Nenhuma fonte lake declarada foi selecionada.")
    identificadores = sincronizar_containers(om, declarado, arquivos)
    sincronizar_linhagem(om, arquivos, identificadores, servico_banco, banco)
    anotar_dags_de_origem(om, arquivos, servico_banco, banco)
    if not pular_orquestracao:
        sincronizar_orquestracao(om, donos, arquivos, identificadores)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirmar", action="store_true", help="escreve de fato")
    parser.add_argument(
        "--fontes",
        nargs="+",
        help="nomes de fontes em sources.yml; por padrão, publica todas",
    )
    parser.add_argument(
        "--pular-orquestracao",
        action="store_true",
        help="não altera o serviço ou as DAGs do Airflow",
    )
    args = parser.parse_args()

    config = ambiente(exigir_acesso=args.confirmar)
    om = ClienteOM(config["url"], config["token"], args.confirmar)
    om.cabecalho()
    donos = Proprietarios(om, carregar("dominios.yml"))
    sincronizar(
        om,
        donos,
        config["servico"],
        config["banco"],
        set(args.fontes) if args.fontes else None,
        args.pular_orquestracao,
    )
    return om.resumo()


if __name__ == "__main__":
    raise SystemExit(main())
