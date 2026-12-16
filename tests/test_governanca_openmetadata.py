"""Regras de catalogação que decidem o que aparece no OpenMetadata.

São testadas aqui porque erram em silêncio: uma etiqueta errada não quebra o
sync, só publica a tabela com a certificação de outra camada. O caso do
`empreendimento_far` é o exemplo — o schema é declarado `mixed`, e usar a
camada do schema daria `Tier1` e `Uso.Consumivel` às tabelas bronze dele.
"""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

from packaging.requirements import Requirement

import governanca_comum as comum
import sincronizar_governanca as gov
import sincronizar_openmetadata as estrutura

RAIZ = Path(__file__).resolve().parents[1]

DOMINIOS = comum.carregar("dominios.yml")


def fqns(etiquetas: list[dict]) -> set[str]:
    return {e["tagFQN"] for e in etiquetas}


# ── camada, tier, certificação e permissão de uso ───────────────────────────
def test_gold_e_consumivel_e_certificada_como_tier1() -> None:
    aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "conjuntura", "gold"))
    assert aplicadas == {
        "dbtTags.mcid",
        "dbtTags.conjuntura",
        "dbtTags.gold",
        "Tier.Tier1",
        "Uso.Consumivel",
    }
    # a certificação não é etiqueta nesta instância; vai no campo próprio
    assert gov.certificacao_da_camada(DOMINIOS, "gold") == "Certification.Gold"


def test_bronze_entra_no_catalogo_mas_nao_e_consumivel() -> None:
    aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "conjuntura", "bronze"))
    assert "Uso.NaoConsumivel" in aplicadas
    assert "Tier.Tier3" in aplicadas
    assert gov.certificacao_da_camada(DOMINIOS, "bronze") == "Certification.Bronze"


def test_silver_e_apoio_interno_e_nao_destino_de_consumo() -> None:
    aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "conjuntura", "silver"))
    assert "Uso.ApoioInterno" in aplicadas
    assert "Uso.Consumivel" not in aplicadas


def test_bronze_do_far_nao_herda_a_camada_do_schema() -> None:
    """O schema `empreendimento_far` é `mixed`, mas os modelos dele não são.

    Se a camada viesse do schema, toda tabela bronze do FAR sairia certificada
    como Gold e marcada como consumível.
    """
    camadas = gov.camadas_por_modelo()
    if not camadas:
        return  # o catálogo semântico não foi gerado neste ambiente
    bronzes = [nome for nome, camada in camadas.items() if camada == "bronze"]
    assert bronzes, "o catálogo precisa ter ao menos um modelo bronze"
    for nome in bronzes:
        aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "empreendimento_far", "bronze"))
        assert "Uso.NaoConsumivel" in aplicadas, nome


def test_toda_etiqueta_aplicada_esta_declarada() -> None:
    """Nada é pendurado sem existir: era o que fazia a etiquetagem falhar."""
    declaradas = {
        f"{c['name']}.{t['name']}" for c in DOMINIOS["classificacoes"] for t in c["etiquetas"]
    }
    nativas = set(DOMINIOS["classificacoes_nativas"])
    for produto in (
        "conjuntura",
        "empreendimento_far",
        "entidades_fds",
        "empreendimento_rural",
        "pro_moradia",
        "fnhis_sub50",
    ):
        for camada in ("bronze", "silver", "gold", "mixed"):
            for fqn in fqns(gov.etiquetas_da_camada(DOMINIOS, produto, camada)):
                assert fqn in declaradas or fqn.split(".")[0] in nativas, fqn


# ── mescla de etiquetas ─────────────────────────────────────────────────────
def test_mescla_preserva_classificacao_que_nao_governamos() -> None:
    atuais = [comum.etiqueta("PII.Sensitive"), comum.etiqueta("dbtTags.silver")]
    desejadas = [comum.etiqueta("dbtTags.gold")]
    resultado = fqns(gov.mesclar_etiquetas(atuais, desejadas))  # sem vocabulário nosso
    assert "PII.Sensitive" in resultado  # não é nossa: fica
    assert "dbtTags.silver" not in resultado  # é nossa e saiu do YAML: some
    assert "dbtTags.gold" in resultado


def test_mescla_nao_duplica() -> None:
    atuais = [comum.etiqueta("PII.NonSensitive")]
    desejadas = [comum.etiqueta("PII.NonSensitive"), comum.etiqueta("Uso.Consumivel")]
    resultado = gov.mesclar_etiquetas(atuais, desejadas)
    assert len(resultado) == len(fqns(resultado))


# ── idempotência ────────────────────────────────────────────────────────────
def test_entidade_ja_conforme_nao_gera_patch() -> None:
    """`rodar duas vezes` tem de terminar com `atualizados=0`."""
    atual = {
        "displayName": "Conjuntura Habitacional",
        "description": "Indicadores do setor habitacional.",
        "owners": [{"id": "abc", "type": "team", "name": "mcid-data-engineering"}],
    }
    desejado = {
        "displayName": "Conjuntura Habitacional",
        "description": "Indicadores do setor habitacional.",
        "owners": [{"id": "abc", "type": "team", "name": "mcid-data-engineering"}],
    }
    assert comum.operacoes_de_diferenca(atual, desejado) == []


def test_diferenca_ignora_campos_que_a_api_acrescenta() -> None:
    """A API devolve href e displayName nas referências; não é divergência."""
    atual = {
        "domains": [
            {
                "id": "1",
                "type": "domain",
                "name": "Habitacao",
                "fullyQualifiedName": "MCid.Habitacao",
                "href": "https://exemplo/api/v1/domains/1",
                "deleted": False,
            }
        ]
    }
    desejado = {
        "domains": [
            {
                "id": "1",
                "type": "domain",
                "name": "Habitacao",
                "fullyQualifiedName": "MCid.Habitacao",
            }
        ]
    }
    assert comum.operacoes_de_diferenca(atual, desejado) == []


def test_campo_que_mudou_gera_patch() -> None:
    operacoes = comum.operacoes_de_diferenca({"description": "antiga"}, {"description": "nova"})
    assert operacoes == [{"op": "add", "path": "/description", "value": "nova"}]


# ── tipos de coluna ─────────────────────────────────────────────────────────
def test_numerico_preserva_precisao_e_escala() -> None:
    coluna = estrutura.om_column(
        {"name": "valor", "data_type": "numeric(15,2)", "description": "x"}
    )
    assert coluna["dataType"] == "NUMERIC"
    assert coluna["precision"] == 15
    assert coluna["scale"] == 2


def test_texto_sem_limite_nao_recebe_comprimento_inventado() -> None:
    coluna = estrutura.om_column({"name": "nome", "data_type": "text", "description": "x"})
    assert coluna["dataType"] == "TEXT"
    assert "dataLength" not in coluna


def test_varchar_com_limite_declara_o_limite_real() -> None:
    coluna = estrutura.om_column(
        {"name": "uf", "data_type": "character varying(2)", "description": "x"}
    )
    assert coluna["dataType"] == "VARCHAR"
    assert coluna["dataLength"] == 2


def test_timestamp_com_fuso_e_distinguido_de_sem_fuso() -> None:
    com = estrutura.om_column(
        {"name": "a", "data_type": "timestamp with time zone", "description": "x"}
    )
    sem = estrutura.om_column(
        {"name": "b", "data_type": "timestamp without time zone", "description": "x"}
    )
    assert com["dataType"] == "TIMESTAMPZ"
    assert sem["dataType"] == "TIMESTAMP"


def test_array_declara_o_tipo_interno() -> None:
    coluna = estrutura.om_column({"name": "ids", "data_type": "integer[]", "description": "x"})
    assert coluna["dataType"] == "ARRAY"
    assert coluna["arrayDataType"] == "INT"


def test_posicao_fisica_e_publicada_quando_conhecida() -> None:
    coluna = estrutura.om_column(
        {"name": "a", "data_type": "text", "description": "x", "ordinal": 3}
    )
    assert coluna["ordinalPosition"] == 3
    sem_posicao = estrutura.om_column(
        {"name": "a", "data_type": "text", "description": "x", "ordinal": None}
    )
    assert "ordinalPosition" not in sem_posicao


# ── declaração dos schemas ──────────────────────────────────────────────────
def test_todo_schema_tem_descricao_curada_e_nome_de_exibicao() -> None:
    for schema in comum.carregar("schemas.yml")["schemas"]:
        assert schema.get("description"), schema["name"]
        assert schema.get("display_name"), schema["name"]
        assert schema.get("owner_key") in comum.carregar("dominios.yml")["proprietarios"]


def test_termo_relacionado_aponta_para_termo_conhecido() -> None:
    """Relação para termo inexistente vira falha no sync; melhor pegar aqui."""
    termos = comum.carregar("termos_mcid.yml")
    declarados = {t["fqn"] for t in termos["termos"]}
    existentes = set(termos.get("aplicacao_de_termos_existentes") or {})
    for termo in termos["termos"]:
        for outro in termo.get("related_terms") or []:
            assert outro in declarados or outro in existentes, outro


def test_schema_de_camada_mista_nao_recebe_permissao_de_uso() -> None:
    """`mixed` descreve schema com bronze, silver e gold juntos.

    Marcá-lo consumível contradiria as tabelas bronze que ele contém, que saem
    explicitamente como não consumíveis.
    """
    aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "empreendimento_far", "mixed"))
    assert not [f for f in aplicadas if f.startswith("Uso.")]
    assert "Tier.Tier1" in aplicadas  # a criticidade do schema continua declarada


def test_certificacao_nao_vai_junto_das_etiquetas() -> None:
    """Nesta instância a certificação é campo próprio (`/certification`).

    Mandada dentro de `/tags`, o OpenMetadata devolve 200 e descarta em
    silêncio — foi assim que a primeira aplicação saiu com Tier e permissão de
    uso, mas sem certificação nenhuma.
    """
    for camada in ("bronze", "silver", "gold", "mixed"):
        aplicadas = fqns(gov.etiquetas_da_camada(DOMINIOS, "conjuntura", camada))
        assert not [f for f in aplicadas if f.startswith("Certification.")], camada


def test_cada_camada_declara_a_sua_certificacao() -> None:
    assert gov.certificacao_da_camada(DOMINIOS, "gold") == "Certification.Gold"
    assert gov.certificacao_da_camada(DOMINIOS, "silver") == "Certification.Silver"
    assert gov.certificacao_da_camada(DOMINIOS, "bronze") == "Certification.Bronze"
    assert gov.certificacao_da_camada(DOMINIOS, "inexistente") is None


def test_relacao_entre_termos_usa_o_formato_da_api() -> None:
    """`relatedTerms` é `TermRelation` (term + relationType), não referência solta."""
    entidade = {"id": "1", "name": "Funding", "fullyQualifiedName": "MCID.X.Funding"}
    relacao = comum.relacao_de_termo(entidade)
    assert set(relacao) == {"term", "relationType"}
    assert relacao["term"]["type"] == "glossaryTerm"


def test_relacao_ja_aplicada_nao_gera_patch() -> None:
    """Sem tratar o embrulho `term`, os dois lados reduziriam a vazio e o
    patch nunca sairia — a relação ficaria eternamente por aplicar."""
    entidade = {"id": "1", "name": "Funding", "fullyQualifiedName": "MCID.X.Funding"}
    desejado = [comum.relacao_de_termo(entidade)]
    assert (
        comum.operacoes_de_diferenca({"relatedTerms": desejado}, {"relatedTerms": desejado}) == []
    )
    outro = {"id": "2", "name": "Outro", "fullyQualifiedName": "MCID.X.Outro"}
    assert comum.operacoes_de_diferenca(
        {"relatedTerms": [comum.relacao_de_termo(outro)]}, {"relatedTerms": desejado}
    )


def test_coluna_com_tipo_desatualizado_e_detectada() -> None:
    """O `VARCHAR(65535)` da carga antiga tem de ser reconhecido como divergente."""
    atual = [
        {
            "name": "periodo",
            "dataType": "VARCHAR",
            "dataLength": 65535,
            "description": "x",
        }
    ]
    desejada = [{"name": "periodo", "dataType": "TEXT", "description": "x"}]
    assert estrutura.colunas_divergem(atual, desejada)


def test_colunas_iguais_nao_geram_reescrita() -> None:
    iguais = [
        {
            "name": "valor",
            "dataType": "NUMERIC",
            "precision": 15,
            "scale": 2,
            "description": "Valor em reais.",
        }
    ]
    assert not estrutura.colunas_divergem(iguais, [dict(c) for c in iguais])


def test_coluna_nova_ou_removida_e_divergencia() -> None:
    base = [{"name": "a", "dataType": "TEXT", "description": "x"}]
    assert estrutura.colunas_divergem(
        base, base + [{"name": "b", "dataType": "TEXT", "description": "y"}]
    )
    assert estrutura.colunas_divergem(
        base + [{"name": "b", "dataType": "TEXT", "description": "y"}], base
    )


def test_descricao_escapada_pela_instancia_nao_conta_como_divergencia() -> None:
    """O OpenMetadata grava `=`, `'` e `\"` como entidade HTML.

    Sem normalizar, toda descrição com um desses caracteres divergiria para
    sempre: o sync reescreve, a instância reescapa, e na execução seguinte a
    diferença reaparece. Seis tabelas do FAR e do FDS caíam nisso.
    """
    gravado = "Filtra ic_credito&#61;&#39;0&#39; e o gráfico &#34;Evolução&#34;"
    curado = "Filtra ic_credito='0' e o gráfico \"Evolução\""
    assert comum.mesmo_texto(gravado, curado)
    assert comum.operacoes_de_diferenca({"description": gravado}, {"description": curado}) == []


def test_coluna_so_com_descricao_escapada_nao_e_reescrita() -> None:
    atual = [{"name": "obs", "dataType": "TEXT", "description": "vale ic&#61;&#39;1&#39;"}]
    desejada = [{"name": "obs", "dataType": "TEXT", "description": "vale ic='1'"}]
    assert not estrutura.colunas_divergem(atual, desejada)


def test_descricao_realmente_diferente_ainda_e_divergencia() -> None:
    assert not comum.mesmo_texto("texto antigo", "texto novo")


def test_relacao_entre_termos_e_declarada_nos_dois_sentidos() -> None:
    """A relação é bidirecional no OpenMetadata e o patch substitui a lista.

    Declarando só `Bronze -> Silver`, o vínculo morria assim que Silver
    recebesse a dele: o patch de Silver não continha Bronze e apagava o
    recíproco. A auditoria pegou exatamente esse caso.
    """
    declarados = [
        {"fqn": "MCID.Arquitetura.Bronze", "related_terms": ["MCID.Arquitetura.Silver"]},
        {"fqn": "MCID.Arquitetura.Silver", "related_terms": ["MCID.Arquitetura.Gold"]},
        {"fqn": "MCID.Arquitetura.Gold"},
    ]
    mapa = gov._relacoes_reciprocas(declarados)
    assert mapa["MCID.Arquitetura.Silver"] == [
        "MCID.Arquitetura.Bronze",
        "MCID.Arquitetura.Gold",
    ]
    assert mapa["MCID.Arquitetura.Gold"] == ["MCID.Arquitetura.Silver"]
    assert mapa["MCID.Arquitetura.Bronze"] == ["MCID.Arquitetura.Silver"]


# ── propriedade do vocabulário de glossário ─────────────────────────────────
def test_termo_pendurado_por_pessoa_nao_e_removido() -> None:
    """Só tiramos termo que o repo declara.

    O schema `conjuntura` tinha `MCID.IndicadoresConjunturais`
    aplicado na mão. O sync o removia toda execução: nunca convergia e desfazia
    curadoria de quem trabalha na instância.
    """
    nosso = {"MCID.FundosEFontes.FGTS"}
    atuais = [
        comum.etiqueta("MCID.IndicadoresConjunturais", "Glossary"),  # de uma pessoa
        comum.etiqueta("MCID.FundosEFontes.FGTS", "Glossary"),  # nosso, saiu do YAML
    ]
    resultado = fqns(gov.mesclar_etiquetas(atuais, [], nosso))
    assert "MCID.IndicadoresConjunturais" in resultado
    assert "MCID.FundosEFontes.FGTS" not in resultado


def test_vocabulario_declarado_cobre_as_tres_secoes() -> None:
    termos = comum.carregar("termos_mcid.yml")
    vocab = gov.vocabulario_declarado(termos)
    assert "MCID.Governanca.Safra" in vocab  # seção `termos`
    assert "MCID.Atores.CAIXA" in vocab  # seção `aplicacao_de_termos_existentes`
    assert "MCID.IndicadoresConjunturais" not in vocab  # eixo, nunca declarado por nós


def test_termo_nosso_continua_sendo_aplicado() -> None:
    nosso = {"MCID.Governanca.Safra"}
    desejadas = [comum.etiqueta("MCID.Governanca.Safra", "Glossary")]
    assert "MCID.Governanca.Safra" in fqns(gov.mesclar_etiquetas([], desejadas, nosso))


# ── FQN de container do lake ────────────────────────────────────────────────
def test_fqn_de_container_cita_segmento_com_ponto() -> None:
    """Sem citar, a busca não acha as folhas e o sync as recria toda execução."""
    import sincronizar_lake as lake

    fqn = lake.fqn_do_container(
        "Cidades - MinIO",
        ("data-lake-mcid", "staging", "infomoney", "acoes_imob.parquet"),
    )
    assert fqn == 'Cidades - MinIO.data-lake-mcid.staging.infomoney."acoes_imob.parquet"'


def test_fqn_de_container_sem_ponto_fica_intacto() -> None:
    import sincronizar_lake as lake

    fqn = lake.fqn_do_container("Cidades - MinIO", ("data-lake-mcid", "staging", "abecip"))
    assert fqn == "Cidades - MinIO.data-lake-mcid.staging.abecip"


def test_mapa_de_arquivos_do_lake_bate_com_a_bronze() -> None:
    """Toda fonte declarada tem que ser lida por alguma Bronze, e vice-versa."""
    import sincronizar_lake as lake

    arquivos = lake.carregar_arquivos()
    assert arquivos, "nenhuma fonte com meta.caminho encontrada"
    sem_bronze = [a.fonte for a in arquivos if not a.bronze]
    assert not sem_bronze, f"fontes do lake sem model bronze: {sem_bronze}"


def test_termo_de_produto_usa_fqn_completo() -> None:
    """FQN de termo aninhado não é eixo + folha.

    `MCMVFAR` fica sob `MCMV`, não direto sob `ProgramasHabitacionais`.
    Concatenar eixo e folha devolve 404 e derruba o patch inteiro do produto.
    """
    dominios = comum.carregar("dominios.yml")
    for produto in dominios["produtos"]:
        for fqn in produto.get("termos") or []:
            assert fqn.startswith("MCID."), fqn
            assert "MCID.ProgramasHabitacionais.MCMVFAR" != fqn
            assert "MCID.ProgramasHabitacionais.MCMVEntidades" != fqn


# ── linhagem de coluna (HU-27) ──────────────────────────────────────────────
def test_linhagem_de_coluna_segue_a_expressao_e_nao_o_nome() -> None:
    """`data_referencia` vem de `periodo` — nomes diferentes, origem real.

    Uma heurística de nome igual erraria os dois casos: diria que
    `data_referencia` não tem origem e que `custo_medio_m2` vem de nada.
    """
    import linhagem_colunas as lin

    sql = lin.sql_analisavel(
        "with base as (select * from {{ ref('silver_x') }})\n"
        "select periodo, to_date(periodo, 'YYYYMM') as data_referencia,\n"
        "  max(case when variavel_id = 48 then valor end) as custo_medio_m2\n"
        "from base group by periodo"
    )
    schema = {"silver_x": {"periodo": "TEXT", "valor": "TEXT", "variavel_id": "TEXT"}}
    assert lin._origens("data_referencia", sql, schema, "gold_x") == {("silver_x", "periodo")}
    assert lin._origens("custo_medio_m2", sql, schema, "gold_x") == {
        ("silver_x", "valor"),
        ("silver_x", "variavel_id"),
    }


def test_linhagem_de_coluna_nao_liga_o_model_a_si_mesmo() -> None:
    import linhagem_colunas as lin

    sql = "select a from gold_x"
    assert lin._origens("a", sql, {"gold_x": {"a": "TEXT"}}, "gold_x") == set()


def test_ref_do_dbt_vira_nome_de_model_e_o_resto_do_jinja_sai() -> None:
    import linhagem_colunas as lin

    limpo = lin.sql_analisavel(
        "{{ config(materialized='table') }}\nselect * from {{ ref('silver_y') }}"
    )
    assert "silver_y" in limpo
    assert "{{" not in limpo and "config" not in limpo


def test_agrupamento_junta_colunas_na_mesma_aresta() -> None:
    """Uma aresta carrega todas as colunas que a atravessam."""
    import linhagem_colunas as lin

    vinculos = [
        lin.Vinculo("gold_x", "a", {("silver_y", "p")}),
        lin.Vinculo("gold_x", "b", {("silver_y", "q")}),
    ]
    arestas = lin.agrupar_por_aresta(vinculos)
    assert list(arestas) == [("silver_y", "gold_x")]
    assert len(arestas[("silver_y", "gold_x")]) == 2


# ── serviço compartilhado (Airflow) ─────────────────────────────────────────
def test_airflow_e_declarado_compartilhado_e_sem_titularidade_do_mcid() -> None:
    """86 DAGs, 22 deste repositório. Marcar o serviço como nosso é falso."""
    orq = comum.carregar("servicos.yml")["orquestracao"]
    assert orq.get("compartilhado") is True
    assert "owner_key" not in orq and "domain" not in orq and "tags" not in orq
    # a titularidade desce para a DAG, onde é verdadeira
    assert orq["dags"]["owner_key"] == "mcid_data_engineering"
    assert orq["dags"]["domain"] == "MCid"


def test_limpeza_tira_so_a_marcacao_do_mcid() -> None:
    """Numa instância compartilhada não se apaga o que não se declarou."""
    import sincronizar_lake as lake

    class DonosFalsos:
        def resolver(self, chave):
            return [{"id": "nosso-time"}]

    atual = {
        "owners": [{"id": "nosso-time"}, {"id": "time-de-outro-orgao"}],
        "domains": [{"fullyQualifiedName": "MCid"}, {"fullyQualifiedName": "MinC"}],
        "tags": [{"tagFQN": "dbtTags.mcid"}, {"tagFQN": "PII.NonSensitive"}],
    }
    r = lake._limpar_marcacao_do_mcid(None, DonosFalsos(), atual)
    assert r["owners"] == [{"id": "time-de-outro-orgao"}]
    assert r["domains"] == [{"fullyQualifiedName": "MinC"}]
    assert r["tags"] == [{"tagFQN": "PII.NonSensitive"}]


def test_sem_servico_do_airflow_a_orquestracao_vira_aviso() -> None:
    """Quem cria o serviço `airflow` é a ingestão do Airflow, desligada por padrão.

    Numa instância sem ele, registrar falha deixava a `reaplicar_governanca` vermelha
    sempre, por algo que o script não cria.
    """
    import sincronizar_lake as lake

    class OMSemServico:
        offline = False

        def __init__(self) -> None:
            self.avisos: list[str] = []
            self.falhas: list[str] = []

        def existe(self, *_, **__):
            return None

    om = OMSemServico()
    lake.sincronizar_orquestracao(om, None, [], {})
    assert om.falhas == []
    assert len(om.avisos) == 1 and "airflow" in om.avisos[0]


# ── restrições vindas dos testes do dbt (HU-11) ─────────────────────────────
def test_unique_mais_not_null_vira_chave_primaria() -> None:
    """O dbt não tem `primary key`; tem teste. A chave se lê dos dois juntos."""
    import restricoes_dbt as r

    rest = r.Restricoes(unicas={"apf"}, nao_nulas={"apf", "mes"})
    assert rest.chave_primaria == ["apf"]
    # a chave vai em `tableConstraints`; na coluna ela é NOT_NULL, senão a
    # instância recusa a tabela por marcar a chave em dois lugares
    assert rest.restricao_da_coluna("apf") == "NOT_NULL"
    assert rest.restricao_da_coluna("mes") == "NOT_NULL"
    assert rest.restricao_da_coluna("outra") is None


def test_unique_sozinho_nao_e_chave() -> None:
    import restricoes_dbt as r

    rest = r.Restricoes(unicas={"codigo"}, nao_nulas=set())
    assert rest.chave_primaria == []
    assert rest.restricao_da_coluna("codigo") == "UNIQUE"


def test_chave_sobre_coluna_omitida_nao_e_publicada() -> None:
    """`fds_panorama_entidade` tem chave em `cnpj_eo`, que o catálogo omite.

    Declarar a chave sobre uma coluna que a tabela publicada não mostra faria o
    catálogo apontar para um campo que ele mesmo esconde.
    """
    import restricoes_dbt as r

    rest = r.Restricoes(unicas={"cnpj_eo"}, nao_nulas={"cnpj_eo"})
    assert r.constraints_da_tabela(rest, {"apf", "uf"}) == []
    assert r.constraints_da_tabela(rest, {"cnpj_eo"}) == [
        {"constraintType": "PRIMARY_KEY", "columns": ["cnpj_eo"]}
    ]


def test_coluna_publicada_carrega_a_restricao() -> None:
    import restricoes_dbt as r

    rest = r.Restricoes(unicas={"apf"}, nao_nulas={"apf"})
    coluna = estrutura.om_column({"name": "apf", "data_type": "text", "description": "x"}, rest)
    assert coluna["constraint"] == "NOT_NULL"


def test_chave_nao_aparece_nos_dois_lugares() -> None:
    """A instância recusa a tabela inteira se a chave vier duplicada."""
    import restricoes_dbt as r

    rest = r.Restricoes(unicas={"apf"}, nao_nulas={"apf"})
    coluna = estrutura.om_column({"name": "apf", "data_type": "text", "description": "x"}, rest)
    assert coluna["constraint"] != "PRIMARY_KEY"
    assert r.constraints_da_tabela(rest, {"apf"})[0]["constraintType"] == "PRIMARY_KEY"


# ── recipes dos conectores ──────────────────────────────────────────────────
def _recipe(nome: str) -> dict:
    import yaml

    caminho = RAIZ / "helpers" / "openmetadata" / "recipes" / f"{nome}.yaml"
    return yaml.safe_load(caminho.read_text(encoding="utf-8"))


def test_recipes_cobrem_os_schemas_declarados() -> None:
    """O filtro da recipe tem de ser o mesmo `schemas.yml` da governança.

    Manter as duas listas à mão foi o que deixou a recipe descrevendo os
    schemas legados (`conjuntura_gold`) por semanas, enquanto os models
    reais eram `conjuntura`.
    """
    declarados = {s["name"] for s in comum.carregar("schemas.yml")["schemas"]}
    # as mesmas camadas com o nome que têm no banco do ministério (`snh_*`)
    esperados = declarados | {comum.schema_fisico(nome, "mcid") for nome in declarados}
    for nome in ("postgres_metadata", "postgres_profiler", "postgres_classifier"):
        config = _recipe(nome)["source"]["sourceConfig"]["config"]
        na_recipe = {padrao.strip("^$") for padrao in config["schemaFilterPattern"]["includes"]}
        assert na_recipe == esperados, f"{nome} diverge de schemas.yml"


# ── schemas com prefixo no banco do ministério ──────────────────────────────
def test_camadas_ganham_prefixo_snh_so_no_banco_do_ministerio() -> None:
    """Mesma regra da macro `generate_schema_name` do dbt."""
    for camada in ("bronze", "prata", "ouro"):
        assert comum.schema_fisico(camada, "mcid") == f"snh_{camada}"
        assert comum.schema_fisico(camada, "cidades") == camada
    assert comum.schema_fisico("metadata", "mcid") == "metadata"
    assert comum.schema_fisico("seeds", "mcid") == "seeds"


def test_schema_ja_prefixado_nao_ganha_prefixo_de_novo() -> None:
    assert comum.schema_fisico("snh_prata", "mcid") == "snh_prata"
    assert comum.schema_fisico("snh_prata", "cidades") == "prata"
    assert comum.schema_logico("snh_ouro") == "ouro"
    assert comum.schema_logico("snh_outra") == "snh_outra"


def test_macro_do_dbt_e_a_governanca_prefixam_as_mesmas_camadas() -> None:
    macro = (RAIZ / "dbt" / "mcid" / "macros" / "get_custom_schema.sql").read_text(encoding="utf-8")
    assert f"target.dbname == '{comum.BANCO_COM_PREFIXO}'" in macro
    assert str(list(comum.CAMADAS_COM_PREFIXO)) in macro
    assert comum.PREFIXO_DO_BANCO in macro


def test_payload_no_banco_do_ministerio_aponta_para_snh() -> None:
    catalogo = json.loads(gov.CATALOGO.read_text(encoding="utf-8"))
    payload = estrutura.build_payload(catalogo, "Cidades", "mcid")
    schemas = {s["name"] for s in payload["database_schemas"]}
    assert schemas <= {"snh_bronze", "snh_prata", "snh_ouro", "metadata"}, schemas
    assert all(t["databaseSchema"].startswith("Cidades.mcid.snh_") for t in payload["tables"])
    # a descrição continua vindo da entrada lógica de `schemas.yml`
    declarados = {s["name"]: s for s in comum.carregar("schemas.yml")["schemas"]}
    for schema in payload["database_schemas"]:
        assert (
            schema["description"] == declarados[comum.schema_logico(schema["name"])]["description"]
        )


def test_payload_no_lab_continua_sem_prefixo() -> None:
    catalogo = json.loads(gov.CATALOGO.read_text(encoding="utf-8"))
    payload = estrutura.build_payload(catalogo, "Cidades", "cidades")
    assert not any(".snh_" in t["databaseSchema"] for t in payload["tables"])


def test_catalogo_semantico_guarda_o_nome_logico_da_camada() -> None:
    """O catálogo versionado é o mesmo para o lab e o ministério; o prefixo vai no FQN."""
    catalogo = json.loads(gov.CATALOGO.read_text(encoding="utf-8"))
    assert not [m["name"] for m in catalogo["models"] if m["schema"].startswith("snh_")]


def test_ingestao_nunca_marca_tabela_como_deletada() -> None:
    """O default é `true` e apaga catálogo inteiro contra banco incompleto."""
    config = _recipe("postgres_metadata")["source"]["sourceConfig"]["config"]
    assert config.get("markDeletedTables") is False


def test_ingestao_base_do_postgres_vem_desligada(monkeypatch) -> None:
    """Onde há agente, a ingestão base é do Metadata Agent do serviço `Cidades`.

    A recipe da DAG no mesmo serviço, com outro filtro, fazia um marcar como
    apagado o que o outro ingeriu. Ela só existe para instalação sem agente.
    """
    import importlib

    import openmetadata.config as config

    monkeypatch.delenv("OM_INGEST_POSTGRES", raising=False)
    config = importlib.reload(config)
    assert not config.POSTGRES_METADATA_RECIPE.enabled
    assert "postgres_metadata" not in {r.task_id for r in config.ALL_RECIPES}
    assert config.RECIPE_PIPELINE[0] == "postgres_metadata"


def test_cada_recipe_exporta_so_as_credenciais_que_usa() -> None:
    """Só a recipe do Airflow lê o banco de metadados do Airflow.

    Com tudo exportado em toda task, a leitura do `sql_alchemy_conn` (que no Airflow 3
    não é a URL real dentro da task) derrubava o glossário e a governança junto.
    """
    from openmetadata.config import (
        _RECIPES_DEFINIDAS,
        CREDENCIAIS_BANCO_AIRFLOW,
        CREDENCIAIS_OPENMETADATA,
    )

    for recipe in _RECIPES_DEFINIDAS:
        assert CREDENCIAIS_OPENMETADATA in recipe.credenciais, recipe.task_id
        pede_airflow = any(v.startswith("AIRFLOW_DB_") for v in recipe.replacements.values())
        assert pede_airflow == (recipe.task_id == "airflow_metadata"), recipe.task_id
        assert (CREDENCIAIS_BANCO_AIRFLOW in recipe.credenciais) == pede_airflow, recipe.task_id

    dag = (RAIZ / "dags" / "snh" / "openmetadata_ingestion_dag.py").read_text(encoding="utf-8")
    assert "from airflow.configuration import conf" not in dag and "make_url" not in dag
    assert 'conn_id="airflow_metadata_db"' in dag


def test_recipes_apontam_para_os_servicos_certos() -> None:
    """serviceName errado anexa metadado a um serviço que não existe."""
    assert _recipe("postgres_metadata")["source"]["serviceName"] == "Cidades"
    assert _recipe("dbt_metadata")["source"]["serviceName"] == "Cidades"
    assert _recipe("superset_metadata")["source"]["serviceName"] == "Cidades - Superset"
    assert _recipe("airflow_metadata")["source"]["serviceName"] == "airflow"


LOCK_DA_IMAGEM = RAIZ / "infra" / "docker" / "airflow" / "requirements.lock.txt"


def _pin_do_pacote_de_ingestao() -> Requirement:
    runtime = tomllib.loads((RAIZ / "pyproject.toml").read_text())["dependency-groups"]["runtime"]
    return Requirement(next(x for x in runtime if x.startswith("openmetadata-ingestion")))


def test_ingestao_roda_na_imagem_e_nao_em_virtualenv() -> None:
    """No venv isolado, o conector do Airflow falhava no homolog todo dia.

    O venv trazia o Airflow 3.2.2 do extra `airflow`, e o mapper do ORM não
    inicializava ali. Na imagem, o conector roda no Airflow da própria task, o
    mesmo que escreveu o banco de metadados.
    """
    dag = (RAIZ / "dags" / "snh" / "openmetadata_ingestion_dag.py").read_text(encoding="utf-8")
    assert "task.virtualenv" not in dag
    (versao,) = _pin_do_pacote_de_ingestao().specifier
    lock = LOCK_DA_IMAGEM.read_text(encoding="utf-8").splitlines()
    assert f"openmetadata-ingestion=={versao.version}" in lock


def test_pacote_de_ingestao_acompanha_a_linha_do_servidor() -> None:
    """Cliente e servidor de linhas diferentes divergem no schema das entidades, e o SDK
    recusa rodar ("Server version is 2.0.7 vs. Client version 1.13"). O servidor está na
    2.0.7: subiu, suba aqui e rode `make lock`."""
    assert str(_pin_do_pacote_de_ingestao().specifier).startswith("==2.0.7")


def test_pacote_de_ingestao_nao_traz_outro_airflow() -> None:
    """O extra `airflow` fixa um Airflow diferente do da imagem.

    O `pii-processor` exige `numpy<2` e rebaixaria o pandas da ingestão do lake.
    """
    extras = _pin_do_pacote_de_ingestao().extras
    assert "airflow" not in extras
    assert "pii-processor" not in extras


def test_conector_do_airflow_nao_bloqueia_o_catalogo() -> None:
    """A corrente é sequencial; nada depende de `airflow_metadata`.

    Na frente da fila, uma falha dele deixava `postgres_metadata` e
    `dbt_metadata` em `upstream_failed` e o catálogo parava.
    """
    from openmetadata.config import RECIPE_PIPELINE

    assert RECIPE_PIPELINE[-1] == "airflow_metadata"
    assert RECIPE_PIPELINE.index("postgres_metadata") < RECIPE_PIPELINE.index("dbt_metadata")


# ── governança que o conector dbt carrega ───────────────────────────────────
def test_dbt_declara_dominio_tier_e_dono_para_o_conector() -> None:
    """O conector dbt lê `meta.openmetadata` e leva ao catálogo.

    Declarado por CAMADA no `dbt_project.yml`, ao lado do `meta.governance`
    que já existia — anotar os 140 models um a um seria a mesma informação
    repetida 140 vezes.
    """
    import yaml

    projeto = yaml.safe_load(
        (RAIZ / "dbt" / "mcid" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    dominios = comum.carregar("dominios.yml")
    tiers = dominios["certificacao_por_camada"]
    por_produto = {p["name"]: p["domain"] for p in dominios["produtos"]}
    dono = dominios["proprietarios"]["mcid_data_engineering"]["name"]

    encontrados = 0

    def visitar(no: object) -> None:
        nonlocal encontrados
        if not isinstance(no, dict):
            return
        meta = (no.get("+meta") or {}) if isinstance(no.get("+meta"), dict) else {}
        gov_ = meta.get("governance") or {}
        om = meta.get("openmetadata")
        if gov_.get("layer") in tiers and gov_.get("product") in por_produto:
            assert om, f"camada {gov_} sem meta.openmetadata"
            assert om["domain"] == por_produto[gov_["product"]]
            assert om["tier"] == f"Tier.{tiers[gov_['layer']]}"
            assert om["owner"] == dono
            encontrados += 1
        for filho in no.values():
            visitar(filho)

    visitar(projeto.get("models"))
    assert encontrados >= 9, f"esperava ao menos 9 camadas anotadas, achei {encontrados}"


def test_toda_recipe_recebe_os_marcadores_que_pede() -> None:
    """Marcador sem valor derruba a task na renderização.

    Vale para o arquivo INTEIRO: `rendering.py` faz substituição textual e
    depois varre tudo, comentário incluído. Duas recipes vieram da branch com
    `${...}` em linha comentada, que quebraria a execução sem nunca ter sido
    exercitado.
    """
    import re

    from openmetadata.config import _RECIPES_DEFINIDAS

    marcador = re.compile(r"\$\{(\w+)\}")
    # o `runner` injeta este depois de gerar os artefatos do dbt
    injetados_em_runtime = {"DBT_TARGET_DIR"}

    for recipe in _RECIPES_DEFINIDAS:
        caminho = RAIZ / "helpers" / "openmetadata" / "recipes"
        texto = (caminho / f"{recipe.task_id}.yaml").read_text(encoding="utf-8")
        pedidos = set(marcador.findall(texto))
        fornecidos = set(recipe.replacements) | set(recipe.segredos)
        faltando = pedidos - fornecidos - injetados_em_runtime
        assert not faltando, f"{recipe.task_id}: sem valor para {sorted(faltando)}"


def test_posicao_da_coluna_entra_na_comparacao() -> None:
    """Campo fora de `CAMPOS_DE_COLUNA` nunca é escrito.

    A comparação não vê divergência, o patch não sai, e o campo fica vazio
    para sempre sem erro nenhum. Aconteceu com `ordinalPosition`.
    """
    assert "ordinalPosition" in estrutura.CAMPOS_DE_COLUNA
    atual = [{"name": "a", "dataType": "TEXT", "description": "x", "ordinalPosition": None}]
    desejada = [{"name": "a", "dataType": "TEXT", "description": "x", "ordinalPosition": 3}]
    assert estrutura.colunas_divergem(atual, desejada)


# ── ordem entre conector e governança ───────────────────────────────────────
def test_governanca_roda_depois_do_conector() -> None:
    """Não é preferência: é reparo obrigatório.

    O conector dbt escreve a entidade da tabela sem o campo `certification`, e
    o `createOrUpdate` do OpenMetadata substitui o que estava lá por nulo. Uma
    execução apagou a certificação das 140 tabelas de uma vez, em silêncio —
    domínio, produto e etiqueta sobreviveram; certificação não. A task de
    reaplicação é o que devolve, e tem de ser a ÚLTIMA.
    """
    dag = (RAIZ / "dags" / "snh" / "openmetadata_ingestion_dag.py").read_text(encoding="utf-8")
    assert "reaplicar_governanca" in dag
    assert "sincronizar_governanca.py" in dag
    # a reaplicação é o destino final do encadeamento
    assert "anterior >> governanca" in dag
    corpo = dag[dag.index("def _encadear") :]
    assert corpo.index("anterior >> governanca") > corpo.index("for task_id in RECIPE_PIPELINE")


def test_scripts_estao_montados_no_container() -> None:
    """A task de reaplicação executa `scripts/governance/` dentro do Airflow."""
    compose = (RAIZ / "infra" / "docker-compose.yml").read_text(encoding="utf-8")
    assert "../scripts:${AIRFLOW_HOME}/scripts/" in compose


def test_dag_de_origem_declarada_onde_existe_dag() -> None:
    """`meta.dag` só é declarada quando há DAG. Ausência é resposta, não falta.

    As 5 do SFTP chegam por transferência do agente operador e
    `financiamentos_por_instituicao` é extração manual — nenhuma tem DAG que a
    escreva. As 3 do painel Power BI do Novo CAGED são arquivo histórico (âncora
    do estoque): a DAG que as escrevia saiu quando o painel saiu do ar.
    Preencher seria publicar linhagem falsa.
    """
    import yaml

    caminho = RAIZ / "dbt" / "mcid" / "models" / "conjuntura_dbt" / "sources.yml"
    documento = yaml.safe_load(caminho.read_text(encoding="utf-8"))
    com_caminho = [
        t
        for fonte in documento["sources"]
        for t in (fonte.get("tables") or [])
        if (t.get("meta") or {}).get("caminho")
    ]
    sem_dag = [
        (t.get("meta") or {})["caminho"]
        for t in com_caminho
        if not (t.get("meta") or {}).get("dag")
    ]
    assert len(com_caminho) == 32
    # só as 5 do SFTP, a extração manual da ABECIP e o painel histórico do CAGED
    for caminho_sem in sem_dag:
        assert (
            "sftp/" in caminho_sem
            or "por_instituicao" in caminho_sem
            or caminho_sem.startswith("snh/staging/novo_caged/saldo_estoque_")
        ), caminho_sem
    assert len(sem_dag) == 9


# ── DAG de origem propagada (mcidDagDeOrigem) ───────────────────────────────
def test_dag_de_origem_sobe_pela_linhagem() -> None:
    """A DAG é declarada na Bronze e vale para a Gold que o boletim publica.

    "Quem trouxe esse dado" é pergunta de quem lê a Gold, não de quem abre a
    Bronze. Declarar só onde o arquivo é lido deixaria 80% dos models sem
    resposta.
    """
    import sincronizar_lake as lake

    arquivos = lake.carregar_arquivos()
    mapa = lake.dags_por_modelo(arquivos)
    assert mapa, "nenhum model recebeu DAG de origem"
    camadas = gov.camadas_por_modelo()
    por_camada = {
        c: sum(1 for m in mapa if camadas.get(m) == c) for c in ("bronze", "silver", "gold")
    }
    # a propagação tem de alcançar as três camadas, não só a Bronze
    assert por_camada["silver"] > 0 and por_camada["gold"] > 0, por_camada


def test_model_sem_ancestral_no_lake_fica_sem_dag() -> None:
    """Ausência é resposta: nem todo model nasce de um arquivo do lake."""
    import sincronizar_lake as lake

    mapa = lake.dags_por_modelo(lake.carregar_arquivos())
    assert "cadastro_pj" not in mapa
    assert "fds_cadastro_pj" not in mapa


def test_model_com_varias_origens_lista_todas() -> None:
    """Uma Gold pode juntar recortes com ingestões diferentes."""
    import sincronizar_lake as lake

    mapa = lake.dags_por_modelo(lake.carregar_arquivos())
    varias = [nome for nome, dags in mapa.items() if len(dags) > 1]
    assert varias, "esperava ao menos um model com mais de uma DAG de origem"


# ── relações semânticas ─────────────────────────────────────────────────────
def test_governanca_nao_escreve_nas_propriedades_do_catalogo_semantico() -> None:
    """As duas propriedades são da task `sync_mcid_semantic_relationships`.

    A governança roda depois dela e, quando gravava ali a vizinhança do grafo
    do dbt, apagava as relações publicadas na mesma execução.
    """
    fonte = Path(gov.__file__).read_text(encoding="utf-8")
    assert '"mcidSemanticRelationships"' not in fonte
    assert '"mcidRelatedTables"' not in fonte


def test_tabela_relacionada_carrega_o_que_a_interface_precisa() -> None:
    """`id` e `type` sozinhos deixam a lista com entradas em branco na tela."""
    entidade = {
        "id": "abc",
        "name": "silver_y",
        "fullyQualifiedName": "Cidades.cidades.s.silver_y",
    }
    ref = comum.referencia(entidade, "table")
    assert set(ref) == {"id", "type", "name", "fullyQualifiedName"}
    assert ref["type"] == "table"


def test_conjuntura_declara_prefixos_para_nao_catalogar_tabela_alheia() -> None:
    """Os schemas do conjuntura abrigam tabela que não é do produto.

    `bronze`, `prata` e `ouro` são compartilhados com far, fds e rural. A
    catalogação percorre TODAS as tabelas de cada schema; sem a trava de
    prefixo ela marcaria as tabelas deles como produto Conjuntura.

    O schema `conjuntura` não entra na lista: nada do produto mora mais lá,
    só as `silver_fgts_*`, que nenhum modelo deste repositório produz.

    Na prata e na ouro o domínio vem logo depois da camada, então um prefixo
    basta para cada. Na bronze o nome carrega a ORIGEM e não o domínio, então
    cada origem do conjuntura precisa estar declarada uma a uma — é a única
    camada onde esquecer uma origem nova passa despercebido.
    """
    produtos = {p["name"]: p for p in comum.carregar("dominios.yml")["produtos"]}
    conjuntura = produtos["conjuntura"]
    assert conjuntura["schemas"] == ["bronze", "prata", "ouro"]

    prefixos = set(conjuntura["prefixos_de_tabela"])
    assert {"prata_conjuntura_", "ouro_conjuntura_", "snap_"} <= prefixos

    # Toda origem da bronze do conjuntura tem de estar declarada.
    raiz = RAIZ / "dbt" / "mcid" / "models" / "conjuntura_dbt" / "bronze"
    sem_prefixo = [
        p.stem for p in raiz.rglob("*.sql") if not any(p.stem.startswith(x) for x in prefixos)
    ]
    assert not sem_prefixo, f"origem da bronze sem prefixo declarado: {sem_prefixo}"


#: Prefixo esperado por pasta de camada. Da prata em diante o nome traz o
#: domínio logo depois da camada; na bronze ele traz a origem, então só a
#: camada é fixa.
PREFIXO_POR_CAMADA = {
    "bronze": "bronze_",
    "prata": "prata_conjuntura_",
    "ouro": "ouro_conjuntura_",
}


def test_modelos_do_conjuntura_seguem_a_convencao_de_prefixo() -> None:
    """Um modelo fora da convenção sairia do catálogo sem ninguém perceber.

    A camada vem da PASTA, não do schema: `bronze`, `prata` e `ouro` são
    compartilhados com far, fds e rural, então o nome é o que separa os
    produtos dentro de cada um.
    """
    raiz = RAIZ / "dbt" / "mcid" / "models" / "conjuntura_dbt"
    fora = []
    for caminho in raiz.rglob("*.sql"):
        camada = caminho.relative_to(raiz).parts[0]
        esperado = PREFIXO_POR_CAMADA.get(camada)
        if esperado is None:
            # `qualidade/` materializa na ouro e segue o prefixo dela.
            esperado = PREFIXO_POR_CAMADA["ouro"]
        if not caminho.stem.startswith(esperado):
            fora.append(f"{caminho.stem} (esperado {esperado}*)")
    assert not fora, f"modelos fora da convenção: {fora}"


# ── schema compartilhado por mais de um produto ─────────────────────────────
#: `metadata` aparece como `product` no `dbt_project.yml` e em `schemas.yml`,
#: mas de propósito NÃO é um Data Product: o schema guarda metadado técnico do
#: pipeline e nenhum produto o reivindica. Ver `DOCUMENTATION_COVERAGE.md`.
PRODUTOS_SEM_DATA_PRODUCT = {"metadata"}


def test_todo_produto_do_dbt_esta_declarado_em_dominios() -> None:
    """Produto com nome errado no `dbt_project.yml` some sem erro.

    A catalogação percorre os produtos de `dominios.yml` e o conector lê o
    `meta.governance.product` do model. Um typo num dos dois lados não quebra
    nada: o model simplesmente nunca é reivindicado por produto nenhum.
    """
    import yaml

    projeto = yaml.safe_load(
        (RAIZ / "dbt" / "mcid" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    declarados = {p["name"] for p in DOMINIOS["produtos"]}

    usados: set[str] = set()

    def visitar(no: object) -> None:
        if not isinstance(no, dict):
            return
        meta = no.get("+meta") if isinstance(no.get("+meta"), dict) else {}
        produto = ((meta or {}).get("governance") or {}).get("product")
        if produto:
            usados.add(produto)
        for filho in no.values():
            visitar(filho)

    visitar(projeto.get("models"))
    assert usados, "nenhum produto declarado no dbt_project.yml"
    assert usados - declarados - PRODUTOS_SEM_DATA_PRODUCT == set()


def test_schema_de_mais_de_um_produto_nao_declara_produto() -> None:
    """`bronze`, `prata` e `ouro` guardam tabela de FAR, FDS e Rural.

    Declarar `product` neles em `schemas.yml` afirmaria que as tabelas dos
    outros dois produtos pertencem ao declarado. O produto é por TABELA, e sai
    do `meta.governance.product` do model via catálogo semântico.
    """
    por_schema = gov.produtos_por_schema(DOMINIOS)
    declarados = {s["name"]: s for s in comum.carregar("schemas.yml")["schemas"]}
    compartilhados = {n for n, ps in por_schema.items() if len(ps) > 1}
    assert compartilhados == {"bronze", "prata", "ouro"}, compartilhados
    for nome in compartilhados:
        assert "product" not in declarados[nome], nome


def test_schema_de_produto_tem_entrada_em_schemas_yml() -> None:
    """Schema sem entrada vira falha no sync, não descrição inventada."""
    declarados = {s["name"] for s in comum.carregar("schemas.yml")["schemas"]}
    for produto in DOMINIOS["produtos"]:
        for nome in produto["schemas"]:
            assert nome in declarados, f"{produto['name']} usa schema '{nome}'"


def test_prefixo_de_tabela_nao_colide_entre_produtos() -> None:
    """Dois produtos que dividem schema não podem casar a mesma tabela.

    A trava de prefixo é o que sobra para a tabela que ainda não está no
    catálogo semântico. Se o prefixo de um produto casasse a tabela do outro,
    ela seria atribuída pela ordem do laço — que é exatamente o erro que a
    resolução por tabela veio corrigir.
    """
    por_schema = gov.produtos_por_schema(DOMINIOS)
    prefixos = {p["name"]: tuple(p.get("prefixos_de_tabela") or []) for p in DOMINIOS["produtos"]}
    for nome, produtos in por_schema.items():
        for produto in produtos:
            for outro in produtos:
                if produto == outro:
                    continue
                colisoes = [
                    a
                    for a in prefixos[produto]
                    for b in prefixos[outro]
                    if a.startswith(b) or b.startswith(a)
                ]
                assert not colisoes, f"{nome}: {produto} x {outro} -> {colisoes}"


def test_produto_por_modelo_sai_do_catalogo_semantico() -> None:
    """É a fonte que separa FAR, FDS e Rural dentro do mesmo schema."""
    produtos = gov.produtos_por_modelo()
    if not produtos:
        return  # o catálogo semântico não foi gerado neste ambiente
    declarados = {p["name"] for p in DOMINIOS["produtos"]}
    desconhecidos = set(produtos.values()) - declarados - PRODUTOS_SEM_DATA_PRODUCT
    assert not desconhecidos, desconhecidos


# ── ativos sem domínio ──────────────────────────────────────────────────────
class _OMDeTeste:
    """Só o que `dominio_do_servico_nas_orfas` usa do cliente."""

    offline = False

    def __init__(self, ativos: dict[str, list[dict]]) -> None:
        self.ativos = ativos
        self.patches: list[tuple[str, str, list[dict]]] = []

    def existe(self, rota: str, fqn: str, campos: str | None = None) -> dict:
        return {"id": "d-mcid", "name": fqn, "fullyQualifiedName": fqn}

    def listar(self, rota: str, parametros: dict) -> list[dict]:
        return self.ativos.get(rota, [])

    def patch(self, rota: str, ident: str, operacoes: list[dict], _rotulo: str) -> None:
        self.patches.append((rota, ident, operacoes))


def test_ativo_sem_dominio_recebe_o_do_servico_e_o_resto_fica() -> None:
    habitacao = [{"id": "d-hab", "type": "domain", "fullyQualifiedName": "MCid.Habitacao"}]
    om = _OMDeTeste(
        {
            "databaseSchemas": [
                {"id": "s1", "fullyQualifiedName": "cidades.metadata", "domains": []},
                {"id": "s2", "fullyQualifiedName": "cidades.ouro", "domains": habitacao},
            ],
            "tables": [
                {"id": "t1", "fullyQualifiedName": "cidades.metadata.models"},
                {"id": "t2", "fullyQualifiedName": "ouro.x", "domains": habitacao},
            ],
        }
    )
    gov.dominio_do_servico_nas_orfas(om, "Cidades", "cidades")

    assert [(rota, ident) for rota, ident, _ in om.patches] == [
        ("databaseSchemas", "s1"),
        ("tables", "t1"),
    ]
    dominio = om.patches[0][2][0]["value"][0]
    assert (dominio["id"], dominio["fullyQualifiedName"]) == ("d-mcid", "MCid")


# ── criação de produto de dados ─────────────────────────────────────────────
class _OMSemProdutos:
    """Instância em que os domínios existem e nenhum produto foi criado ainda."""

    offline = False

    def __init__(self) -> None:
        self.criados: list[tuple[str, dict]] = []

    def existe(self, rota: str, fqn: str, campos: str | None = None) -> dict | None:
        if rota == "domains":
            return {"id": "d-hab", "name": fqn.split(".")[-1], "fullyQualifiedName": fqn}
        return None

    def criar(self, rota: str, corpo: dict, _rotulo: str) -> None:
        self.criados.append((rota, corpo))


class _SemDonos:
    def resolver(self, _chave: str | None) -> None:
        return None


def test_produto_novo_e_criado_com_dominio_pelo_fqn() -> None:
    """A criação só aceita `domains` como FQN em texto.

    A referência de entidade é o formato do PATCH. Quando ela chegava à
    criação, a API recusava o produto com 400 "Invalid request format", e os
    produtos declarados depois do primeiro sync nunca eram criados.
    """
    om = _OMSemProdutos()
    gov.sincronizar_produtos(om, _SemDonos(), DOMINIOS)

    assert om.criados, "nenhum produto declarado foi criado"
    for rota, corpo in om.criados:
        assert rota == "dataProducts"
        assert all(isinstance(d, str) for d in corpo["domains"]), corpo["domains"]


# ── produto sem prefixo ─────────────────────────────────────────────────────
class _OMDoLaco:
    """O que `catalogar_tabelas` usa do cliente, com as tabelas da ouro em memória."""

    offline = False

    def __init__(self, tabelas: list[dict]) -> None:
        self.tabelas = tabelas
        self.patches: list[tuple[str, list[dict]]] = []
        self.conformes = 0
        self.atualizados = 0
        self.falhas: list[str] = []

    def existe(self, rota: str, fqn: str, campos: str | None = None) -> dict:
        return {
            "id": f"{rota}:{fqn}",
            "name": fqn.split(".")[-1],
            "fullyQualifiedName": fqn,
        }

    def listar(self, rota: str, parametros: dict) -> list[dict]:
        return self.tabelas if parametros["databaseSchema"].endswith(".ouro") else []

    def patch(self, rota: str, ident: str, operacoes: list[dict], _rotulo: str) -> None:
        self.patches.append((ident, operacoes))


def _tabela_da_ouro(nome: str) -> dict:
    return {
        "id": nome,
        "name": nome,
        "fullyQualifiedName": f"Cidades.cidades.ouro.{nome}",
        "tags": [],
        "columns": [],
        "domains": [],
        "dataProducts": [],
        "extension": {},
    }


def _produtos_gravados(
    monkeypatch, catalogo: dict[str, str], tabelas: list[str]
) -> dict[str, list[str]]:
    """Roda a catalogação com conjuntura e dois produtos sem prefixo na ouro.

    `mcmv_historico` e `reloginho` são produtos de mentira, sem prefixo de tabela (os
    reais saíram do repositório): o que importa é o caso do produto sem trava de nome.
    Devolve, por tabela, os produtos gravados nela, na ordem do laço.
    """
    monkeypatch.setattr(gov, "produtos_por_modelo", lambda: catalogo)
    monkeypatch.setattr(gov, "camadas_por_modelo", lambda: {})
    conjuntura = next(p for p in DOMINIOS["produtos"] if p["name"] == "conjuntura")
    sem_prefixo = {k: v for k, v in conjuntura.items() if k not in ("prefixos_de_tabela", "termos")}
    dominios = dict(
        DOMINIOS,
        produtos=[dict(conjuntura, schemas=["ouro"])]
        + [
            dict(sem_prefixo, name=n, display_name=n, schemas=["ouro"])
            for n in ("mcmv_historico", "reloginho")
        ],
    )
    om = _OMDoLaco([_tabela_da_ouro(nome) for nome in tabelas])
    gov.catalogar_tabelas(
        om, _SemDonos(), dominios, comum.carregar("termos_mcid.yml"), "Cidades", "cidades"
    )
    gravados: dict[str, list[str]] = {}
    for ident, operacoes in om.patches:
        for op in operacoes:
            if op["path"] == "/dataProducts":
                gravados.setdefault(ident, []).append(op["value"][0]["name"])
    return gravados


def test_produto_sem_prefixo_nao_leva_tabela_de_outro_produto(monkeypatch) -> None:
    """Sem prefixo não há trava de nome; o catálogo é a única fonte.

    `mcmv_historico` e `reloginho` não declaram prefixo e não têm modelo no
    catálogo semântico. Antes, os dois levavam toda tabela fora do catálogo,
    inclusive a que o `conjuntura` acabara de catalogar pelo prefixo: 309
    tabelas trocavam de produto a cada execução, e o volume de PATCH deixava
    a task exposta aos congelamentos da instância.
    """
    gravados = _produtos_gravados(
        monkeypatch,
        catalogo={},
        tabelas=["ouro_conjuntura_qualidade_completude", "ouro_hist_serie_mensal"],
    )
    assert gravados == {"ouro_conjuntura_qualidade_completude": ["conjuntura"]}


def test_produto_sem_prefixo_cataloga_o_que_o_catalogo_declara(monkeypatch) -> None:
    gravados = _produtos_gravados(
        monkeypatch,
        catalogo={"ouro_hist_serie_mensal": "mcmv_historico"},
        tabelas=["ouro_hist_serie_mensal"],
    )
    assert gravados == {"ouro_hist_serie_mensal": ["mcmv_historico"]}


# ── instância que não responde ──────────────────────────────────────────────
class _Resposta:
    ok = True
    status_code = 200
    text = ""

    def json(self) -> dict:
        return {}


class _SessaoQueCongela:
    """Levanta `Timeout` nas primeiras `sem_resposta` chamadas e depois responde."""

    def __init__(self, sem_resposta: int) -> None:
        self.sem_resposta = sem_resposta
        self.chamadas = 0

    def request(self, metodo: str, url: str, **kwargs) -> _Resposta:
        self.chamadas += 1
        if self.chamadas <= self.sem_resposta:
            raise comum.requests.Timeout("a instância congelou")
        return _Resposta()


def _cliente(sessao: _SessaoQueCongela) -> comum.ClienteOM:
    om = comum.ClienteOM("https://om.exemplo", "token", confirmar=True)
    om.sessao = sessao
    om.esperar = lambda _segundos: None
    return om


TAGS_VAZIAS = [{"op": "add", "path": "/tags", "value": []}]


def _catalogar_conjuntura(om, capsys) -> str:
    conjuntura = next(p for p in DOMINIOS["produtos"] if p["name"] == "conjuntura")
    dominios = dict(DOMINIOS, produtos=[dict(conjuntura, schemas=["ouro"])])
    gov.catalogar_tabelas(
        om, _SemDonos(), dominios, comum.carregar("termos_mcid.yml"), "Cidades", "cidades"
    )
    return capsys.readouterr().out


def test_offline_so_anuncia_o_que_faria(capsys) -> None:
    om = _OMDoLaco([_tabela_da_ouro("ouro_conjuntura_qualidade_completude")])
    om.offline = True
    saida = _catalogar_conjuntura(om, capsys)
    assert om.patches == [] and om.atualizados == 1
    assert "[offline] ouro: catalogaria as tabelas do produto conjuntura" in saida


def test_produto_ausente_vira_falha_e_nada_e_gravado(capsys) -> None:
    om = _OMDoLaco([_tabela_da_ouro("ouro_conjuntura_qualidade_completude")])
    om.existe = lambda rota, fqn, campos=None: None if rota == "dataProducts" else {"id": fqn}
    _catalogar_conjuntura(om, capsys)
    assert om.patches == []
    assert om.falhas == ["domínio ou produto ausente para conjuntura; tabelas não catalogadas"]


def test_tabela_fora_do_prefixo_nao_e_catalogada(monkeypatch, capsys) -> None:
    monkeypatch.setattr(gov, "produtos_por_modelo", lambda: {})
    om = _OMDoLaco(
        [_tabela_da_ouro(n) for n in ("ouro_conjuntura_qualidade_completude", "ouro_hist_x")]
    )
    saida = _catalogar_conjuntura(om, capsys)
    assert "ouro_hist_x" in saida and "não catalogadas" in saida
    assert {ident for ident, _ in om.patches} == {"ouro_conjuntura_qualidade_completude"}


def test_requisicao_sem_resposta_e_repetida() -> None:
    """Um congelamento da instância não pode derrubar o sync.

    Em 09/11 a escrita foi aplicada às 05:18:06 e a resposta nunca chegou; o
    `ReadTimeout` abortou a task e deixou sem governança os três produtos que
    vinham depois no laço. Repetir é seguro: o PATCH leva o valor inteiro.
    """
    sessao = _SessaoQueCongela(sem_resposta=1)
    om = _cliente(sessao)
    om.patch("tables", "t1", TAGS_VAZIAS, "ouro.x")

    assert sessao.chamadas == 2
    assert (om.atualizados, om.falhas) == (1, [])


def test_sem_resposta_em_toda_tentativa_vira_falha_da_entidade_e_segue() -> None:
    sessao = _SessaoQueCongela(sem_resposta=10_000)
    om = _cliente(sessao)

    om.patch("tables", "t1", TAGS_VAZIAS, "ouro.x")
    assert om.listar("tables", {}) == []

    assert sessao.chamadas == 2 * comum.TENTATIVAS
    assert len(om.falhas) == 2 and om.atualizados == 0
    assert om.resumo() == 1, "o sync ainda tem de terminar com erro"


# ── linhagem lake → Bronze ──────────────────────────────────────────────────
class _OMDaLinhagem:
    """Responde `existe` só para os FQNs que a instância tem."""

    confirmar = True
    modo = "confirmar"

    def __init__(self, existentes: set[str]) -> None:
        self.existentes = existentes
        self.procurados: list[str] = []
        self.ligadas: list[str] = []
        self.atualizados = self.conformes = 0
        self.falhas: list[str] = []
        self.avisos: list[str] = []

    def existe(self, rota: str, fqn: str, campos: str = "") -> dict | None:
        self.procurados.append(fqn)
        return {"id": fqn} if fqn in self.existentes else None

    def montante(self, tipo: str, ident: str) -> set[str]:
        return set()

    def ligar(self, origem: str, _tipo: str, destino: str, *_resto: object) -> None:
        self.ligadas.append(destino)


def _ligar(monkeypatch, modelo: str, existentes: set[str], **mapas) -> _OMDaLinhagem:
    import sincronizar_lake as lake

    monkeypatch.setattr(lake, "schema_por_modelo", lambda: mapas.get("schemas", {}))
    monkeypatch.setattr(lake, "nomes_no_banco", lambda: mapas.get("nomes", {}))
    arquivo = lake.Arquivo("f", "staging/x/f.parquet", "lake", "", bronze=[modelo])
    om = _OMDaLinhagem(existentes)
    lake.sincronizar_linhagem(
        om, [arquivo], {("lake", "staging", "x", "f.parquet"): "c1"}, "S", "B"
    )
    return om


def test_bronze_fora_do_catalogo_e_procurada_no_schema_bronze(monkeypatch) -> None:
    """Produto novo entra no dbt antes de entrar no catálogo semântico.

    Sem o schema do catálogo, o sync nem perguntava à instância e relatava
    "não encontrado" para tabela que existia — 14 falhas da Linha Financiada e
    do Reforma Casa Brasil numa execução só.
    """
    om = _ligar(monkeypatch, "bronze_nova", {"S.B.bronze.bronze_nova"})
    assert om.ligadas == ["S.B.bronze.bronze_nova"]
    assert not om.falhas


def test_bronze_com_alias_e_procurada_pelo_nome_no_banco(monkeypatch) -> None:
    om = _ligar(
        monkeypatch,
        "bronze_model",
        {"S.B.bronze.bronze_apelido"},
        nomes={"bronze_model": "bronze_apelido"},
    )
    assert om.procurados == ["S.B.bronze.bronze_apelido"]
    assert not om.falhas


def test_bronze_que_ainda_nao_existe_e_aviso_e_nao_falha(monkeypatch) -> None:
    """Arquivo no lake sem Bronze criada pelo dbt não derruba a DAG.

    Não há para onde apontar a seta, mas o catálogo não está errado: a seta
    entra na primeira execução depois que a tabela existir. Sumir do log
    também não pode — o aviso diz qual tabela falta.
    """
    om = _ligar(monkeypatch, "bronze_ausente", set())
    assert not om.falhas and not om.ligadas
    assert len(om.avisos) == 1 and "bronze.bronze_ausente" in om.avisos[0]


def test_aviso_aparece_no_resumo_sem_falhar_a_execucao(capsys) -> None:
    om = comum.ClienteOM("http://om", "", confirmar=True)
    om.avisos.append("tabela x não está no OpenMetadata")
    assert om.resumo() == 0
    assert "tabela x não está no OpenMetadata" in capsys.readouterr().out


def test_alias_so_vale_dentro_do_config() -> None:
    import sincronizar_lake as lake

    nomes = lake.nomes_no_banco()
    modelo = "bronze_sharepoint_fgts_canal_tab_ao_1_tab_empreendimentos_posicoes"
    assert nomes[modelo] == "bronze_sharepoint_fgts_empreendimentos_posicoes"
    # "alias" aparece num comentário deste SQL, não no config()
    assert "bronze_geavo_fgts_pf" not in nomes
