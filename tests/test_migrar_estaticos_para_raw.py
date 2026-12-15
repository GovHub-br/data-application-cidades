"""migrar_estaticos_para_raw: a lista versionada, a conferência das exportações e o envio."""

import pytest
import yaml

from plugins.datalake import contract
from plugins.datalake.keys import LEGACY_PREFIXES, RAW_PREFIX, load_id_of
from scripts import migrar_estaticos_para_raw as m


def _lista():
    return yaml.safe_load(m.LISTA.read_text(encoding="utf-8"))


def test_a_lista_versionada_vira_chaves_do_raw_no_caminho_padrao():
    itens = m.plano(_lista())
    assert {o: sum(i.origem == o for i in itens) for o in m.ORIGENS} == {
        "banco": 28,
        "lake": 17,
        "repositorio": 14,
    }
    for item in itens:
        assert item.chave.startswith(RAW_PREFIX) and load_id_of(item.chave), item.chave
        assert not item.chave.startswith(LEGACY_PREFIXES)
        assert "manueal" not in item.chave  # a pasta muda de nome na migração
    assert all(i.md5 for i in itens)
    assert all(i.linhas is not None for i in itens if i.origem == "banco")
    assert [i.fonte for i in itens if i.liberadas] == ["bronze.bronze_manual_dados_trimestrais"]


def test_as_copias_das_apis_nao_casam_com_o_contrato_da_fonte():
    # casando, a exportação passaria por uma entrega da API (regra do mapa)
    datasets = contract.load()
    copias = [i for i in m.plano(_lista()) if "_copia_postgres" in i.chave]
    assert len(copias) == 5
    for item in copias:
        assert contract.match(item.chave, datasets) is None, item.chave
        # fora da pasta da DAG, que abre a carga mais nova e procura o próprio .json
        assert item.chave.split("/")[3].endswith("_copia_postgres"), item.chave


def test_o_plano_recusa_chave_repetida_load_id_torto_e_canal_legado():
    base = {"banco": {"load_id": "20261211T000000Z", "tabelas": []}}
    tabela = {"tabela": "s.t", "destino": "fonte/t", "linhas": 1, "md5": "c"}
    with pytest.raises(ValueError, match="repetida"):
        m.plano({"banco": {**base["banco"], "tabelas": [tabela, tabela]}})
    with pytest.raises(ValueError, match="formato"):
        m.plano({"banco": {"load_id": "2026-12-11", "tabelas": [tabela]}})
    with pytest.raises(ValueError, match="só a pasta"):
        m.plano({"banco": {**base["banco"], "tabelas": [{**tabela, "destino": "snh/raw/x"}]}})
    with pytest.raises(ValueError, match="canal legado"):
        m.plano({"banco": {**base["banco"], "tabelas": [{**tabela, "destino": "sftp/x"}]}})


def test_o_arquivo_de_cada_origem():
    itens = m.plano(
        {
            "banco": {
                "load_id": "20261211T000000Z",
                "tabelas": [
                    {"tabela": "s.t", "destino": "f/tabela", "linhas": 1, "md5": "c"},
                    {
                        "tabela": "ibge.x",
                        "destino": "ibge/x",
                        "arquivo": "x_copia_postgres.csv",
                        "load_id": "20261123T030000Z",
                        "linhas": 1,
                        "md5": "d",
                    },
                ],
            },
            "lake": [
                {
                    "origem": "snh/raw/velha/Arquivo Solto.xlsx",
                    "destino": "nova/tabela",
                    "load_id": "20261125T023924Z",
                    "md5": "a",
                }
            ],
            "repositorio": [
                {
                    "caminho": "dbt/mcid/seeds/x.csv",
                    "commit": "abc",
                    "destino": "f/x",
                    "load_id": "20260917T184109Z",
                    "md5": "b",
                }
            ],
        }
    )
    assert [i.chave for i in itens] == [
        "snh/raw/f/tabela/load_id=20261211T000000Z/tabela.csv",
        "snh/raw/ibge/x/load_id=20261123T030000Z/x_copia_postgres.csv",
        "snh/raw/nova/tabela/load_id=20261125T023924Z/Arquivo Solto.xlsx",
        "snh/raw/f/x/load_id=20260917T184109Z/x.csv",
    ]


def test_conferir_csv_cobra_cabecalho_linhas_e_dado_pessoal():
    csv = b'uf,valor\nDF,"1,5"\nGO,\n'
    m.conferir_csv(csv, ["uf", "valor"], 2, 2)
    with pytest.raises(ValueError, match="cabeçalho"):
        m.conferir_csv(csv, ["uf", "outra"], 2, 2)
    with pytest.raises(ValueError, match="na tabela"):
        m.conferir_csv(csv, ["uf", "valor"], 2, 3)
    with pytest.raises(ValueError, match="mudou"):
        m.conferir_csv(csv, ["uf", "valor"], 5, 2)
    # o campo com quebra de linha conta como uma linha só
    m.conferir_csv(b'a,b\n"x\ny",1\n', ["a", "b"], 1, 1)
    with pytest.raises(ValueError, match="dado pessoal"):
        m.conferir_csv(b"cpf,valor\n1,2\n", ["cpf", "valor"], 1, 1)
    # falso positivo liberado na lista, coluna a coluna
    m.conferir_csv(
        b"trimestre_completo\n3T2026\n", ["trimestre_completo"], 1, 1, ("trimestre_completo",)
    )
    with pytest.raises(ValueError, match="dado pessoal"):
        m.conferir_csv(
            b"trimestre_completo,cpf\nx,1\n",
            ["trimestre_completo", "cpf"],
            1,
            1,
            ("trimestre_completo",),
        )


def _item(chave, origem="lake", md5=None):
    return m.Item(origem, f"origem/{chave}", f"snh/raw/{chave}", md5=md5)


def test_preparar_grava_o_conferido_e_segue_depois_de_um_erro(tmp_path):
    bom = b"a,b\n1,2\n"
    itens = [
        _item("f/x/load_id=20261211T000000Z/x.csv", md5=m.md5(bom)),
        _item("f/y/load_id=20261211T000000Z/y.csv", md5="outro"),
        _item("f/z/load_id=20261211T000000Z/z.csv", md5=m.md5(bom)),
    ]
    # o y de uma rodada anterior: com o erro de agora, não fica para o enviar
    (tmp_path / itens[1].chave).parent.mkdir(parents=True)
    (tmp_path / itens[1].chave).write_bytes(b"velho")
    erros = m.preparar(itens, tmp_path, {"lake": lambda i: bom})
    assert erros == 1
    assert (tmp_path / itens[0].chave).read_bytes() == bom
    assert not (tmp_path / itens[1].chave).exists()
    assert (tmp_path / itens[2].chave).exists()


class LakeFalso:
    def __init__(self, objetos=None):
        self.objetos = dict(objetos or {})
        self.gravados = []

    def existe(self, chave):
        return chave in self.objetos

    def ler(self, chave):
        return self.objetos[chave]

    def gravar(self, chave, dados):
        self.gravados.append(chave)
        self.objetos[chave] = dados


def test_enviar_sobe_o_que_falta_e_nunca_sobrescreve(tmp_path):
    itens = [_item(f"f/{n}/load_id=20261211T000000Z/{n}.csv") for n in ("novo", "igual", "outro")]
    for item in itens:
        (tmp_path / item.chave).parent.mkdir(parents=True)
        (tmp_path / item.chave).write_bytes(b"conteudo")
    lake = LakeFalso({itens[1].chave: b"conteudo", itens[2].chave: b"diferente"})

    simulado = m.enviar(itens, tmp_path, lake, aplicar=False)
    assert (simulado["enviaria"], simulado["ja_esta"], simulado["conflito"]) == (1, 1, 1)
    assert lake.gravados == []

    aplicado = m.enviar(itens, tmp_path, lake, aplicar=True)
    assert (aplicado["enviado"], aplicado["ja_esta"], aplicado["conflito"]) == (1, 1, 1)
    assert lake.gravados == [itens[0].chave]
    assert lake.objetos[itens[2].chave] == b"diferente"


def test_enviar_sem_preparar_e_erro(tmp_path):
    contagem = m.enviar([_item("f/x/load_id=20261211T000000Z/x.csv")], tmp_path, LakeFalso(), True)
    assert contagem["erro"] == 1


def _na_pasta(pasta, item, dados):
    (pasta / item.chave).parent.mkdir(parents=True, exist_ok=True)
    (pasta / item.chave).write_bytes(dados)


def test_enviar_confere_a_pasta_contra_a_lista_antes_de_subir(tmp_path):
    csv = b"a,b\n1,2\n3,4\n"
    certo = _item("f/certo/load_id=20261211T000000Z/certo.csv", md5=m.md5(csv))
    trocado = _item("f/trocado/load_id=20261211T000000Z/trocado.csv", md5="outro")
    banco = m.Item("banco", "s.t", "snh/raw/f/t/load_id=20261211T000000Z/t.csv", linhas=5)
    for item in (certo, trocado, banco):
        _na_pasta(tmp_path, item, csv)
    lake = LakeFalso()

    contagem = m.enviar([certo, trocado, banco], tmp_path, lake, aplicar=True)
    assert (contagem["enviado"], contagem["erro"]) == (1, 2)
    assert lake.gravados == [certo.chave]


def test_enviar_segue_depois_de_um_erro_no_lake(tmp_path):
    itens = [_item(f"f/{n}/load_id=20261211T000000Z/{n}.csv") for n in ("cai", "sobe")]
    for item in itens:
        _na_pasta(tmp_path, item, b"conteudo")

    class LakeQueCai(LakeFalso):
        def gravar(self, chave, dados):
            if "cai" in chave:
                raise ConnectionError("rede")
            super().gravar(chave, dados)

    lake = LakeQueCai()
    contagem = m.enviar(itens, tmp_path, lake, aplicar=True)
    assert (contagem["enviado"], contagem["erro"]) == (1, 1)
    assert lake.gravados == [itens[1].chave]
