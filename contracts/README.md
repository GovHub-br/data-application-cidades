# Contratos de dados (ODCS)

Um contrato diz o que se espera de cada dado que a ingestão recebe: onde ele pousa no lake, como reconhecer a entrega, que leitor o converte e quais colunas ele tem (ADR-0006). A ingestão confere cada entrega contra o contrato antes de deixá-la entrar na staging. O que não tem contrato fica na raw como `uncataloged` no SFTP (`sftp_ingest_dag`); no canal manual (`lake_transform_dag`) a conversão é genérica. Nas duas, o que diverge do contrato vai para a staging marcado `divergent`, com aviso no report, em vez da quarentena (decisão de 12/2026, porque o ADR-0006 não está no repositório). As DAGs de API seguem com a quarentena.

## Organização

Uma pasta por secretaria (hoje só a SNH, como em `dags/snh/`) e, dentro dela, uma pasta por fonte, a mesma que abre o caminho no lake (`snh/raw/<fonte>/...`). Dentro da fonte, um arquivo por grupo de dados:

```
contracts/
└── snh/
    ├── sftp/          remessas da CAIXA no SFTP do MCid, uma subpasta por linha do MCMV
    │   ├── subsidiada/           FAR, FDS (INT059), Rural (INT055/057/065) e dados prioritários da SNH
    │   ├── fgts/                 GEAVO: FGTS PF/PJ e carteiras CCA/CCI
    │   ├── fundo_social/         PMCMV_FAIXA3
    │   ├── reforma_casa_brasil/  PMCMV_REFORMAS
    │   └── cadunico.odcs.yaml    cortes do CadÚnico (servem a várias linhas)
    ├── sharepoint/    planilhas do SharePoint do MCid (inclui o Canal FGTS)
    ├── ibge/          agregados da API v3 e referências territoriais (UFs, municípios)
    ├── bacen/         SGS e Olinda
    ├── fgv/  abecip/  fipe/  novo_caged/  mrv/  infomoney/  tesouro/
    ├── conjuntura_manual/   séries do boletim mantidas pela equipe (dado estático)
    ├── entidades_fds/       fases dos empreendimentos do FDS (dado estático)
    └── portarias/           anexos e catálogos de portarias (dado estático)
```

- O arquivo é `contracts/snh/<fonte>/<grupo>.odcs.yaml`, e o `id` do contrato é `<fonte>_<grupo>` (a secretaria não entra no id). Numa subpasta por linha, o `id` leva a linha: `contracts/snh/sftp/subsidiada/fds.odcs.yaml` é `sftp_subsidiada_fds`.
- No SFTP ficam os dados essenciais do MCMV, e os contratos dele se dividem por linha (`sftp/subsidiada/`, `sftp/fgts/`…). A ingestão e os geradores leem as subpastas. Família nova que ainda não tem linha vai para `sftp/gefus.odcs.yaml`.

## Campos de cada dado (`customProperties`)

| Campo | O que é |
|---|---|
| `path` | Caminho do dado na staging, o que o dbt lê (`meta.caminho` do source). Dado que chega em pastas de carga cobre todas com `load_id=*/` (ex.: `snh/staging/portarias/<tabela>/load_id=*/*.parquet`); a pasta da carga não conta para casar o arquivo com o contrato. Os contratos das APIs ainda não declaram o `load_id=*/` |
| `file_pattern` | Regex do nome do arquivo entregue (ex.: `icst\.csv`) |
| `load_type` | `full` (cada carga traz o dado inteiro) ou `incremental` |
| `max_row_variation` | Variação de linhas aceita entre cargas `full`; acima disso, quarentena nas DAGs de API (no SFTP e no canal manual, `divergent` com aviso) |
| `reader` | Leitor de `plugins/datalake/readers.py` que dá forma de tabela ao arquivo |
| `dag` | DAG que ingere o dado |
| `dbt_tables` | Tabelas do dbt que leem o dado |

As colunas esperadas estão em `properties`. Uma coluna renomeada na origem pode ser aceita por `aliases`. No dado estático, a coluna que não é texto declara o tipo: `logicalType` (`integer`, `number`, `date`) e `physicalType`, o tipo do Postgres (`integer`, `bigint`, `double precision`, `date`). A staging guarda tudo como texto; o gerador leva o `physicalType` ao `data_type` do source, e a prata aplica o tipo com `tipado()`.

## Fluxo

1. Escreva ou ajuste o contrato aqui.
2. Rode `uv run python scripts/contratos/gerar_sources.py`, que gera `dbt/mcid/models/fontes/<id>.yml`. O `tests/test_contratos.py` falha se o gerado estiver desatualizado.
3. Para o SFTP e o SharePoint, `scripts/contratos/gerar_contratos.py` cria o rascunho a partir dos cabeçalhos da staging.

## Dados estáticos

Dado sem DAG de fonte (a planilha do boletim, os anexos de portarias, as tabelas de referência) chega ao raw por upload, em `snh/raw/<grupo>/<tabela>/load_id=<UTC>/<arquivo>`, uma pasta por entrega e com o nome do arquivo como foi entregue. A `dados_estaticos_dag` o converte para a staging com o contrato. O grupo é a pasta da fonte (`conjuntura_manual`, `entidades_fds`, `ibge`, `portarias`).

- A DAG só pega o arquivo cujo contrato tem `dag: dados_estaticos_dag`. Uma pasta pode ser também de outra DAG (`ibge/` é da `ibge_ingest_dag`), e o arquivo sem contrato fica no raw, guardado.
- Dado novo: um contrato com `dag: dados_estaticos_dag` e o `path` terminando em `<tabela>/load_id=*/*.parquet`. A DAG acha os grupos pelos contratos.
- Quando o nome do arquivo muda a cada versão (a portaria compilada traz a data no nome), o `file_pattern` aceita qualquer arquivo da pasta da tabela (`.+\.csv`).
- Edição nova: subir o arquivo numa pasta `load_id=` nova. A DAG roda todo dia às 00:00 de Brasília (03:00 UTC), antes da DAG do dbt; para converter na hora, dispare a DAG (o parâmetro `grupos` limita a um grupo) ou rode o script abaixo. A carga anterior fica no raw e na staging: o source cobre todas as cargas (`load_id=*/`), e a bronze lê só a mais nova (`fonte_lake(..., ultima_carga=true)`), como espelho em texto. A prata lê a bronze com `tipado()`, que aplica os tipos do contrato e devolve célula vazia como nulo.
- Uma carga convertida (mesmo a marcada `divergent`) não volta a ser convertida sozinha: para refazer, passe a chave no parâmetro `chaves`.
- Sem o Airflow, `scripts/estaticos_para_staging.py` faz o mesmo, com as mesmas funções e o mesmo controle: o que um converte, o outro não converte de novo. Sem `--apply` é o ensaio (o `dry_run` da DAG), e `--grupos` e `--chaves` são os parâmetros dela. As credenciais do lake vêm de um arquivo passado ao uv: `uv run --env-file .env python scripts/estaticos_para_staging.py --apply`.
