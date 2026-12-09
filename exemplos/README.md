# Exemplo: a viagem do dado, da fonte até a tabela do painel

Um exemplo pequeno e didático da pipeline do GovHub. Ele **não roda** como está: os
arquivos ficam fora de `dags/` e de `dbt/`, então nem o Airflow nem o dbt os carregam.
A ideia é ler na ordem abaixo e entender o caminho.

**Pergunta que o exemplo responde:** quantas unidades habitacionais (UH) foram
contratadas e entregues em cada município do Sul (PR, SC e RS)?

## O caminho

```
 API do IBGE ──> exemplo_ibge_api_dag ──┐
                                        ├──> RustFS (raw) ──> dbt: bronze ──> prata ──> ouro ──> Superset
 Servidor SFTP ──> exemplo_sftp_dag ────┘
```

| Etapa | Ferramenta | O que acontece |
|---|---|---|
| 1. Coleta | Airflow | Duas DAGs buscam o dado: uma na API do IBGE, outra num arquivo do SFTP |
| 2. Armazenamento | RustFS | O dado é guardado como veio, na camada **raw** do bucket |
| 3. Bronze | dbt + DuckDB | Lê o arquivo do bucket e vira tabela, sem tratar nada |
| 4. Prata | dbt | Limpa, dá tipo às colunas e fica com a carga mais recente |
| 5. Ouro | dbt | Junta as pratas e responde a pergunta |
| 6. Painel | Superset | Lê a tabela ouro |

## 1. As DAGs (Airflow → RustFS)

| Arquivo | Fonte | Onde grava no bucket |
|---|---|---|
| [`dags/exemplo_ibge_api_dag.py`](dags/exemplo_ibge_api_dag.py) | API de localidades do IBGE | `exemplo/raw/ibge/municipios_sul/data=AAAA-MM-DD/municipios.json` |
| [`dags/exemplo_sftp_dag.py`](dags/exemplo_sftp_dag.py) | CSV no SFTP ([modelo](sftp/empreendimentos_exemplo.csv)) | `exemplo/raw/sftp/empreendimentos/data=AAAA-MM-DD/empreendimentos.csv` |

Pontos para reparar:

- O **RustFS fala o protocolo do S3**. Por isso as duas DAGs usam o `S3Hook` do
  Airflow, com a Connection `aws_default` (endereço e chaves do RustFS) e o bucket
  da Variable `lake_bucket`.
- Senha e endereço **não ficam no código**: ficam nas Connections do Airflow
  (`aws_default` e `sftp_exemplo`).
- A raw guarda o arquivo **como veio**. Se a regra de tratamento mudar, dá para
  refazer tudo a partir dela.
- Uma pasta por dia (`data=...`): cada carga fica separada, e rodar duas vezes no
  mesmo dia sobrescreve em vez de duplicar.

## 2. O dbt (bronze → prata → ouro)

| Camada | Arquivo | O que faz |
|---|---|---|
| Bronze | [`bronze_exemplo_ibge_municipios.sql`](dbt/bronze/bronze_exemplo_ibge_municipios.sql) | Lê o JSON do IBGE direto do bucket |
| Bronze | [`bronze_exemplo_sftp_empreendimentos.sql`](dbt/bronze/bronze_exemplo_sftp_empreendimentos.sql) | Lê o CSV do SFTP, tudo como texto |
| Prata | [`prata_exemplo_municipios_sul.sql`](dbt/prata/prata_exemplo_municipios_sul.sql) | Tira a UF da coluna aninhada, dá nomes e tipos |
| Prata | [`prata_exemplo_empreendimentos.sql`](dbt/prata/prata_exemplo_empreendimentos.sql) | Converte números e a data `dd/mm/aaaa`; incremental |
| Ouro | [`ouro_exemplo_uh_por_municipio_sul.sql`](dbt/ouro/ouro_exemplo_uh_por_municipio_sul.sql) | UH contratadas e entregues por município |
| Testes | [`schema.yml`](dbt/schema.yml) | Código único, UF válida, empreendimento em município do Sul |

A regra de cada camada, em uma frase:

- **Bronze**: o arquivo virou tabela, e só. Nenhum tratamento.
- **Prata**: o dado está limpo e confiável, mas ainda é de uma fonte só.
- **Ouro**: o dado responde uma pergunta de negócio, pronto para o painel.

O `ref()` liga um model ao outro. É com ele que o dbt sabe a ordem de execução
(bronze antes da prata, prata antes da ouro) e desenha a linhagem.

### Materialização: como cada model vira objeto no banco

O `{{ config(materialized=...) }}` no topo de cada SQL diz ao dbt o que criar:

| Materialização | O que o dbt cria | Onde está no exemplo | Quando usar |
|---|---|---|---|
| `view` | Só a consulta salva; o dado é lido na hora | As duas bronzes | Espelho barato de um arquivo |
| `table` | Tabela recriada do zero a cada `dbt run` | `prata_exemplo_municipios_sul` e a ouro | Padrão do projeto; simples e sempre certo |
| `incremental` | Tabela que só recebe as cargas novas | `prata_exemplo_empreendimentos` | Tabela grande, que demora para refazer |

No incremental, o bloco `{% if is_incremental() %}` filtra só o que chegou depois
da última rodada, e o `unique_key` troca a linha antiga quando o mesmo
empreendimento chega de novo, sem duplicar.

> No `dbt/mcid/` de verdade quase tudo é `table`. Não use `materialized_view`:
> ela já derrubou o banco do projeto.

### Comandos do dia a dia

```bash
dbt run  --select bronze_exemplo_sftp_empreendimentos     # um model só
dbt run  --select +ouro_exemplo_uh_por_municipio_sul      # a ouro e tudo que vem antes dela
dbt run  --select prata_exemplo_empreendimentos+          # a prata e tudo que depende dela
dbt run  --select prata_exemplo_empreendimentos --full-refresh   # incremental refeito do zero
dbt test --select +ouro_exemplo_uh_por_municipio_sul      # testes do schema.yml
dbt build --select +ouro_exemplo_uh_por_municipio_sul     # run + test, na ordem do grafo
```

O `--full-refresh` é o botão de "começar de novo" do incremental: apaga a tabela e
lê todas as cargas. Use quando mudar uma regra do SQL, porque o incremental
sozinho não reprocessa o que já foi gravado.

### O resultado na ouro

Com o CSV de modelo, as primeiras linhas da `ouro_exemplo_uh_por_municipio_sul` seriam:

| uf | cod_ibge_municipio | nome_municipio | qtd_empreendimentos | uh_contratadas | uh_entregues |
|---|---|---|---|---|---|
| PR | 4106902 | Curitiba | 2 | 800 | 640 |
| RS | 4305108 | Caxias do Sul | 1 | 300 | 150 |
| RS | 4314902 | Porto Alegre | 2 | 692 | 192 |
| SC | 4205407 | Florianópolis | 1 | 256 | 256 |
| PR | 4100103 | Abatiá | 0 | 0 | 0 |

Os outros municípios do Sul aparecem com zero: são 1.191 linhas no total.

## E no projeto de verdade?

O exemplo é a versão enxuta do que o repositório faz. Nas DAGs de `dags/snh/` e
nos models de `dbt/mcid/` entram ainda: conversão para Parquet numa camada
staging, mascaramento de dados pessoais, contrato de dados por fonte, controle de
cargas por `load_id` e a macro `fonte_lake`, que tira o caminho do bucket de dentro
do SQL.
