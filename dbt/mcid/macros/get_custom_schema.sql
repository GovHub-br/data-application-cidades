-- Gerador de schema do projeto.
--
-- Antes delegava direto pro `generate_schema_name_for_env` nativo do dbt, que só
-- aplica os `+schema:` do dbt_project.yml quando `target.name == 'prod'` -- em
-- qualquer outro target TUDO colapsa no `schema:` do próprio target. Com a
-- entrada dos targets DuckDB (o eixo histórico é SQL nativo do DuckDB e roda em
-- `prod_duckdb` / `staging_duckdb`), isso quebrava de duas formas:
--
-- 1. as seeds e os modelos do histórico caíam todos num schema só, em vez de
-- `seeds` / `bronze` / `prata` / `ouro`;
-- 2. o histórico, ao referenciar um modelo materializado pelo target `prod`
-- (a `prata_fds_dim_empreendimento`, no Postgres atachado como `cidades`),
-- procurava no schema errado.
--
-- A lista abaixo faz os targets rotearem schema do mesmo jeito, então uma tabela
-- mora no mesmo endereço independente de por qual motor foi construída. O
-- comportamento do target `prod` é idêntico ao de antes. (O `prod_duckdb` saiu em
-- 11/2026, quando Reforma Casa Brasil e Linha Financiada passaram para o pg_duckdb.)
--
-- No banco do ministério (`mcid`) as camadas ficam em `snh_bronze`, `snh_prata` e `snh_ouro`.
-- Decide pelo nome do banco, que vem da Connection: lá não dá para usar variável de ambiente.
-- A fonte `conjuntura_manual` (models/sources.yml) repete a regra, porque YAML não chama macro.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set targets_com_schema_custom = ['prod', 'staging_duckdb'] -%}
    {%- if target.name in targets_com_schema_custom and custom_schema_name is not none -%}
        {%- set schema = custom_schema_name | trim -%}
        {%- if target.dbname == 'mcid' and schema in ['bronze', 'prata', 'ouro'] -%}
            snh_
        {%- endif -%}
        {{ schema }}
    {%- else -%} {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
