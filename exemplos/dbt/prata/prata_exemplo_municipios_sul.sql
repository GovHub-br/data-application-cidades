-- materialized="table": a cada `dbt run` o dbt apaga a tabela e cria de novo com
-- o resultado do select. Simples e sempre certo; serve bem para tabela pequena
-- como esta (1.191 municípios).
{{ config(materialized="table") }}

-- PRATA: os municípios do Sul limpos, um por linha.
--
-- O que a prata faz aqui:
--   1. fica só com a carga mais recente (a bronze tem todas as cargas);
--   2. tira a UF de dentro da coluna aninhada da API;
--   3. dá nome e tipo certos a cada coluna.
with
    mais_recente as (
        select *
        from {{ ref("bronze_exemplo_ibge_municipios") }}
        where filename = (select max(filename) from {{ ref("bronze_exemplo_ibge_municipios") }})
    )

select
    cast(id as integer) as cod_ibge_municipio,
    nome as nome_municipio,
    "regiao-imediata"."regiao-intermediaria"."UF".sigla as uf
from mais_recente
