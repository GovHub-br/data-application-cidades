{{ config(materialized="table") }}

-- Bronze: Consolidado GFAR — TODAS as remessas semanais empilhadas.
-- Cada arquivo é a foto completa da base naquela semana, e propostas saem e voltam
-- entre remessas sem terem sido canceladas. Só empilhando dá para recuperar a última
-- versão de quem saiu. A data da remessa sai do nome (`_CONSOLIDADO_<aaaammdd>`) na
-- prata; inclui as remessas de 2025 em `Arquivados/`.
-- Fonte: SHPT — sharepoint/Novo MCMV - FAR/
{% set padrao = caminho_fonte_lake('shpt_his_mcidades_consolidado', 'lake_staging_far') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
