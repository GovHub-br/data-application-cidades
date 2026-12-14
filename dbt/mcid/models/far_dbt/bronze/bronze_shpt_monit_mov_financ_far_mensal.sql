{{ config(materialized="table") }}

-- Bronze: Movimento financeiro mensal do FAR — série de liberações e desembolsos.
-- Fonte: SHPT — sharepoint/Novo MCMV - FAR/
{% set padrao = caminho_fonte_lake('shpt_monit_mov_financ_far_mensal', 'lake_staging_far') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
