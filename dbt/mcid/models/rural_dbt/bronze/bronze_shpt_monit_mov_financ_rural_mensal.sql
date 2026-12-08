{{ config(materialized="table") }}

-- Bronze: Liberacoes financeiras do Rural, decompostas por componente (obra, TS, ATEC,
-- cisternas/efluentes, custos indiretos).
-- Fonte: SHPT — sharepoint/Novo MCMV - Rural/
{% set padrao = caminho_fonte_lake('shpt_monit_mov_financ_rural_mensal', 'lake_staging_rural') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
