{{ config(materialized="table") }}

-- Bronze: carteira de contratos PF do FAR no Banco do Brasil (INT021).
-- Retrato completo por remessa; fica só a mais recente.
{% set padrao = caminho_fonte_lake('far_contratos_pf_bb', 'lake_staging_far') %}

select *
from
    {{ fonte_lake(
    'far_contratos_pf_bb',
    'lake_staging_far',
    filename=true,
    union_by_name=true
) }} as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
