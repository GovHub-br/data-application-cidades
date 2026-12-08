{{ config(materialized="table") }}

-- Bronze: Cadastro PF do Rural — beneficiarios com perfil socioeconomico (renda, pessoas por
-- familia, Bolsa Familia, BPC).
-- Fonte: SHPT — sharepoint/Novo MCMV - Rural/
{% set padrao = caminho_fonte_lake('shpt_monit_cadastro_pf_rural_mensal', 'lake_staging_rural') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
