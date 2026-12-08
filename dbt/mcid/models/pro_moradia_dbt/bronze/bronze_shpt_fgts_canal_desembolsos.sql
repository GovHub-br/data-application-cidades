{{ config(materialized="table") }}

-- Bronze: Liberações mensais de recurso do FGTS por contrato (canal AO_2), desde 2000. Todos os
-- programas; valores negativos são estornos.
-- Fonte: SHPT — sharepoint/ (remessa mensal do Canal FGTS, MCaaaammdd.zip, expandida um CSV por
-- tabela)
{% set padrao = caminho_fonte_lake('shpt_fgts_canal_desembolsos', 'lake_staging_pro_moradia') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
