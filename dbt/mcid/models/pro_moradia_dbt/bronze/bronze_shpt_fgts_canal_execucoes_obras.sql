{{ config(materialized="table") }}

-- Bronze: Acompanhamento mensal de obra por contrato do FGTS (canal AO_2): percentual previsto e
-- realizado acumulado, situação da obra e providências. Todos os programas.
-- Fonte: SHPT — sharepoint/ (remessa mensal do Canal FGTS, MCaaaammdd.zip, expandida um CSV por
-- tabela)
{% set padrao = caminho_fonte_lake('shpt_fgts_canal_execucoes_obras', 'lake_staging_pro_moradia') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
