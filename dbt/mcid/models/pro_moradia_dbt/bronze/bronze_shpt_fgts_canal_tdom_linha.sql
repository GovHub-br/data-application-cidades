{{ config(materialized="table") }}

-- Bronze: Tabela de domínio das linhas de financiamento do FGTS. É ela que identifica o
-- Pró-Moradia: código `26` = `HAB / PRO-MORADIA`.
-- Fonte: SHPT — sharepoint/ (remessa mensal do Canal FGTS, MCaaaammdd.zip, expandida um CSV por
-- tabela)
{% set padrao = caminho_fonte_lake('shpt_fgts_canal_tdom_linha', 'lake_staging_pro_moradia') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
