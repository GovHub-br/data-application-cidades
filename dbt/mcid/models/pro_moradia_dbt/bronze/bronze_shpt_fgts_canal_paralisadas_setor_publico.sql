{{ config(materialized="table") }}

-- Bronze: Operações do FGTS com o setor público cuja obra está paralisada (canal AO_2): dias sem
-- evolução, faixa e motivo da paralisação, plano de ação.
-- Fonte: SHPT — sharepoint/ (remessa mensal do Canal FGTS, MCaaaammdd.zip, expandida um CSV por
-- tabela)
{% set padrao = caminho_fonte_lake('shpt_fgts_canal_paralisadas_setor_publico', 'lake_staging_pro_moradia') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
