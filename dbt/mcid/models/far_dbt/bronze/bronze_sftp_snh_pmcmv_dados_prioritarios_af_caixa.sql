{{ config(materialized="table") }}

-- Bronze: Dados prioritários reportados pela CAIXA, todas as modalidades — a prata
-- filtra FAR.
-- Fonte: SFTP — sftp/fabrica/GEFUS/
{% set padrao = caminho_fonte_lake('sftp_snh_pmcmv_dados_prioritarios_af_caixa', 'lake_staging_far') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
