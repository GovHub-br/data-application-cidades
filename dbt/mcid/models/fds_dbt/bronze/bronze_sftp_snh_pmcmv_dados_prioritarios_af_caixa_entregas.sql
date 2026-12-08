{{ config(materialized="table") }}

-- Bronze: Entregas reportadas pela CAIXA, todas as modalidades — a prata filtra FDS.
-- Fonte: SFTP — sftp/fabrica/GEFUS/
{% set padrao = caminho_fonte_lake('sftp_snh_pmcmv_dados_prioritarios_af_caixa_entregas', 'lake_staging_fds') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
