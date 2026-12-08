{{ config(materialized="table") }}

-- Bronze: Dados prioritarios reportados pelo Banco do Brasil, todas as modalidades — a prata
-- filtra RURAL. Mesmo layout do arquivo da CAIXA; o BB envia com um mes de atraso.
-- Fonte: SFTP — sftp/fabrica/GEFUS/
{% set padrao = caminho_fonte_lake('sftp_snh_pmcmv_dados_prioritarios_af_bb', 'lake_staging_rural') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
