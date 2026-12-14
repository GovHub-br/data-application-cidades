{{ config(materialized="table") }}

-- Bronze: INT059 — empreendimentos FDS reportados pela CAIXA.
-- Fonte: SFTP — sftp/fabrica/GEFUS/
{% set padrao = caminho_fonte_lake('sftp_int059_fds_caixa_empreendimentos', 'lake_staging_fds') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao, excluir=["VALIDACAO"]) }}
