{{ config(materialized="table") }}

-- Bronze: Famílias (pessoa física) beneficiárias do PNHR na CAIXA (integração INT064).
-- Fonte: SFTP — sftp/fabrica/GEFUS/ (ANTERIORES/ guarda o histórico)
-- Hoje chega como remessa trimestral _CONTINGENCIA; cada arquivo é um retrato completo e a bronze
-- lê o mais recente.
{% set padrao = caminho_fonte_lake('sftp_int064_pnhr_caixa_familias', 'lake_staging_rural') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where
    cast(r['filename'] as varchar)
    = {{ arquivo_mais_recente(padrao, excluir=["VALIDACAO", "SUBSTITUIDO", "ALTERACAO_LAYOUT"]) }}
