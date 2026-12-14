{{ config(materialized="table") }}

-- Bronze: Movimento mensal de obra do FDS — medições físicas e entregas.
-- Fonte: SHPT — sharepoint/Novo MCMV - FDS/ (a competência atual chega na pasta do FAR)
{% set padrao = caminho_fonte_lake('shpt_monit_mov_obra_fds_mensal', 'lake_staging_fds') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
