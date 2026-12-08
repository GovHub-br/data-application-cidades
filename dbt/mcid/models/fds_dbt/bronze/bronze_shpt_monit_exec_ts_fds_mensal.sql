{{ config(materialized="table") }}

-- Bronze: Execução do trabalho social do FDS por empreendimento.
-- Fonte: SHPT — sharepoint/Novo MCMV - FDS/
{% set padrao = caminho_fonte_lake('shpt_monit_exec_ts_fds_mensal', 'lake_staging_fds') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
