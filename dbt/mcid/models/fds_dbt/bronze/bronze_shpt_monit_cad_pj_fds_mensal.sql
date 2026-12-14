{{ config(materialized="table") }}

-- Bronze: Cadastro PJ mensal do FDS — dados cadastrais do empreendimento contratado.
-- Fonte: SHPT — sharepoint/Novo MCMV - FDS/
{% set padrao = caminho_fonte_lake('shpt_monit_cad_pj_fds_mensal', 'lake_staging_fds') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
where cast(r['filename'] as varchar) = {{ arquivo_mais_recente(padrao) }}
