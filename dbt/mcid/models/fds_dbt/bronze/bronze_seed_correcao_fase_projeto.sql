{{ config(materialized="table") }}

-- Bronze: correções de fase de projeto do FDS.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("seed_correcao_fase_projeto", "entidades_fds_fases", ultima_carga=true) }}
