{{ config(materialized="table") }}

-- Bronze: fase de cada empreendimento do FDS.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("seed_apf_fase_fds", "entidades_fds_fases", ultima_carga=true) }}
