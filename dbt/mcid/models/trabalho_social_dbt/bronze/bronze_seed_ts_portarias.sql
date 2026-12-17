{{ config(materialized="table") }}

-- Bronze: catálogo de vigência das portarias de Trabalho Social.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("ts_portarias", "portarias_catalogos", ultima_carga=true) }}
