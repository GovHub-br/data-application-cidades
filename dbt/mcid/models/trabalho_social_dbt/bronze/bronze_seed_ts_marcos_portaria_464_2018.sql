{{ config(materialized="table") }}

-- Bronze: régua de marcos da Portaria 464/2018.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("ts_marcos_portaria_464_2018", "portarias_catalogos", ultima_carga=true) }}
