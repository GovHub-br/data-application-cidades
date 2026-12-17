{{ config(materialized="table") }}

-- Bronze: régua de marcos da Portaria 75/2025.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("ts_marcos_portaria_75_2025", "portarias_catalogos", ultima_carga=true) }}
