{{ config(materialized="table") }}

-- Bronze: portaria normativa de cada empreendimento FAR.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("far_portaria_apf", "portarias_anexos", ultima_carga=true) }}
