{{ config(materialized="table") }}

-- Bronze: portaria de seleção de cada APF do FAR. Mesmo dado da bronze_seed_far_portaria_apf
-- (o contrato tem um só dataset, far_portaria_apf).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("far_portaria_apf", "portarias_anexos", ultima_carga=true) }}
