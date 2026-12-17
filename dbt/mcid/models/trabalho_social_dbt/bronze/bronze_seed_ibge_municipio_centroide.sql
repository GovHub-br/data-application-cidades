{{ config(materialized="table") }}

-- Bronze: centro de cada município (IBGE).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("ibge_municipio_centroide", "ibge_referencias", ultima_carga=true) }}
