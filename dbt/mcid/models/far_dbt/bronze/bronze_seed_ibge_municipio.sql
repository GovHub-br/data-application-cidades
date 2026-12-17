{{ config(materialized="table") }}

-- Bronze: municípios do IBGE (código, nome e UF).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("ibge_municipio", "ibge_referencias", ultima_carga=true) }}
