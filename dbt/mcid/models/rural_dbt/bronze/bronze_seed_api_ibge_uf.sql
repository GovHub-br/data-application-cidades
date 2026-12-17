{{ config(materialized="table") }}

-- Bronze: referência do IBGE com as UFs (sigla, nome, região). A origem traz cada UF
-- duplicada; quem lê trata.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("api_ibge_uf", "ibge_referencias", ultima_carga=true) }}
