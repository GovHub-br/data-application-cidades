{{ config(materialized="table") }}

-- Bronze: catálogo das portarias de seleção do Rural (número, ano, data, papel no ciclo e se
-- existe lista nominal de selecionados).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("portarias_selecao_rural", "portarias_catalogos", ultima_carga=true) }}
