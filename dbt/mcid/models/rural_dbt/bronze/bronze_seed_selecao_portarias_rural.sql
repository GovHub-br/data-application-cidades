{{ config(materialized="table") }}

-- Bronze: linhas dos anexos das portarias de seleção do Rural (exceto a 162/2018, que vem do
-- SFTP). Uma linha por proposta selecionada. Começou vazio: as listas da 697/2026 e da
-- 948/2026 ainda não chegaram.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("selecao_portarias_rural", "portarias_catalogos", ultima_carga=true) }}
