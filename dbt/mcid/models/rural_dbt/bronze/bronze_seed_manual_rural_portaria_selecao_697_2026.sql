{{ config(materialized="table") }}

-- Bronze: Anexo II da Portaria MCID 697/2026 (resultado da Seleção 2025 do Rural), compilada.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("rural_portaria_selecao_697_2026", "portarias_anexos", ultima_carga=true) }}
