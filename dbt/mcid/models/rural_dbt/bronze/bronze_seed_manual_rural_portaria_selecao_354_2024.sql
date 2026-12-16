{{ config(materialized="table") }}

-- Bronze: anexo da Portaria MCID 354/2024 (resultado da Seleção 2023 do Rural), compilada de
-- 18/11/2025.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("rural_portaria_selecao_354_2024", "portarias_anexos", ultima_carga=true) }}
