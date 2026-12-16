{{ config(materialized="table") }}

-- Bronze: anexo da Portaria MCID 173/2024 (compilada): propostas do MCMV Rural enquadradas no
-- rito de calamidade da Portaria 1.417/2023 (RS).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from
    {{ fonte_lake("rural_portaria_enquadramento_173_2024", "portarias_anexos", ultima_carga=true) }}
