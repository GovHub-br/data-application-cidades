{{ config(materialized="table") }}

-- Bronze: anexos vigentes da Calamidade RS (173/2024, 840/2025 e anexo próprio da 1.207/2025),
-- na redação dada pela Portaria MCID 1.207/2025, com a APF de cada proposta.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from
    {{ fonte_lake("rural_portaria_enquadramento_1207_2025", "portarias_anexos", ultima_carga=true) }}
