{{ config(materialized="table") }}

-- Bronze: conferência da extração dos PDFs das portarias de autorização do Rural (uma linha
-- por portaria: propostas e UH lidas). Usada no teste que confere se a bronze das autorizações
-- tem o mesmo número de linhas que a extração leu.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from
    {{ fonte_lake("rural_portaria_autorizacao_conferencia", "portarias_anexos", ultima_carga=true) }}
