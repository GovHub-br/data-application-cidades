{{ config(materialized="table") }}

-- Bronze: catálogo curado das portarias e demais atos (instruções normativas, resoluções) da
-- linha, montado a partir da página de regulamentação do MCID e do fluxo da oficina.
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("portarias_pro_moradia", "portarias_catalogos", ultima_carga=true) }}
