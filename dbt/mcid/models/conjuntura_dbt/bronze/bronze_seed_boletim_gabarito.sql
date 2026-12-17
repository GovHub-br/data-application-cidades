{{ config(materialized="table") }}

-- Bronze: valores impressos nas edições publicadas do boletim (o gabarito que o teste
-- conjuntura_gabarito_do_boletim confere). Espelho da carga vigente na staging, tudo em texto;
-- quem lê usa `tipado()`. Edição nova do gabarito entra pelo raw (contracts/README.md).
select *
from {{ fonte_lake("boletim_gabarito", "conjuntura_manual_boletim", ultima_carga=true) }}
