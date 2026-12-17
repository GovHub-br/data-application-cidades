{{ config(materialized="table") }}

-- Bronze do conjuntura: valor médio dos imóveis financiados pelo FGTS.
-- Dado estático, mantido pela equipe: espelho da carga vigente na staging, tudo em texto.
-- A prata lê com `tipado()`, que aplica os tipos do contrato conjuntura_manual_boletim.
-- Edição nova entra pelo raw, numa pasta `load_id=` nova (contracts/README.md).
select *
from {{ fonte_lake("fgts_valor_medio_imoveis", "conjuntura_manual_boletim", ultima_carga=true) }}
