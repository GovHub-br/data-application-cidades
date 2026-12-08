{{ config(materialized="table") }}

-- Bronze: Movimento mensal de obra do FAR — TODAS as competências empilhadas.
-- Cada arquivo é um retrato do mês (1 linha por APF), não um acumulado: a série de
-- execução física só existe empilhando. A competência sai do nome (`_MENSAL_<aaaamm>_`)
-- na prata; `_LAYOUT_`, `_SEMANAL_` e `_DIARIO_` não casam com o padrão.
-- Fonte: SHPT — sharepoint/Novo MCMV - FAR/
{% set padrao = caminho_fonte_lake('shpt_monit_mov_obra_far_mensal', 'lake_staging_far') %}

select *
from read_parquet('{{ padrao }}', filename => true, union_by_name => true) as r
