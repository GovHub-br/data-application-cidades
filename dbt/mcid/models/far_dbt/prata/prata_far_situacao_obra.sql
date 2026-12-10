{{ config(materialized="table") }}

-- Prata: rótulo de cada situação da obra do FAR, uma linha por código.
-- Fonte: bronze_seed_far_situacao_obra. Só fixa as colunas.
select co_situacao_obra, situacao_obra
from {{ ref("bronze_seed_far_situacao_obra") }}
