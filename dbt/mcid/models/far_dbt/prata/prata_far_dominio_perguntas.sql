{{ config(materialized="table") }}

-- Prata: rótulo de cada código usado no painel de perguntas do FAR, uma linha por campo ×
-- código. Fonte: bronze_seed_dominio_far_perguntas. Só fixa as colunas.
select campo, codigo, rotulo
from {{ ref("bronze_seed_dominio_far_perguntas") }}
