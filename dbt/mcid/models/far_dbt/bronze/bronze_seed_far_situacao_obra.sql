{{ config(materialized="table") }}

-- Bronze: rótulo de cada situação da obra do FAR (seed `far_situacao_obra`).
-- Sem transformação: a prata lê este bronze, não o seed.
select *
from {{ ref("far_situacao_obra") }}
