{{ config(materialized="table") }}

-- Bronze: correções de fase de projeto do FDS, como estão no seed `seed_correcao_fase_projeto`.
-- Sem transformação: a prata lê este bronze, não o seed. Quando o dado for para o lake,
-- muda só a origem deste bronze.
select *
from {{ ref("seed_correcao_fase_projeto") }}
