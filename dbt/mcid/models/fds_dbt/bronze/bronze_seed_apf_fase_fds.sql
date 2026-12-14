{{ config(materialized="table") }}

-- Bronze: fase de cada empreendimento do FDS, como está no seed `seed_apf_fase_fds`.
-- Sem transformação: a prata lê este bronze, não o seed. Quando o dado for para o lake,
-- muda só a origem deste bronze.
select *
from {{ ref("seed_apf_fase_fds") }}
