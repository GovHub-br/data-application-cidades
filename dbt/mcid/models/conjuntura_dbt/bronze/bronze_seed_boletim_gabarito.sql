{{ config(materialized="table") }}

-- Bronze: valores impressos nas edições publicadas do boletim (seed `boletim_gabarito`).
-- Sem transformação: a prata lê este bronze, não o seed. Quando o dado for para o lake,
-- muda só a origem deste bronze.
select *
from {{ ref("boletim_gabarito") }}
