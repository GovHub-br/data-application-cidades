{{ config(materialized="table") }}

-- Bronze: portaria normativa de cada empreendimento FAR, como está no seed `far_portaria_apf`.
-- Sem transformação: a prata lê este bronze, não o seed. Quando o dado for para o lake,
-- muda só a origem deste bronze.
select *
from {{ ref("far_portaria_apf") }}
