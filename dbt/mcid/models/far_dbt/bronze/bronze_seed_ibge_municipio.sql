{{ config(materialized="table") }}

-- Bronze: municípios do IBGE (código, nome e UF), como estão no seed `ibge_municipio`.
-- Sem transformação: a prata lê este bronze, não o seed. Quando o dado for para o lake,
-- muda só a origem deste bronze.
select *
from {{ ref("ibge_municipio") }}
