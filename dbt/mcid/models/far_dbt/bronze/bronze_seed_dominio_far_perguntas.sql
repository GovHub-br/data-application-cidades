{{ config(materialized="table") }}

-- Bronze: rótulos dos códigos do painel de perguntas do FAR (seed `dominio_far_perguntas`).
-- Sem transformação: a prata lê este bronze, não o seed.
select *
from {{ ref("dominio_far_perguntas") }}
