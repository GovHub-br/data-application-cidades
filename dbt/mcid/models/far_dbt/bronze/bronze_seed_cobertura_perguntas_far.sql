{{ config(materialized="table") }}

-- Bronze: matriz pergunta × dado do painel de perguntas do FAR (seed `cobertura_perguntas_far`).
-- Sem transformação: a prata lê este bronze, não o seed.
select *
from {{ ref("cobertura_perguntas_far") }}
