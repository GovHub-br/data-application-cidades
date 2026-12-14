{{ config(materialized="table") }}

-- Prata: matriz pergunta × dado do painel de perguntas do FAR, uma linha por pergunta.
-- Fonte: bronze_seed_cobertura_perguntas_far. Só fixa as colunas; rótulos e limpeza ficam na
-- ouro (ouro_far_cobertura_perguntas).
select
    bloco,
    ordem,
    origem_pergunta,
    pergunta,
    situacao_dado,
    resposta_disponivel,
    modelo_ouro,
    fonte_necessaria,
    limitacao,
    onde_conseguir
from {{ ref("bronze_seed_cobertura_perguntas_far") }}
