-- Confere a escala do volume por banco da ABECIP depois da correção da prata.
--
-- Nos boletins de set/2026 e out/2026 a ABECIP imprimiu a tabela por banco em
-- R$ mil com o cabeçalho "R$ Milhões", e o volume chegou 1.000 vezes maior. A
-- prata corrige isso por competência (`escala_corrigida`); este teste garante
-- que, depois da correção, o valor médio por imóvel de cada competência é
-- plausível:
-- valor médio por imóvel = soma do volume acumulado dos bancos
-- / soma das unidades acumuladas dos bancos
--
-- Faixa aceita: R$ 50 mil a R$ 5 milhões por imóvel (o histórico fica entre
-- R$ 328 mil e R$ 346 mil). Falha se a origem errar a escala de outro jeito ou
-- se a correção for aplicada num mês que já estava certo.
with
    media_por_competencia as (
        select
            competencia,
            bool_or(escala_corrigida) as escala_corrigida,
            sum(volume_acumulado_ano_milhoes)
            * 1000000
            / nullif(sum(unidades_acumuladas_ano), 0) as reais_por_imovel
        from {{ ref('prata_conjuntura_abecip_instituicoes') }}
        where modalidade = 'total' and upper(instituicao) <> 'TOTAL'
        group by competencia
    )

select competencia, escala_corrigida, round(reais_por_imovel) as reais_por_imovel
from media_por_competencia
where reais_por_imovel is null or reais_por_imovel not between 50000 and 5000000
