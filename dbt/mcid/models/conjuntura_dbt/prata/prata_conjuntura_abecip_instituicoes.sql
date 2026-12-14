{{ config(materialized='table') }}

-- Prata do conjuntura: financiamentos SBPE por instituição
-- financeira e modalidade (ABECIP). Página 3, seção 6 do boletim
-- ("Novos Financiamentos Imobiliários por banco").
--
-- Origem: extração do relatório mensal da ABECIP feita por outro time
-- (pipeline de OCR — ver `execution_id`/`document_id`).
--
-- Cobertura: uma competência por arquivo do raw (out/2025 em diante), cada
-- uma com os bancos do próprio mês. A série se forma pela soma das competências.
--
-- O mês vem de `competencia_referencia` (AAAA-MM, a pasta do raw), não de
-- `periodo_rotulo`: o rótulo é o texto do cabeçalho do PDF ("MAI/2026") e o
-- formato antigo trazia "2026-05". O arquivo não traz linha TOTAL; quem
-- precisa do total soma os bancos (conferido: bate com o TOTAL do PDF).
--
-- Validado em 2026-08-29: o acumulado do ano do TOTAL (277.086 UH /
-- R$ 93.738,1 mi) bate EXATO com a soma jan–jun/2026 do XLSX de unidades
-- (`prata_conjuntura_abecip_financiamentos`), que é uma extração
-- independente da mesma ABECIP.
--
-- Escala do volume: nos boletins de set/2026 e out/2026 a tabela por banco diz
-- "R$ Milhões" no cabeçalho, mas os números estão em R$ mil (o TOTAL da
-- pág. 8 sai 146.116.029,2 e o mesmo total na pág. 7, em milhões, é 146.116).
-- O raw segue fiel ao PDF; a correção é feita aqui, por competência:
-- valor médio por imóvel = soma do volume acumulado dos bancos
-- / soma das unidades acumuladas dos bancos
-- Os meses normais ficam perto de R$ 340 mil por imóvel e os errados perto de
-- R$ 340 milhões. Acima de R$ 10 milhões por imóvel o mês inteiro tem o volume
-- dividido por 1.000 (só volume; as unidades estão certas). A decisão é do
-- mês, não do banco, para que um banco atípico não decida sozinho.
-- `escala_corrigida` marca os meses corrigidos e o teste
-- `conjuntura_abecip_escala_plausivel` confere o resultado.
with
    base as (
        select
            competencia_referencia as competencia,
            to_date(competencia_referencia, 'YYYY-MM') as data_referencia,
            left(competencia_referencia, 4)::int as ano,
            right(competencia_referencia, 2)::int as mes,
            modalidade as modalidade,
            instituicao_financeira as instituicao,
            nullif(volume_mensal_milhoes, '')::numeric as volume_mensal_milhoes,
            nullif(unidades_mensais, '')::numeric as unidades_mensais,
            nullif(volume_acumulado_ano_milhoes, '')::numeric as volume_acumulado_ano_milhoes,
            nullif(unidades_acumuladas_ano, '')::numeric as unidades_acumuladas_ano,
            exportado_em::timestamp as dt_ingest
        from {{ ref('bronze_abecip_instituicoes') }}
        -- a bronze guarda todas as cargas; cada uma traz a série inteira
        where {{ ultima_carga(ref('bronze_abecip_instituicoes')) }}
    ),

    escala_por_competencia as (
        select
            competencia,
            sum(volume_acumulado_ano_milhoes) * 1000000 / nullif(sum(unidades_acumuladas_ano), 0)
            > 10000000 as escala_corrigida
        from base
        where modalidade = 'total' and upper(instituicao) <> 'TOTAL'
        group by competencia
    )

select
    b.competencia,
    b.data_referencia,
    b.ano,
    b.mes,
    b.modalidade,
    b.instituicao,
    case
        when e.escala_corrigida then b.volume_mensal_milhoes / 1000 else b.volume_mensal_milhoes
    end as volume_mensal_milhoes,
    b.unidades_mensais,
    case
        when e.escala_corrigida
        then b.volume_acumulado_ano_milhoes / 1000
        else b.volume_acumulado_ano_milhoes
    end as volume_acumulado_ano_milhoes,
    b.unidades_acumuladas_ano,
    coalesce(e.escala_corrigida, false) as escala_corrigida,
    b.dt_ingest
from base b
left join escala_por_competencia e on e.competencia = b.competencia
