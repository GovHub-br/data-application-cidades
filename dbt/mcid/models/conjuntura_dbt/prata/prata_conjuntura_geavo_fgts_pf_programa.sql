{{ config(materialized='table') }}

-- Prata do conjuntura: FGTS-PF por programa (`tp_orcamento` da Base_PF_FGTS do GEAVO) e
-- faixa, por mês. Página 8 do boletim (Apoio à Produção, Carta de Crédito Individual e
-- Pró-Cotista nos dois anos da comparação).
--
-- A prata_conjuntura_geavo_fgts_pf recorta só as faixas do MCMV e não guarda o programa;
-- aqui fica tudo, com `faixa` nula quando o contrato não tem faixa (o Pró-Cotista fora do
-- MCMV, a Carta de Crédito Individual comum). Uma linha do arquivo é um contrato, uma UH.
select
    extract(year from dt_assinatura::text::date)::int as ano,
    extract(month from dt_assinatura::text::date)::int as mes,
    tp_orcamento::text as programa,
    case
        faixa::text when 'G1' then 'Faixa 1' when 'G2' then 'Faixa 2' when 'G3' then 'Faixa 3'
    end as faixa,
    count(*) as qtd_unidades,
    sum(replace(vlr_emprestimo::text, ',', '.')::numeric) as valor_emprestimo
from {{ ref('bronze_geavo_fgts_pf') }}
where dt_assinatura::text >= '2020-08-26'  -- faixas G1-G3 começam aqui; antes o código era outro
group by 1, 2, 3, 4
