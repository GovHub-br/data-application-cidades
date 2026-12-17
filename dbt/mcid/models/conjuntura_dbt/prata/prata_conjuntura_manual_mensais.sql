{{ config(materialized='table') }}

-- Prata do conjuntura: TODOS os dados manuais MENSAIS do boletim,
-- da planilha oficial (boletim.xlsx, aba "Dados Mensais"), que chega ao lake
-- como dado estático (bronze_manual_dados_mensais). Cobre CAGED, PNAD rendimento,
-- índices de preços, crédito Bacen (estoques/concessões), SBPE por banco,
-- financiamento PF MCMV por faixa, valor médio FGTS, etc.
-- `tipado()` aplica os tipos do contrato e devolve célula vazia como nulo.
select *
from {{ tipado(ref('bronze_manual_dados_mensais')) }} as b
where periodo is not null
