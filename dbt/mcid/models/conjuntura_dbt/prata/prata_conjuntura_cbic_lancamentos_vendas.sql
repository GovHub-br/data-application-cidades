{{ config(materialized='table') }}

-- Prata do conjuntura: lançamentos e vendas da CBIC por região e trimestre (dado MANUAL,
-- estático no lake). `tipado()` aplica os tipos do contrato à bronze, que guarda tudo em
-- texto. Chave: (ano, trimestre). Os três quadros da CBIC na página 1 leem daqui.
select *
from {{ tipado(ref('bronze_cbic_lancamentos_vendas')) }} as b
