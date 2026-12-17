{{ config(materialized='table') }}

-- Prata do conjuntura: balanços das construtoras (dado MANUAL, estático no lake).
-- `tipado()` aplica os tipos do contrato à bronze, que guarda tudo em texto.
-- Empresas: MRV, Cury, Tenda, Direcional, Pacaembu, Plano & Plano.
select *
from {{ tipado(ref('bronze_manual_empresas_balanco_lancamentos_vendas')) }} as b
