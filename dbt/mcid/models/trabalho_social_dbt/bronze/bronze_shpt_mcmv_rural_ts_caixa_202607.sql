{{ config(materialized="table", tags=["ts_lake"]) }}

-- Bronze: acompanhamento do Trabalho Social do MCMV Rural / PNHR pela CAIXA, remessa de jul/2026
-- (aba TS_AF_CAIXA_PNHR_RURAL da planilha MCMV_RURAL_TS_CAIXA_BB_202607). Cópia fiel do parquet.
-- Faltava entre as bronzes de jul/2026: a do Rural que existia era só a do BB.
select *
from {{ fonte_lake('shpt_mcmv_rural_ts_caixa_202607', 'trabalho_social_lake') }}
