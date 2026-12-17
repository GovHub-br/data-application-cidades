{{ config(materialized="table") }}

-- Prata: referência do IBGE por UF — sigla, nome do estado e região. Uma linha por UF.
-- Fonte: bronze_seed_api_ibge_uf. O distinct garante uma linha por UF: uma UF repetida
-- dobraria as somas nos joins das ouros do Rural e do FAR.
select distinct sigla, nome as estado_nome, regiao_sigla, regiao_nome
from {{ tipado(ref("bronze_seed_api_ibge_uf")) }} as u
