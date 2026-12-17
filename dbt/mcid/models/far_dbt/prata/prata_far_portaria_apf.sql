{{ config(materialized="table") }}

-- Prata: portaria normativa de cada APF do FAR, uma linha por APF × portaria.
-- Fonte: bronze_seed_far_portaria_apf. O distinct tira o `co_hash`, que repete o par quando
-- a mesma APF tem mais de uma proposta.
select distinct apf, portaria
from {{ tipado(ref("bronze_seed_far_portaria_apf")) }} as p
