{{ config(materialized="table") }}

-- Bronze: anexo da Portaria MCID 698/2026 (seleção do MCMV-Entidades). As colunas vêm com
-- os nomes normalizados (identificacao_da_proposta, cnpj_entidade...).
-- Espelho da carga vigente na staging (dado estático), tudo em texto; a prata lê com `tipado()`.
select *
from {{ fonte_lake("fds_portaria_selecao_698_2026", "portarias_anexos", ultima_carga=true) }}
