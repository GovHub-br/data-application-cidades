-- A ouro é a tabela que o Superset lê: fica como "table" para o painel não
-- precisar refazer as junções a cada clique.
{{ config(materialized="table") }}

-- OURO: a resposta pronta para o painel.
--
-- Pergunta: quantas unidades habitacionais (UH) foram contratadas e entregues
-- em cada município do Sul?
--
-- Junta as duas pratas: a lista de municípios (da API do IBGE) e os
-- empreendimentos (do SFTP). O `left join` mantém o município que não tem
-- nenhum empreendimento, com zero, para o mapa não ficar com buraco.
with
    uh_por_municipio as (
        select
            cod_ibge_municipio,
            count(*) as qtd_empreendimentos,
            sum(uh_contratadas) as uh_contratadas,
            sum(uh_entregues) as uh_entregues
        from {{ ref("prata_exemplo_empreendimentos") }}
        group by cod_ibge_municipio
    )

select
    m.uf,
    m.cod_ibge_municipio,
    m.nome_municipio,
    coalesce(e.qtd_empreendimentos, 0) as qtd_empreendimentos,
    coalesce(e.uh_contratadas, 0) as uh_contratadas,
    coalesce(e.uh_entregues, 0) as uh_entregues
from {{ ref("prata_exemplo_municipios_sul") }} as m
left join uh_por_municipio as e on e.cod_ibge_municipio = m.cod_ibge_municipio
