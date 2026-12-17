{{ config(materialized='table') }}

-- Prata do conjuntura: TODOS os dados manuais TRIMESTRAIS do boletim,
-- da planilha oficial (boletim.xlsx, aba "Dados Trimestrais"), que chega ao lake
-- como dado estático (bronze_manual_dados_trimestrais), lida com os tipos do contrato
-- por `tipado()`. Cobre PIB %, CBIC, balanço das empresas,
-- ocupados PNAD, INCC trimestral, ticket médio e financiamentos habitacionais.
-- A camada ouro seleciona as séries por seção do boletim.
-- `unnamed_115` e `unnamed_116` são colunas residuais da importação da
-- planilha: 100% vazias e fora da convenção de nomes. Duas checagens
-- independentes as apontaram (perfil de completude e teste de padronização),
-- então ficam de fora aqui em vez de vazarem para o ouro.
-- A dimensão temporal é derivada aqui, uma vez, e não em cada ouro: a origem
-- traz `ano` como `double precision` e `trimestre` como o texto '2T', o que
-- obrigava cada consumidor a reparar tempo por conta própria. Conferido em
-- 2026-08-30: as 19 linhas casam com '^[1-4]T[0-9]{4}$'.
select
    {{ dimensao_temporal_do_periodo('periodo') }},
    {{ colunas_tipadas(ref('bronze_manual_dados_trimestrais'),
                       excluir=['unnamed_115', 'unnamed_116',
                                'ano', 'trimestre', 'periodo']) }}
from {{ tipado(ref('bronze_manual_dados_trimestrais')) }} as b
where periodo is not null
