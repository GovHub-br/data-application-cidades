-- PRATA: os empreendimentos do arquivo do SFTP, tipados.
--
-- A bronze trouxe tudo como texto. Aqui cada coluna ganha o tipo certo:
--   - código do município e quantidades viram número;
--   - a data, que vem como dd/mm/aaaa, vira date.
with
    mais_recente as (
        select *
        from {{ ref("bronze_exemplo_sftp_empreendimentos") }}
        where
            filename
            = (select max(filename) from {{ ref("bronze_exemplo_sftp_empreendimentos") }})
    )

select
    cast(cod_ibge_municipio as integer) as cod_ibge_municipio,
    trim(nome_empreendimento) as nome_empreendimento,
    cast(uh_contratadas as integer) as uh_contratadas,
    cast(uh_entregues as integer) as uh_entregues,
    strptime(data_contratacao, '%d/%m/%Y')::date as data_contratacao
from mais_recente
