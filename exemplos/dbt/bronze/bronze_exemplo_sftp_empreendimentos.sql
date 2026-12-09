{{ config(materialized="view") }}

-- BRONZE: espelho do CSV que a exemplo_sftp_dag copiou do SFTP para o RustFS.
--
-- Tudo entra como texto (all_varchar): quem decide o tipo de cada coluna é a
-- prata. Assim um valor estranho no arquivo não derruba a leitura.
select *
from
    read_csv(
        's3://{{ var("lake_bucket") }}/exemplo/raw/sftp/empreendimentos/*/empreendimentos.csv',
        delim = ';',
        header = true,
        all_varchar = true,
        filename = true
    )
