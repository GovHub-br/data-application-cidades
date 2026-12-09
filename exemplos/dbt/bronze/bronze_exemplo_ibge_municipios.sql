-- materialized="view": o dbt cria só a consulta, sem copiar o dado. Toda vez que
-- alguém lê a view, o DuckDB vai ao bucket buscar o arquivo. Bom para a bronze,
-- que é só um espelho do arquivo.
{{ config(materialized="view") }}

-- BRONZE: espelho do arquivo que a exemplo_ibge_api_dag gravou no RustFS.
--
-- Regra da bronze: não trata nada. Só lê o arquivo e vira tabela, com as
-- colunas do jeito que a API entregou (inclusive a coluna aninhada da região).
--
-- O DuckDB lê o JSON direto do bucket (s3://...). O `*` no caminho pega todas
-- as cargas (uma pasta por dia); o `filename` guarda de qual carga veio cada linha.
select *
from
    read_json_auto(
        's3://{{ var("lake_bucket") }}/exemplo/raw/ibge/municipios_sul/*/municipios.json',
        filename = true
    )
